import json
import logging
import os
import re
import time
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any, Dict, Optional

import boto3
import pandas as pd
from botocore.exceptions import ClientError
from dateutil import parser as date_parser

# Configure structured logging
logger = logging.getLogger()
logger.setLevel(logging.INFO)


def log_error(
    error_type: str,
    message: str,
    context: Dict[str, Any],
    stack_trace: Optional[str] = None,
):
    """
    Log errors with structured information for debugging.

    Args:
        error_type: Type of error (e.g., 'S3AccessError', 'ValidationError')
        message: Human-readable error message
        context: Dictionary with contextual information (bucket, key, user_id, etc.)
        stack_trace: Optional full stack trace for critical errors
    """
    log_entry = {
        "level": "ERROR",
        "timestamp": datetime.utcnow().isoformat(),
        "error_type": error_type,
        "message": message,
        "context": context,
    }
    if stack_trace:
        log_entry["stack_trace"] = stack_trace

    logger.error(json.dumps(log_entry))


def log_info(message: str, context: Optional[Dict[str, Any]] = None):
    """
    Log informational messages with optional context.

    Args:
        message: Human-readable message
        context: Optional dictionary with contextual information
    """
    log_entry = {
        "level": "INFO",
        "timestamp": datetime.utcnow().isoformat(),
        "message": message,
    }
    if context:
        log_entry["context"] = context

    logger.info(json.dumps(log_entry))


def get_report_s3_path(date: datetime) -> str:
    """
    Constructs the S3 path for a Q user activity report for a given date.

    The path follows the AWS Q Developer report structure:
    s3://{BUCKET}/{PREFIX}/AWSLogs/{ACCOUNT}/QDeveloperLogs/by_user_analytic/{REGION}/{YEAR}/{MONTH}/{DAY}/00/{ACCOUNT}_by_user_analytic_{TIMESTAMP}.csv

    Note: The exact timestamp in the filename is not predictable, so this function
    returns the S3 prefix path up to the day directory. The caller should list
    objects with this prefix to find the actual file.

    Args:
        date: The date for which to construct the S3 path

    Returns:
        S3 key prefix (without bucket name) for the report file

    Required IAM Permissions:
        - s3:GetObject on the specified bucket and prefix
    """
    account = os.environ.get("ACCOUNT")
    region = os.environ.get("REGION")
    prefix = os.environ.get("PREFIX")

    # Format date components
    year = date.strftime("%Y")
    month = date.strftime("%m")
    day = date.strftime("%d")

    # Construct the S3 path following AWS Q Developer report structure
    s3_path = f"{prefix}/AWSLogs/{account}/QDeveloperLogs/by_user_analytic/{region}/{year}/{month}/{day}/00/"

    return s3_path


def read_csv_from_s3(bucket: str, key: str) -> pd.DataFrame:
    """
    Reads a CSV file from S3 and returns a pandas DataFrame.

    Handles NaN value replacement and ensures all numeric columns are properly typed.
    Continues processing even if some rows are malformed, logging errors for invalid records.

    Args:
        bucket: S3 bucket name
        key: S3 object key (full path to the CSV file)

    Returns:
        pandas DataFrame with CSV data, NaN values replaced with 0

    Raises:
        Exception: If S3 access fails or CSV cannot be parsed

    Required IAM Permissions:
        - s3:GetObject on the specified bucket and key
    """
    s3_client = boto3.client("s3")

    try:
        # Log the S3 retrieval attempt
        log_info("Retrieving CSV from S3", {"bucket": bucket, "key": key})

        # Retrieve the file from S3
        response = s3_client.get_object(Bucket=bucket, Key=key)

        # Read CSV into DataFrame with error handling for malformed rows
        # We need to handle different pandas versions which have different APIs for bad line handling
        parsing_errors = []
        df = None

        try:
            # Try modern pandas API first (>= 1.3)
            # on_bad_lines='warn' will skip bad lines and issue warnings
            df = pd.read_csv(response["Body"], on_bad_lines="warn")
        except TypeError:
            # Fallback for older pandas versions (< 1.3)
            try:
                df = pd.read_csv(
                    response["Body"], error_bad_lines=False, warn_bad_lines=True
                )
            except Exception as parse_error:
                # Log parsing error with context
                log_error(
                    error_type="CSVParsingError",
                    message="Failed to parse CSV with legacy pandas API",
                    context={
                        "bucket": bucket,
                        "key": key,
                        "error": str(parse_error),
                    },
                )
                parsing_errors.append(str(parse_error))
        except pd.errors.ParserError as parse_error:
            # Handle pandas parser errors - this occurs when CSV structure is malformed
            log_error(
                error_type="CSVParserError",
                message="CSV parsing error encountered",
                context={
                    "bucket": bucket,
                    "key": key,
                    "error": str(parse_error),
                },
            )
            parsing_errors.append(str(parse_error))

            # Try to read with more lenient settings - use Python engine which is more forgiving
            # We need to re-fetch the S3 object since the Body stream was consumed
            try:
                response = s3_client.get_object(Bucket=bucket, Key=key)
                df = pd.read_csv(
                    response["Body"],
                    on_bad_lines="skip",
                    engine="python",
                )
                log_info(
                    "Successfully recovered from parsing error using lenient settings",
                    {"bucket": bucket, "key": key},
                )
            except Exception as recovery_error:
                log_error(
                    error_type="CSVParsingError",
                    message="Failed to recover from CSV parsing error",
                    context={
                        "bucket": bucket,
                        "key": key,
                        "original_error": str(parse_error),
                        "recovery_error": str(recovery_error),
                    },
                )
                raise parse_error
        except Exception as e:
            # Catch any other CSV reading errors
            log_error(
                error_type=type(e).__name__,
                message="Unexpected error while reading CSV",
                context={
                    "bucket": bucket,
                    "key": key,
                    "error": str(e),
                },
            )
            parsing_errors.append(str(e))
            raise

        if df is None:
            raise ValueError("Failed to parse CSV file - DataFrame is None")

        # Log if any parsing errors were encountered during the read process
        if parsing_errors:
            log_error(
                error_type="CSVParsingWarning",
                message="CSV parsing completed with errors - some rows may have been skipped",
                context={
                    "bucket": bucket,
                    "key": key,
                    "error_count": len(parsing_errors),
                    "errors": parsing_errors[
                        :5
                    ],  # Log first 5 errors to avoid log bloat
                },
            )

        # Replace NaN values with 0 as per requirement 1.3
        # This ensures all numeric fields have valid values for aggregation
        nan_count = df.isna().sum().sum()
        if nan_count > 0:
            log_info(
                "Replacing NaN values with 0",
                {
                    "bucket": bucket,
                    "key": key,
                    "nan_count": int(nan_count),
                },
            )
        df = df.fillna(0)

        log_info(
            "Successfully read CSV from S3",
            {"bucket": bucket, "key": key, "rows": len(df), "columns": len(df.columns)},
        )

        return df

    except pd.errors.EmptyDataError:
        log_error(
            error_type="CSVEmptyError",
            message="CSV file is empty",
            context={"bucket": bucket, "key": key},
        )
        raise
    except ClientError as e:
        error_code = e.response.get("Error", {}).get("Code", "")
        if error_code == "NoSuchKey":
            log_error(
                error_type="S3AccessError",
                message="CSV file not found in S3",
                context={"bucket": bucket, "key": key},
            )
        elif error_code == "NoSuchBucket":
            log_error(
                error_type="S3AccessError",
                message="S3 bucket not found",
                context={"bucket": bucket, "key": key},
            )
        else:
            log_error(
                error_type="S3ClientError",
                message=f"S3 client error: {error_code}",
                context={"bucket": bucket, "key": key, "error_code": error_code},
            )
        raise
    except Exception as e:
        log_error(
            error_type=type(e).__name__,
            message="Failed to read CSV from S3",
            context={"bucket": bucket, "key": key},
            stack_trace=str(e),
        )
        raise


def validate_user_id(user_id: str) -> bool:
    """
    Validates that a UserId conforms to UUID format.

    UUID format: 8-4-4-4-12 hexadecimal characters
    Example: a1b2c3d4-e5f6-7890-abcd-ef1234567890

    Args:
        user_id: The user identifier to validate

    Returns:
        True if the user_id is a valid UUID, False otherwise

    Requirements: 5.1
    """
    if not user_id or not isinstance(user_id, str):
        return False

    # UUID pattern: 8-4-4-4-12 hexadecimal characters
    # Accepts any valid UUID format (v1, v3, v4, v5, etc.)
    # This validation helps prevent injection attacks and data corruption
    uuid_pattern = re.compile(
        r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
        re.IGNORECASE,
    )

    return bool(uuid_pattern.match(user_id))


def sanitize_string(value: str) -> str:
    """
    Sanitizes string values to prevent injection attacks.

    Removes or escapes potentially malicious characters including:
    - Control characters (except newline and tab)
    - Script injection patterns
    - SQL/NoSQL injection patterns
    - Path traversal patterns

    Args:
        value: The string value to sanitize

    Returns:
        Sanitized string safe for storage and display

    Requirements: 5.2
    """
    if not value or not isinstance(value, str):
        return ""

    # Remove control characters except newline and tab
    # Control characters (ASCII < 32) can be used in injection attacks
    # We preserve newline and tab for legitimate formatting
    sanitized = "".join(
        char
        for char in value
        if char in "\n\t" or not char.isascii() or ord(char) >= 32
    )

    # Remove common injection patterns
    # XSS prevention: Remove script tags and javascript: protocol
    sanitized = re.sub(
        r"<script[^>]*>.*?</script>", "", sanitized, flags=re.IGNORECASE | re.DOTALL
    )
    sanitized = re.sub(r"javascript:", "", sanitized, flags=re.IGNORECASE)

    # SQL injection prevention: Remove common SQL injection patterns
    # Pattern: OR/AND 1=1, DROP TABLE, DELETE FROM
    sanitized = re.sub(
        r"(\bOR\b|\bAND\b)\s+['\"]?\d+['\"]?\s*=\s*['\"]?\d+['\"]?",
        "",
        sanitized,
        flags=re.IGNORECASE,
    )
    sanitized = re.sub(r";\s*DROP\s+TABLE", "", sanitized, flags=re.IGNORECASE)
    sanitized = re.sub(r";\s*DELETE\s+FROM", "", sanitized, flags=re.IGNORECASE)

    # NoSQL injection prevention: Remove MongoDB query operators
    sanitized = re.sub(r"\$where", "", sanitized, flags=re.IGNORECASE)
    sanitized = re.sub(r"\$ne", "", sanitized, flags=re.IGNORECASE)

    # Path traversal prevention: Remove directory traversal patterns
    sanitized = re.sub(r"\.\./", "", sanitized)  # Unix-style
    sanitized = re.sub(r"\.\\.\\", "", sanitized)  # Windows-style

    # Limit length to prevent DoS attacks via extremely long strings
    max_length = 1000
    if len(sanitized) > max_length:
        sanitized = sanitized[:max_length]

    return sanitized.strip()


def validate_and_sanitize_record(record: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """
    Validates and sanitizes a single user activity record.

    Performs validation checks and sanitization on record fields:
    - Validates UserId format (UUID v4)
    - Sanitizes string fields to prevent injection attacks
    - Logs security warnings for validation failures
    - Returns None for invalid records (to be skipped)

    Args:
        record: Dictionary containing user activity data with at least 'UserId' field

    Returns:
        Sanitized record dictionary if valid, None if invalid (should be skipped)

    Requirements: 5.1, 5.2, 5.4
    """
    # Check if UserId exists - this is a required field for all records
    if "UserId" not in record:
        log_error(
            error_type="ValidationError",
            message="Record missing required UserId field",
            context={
                "record": str(record)[:200]
            },  # Limit context size to avoid log bloat
        )
        return None

    user_id = record.get("UserId", "")

    # Validate UserId format - must be UUID to prevent injection attacks
    if not validate_user_id(user_id):
        log_error(
            error_type="SecurityWarning",
            message="Invalid UserId format detected - rejecting record",
            context={
                "user_id": user_id,
                "expected_format": "UUID (8-4-4-4-12 hexadecimal)",
            },
        )
        return None

    # Create sanitized copy of record to avoid modifying the original
    sanitized_record = {}

    # Copy and sanitize all fields
    for key, value in record.items():
        if isinstance(value, str):
            # Sanitize string fields to prevent injection attacks
            original_value = value
            sanitized_value = sanitize_string(value)

            # Log if sanitization changed the value (indicates potential injection attempt)
            # This helps with security monitoring and incident response
            if original_value != sanitized_value:
                log_error(
                    error_type="SecurityWarning",
                    message="Potentially malicious content detected and sanitized",
                    context={
                        "user_id": user_id,
                        "field": key,
                        "original_length": len(original_value),
                        "sanitized_length": len(sanitized_value),
                    },
                )

            sanitized_record[key] = sanitized_value
        else:
            # Keep non-string values as-is (numeric values, dates, etc.)
            # These are already type-safe from pandas parsing
            sanitized_record[key] = value

    return sanitized_record


def get_user_details(user_id: str, idc_client) -> Dict[str, str]:
    """
    Queries IAM Identity Center for user details (UserName, DisplayName, and Email).

    Implements exponential backoff for throttling.
    Falls back gracefully if IdC lookup fails, using UserId as UserName.

    Args:
        user_id: IAM Identity Center user identifier (UUID format)
        idc_client: boto3 identitystore client

    Returns:
        Dictionary with 'UserName', 'DisplayName', and 'Email' keys. If lookup fails, returns
        {'UserName': user_id, 'DisplayName': '', 'Email': ''} as fallback.

    Required IAM Permissions:
        - identitystore:ListUsers on the IdC instance
        - identitystore:DescribeUser on the IdC instance

    Input/Output Format:
        Input: user_id = "a1b2c3d4-e5f6-7890-abcd-ef1234567890"
        Output: {"UserName": "john.doe", "DisplayName": "John Doe", "Email": "john.doe@example.com"}
        Fallback: {"UserName": "a1b2c3d4-e5f6-7890-abcd-ef1234567890", "DisplayName": "", "Email": ""}
    """

    # Get IdC instance ID from environment variable
    idc_id = os.environ.get("IDCID")
    if not idc_id:
        log_error(
            error_type="ConfigurationError",
            message="IDCID environment variable not set",
            context={"user_id": user_id},
        )
        return {"UserName": user_id, "DisplayName": "", "Email": ""}

    # Implement exponential backoff for throttling (3 attempts)
    # This handles IdC API rate limits gracefully
    max_attempts = 3
    base_delay = 1  # seconds

    for attempt in range(max_attempts):
        try:
            # Log the IdC API call
            log_info(
                "Querying IAM Identity Center for user details",
                {
                    "user_id": user_id,
                    "idc_id": idc_id,
                    "attempt": attempt + 1,
                },
            )

            # Query IdC using list_users to find the user
            # Note: The UserId in the CSV is the user's unique identifier in IdC
            response = idc_client.describe_user(
                IdentityStoreId=idc_id,
                UserId=user_id,
            )

            # Extract UserName, DisplayName, and Email from response
            user_name = response.get("UserName", user_id)
            display_name = response.get("DisplayName", "")

            # Email is typically in the Emails list as an array of email objects
            emails = response.get("Emails", [])
            email = ""
            if emails:
                # Get the primary email first (preferred)
                for email_obj in emails:
                    if email_obj.get("Primary", False):
                        email = email_obj.get("Value", "")
                        break
                # If no primary email found, use the first available email
                if not email and emails:
                    email = emails[0].get("Value", "")

            # Return user details
            user_details = {
                "UserName": user_name,
                "DisplayName": display_name,
                "Email": email,
            }

            log_info(
                "Successfully retrieved user details from IdC",
                {
                    "user_id": user_id,
                    "user_name": user_name,
                    "display_name": display_name,
                    "email": email,
                },
            )

            return user_details

        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code", "")

            # Handle throttling with exponential backoff
            # Delay increases exponentially: 1s, 2s, 4s
            if error_code == "ThrottlingException" and attempt < max_attempts - 1:
                delay = base_delay * (2**attempt)
                log_info(
                    "IdC API throttled, retrying with exponential backoff",
                    {
                        "user_id": user_id,
                        "attempt": attempt + 1,
                        "delay_seconds": delay,
                    },
                )
                time.sleep(delay)
                continue

            # Handle user not found - this can happen if user was deleted from IdC
            elif error_code == "ResourceNotFoundException":
                log_error(
                    error_type="IdCUserNotFound",
                    message="User not found in IAM Identity Center",
                    context={"user_id": user_id, "idc_id": idc_id},
                )
                # Use fallback - UserId as UserName, empty DisplayName and Email
                return {"UserName": user_id, "DisplayName": "", "Email": ""}

            # Handle other client errors (permissions, invalid parameters, etc.)
            else:
                log_error(
                    error_type="IdCQueryError",
                    message=f"Failed to query IAM Identity Center: {error_code}",
                    context={
                        "user_id": user_id,
                        "idc_id": idc_id,
                        "error_code": error_code,
                        "error_message": str(e),
                    },
                )
                # Use fallback
                return {"UserName": user_id, "DisplayName": "", "Email": ""}

        except Exception as e:
            log_error(
                error_type=type(e).__name__,
                message="Unexpected error querying IAM Identity Center",
                context={"user_id": user_id, "idc_id": idc_id},
                stack_trace=str(e),
            )
            # Use fallback
            return {"UserName": user_id, "DisplayName": "", "Email": ""}

    # If all retry attempts exhausted (throttling)
    log_error(
        error_type="IdCThrottlingError",
        message="All retry attempts exhausted due to throttling",
        context={"user_id": user_id, "attempts": max_attempts},
    )
    return {"UserName": user_id, "DisplayName": "", "Email": ""}


def aggregate_by_user_month(df: pd.DataFrame) -> pd.DataFrame:
    """
    Aggregates user activity data by UserId and calendar month.

    Groups daily user activity records by UserId and YearMonth (YYYY-MM format),
    summing all numeric metric columns. This creates monthly totals for each user
    across all their daily activity records.

    Args:
        df: DataFrame containing daily user activity records with columns:
            - UserId: User identifier
            - Date: Date string in MM-DD-YYYY format
            - Metric columns: Numeric columns to be summed (e.g., Chat_AICodeLines)

    Returns:
        DataFrame with aggregated monthly data, grouped by UserId and YearMonth.
        Contains UserId, YearMonth, and summed values for all numeric metric columns.

    Requirements: 3.1, 3.2, 3.3, 3.4

    Input/Output Format:
        Input:
            UserId                                  Date        Chat_AICodeLines  ...
            a1b2c3d4-e5f6-7890-abcd-ef1234567890   01-15-2024  10                ...
            a1b2c3d4-e5f6-7890-abcd-ef1234567890   01-16-2024  15                ...
            b2c3d4e5-f6a7-8901-bcde-f12345678901   01-15-2024  5                 ...

        Output:
            UserId                                  YearMonth  Chat_AICodeLines  ...
            a1b2c3d4-e5f6-7890-abcd-ef1234567890   2024-01    25                ...
            b2c3d4e5-f6a7-8901-bcde-f12345678901   2024-01    5                 ...
    """
    if df.empty:
        log_info(
            "Empty DataFrame provided to aggregate_by_user_month, returning empty DataFrame"
        )
        return pd.DataFrame()

    try:
        # Make a copy to avoid modifying the original DataFrame
        df_copy = df.copy()

        # Extract year-month from Date column
        # Date format is MM-DD-YYYY according to the design document
        # Convert to datetime and extract YYYY-MM format for grouping
        df_copy["Date_parsed"] = pd.to_datetime(
            df_copy["Date"], format="%m-%d-%Y", errors="coerce"
        )

        # Create YearMonth column in YYYY-MM format (e.g., "2024-01")
        # This is the sort key for DynamoDB
        df_copy["YearMonth"] = df_copy["Date_parsed"].dt.strftime("%Y-%m")

        # Log any dates that failed to parse - these indicate data quality issues
        invalid_dates = df_copy[df_copy["Date_parsed"].isna()]
        if not invalid_dates.empty:
            log_error(
                error_type="DateParsingError",
                message="Some dates could not be parsed",
                context={
                    "invalid_count": len(invalid_dates),
                    "sample_dates": invalid_dates["Date"].head(5).tolist(),
                },
            )
            # Drop rows with invalid dates - we can't aggregate without a valid date
            df_copy = df_copy.dropna(subset=["Date_parsed"])

        # Identify numeric metric columns (exclude metadata columns)
        # All other columns are assumed to be numeric metrics that should be summed
        non_metric_columns = [
            "UserId",
            "Date",
            "Date_parsed",
            "YearMonth",
            "UserName",
            "DisplayName",
            "Email",
        ]
        metric_columns = [
            col for col in df_copy.columns if col not in non_metric_columns
        ]

        # Ensure metric columns are numeric - convert any non-numeric values to 0
        # This handles edge cases where CSV parsing might have left string values
        for col in metric_columns:
            df_copy[col] = pd.to_numeric(df_copy[col], errors="coerce").fillna(0)

        # Group by UserId and YearMonth, summing all metric columns
        # This creates monthly totals for each user across all their daily records
        # We also include UserName, DisplayName, and Email in the groupby to preserve them
        group_columns = ["UserId", "YearMonth"]

        # Add user info columns if they exist in the dataframe
        for col in ["UserName", "DisplayName", "Email"]:
            if col in df_copy.columns:
                group_columns.append(col)

        aggregated = df_copy.groupby(group_columns, as_index=False)[
            metric_columns
        ].sum()

        log_info(
            "Successfully aggregated data by user and month",
            {
                "input_rows": len(df),
                "output_rows": len(aggregated),
                "unique_users": aggregated["UserId"].nunique(),
                "unique_months": aggregated["YearMonth"].nunique(),
                "metric_columns": len(metric_columns),
            },
        )

        return aggregated

    except Exception as e:
        log_error(
            error_type=type(e).__name__,
            message="Failed to aggregate data by user and month",
            context={"input_rows": len(df), "columns": df.columns.tolist()},
            stack_trace=str(e),
        )
        raise


def _convert_floats_to_decimal(obj):
    """
    Recursively converts float values to Decimal for DynamoDB compatibility.

    DynamoDB does not support Python float types and requires Decimal instead.
    This function recursively traverses dictionaries and lists to convert all
    float values to Decimal.

    Args:
        obj: Object to convert (can be dict, list, float, or other types)

    Returns:
        Object with all floats converted to Decimal
    """
    if isinstance(obj, float):
        # Convert float to Decimal
        return Decimal(str(obj))
    elif isinstance(obj, dict):
        # Recursively convert all values in dictionary
        return {key: _convert_floats_to_decimal(value) for key, value in obj.items()}
    elif isinstance(obj, list):
        # Recursively convert all items in list
        return [_convert_floats_to_decimal(item) for item in obj]
    else:
        # Return other types unchanged
        return obj


def write_to_dynamodb(records: list, table_name: str) -> Dict[str, Any]:
    """
    Writes or updates user activity records in DynamoDB.

    Formats records for DynamoDB by adding LastUpdated timestamp, converting
    floats to Decimal, then uses batch write operations for efficiency.
    Implements upsert logic (update if exists, insert if new) using PutItem
    which overwrites existing items with the same key.

    Args:
        records: List of dictionaries containing aggregated user activity data.
                 Each record must have 'UserId' and 'YearMonth' keys (primary key).
        table_name: Name of the DynamoDB table to write to

    Returns:
        Dictionary with write statistics:
            - 'records_written': Number of records successfully written
            - 'records_failed': Number of records that failed to write
            - 'errors': List of error details for failed records

    Required IAM Permissions:
        - dynamodb:PutItem on the specified table
        - dynamodb:BatchWriteItem on the specified table

    Input Format:
        records = [
            {
                'UserId': 'a1b2c3d4-e5f6-7890-abcd-ef1234567890',
                'YearMonth': '2024-01',
                'UserName': 'john.doe',
                'Email': 'john.doe@example.com',
                'Chat_AICodeLines': 100,
                ...
            }
        ]

    Requirements: 4.1, 4.2, 4.3, 4.4
    """
    if not records:
        log_info("No records to write to DynamoDB")
        return {"records_written": 0, "records_failed": 0, "errors": []}

    dynamodb = boto3.resource("dynamodb")
    table = dynamodb.Table(table_name)

    # Add LastUpdated timestamp and convert floats to Decimal for all records
    # DynamoDB requires Decimal instead of float types
    current_timestamp = datetime.utcnow().isoformat()
    formatted_records = []

    for record in records:
        # Create a copy and add timestamp
        formatted_record = record.copy()
        formatted_record["LastUpdated"] = current_timestamp

        # Convert all float values to Decimal for DynamoDB compatibility
        formatted_record = _convert_floats_to_decimal(formatted_record)

        # Reorder fields to put key fields at the beginning
        # Desired order: UserName, DisplayName, Email, LastUpdated, YearMonth, then all others
        ordered_record = {}
        field_order = ["UserName", "DisplayName", "Email", "LastUpdated", "YearMonth"]

        # Add fields in the specified order if they exist
        for field in field_order:
            if field in formatted_record:
                ordered_record[field] = formatted_record[field]

        # Add all remaining fields
        for key, value in formatted_record.items():
            if key not in field_order:
                ordered_record[key] = value

        formatted_records.append(ordered_record)

    log_info(
        "Preparing to write records to DynamoDB",
        {
            "table_name": table_name,
            "record_count": len(formatted_records),
            "timestamp": current_timestamp,
        },
    )

    # Track statistics for summary logging
    records_written = 0
    records_failed = 0
    errors = []

    # DynamoDB batch_write_item supports up to 25 items per batch
    # We use this limit to optimize throughput while staying within API limits
    batch_size = 25

    # Process records in batches for efficiency
    for i in range(0, len(formatted_records), batch_size):
        batch = formatted_records[i : i + batch_size]

        try:
            # Use batch writer for automatic batching and retries
            # The batch writer handles retries and exponential backoff automatically
            with table.batch_writer() as batch_writer:
                for record in batch:
                    try:
                        # Validate required keys (partition key and sort key)
                        if "UserId" not in record or "YearMonth" not in record:
                            error_msg = (
                                "Record missing required keys (UserId or YearMonth)"
                            )
                            log_error(
                                error_type="ValidationError",
                                message=error_msg,
                                context={"record": str(record)[:200]},
                            )
                            records_failed += 1
                            errors.append(
                                {
                                    "record": record.get("UserId", "unknown"),
                                    "error": error_msg,
                                }
                            )
                            continue

                        # PutItem implements upsert behavior (overwrites if exists)
                        # This ensures we update existing records with new totals
                        batch_writer.put_item(Item=record)
                        records_written += 1

                        # Log individual write for audit trail and debugging
                        log_info(
                            "DynamoDB write operation",
                            {
                                "operation": "PutItem",
                                "user_id": record.get("UserId"),
                                "year_month": record.get("YearMonth"),
                                "status": "success",
                            },
                        )

                    except Exception as e:
                        error_msg = f"Failed to write individual record: {str(e)}"
                        log_error(
                            error_type=type(e).__name__,
                            message=error_msg,
                            context={
                                "user_id": record.get("UserId", "unknown"),
                                "year_month": record.get("YearMonth", "unknown"),
                            },
                            stack_trace=str(e),
                        )
                        records_failed += 1
                        errors.append(
                            {
                                "record": f"{record.get('UserId', 'unknown')}:{record.get('YearMonth', 'unknown')}",
                                "error": error_msg,
                            }
                        )

        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code", "")
            error_msg = e.response.get("Error", {}).get("Message", "")

            log_error(
                error_type="DynamoDBBatchWriteError",
                message=f"Batch write failed: {error_code} - {error_msg}",
                context={
                    "table_name": table_name,
                    "batch_start_index": i,
                    "batch_size": len(batch),
                    "error_code": error_code,
                },
                stack_trace=str(e),
            )

            # Mark all records in this batch as failed
            records_failed += len(batch)
            for record in batch:
                errors.append(
                    {
                        "record": f"{record.get('UserId', 'unknown')}:{record.get('YearMonth', 'unknown')}",
                        "error": f"{error_code}: {error_msg}",
                    }
                )

        except Exception as e:
            log_error(
                error_type=type(e).__name__,
                message="Unexpected error during batch write",
                context={
                    "table_name": table_name,
                    "batch_start_index": i,
                    "batch_size": len(batch),
                },
                stack_trace=str(e),
            )

            # Mark all records in this batch as failed
            records_failed += len(batch)
            for record in batch:
                errors.append(
                    {
                        "record": f"{record.get('UserId', 'unknown')}:{record.get('YearMonth', 'unknown')}",
                        "error": str(e),
                    }
                )

    # Log summary
    log_info(
        "DynamoDB write operation completed",
        {
            "table_name": table_name,
            "records_written": records_written,
            "records_failed": records_failed,
            "total_records": len(formatted_records),
        },
    )

    return {
        "records_written": records_written,
        "records_failed": records_failed,
        "errors": errors,
    }


def handler(event, context):
    """
    Main Lambda handler for processing Q user activity reports.

    Triggered by EventBridge on a daily schedule. Reads the previous day's
    CSV report from S3, enriches with IAM Identity Center user details,
    aggregates by user and month, and writes to DynamoDB.

    Processing Flow:
        1. Calculate previous day's date
        2. Construct S3 path and retrieve CSV file
        3. Validate and sanitize all records
        4. Enrich with IAM Identity Center user details
        5. Aggregate metrics by user and month
        6. Write/update records in DynamoDB
        7. Log processing summary

    Args:
        event: EventBridge event (not used currently)
        context: Lambda context object

    Returns:
        Dict with processing summary including status and record counts

    Required IAM Permissions:
        - s3:GetObject on the report bucket
        - s3:ListBucket on the report bucket
        - identitystore:DescribeUser on the IdC instance
        - dynamodb:PutItem on the activity table
        - dynamodb:BatchWriteItem on the activity table
        - logs:CreateLogGroup, logs:CreateLogStream, logs:PutLogEvents

    Requirements: All requirements (1.1-7.4)
    """
    # Track processing statistics for summary logging
    processing_stats = {
        "start_time": datetime.utcnow().isoformat(),
        "csv_rows_read": 0,
        "valid_records": 0,
        "invalid_records": 0,
        "users_enriched": 0,
        "aggregated_records": 0,
        "dynamodb_writes_success": 0,
        "dynamodb_writes_failed": 0,
    }

    try:
        # Log processing start with environment configuration
        log_info(
            "Lambda execution started - Processing Q user activity report",
            {
                "account": os.environ.get("ACCOUNT"),
                "region": os.environ.get("REGION"),
                "bucket": os.environ.get("BUCKET"),
                "prefix": os.environ.get("PREFIX"),
                "table": os.environ.get("TABLE"),
                "idc_id": os.environ.get("IDCID"),
                "request_id": context.aws_request_id if context else "local",
            },
        )

        # Get environment variables - these are set by the CDK stack
        bucket = os.environ.get("BUCKET")
        table_name = os.environ.get("TABLE")

        if not bucket or not table_name:
            raise ValueError(
                "Required environment variables BUCKET and TABLE must be set"
            )

        # Calculate previous day's date
        # Lambda runs daily at midnight UTC, processing the previous day's report
        previous_day = datetime.utcnow() - timedelta(days=1)

        # Construct S3 path for the report
        s3_prefix = get_report_s3_path(previous_day)

        # Log the S3 path being processed (Requirement 6.2)
        log_info(
            "Processing S3 report",
            {
                "bucket": bucket,
                "prefix": s3_prefix,
                "date": previous_day.strftime("%Y-%m-%d"),
            },
        )

        # List objects in S3 to find the actual file
        # The timestamp in the filename is not predictable, so we list the directory
        s3_client = boto3.client("s3")

        try:
            log_info(
                "Listing S3 objects to find report file",
                {"bucket": bucket, "prefix": s3_prefix},
            )

            response = s3_client.list_objects_v2(Bucket=bucket, Prefix=s3_prefix)

            if "Contents" not in response or not response["Contents"]:
                # No report found for this date - this is normal for days with no activity
                # or when reports haven't been generated yet
                log_info(
                    "No report file found for the specified date - skipping processing",
                    {
                        "bucket": bucket,
                        "prefix": s3_prefix,
                        "date": previous_day.strftime("%Y-%m-%d"),
                        "reason": "No activity data available for this date",
                    },
                )

                # Calculate processing duration
                processing_stats["end_time"] = datetime.utcnow().isoformat()
                processing_stats["status"] = "skipped"

                # Return success with skipped status
                log_info(
                    "Lambda execution completed - No data to process",
                    {
                        "status": "skipped",
                        "start_time": processing_stats["start_time"],
                        "end_time": processing_stats["end_time"],
                        "date": previous_day.strftime("%Y-%m-%d"),
                        "reason": "No report file found in S3",
                    },
                )

                return {
                    "statusCode": 200,
                    "body": json.dumps(
                        {
                            "message": "No report data available for processing",
                            "status": "skipped",
                            "date": previous_day.strftime("%Y-%m-%d"),
                            "statistics": processing_stats,
                        }
                    ),
                }

            # Get the first (and should be only) file in the directory
            s3_key = response["Contents"][0]["Key"]
            file_size = response["Contents"][0]["Size"]

            log_info(
                "Found report file in S3",
                {
                    "bucket": bucket,
                    "key": s3_key,
                    "size_bytes": file_size,
                },
            )

        except ClientError as e:
            log_error(
                error_type="S3ListError",
                message="Failed to list S3 objects",
                context={
                    "bucket": bucket,
                    "prefix": s3_prefix,
                    "error_code": e.response.get("Error", {}).get("Code", ""),
                },
                stack_trace=str(e),
            )
            raise

        # Read CSV from S3
        df = read_csv_from_s3(bucket, s3_key)
        processing_stats["csv_rows_read"] = len(df)

        log_info(
            "CSV file loaded successfully",
            {
                "rows": len(df),
                "columns": len(df.columns),
                "column_names": df.columns.tolist(),
            },
        )

        # Validate and sanitize all records
        # This protects against injection attacks and ensures data quality
        validated_records = []
        for idx, row in df.iterrows():
            record = row.to_dict()
            sanitized_record = validate_and_sanitize_record(record)

            if sanitized_record:
                validated_records.append(sanitized_record)
                processing_stats["valid_records"] += 1
            else:
                # Invalid records are logged by validate_and_sanitize_record
                processing_stats["invalid_records"] += 1

        log_info(
            "Data validation completed",
            {
                "total_records": len(df),
                "valid_records": processing_stats["valid_records"],
                "invalid_records": processing_stats["invalid_records"],
            },
        )

        if not validated_records:
            log_error(
                error_type="NoValidRecords",
                message="No valid records found after validation",
                context={"total_records": len(df)},
            )
            raise ValueError("No valid records to process")

        # Convert back to DataFrame for aggregation
        df_validated = pd.DataFrame(validated_records)

        # Enrich with IAM Identity Center user details
        # This adds UserName, DisplayName, and Email to make the data more useful for reporting
        log_info(
            "Starting IAM Identity Center enrichment",
            {"user_count": df_validated["UserId"].nunique()},
        )

        idc_client = boto3.client("identitystore")

        # Add UserName, DisplayName, and Email columns by querying IdC for each unique user
        user_names = []
        display_names = []
        emails = []

        for user_id in df_validated["UserId"]:
            user_details = get_user_details(user_id, idc_client)
            user_names.append(user_details.get("UserName", user_id))
            display_names.append(user_details.get("DisplayName", ""))
            emails.append(user_details.get("Email", ""))
            processing_stats["users_enriched"] += 1

        df_validated["UserName"] = user_names
        df_validated["DisplayName"] = display_names
        df_validated["Email"] = emails

        log_info(
            "IAM Identity Center enrichment completed",
            {
                "users_enriched": processing_stats["users_enriched"],
            },
        )

        # Aggregate by user and month
        log_info("Starting data aggregation by user and month")

        aggregated_df = aggregate_by_user_month(df_validated)
        processing_stats["aggregated_records"] = len(aggregated_df)

        log_info(
            "Data aggregation completed",
            {
                "input_records": len(df_validated),
                "output_records": len(aggregated_df),
                "unique_users": (
                    aggregated_df["UserId"].nunique() if not aggregated_df.empty else 0
                ),
                "unique_months": (
                    aggregated_df["YearMonth"].nunique()
                    if not aggregated_df.empty
                    else 0
                ),
            },
        )

        # Prepare records for DynamoDB
        # The aggregated_df has UserId and YearMonth with summed metrics,
        # but we need to add UserName and Email back for the final records
        # Get the first occurrence of each UserId's UserName and Email from df_validated
        user_info = df_validated[["UserId", "UserName", "Email"]].drop_duplicates(
            subset=["UserId"]
        )

        # Merge user info into aggregated data
        # This combines the aggregated metrics with the user identity information
        aggregated_with_info = aggregated_df.merge(user_info, on="UserId", how="left")

        # Convert to list of dictionaries for DynamoDB write operation
        records_to_write = aggregated_with_info.to_dict("records")

        # Write to DynamoDB
        log_info(
            "Starting DynamoDB write operation",
            {
                "table_name": table_name,
                "record_count": len(records_to_write),
            },
        )

        write_result = write_to_dynamodb(records_to_write, table_name)
        processing_stats["dynamodb_writes_success"] = write_result["records_written"]
        processing_stats["dynamodb_writes_failed"] = write_result["records_failed"]

        # Calculate processing duration
        processing_stats["end_time"] = datetime.utcnow().isoformat()

        # Log processing completion with summary statistics (Requirements 1.5, 6.3)
        log_info(
            "Lambda execution completed successfully - Processing summary",
            {
                "status": "success",
                "start_time": processing_stats["start_time"],
                "end_time": processing_stats["end_time"],
                "s3_file": s3_key,
                "csv_rows_read": processing_stats["csv_rows_read"],
                "valid_records": processing_stats["valid_records"],
                "invalid_records": processing_stats["invalid_records"],
                "users_enriched": processing_stats["users_enriched"],
                "aggregated_records": processing_stats["aggregated_records"],
                "dynamodb_writes_success": processing_stats["dynamodb_writes_success"],
                "dynamodb_writes_failed": processing_stats["dynamodb_writes_failed"],
            },
        )

        return {
            "statusCode": 200,
            "body": json.dumps(
                {
                    "message": "Processing complete",
                    "statistics": processing_stats,
                }
            ),
        }

    except Exception as e:
        # Log critical failure with full stack trace (Requirements 6.1, 6.5)
        import traceback

        processing_stats["end_time"] = datetime.utcnow().isoformat()
        processing_stats["status"] = "failed"

        log_error(
            error_type=type(e).__name__,
            message="Critical failure in Lambda handler",
            context={
                "event": str(event)[:500],  # Limit event size in logs
                "processing_stats": processing_stats,
                "request_id": context.aws_request_id if context else "local",
            },
            stack_trace=traceback.format_exc(),
        )

        # Re-raise to let Lambda handle the failure
        raise

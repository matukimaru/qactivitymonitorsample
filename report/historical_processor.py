"""
Historical Data Processor Lambda Function

Processes all available Q Developer activity reports from S3, enabling backfill
and reprocessing of historical data. Unlike the daily processor which runs on a
schedule for the previous day, this function scans all available dates and processes
them using the same shared logic.

Requirements: 1.1, 1.2, 1.3, 1.4, 2.1, 2.2, 2.3, 2.4, 3.1, 3.2, 3.3, 3.4, 4.1, 4.2, 4.3, 5.1, 5.2, 5.3
"""

import json
import os
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List, Optional

import boto3
import pandas as pd
from botocore.exceptions import ClientError

# Import shared functions from the daily processor
from report import (
    aggregate_by_user_month,
    get_user_details,
    log_error,
    log_info,
    read_csv_from_s3,
    validate_and_sanitize_record,
    write_to_dynamodb,
)


@dataclass
class ProcessingResult:
    """Result of processing a single report file."""

    date: str
    status: str  # "success", "failed", "skipped"
    records_processed: int
    error_message: Optional[str]
    processing_time_seconds: float


def validate_date_parameter(date_str: str, param_name: str) -> Optional[datetime]:
    """
    Validates and parses a date parameter in ISO format (YYYY-MM-DD).

    Args:
        date_str: Date string to validate
        param_name: Name of the parameter (for error messages)

    Returns:
        datetime object if valid, None if invalid

    Requirements: 3.4
    """
    if not date_str:
        return None

    try:
        # Parse ISO format date (YYYY-MM-DD)
        parsed_date = datetime.strptime(date_str, "%Y-%m-%d")
        log_info(
            f"Validated {param_name} parameter",
            {param_name: date_str, "parsed": parsed_date.isoformat()},
        )
        return parsed_date
    except ValueError as e:
        log_error(
            error_type="DateValidationError",
            message=f"Invalid {param_name} format - expected YYYY-MM-DD",
            context={param_name: date_str, "error": str(e)},
        )
        return None


def parse_input_parameters(event: Dict[str, Any]) -> Dict[str, Any]:
    """
    Parses and validates input parameters from the Lambda event.

    Expected parameters:
        - start_date: Optional ISO format date (YYYY-MM-DD)
        - end_date: Optional ISO format date (YYYY-MM-DD)
        - dry_run: Optional boolean (default: False)

    Args:
        event: Lambda event dictionary

    Returns:
        Dictionary with parsed parameters:
            - start_date: datetime object or None
            - end_date: datetime object or None
            - dry_run: boolean
            - validation_errors: list of error messages

    Requirements: 3.1, 3.2, 3.3, 3.4
    """
    params = {
        "start_date": None,
        "end_date": None,
        "dry_run": False,
        "validation_errors": [],
    }

    # Parse start_date
    if "start_date" in event:
        start_date = validate_date_parameter(event["start_date"], "start_date")
        if start_date:
            params["start_date"] = start_date
        else:
            params["validation_errors"].append(
                f"Invalid start_date format: {event['start_date']} (expected YYYY-MM-DD)"
            )

    # Parse end_date
    if "end_date" in event:
        end_date = validate_date_parameter(event["end_date"], "end_date")
        if end_date:
            params["end_date"] = end_date
        else:
            params["validation_errors"].append(
                f"Invalid end_date format: {event['end_date']} (expected YYYY-MM-DD)"
            )

    # Validate date range logic
    if params["start_date"] and params["end_date"]:
        if params["start_date"] > params["end_date"]:
            params["validation_errors"].append(
                f"start_date ({event['start_date']}) must be before or equal to end_date ({event['end_date']})"
            )

    # Parse dry_run flag
    if "dry_run" in event:
        params["dry_run"] = bool(event["dry_run"])

    log_info(
        "Input parameters parsed",
        {
            "start_date": (
                params["start_date"].strftime("%Y-%m-%d")
                if params["start_date"]
                else None
            ),
            "end_date": (
                params["end_date"].strftime("%Y-%m-%d") if params["end_date"] else None
            ),
            "dry_run": params["dry_run"],
            "validation_errors": params["validation_errors"],
        },
    )

    return params


def scan_s3_for_reports(
    bucket: str,
    start_date: Optional[datetime] = None,
    end_date: Optional[datetime] = None,
) -> List[str]:
    """
    Scans S3 bucket for all available Q Developer activity report files.

    Traverses the hierarchical S3 structure (year/month/day) to discover all
    report files. Optionally filters by date range to process only specific dates.

    S3 Structure:
        {PREFIX}/AWSLogs/{ACCOUNT}/QDeveloperLogs/by_user_analytic/{REGION}/
            ├── 2025/
            │   ├── 01/
            │   │   ├── 01/00/*.csv
            │   │   ├── 02/00/*.csv
            │   │   └── ...
            │   ├── 02/
            │   └── ...

    Args:
        bucket: S3 bucket name
        start_date: Optional start date (inclusive) - only process reports on or after this date
        end_date: Optional end date (inclusive) - only process reports on or before this date

    Returns:
        List of S3 keys (full paths) for all report files within the date range

    Requirements: 1.1, 3.1, 3.2
    """
    s3_client = boto3.client("s3")
    report_files = []

    # Get environment variables for path construction
    account = os.environ.get("ACCOUNT")
    region = os.environ.get("REGION")
    prefix = os.environ.get("PREFIX")

    if not account or not region or not prefix:
        log_error(
            error_type="ConfigurationError",
            message="Required environment variables not set",
            context={
                "account": account,
                "region": region,
                "prefix": prefix,
            },
        )
        raise ValueError(
            "Required environment variables ACCOUNT, REGION, and PREFIX must be set"
        )

    # Base prefix for all reports
    base_prefix = (
        f"{prefix}/AWSLogs/{account}/QDeveloperLogs/by_user_analytic/{region}/"
    )

    log_info(
        "Scanning S3 with base prefix",
        {
            "bucket": bucket,
            "base_prefix": base_prefix,
            "start_date": start_date.strftime("%Y-%m-%d") if start_date else None,
            "end_date": end_date.strftime("%Y-%m-%d") if end_date else None,
        },
    )

    try:
        # List all year prefixes
        year_prefixes = _list_s3_prefixes(s3_client, bucket, base_prefix)

        log_info(
            "Found year prefixes",
            {"count": len(year_prefixes), "years": year_prefixes},
        )

        for year_prefix in year_prefixes:
            # Extract year from prefix (e.g., "2025/")
            year_str = year_prefix.rstrip("/").split("/")[-1]

            try:
                year = int(year_str)
            except ValueError:
                log_error(
                    error_type="InvalidPrefix",
                    message="Invalid year prefix found",
                    context={"prefix": year_prefix},
                )
                continue

            # List all month prefixes for this year
            month_prefixes = _list_s3_prefixes(
                s3_client, bucket, base_prefix + year_prefix
            )

            for month_prefix in month_prefixes:
                # Extract month from prefix (e.g., "01/")
                month_str = month_prefix.rstrip("/").split("/")[-1]

                try:
                    month = int(month_str)
                except ValueError:
                    log_error(
                        error_type="InvalidPrefix",
                        message="Invalid month prefix found",
                        context={"prefix": month_prefix},
                    )
                    continue

                # List all day prefixes for this month
                day_prefixes = _list_s3_prefixes(
                    s3_client, bucket, base_prefix + year_prefix + month_prefix
                )

                for day_prefix in day_prefixes:
                    # Extract day from prefix (e.g., "01/")
                    day_str = day_prefix.rstrip("/").split("/")[-1]

                    try:
                        day = int(day_str)
                    except ValueError:
                        log_error(
                            error_type="InvalidPrefix",
                            message="Invalid day prefix found",
                            context={"prefix": day_prefix},
                        )
                        continue

                    # Create date object for this day
                    try:
                        report_date = datetime(year, month, day)
                    except ValueError:
                        log_error(
                            error_type="InvalidDate",
                            message="Invalid date components",
                            context={"year": year, "month": month, "day": day},
                        )
                        continue

                    # Apply date range filtering (Requirements 3.1, 3.2)
                    if start_date and report_date < start_date:
                        log_info(
                            "Skipping date before start_date",
                            {
                                "date": report_date.strftime("%Y-%m-%d"),
                                "start_date": start_date.strftime("%Y-%m-%d"),
                            },
                        )
                        continue

                    if end_date and report_date > end_date:
                        log_info(
                            "Skipping date after end_date",
                            {
                                "date": report_date.strftime("%Y-%m-%d"),
                                "end_date": end_date.strftime("%Y-%m-%d"),
                            },
                        )
                        continue

                    # List CSV files in the day directory (00/ subdirectory)
                    day_full_prefix = (
                        base_prefix + year_prefix + month_prefix + day_prefix + "00/"
                    )

                    try:
                        response = s3_client.list_objects_v2(
                            Bucket=bucket, Prefix=day_full_prefix
                        )

                        if "Contents" in response:
                            # Filter for CSV files only
                            csv_files = [
                                obj["Key"]
                                for obj in response["Contents"]
                                if obj["Key"].endswith(".csv")
                            ]

                            if csv_files:
                                # Add all CSV files found for this date
                                report_files.extend(csv_files)
                                log_info(
                                    "Found report files for date",
                                    {
                                        "date": report_date.strftime("%Y-%m-%d"),
                                        "file_count": len(csv_files),
                                        "files": csv_files,
                                    },
                                )
                            else:
                                log_info(
                                    "No CSV files found for date",
                                    {
                                        "date": report_date.strftime("%Y-%m-%d"),
                                        "prefix": day_full_prefix,
                                    },
                                )
                        else:
                            log_info(
                                "No objects found for date",
                                {
                                    "date": report_date.strftime("%Y-%m-%d"),
                                    "prefix": day_full_prefix,
                                },
                            )

                    except ClientError as e:
                        log_error(
                            error_type="S3ListError",
                            message="Failed to list objects for day",
                            context={
                                "bucket": bucket,
                                "prefix": day_full_prefix,
                                "date": report_date.strftime("%Y-%m-%d"),
                                "error_code": e.response.get("Error", {}).get(
                                    "Code", ""
                                ),
                            },
                        )
                        # Continue processing other dates even if one fails
                        continue

        log_info(
            "S3 scan completed successfully",
            {
                "bucket": bucket,
                "total_files_found": len(report_files),
                "date_range": {
                    "start": start_date.strftime("%Y-%m-%d") if start_date else "all",
                    "end": end_date.strftime("%Y-%m-%d") if end_date else "all",
                },
            },
        )

        return report_files

    except ClientError as e:
        log_error(
            error_type="S3ScanError",
            message="Failed to scan S3 bucket",
            context={
                "bucket": bucket,
                "base_prefix": base_prefix,
                "error_code": e.response.get("Error", {}).get("Code", ""),
            },
            stack_trace=str(e),
        )
        raise

    except Exception as e:
        log_error(
            error_type=type(e).__name__,
            message="Unexpected error during S3 scan",
            context={
                "bucket": bucket,
                "base_prefix": base_prefix,
            },
            stack_trace=str(e),
        )
        raise


def _list_s3_prefixes(s3_client, bucket: str, prefix: str) -> List[str]:
    """
    Lists all common prefixes (subdirectories) under a given S3 prefix.

    Uses the CommonPrefixes feature of list_objects_v2 with delimiter='/' to
    efficiently list only the immediate subdirectories without recursing.

    Args:
        s3_client: boto3 S3 client
        bucket: S3 bucket name
        prefix: S3 prefix to list subdirectories under

    Returns:
        List of prefix strings (relative to the input prefix)
        Example: ["2025/", "2024/"] for year prefixes

    Requirements: 1.1
    """
    try:
        response = s3_client.list_objects_v2(
            Bucket=bucket, Prefix=prefix, Delimiter="/"
        )

        if "CommonPrefixes" in response:
            # Extract the prefix strings and make them relative to the input prefix
            prefixes = [
                cp["Prefix"].replace(prefix, "") for cp in response["CommonPrefixes"]
            ]
            return prefixes
        else:
            return []

    except ClientError as e:
        log_error(
            error_type="S3ListPrefixError",
            message="Failed to list S3 prefixes",
            context={
                "bucket": bucket,
                "prefix": prefix,
                "error_code": e.response.get("Error", {}).get("Code", ""),
            },
        )
        # Return empty list to allow processing to continue
        return []


def process_single_file(
    bucket: str, s3_key: str, table_name: str, idc_client
) -> ProcessingResult:
    """
    Processes a single report file using shared processing logic.

    Reads the CSV from S3, validates and sanitizes records, enriches with IAM
    Identity Center data, aggregates by user and month, and writes to DynamoDB.
    Uses the same processing logic as the daily processor to ensure consistency.

    Args:
        bucket: S3 bucket name
        s3_key: Full S3 key path to the report file
        table_name: DynamoDB table name for writing results
        idc_client: boto3 identitystore client for user enrichment

    Returns:
        ProcessingResult with status, records processed, and any error details

    Requirements: 1.2, 1.3, 2.1, 4.1, 4.2, 4.3
    """
    file_start_time = time.time()

    # Extract date from S3 key for logging
    # Key format: .../YYYY/MM/DD/00/filename.csv
    try:
        key_parts = s3_key.split("/")
        # Find year/month/day in the path
        year_idx = None
        for i, part in enumerate(key_parts):
            if part.isdigit() and len(part) == 4 and int(part) >= 2000:
                year_idx = i
                break

        if year_idx and year_idx + 2 < len(key_parts):
            year = key_parts[year_idx]
            month = key_parts[year_idx + 1]
            day = key_parts[year_idx + 2]
            date_str = f"{year}-{month}-{day}"
        else:
            date_str = "unknown"
    except Exception:
        date_str = "unknown"

    try:
        log_info(
            "Processing report file",
            {
                "bucket": bucket,
                "key": s3_key,
                "date": date_str,
            },
        )

        # Step 1: Read CSV from S3 (Requirement 4.1)
        df = read_csv_from_s3(bucket, s3_key)

        if df.empty:
            log_info(
                "Report file is empty - skipping",
                {"bucket": bucket, "key": s3_key, "date": date_str},
            )
            return ProcessingResult(
                date=date_str,
                status="skipped",
                records_processed=0,
                error_message="Empty CSV file",
                processing_time_seconds=time.time() - file_start_time,
            )

        log_info(
            "CSV loaded successfully",
            {
                "date": date_str,
                "rows": len(df),
                "columns": len(df.columns),
            },
        )

        # Step 2: Validate and sanitize all records (Requirement 4.1)
        validated_records = []
        invalid_count = 0

        for idx, row in df.iterrows():
            record = row.to_dict()
            sanitized_record = validate_and_sanitize_record(record)

            if sanitized_record:
                validated_records.append(sanitized_record)
            else:
                invalid_count += 1

        log_info(
            "Data validation completed",
            {
                "date": date_str,
                "total_records": len(df),
                "valid_records": len(validated_records),
                "invalid_records": invalid_count,
            },
        )

        if not validated_records:
            log_error(
                error_type="NoValidRecords",
                message="No valid records found after validation",
                context={
                    "date": date_str,
                    "bucket": bucket,
                    "key": s3_key,
                    "total_records": len(df),
                },
            )
            return ProcessingResult(
                date=date_str,
                status="failed",
                records_processed=0,
                error_message="No valid records after validation",
                processing_time_seconds=time.time() - file_start_time,
            )

        # Convert back to DataFrame for aggregation
        df_validated = pd.DataFrame(validated_records)

        # Step 3: Enrich with IAM Identity Center user details (Requirement 4.2)
        log_info(
            "Starting IAM Identity Center enrichment",
            {
                "date": date_str,
                "user_count": df_validated["UserId"].nunique(),
            },
        )

        user_names = []
        display_names = []
        emails = []

        for user_id in df_validated["UserId"]:
            user_details = get_user_details(user_id, idc_client)
            user_names.append(user_details.get("UserName", user_id))
            display_names.append(user_details.get("DisplayName", ""))
            emails.append(user_details.get("Email", ""))

        df_validated["UserName"] = user_names
        df_validated["DisplayName"] = display_names
        df_validated["Email"] = emails

        log_info(
            "IAM Identity Center enrichment completed",
            {
                "date": date_str,
                "users_enriched": len(df_validated["UserId"].unique()),
            },
        )

        # Step 4: Aggregate by user and month (Requirement 4.1)
        log_info(
            "Starting data aggregation by user and month",
            {"date": date_str},
        )

        aggregated_df = aggregate_by_user_month(df_validated)

        log_info(
            "Data aggregation completed",
            {
                "date": date_str,
                "input_records": len(df_validated),
                "output_records": len(aggregated_df),
                "unique_users": (
                    aggregated_df["UserId"].nunique() if not aggregated_df.empty else 0
                ),
            },
        )

        # Step 5: Prepare records for DynamoDB
        # User info (UserName, DisplayName, Email) is already included in aggregated_df
        # from the groupby operation, so no merge is needed

        # Convert to list of dictionaries for DynamoDB write
        records_to_write = aggregated_df.to_dict("records")

        # Step 6: Write to DynamoDB (Requirement 4.3)
        log_info(
            "Starting DynamoDB write operation",
            {
                "date": date_str,
                "table_name": table_name,
                "record_count": len(records_to_write),
            },
        )

        write_result = write_to_dynamodb(records_to_write, table_name)

        log_info(
            "DynamoDB write completed",
            {
                "date": date_str,
                "records_written": write_result["records_written"],
                "records_failed": write_result["records_failed"],
            },
        )

        # Check if any writes failed
        if write_result["records_failed"] > 0:
            error_msg = (
                f"{write_result['records_failed']} records failed to write to DynamoDB"
            )
            log_error(
                error_type="PartialWriteFailure",
                message=error_msg,
                context={
                    "date": date_str,
                    "records_written": write_result["records_written"],
                    "records_failed": write_result["records_failed"],
                    "errors": write_result["errors"][:5],  # Log first 5 errors
                },
            )

        processing_time = time.time() - file_start_time

        log_info(
            "File processing completed successfully",
            {
                "date": date_str,
                "bucket": bucket,
                "key": s3_key,
                "records_processed": write_result["records_written"],
                "processing_time_seconds": processing_time,
            },
        )

        return ProcessingResult(
            date=date_str,
            status="success",
            records_processed=write_result["records_written"],
            error_message=None,
            processing_time_seconds=processing_time,
        )

    except Exception as e:
        # Log error with full context (Requirement 2.1, 2.3)
        import traceback

        processing_time = time.time() - file_start_time

        log_error(
            error_type=type(e).__name__,
            message="Failed to process report file",
            context={
                "date": date_str,
                "bucket": bucket,
                "key": s3_key,
                "processing_time_seconds": processing_time,
            },
            stack_trace=traceback.format_exc(),
        )

        # Return failed result - processing will continue with other files (Requirement 2.1)
        return ProcessingResult(
            date=date_str,
            status="failed",
            records_processed=0,
            error_message=str(e),
            processing_time_seconds=processing_time,
        )


def handler(event, context):
    """
    Main Lambda handler for historical data processing.

    Scans S3 for all available Q Developer activity reports and processes them
    using the same logic as the daily processor. Supports date range filtering
    and dry-run mode.

    Args:
        event: Lambda event with optional parameters:
            - start_date: ISO format date (YYYY-MM-DD) - process reports on or after this date
            - end_date: ISO format date (YYYY-MM-DD) - process reports on or before this date
            - dry_run: boolean - if true, scan without processing

        context: Lambda context object

    Returns:
        Dict with processing summary including status, statistics, and per-file results

    Requirements: All requirements (1.1-5.4)
    """
    start_time = time.time()

    # Initialize processing statistics
    summary = {
        "total_files_found": 0,
        "files_processed": 0,
        "files_skipped": 0,
        "files_failed": 0,
        "date_range": {},
        "processing_time_seconds": 0,
    }

    results: List[ProcessingResult] = []

    try:
        # Log execution start
        log_info(
            "Historical processor Lambda execution started",
            {
                "event": event,
                "request_id": context.aws_request_id if context else "local",
                "account": os.environ.get("ACCOUNT"),
                "region": os.environ.get("REGION"),
                "bucket": os.environ.get("BUCKET"),
            },
        )

        # Parse and validate input parameters
        params = parse_input_parameters(event)

        # Return error if validation failed
        if params["validation_errors"]:
            error_response = {
                "statusCode": 400,
                "body": {
                    "message": "Invalid input parameters",
                    "errors": params["validation_errors"],
                },
            }
            log_error(
                error_type="InputValidationError",
                message="Invalid input parameters provided",
                context={"errors": params["validation_errors"]},
            )
            return error_response

        # Update summary with date range
        if params["start_date"]:
            summary["date_range"]["start"] = params["start_date"].strftime("%Y-%m-%d")
        if params["end_date"]:
            summary["date_range"]["end"] = params["end_date"].strftime("%Y-%m-%d")

        # Get environment variables
        bucket = os.environ.get("BUCKET")
        table_name = os.environ.get("TABLE")

        if not bucket or not table_name:
            raise ValueError(
                "Required environment variables BUCKET and TABLE must be set"
            )

        # Scan S3 for all available report files (Task 2)
        log_info(
            "Starting S3 scan for historical reports",
            {
                "bucket": bucket,
                "start_date": summary["date_range"].get("start"),
                "end_date": summary["date_range"].get("end"),
            },
        )

        report_files = scan_s3_for_reports(
            bucket=bucket,
            start_date=params["start_date"],
            end_date=params["end_date"],
        )

        summary["total_files_found"] = len(report_files)

        log_info(
            "S3 scan completed",
            {
                "total_files_found": len(report_files),
                "date_range": summary["date_range"],
            },
        )

        # If dry_run mode, skip processing and return scan results
        if params["dry_run"]:
            log_info(
                "Dry run mode - skipping processing",
                {"files_found": len(report_files)},
            )

            summary["processing_time_seconds"] = time.time() - start_time

            return {
                "statusCode": 200,
                "body": {
                    "message": "Dry run complete - no files processed",
                    "summary": summary,
                    "files": report_files,
                },
            }

        # Task 3: Process each file with error handling (Requirements 1.2, 1.3, 2.1, 2.2)
        if not report_files:
            log_info(
                "No report files found to process",
                {"date_range": summary["date_range"]},
            )

            summary["processing_time_seconds"] = time.time() - start_time

            return {
                "statusCode": 200,
                "body": {
                    "message": "No report files found to process",
                    "summary": summary,
                    "details": [],
                },
            }

        # Initialize IAM Identity Center client (reused across all files)
        idc_client = boto3.client("identitystore")

        log_info(
            "Starting processing loop",
            {
                "total_files": len(report_files),
                "bucket": bucket,
                "table": table_name,
            },
        )

        # Process each file sequentially (Requirement 1.2)
        for file_index, s3_key in enumerate(report_files, start=1):
            try:
                # Log progress every 10 files (Requirement 1.4)
                if file_index % 10 == 0:
                    log_info(
                        "Processing progress update",
                        {
                            "files_processed": file_index,
                            "total_files": len(report_files),
                            "progress_percent": round(
                                (file_index / len(report_files)) * 100, 1
                            ),
                            "elapsed_time_seconds": round(time.time() - start_time, 1),
                        },
                    )

                # Process the file using shared logic (Requirement 1.3, 4.1, 4.2, 4.3)
                result = process_single_file(bucket, s3_key, table_name, idc_client)

                # Track result in summary
                results.append(result)

                if result.status == "success":
                    summary["files_processed"] += 1
                elif result.status == "skipped":
                    summary["files_skipped"] += 1
                elif result.status == "failed":
                    summary["files_failed"] += 1

                # Continue processing even if this file failed (Requirement 2.1)
                # The error is already logged in process_single_file

            except Exception as e:
                # Catch any unexpected errors in the processing loop itself
                # This ensures one file's catastrophic failure doesn't stop the entire process
                import traceback

                log_error(
                    error_type=type(e).__name__,
                    message="Unexpected error in processing loop",
                    context={
                        "file_index": file_index,
                        "s3_key": s3_key,
                        "bucket": bucket,
                    },
                    stack_trace=traceback.format_exc(),
                )

                # Add failed result
                results.append(
                    ProcessingResult(
                        date="unknown",
                        status="failed",
                        records_processed=0,
                        error_message=f"Unexpected error: {str(e)}",
                        processing_time_seconds=0,
                    )
                )
                summary["files_failed"] += 1

                # Continue processing remaining files (Requirement 2.1)
                continue

        # Calculate final processing time
        summary["processing_time_seconds"] = time.time() - start_time

        # Log completion with summary (Requirement 1.4, 2.2)
        log_info(
            "Historical processor Lambda execution completed",
            {
                "status": "success",
                "summary": summary,
                "results_count": len(results),
                "success_rate": (
                    round((summary["files_processed"] / len(report_files)) * 100, 1)
                    if report_files
                    else 0
                ),
            },
        )

        return {
            "statusCode": 200,
            "body": {
                "message": "Historical processing complete",
                "summary": summary,
                "details": [
                    {
                        "date": r.date,
                        "status": r.status,
                        "records_processed": r.records_processed,
                        "error_message": r.error_message,
                        "processing_time_seconds": r.processing_time_seconds,
                    }
                    for r in results
                ],
            },
        }

    except Exception as e:
        # Log critical failure (Requirement 2.3, 2.4)
        import traceback

        summary["processing_time_seconds"] = time.time() - start_time

        log_error(
            error_type=type(e).__name__,
            message="Critical failure in historical processor handler",
            context={
                "event": str(event)[:500],
                "summary": summary,
                "request_id": context.aws_request_id if context else "local",
                "files_processed_before_failure": len(results),
            },
            stack_trace=traceback.format_exc(),
        )

        # Return error response with partial results (Requirement 2.4)
        return {
            "statusCode": 500,
            "body": {
                "message": "Historical processing failed",
                "error": str(e),
                "summary": summary,
                "partial_results": [
                    {
                        "date": r.date,
                        "status": r.status,
                        "records_processed": r.records_processed,
                    }
                    for r in results
                ],
            },
        }

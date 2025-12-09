# Sample Amazon Q Developer User Activity Reporting

This project provides Lambda functions to process Amazon Q Developer activity reports from S3 and store aggregated data in DynamoDB.

## Overview

The system consists of two Lambda functions:

1. **Daily Processor** (`report/report.py`) - Runs on a schedule to process the previous day's activity report
2. **Historical Processor** (`report/historical_processor.py`) - Processes all available historical reports for backfilling or reprocessing

Both functions share the same core processing logic to ensure consistency.

## Historical Data Processor

The historical processor Lambda function scans S3 for all available Q Developer activity reports and processes them. This is useful for:

- **Backfilling historical data** when first deploying the system
- **Reprocessing reports** after fixing bugs in the processing logic
- **Processing specific date ranges** for data validation or corrections

### Input Parameters

The historical processor accepts the following optional parameters:

| Parameter | Type | Required | Description | Example |
|-----------|------|----------|-------------|---------|
| `start_date` | string | No | Process reports on or after this date (ISO format: YYYY-MM-DD) | `"2025-01-01"` |
| `end_date` | string | No | Process reports on or before this date (ISO format: YYYY-MM-DD) | `"2025-11-28"` |
| `dry_run` | boolean | No | If true, scan S3 without processing files (default: false) | `true` |

**Date Range Behavior:**
- If no dates are provided, all available reports are processed
- If only `start_date` is provided, all reports from that date forward are processed
- If only `end_date` is provided, all reports up to that date are processed
- If both dates are provided, only reports within that range (inclusive) are processed

### Output Format

The function returns a JSON response with the following structure:

```json
{
  "statusCode": 200,
  "body": {
    "message": "Historical processing complete",
    "summary": {
      "total_files_found": 45,
      "files_processed": 43,
      "files_skipped": 2,
      "files_failed": 0,
      "date_range": {
        "start": "2025-01-01",
        "end": "2025-11-28"
      },
      "processing_time_seconds": 234.5
    },
    "details": [
      {
        "date": "2025-01-01",
        "status": "success",
        "records_processed": 150,
        "error_message": null,
        "processing_time_seconds": 5.2
      },
      {
        "date": "2025-01-02",
        "status": "skipped",
        "records_processed": 0,
        "error_message": "Empty CSV file",
        "processing_time_seconds": 0.3
      }
    ]
  }
}
```

**Status Values:**
- `success` - File processed successfully and data written to DynamoDB
- `skipped` - File was empty or contained no valid records
- `failed` - Processing encountered an error (see `error_message`)

### Usage Examples

#### Example 1: Process All Historical Data

Process all available reports in S3 (backfill):

```json
{}
```

Or explicitly:

```json
{
  "dry_run": false
}
```

#### Example 2: Process Specific Date Range

Process reports from January 2025 only:

```json
{
  "start_date": "2025-01-01",
  "end_date": "2025-01-31"
}
```

#### Example 3: Process From a Start Date

Process all reports from November 1st, 2025 onwards:

```json
{
  "start_date": "2025-11-01"
}
```

#### Example 4: Dry Run (Scan Without Processing)

Scan S3 to see what files would be processed without actually processing them:

```json
{
  "start_date": "2025-01-01",
  "end_date": "2025-12-31",
  "dry_run": true
}
```

This returns the list of files found without processing them, useful for validation.

### Invoking the Function

#### Via AWS CLI

```bash
# Process all historical data
aws lambda invoke \
  --function-name HistoricalQDeveloperProcessor \
  --payload '{}' \
  response.json

# Process specific date range
aws lambda invoke \
  --function-name HistoricalQDeveloperProcessor \
  --payload '{"start_date":"2025-01-01","end_date":"2025-01-31"}' \
  response.json

# View the response
cat response.json | jq .
```

#### Via AWS Console

1. Navigate to Lambda → Functions → HistoricalQDeveloperProcessor
2. Go to the "Test" tab
3. Create a new test event with your desired parameters
4. Click "Test" to invoke the function
5. View the execution results and logs

### Timeout and Memory Configuration

The historical processor is configured with the following settings to handle large-scale processing:

| Setting | Value | Reason |
|---------|-------|--------|
| **Timeout** | 15 minutes (900 seconds) | Allows processing of 100-200+ report files in a single execution |
| **Memory** | 512 MB | Sufficient for CSV parsing and pandas operations on typical report sizes |

**Performance Characteristics:**
- Processes approximately 1-3 files per minute depending on file size
- Can handle reports with thousands of records per file
- Progress is logged every 10 files for monitoring
- Memory is managed efficiently by processing one file at a time

**If Timeout Occurs:**
- The function logs which files were processed before timeout
- Partial results are returned in the response
- You can resume by adjusting the `start_date` parameter to continue from where it stopped
- Consider processing smaller date ranges if consistently hitting timeout

### Error Handling

The historical processor is designed to be resilient:

- **Individual file failures don't stop processing** - If one report fails, the function continues with remaining files
- **All errors are logged** - Check CloudWatch Logs for detailed error information
- **Summary includes failure counts** - The response shows how many files succeeded vs. failed
- **Partial results are returned** - Even if the function times out or encounters errors, you get results for files that were processed

Common error scenarios:
- **Missing S3 files** - Logged and skipped gracefully
- **Malformed CSV data** - Logged with details, processing continues
- **DynamoDB write failures** - Logged with affected records, processing continues
- **IAM Identity Center lookup failures** - User data is enriched with available information

### Monitoring

Monitor the historical processor execution through:

1. **CloudWatch Logs** - Detailed logs for each file processed
   - Search for "Processing progress update" to track progress
   - Search for "ERROR" to find failures
   - Each log entry includes structured context

2. **Function Response** - Summary statistics in the return value
   - Total files found and processed
   - Success/failure/skip counts
   - Per-file processing details

3. **DynamoDB Table** - Verify data was written correctly
   - Check for expected date ranges
   - Validate aggregated metrics

### Best Practices

1. **Start with a dry run** - Use `dry_run: true` to verify which files will be processed
2. **Process in batches** - For very large date ranges, process in monthly or quarterly batches
3. **Monitor CloudWatch Logs** - Watch logs during execution to catch issues early
4. **Verify results** - Check DynamoDB after processing to ensure data looks correct
5. **Reprocessing is safe** - The function uses upsert logic, so reprocessing the same dates won't create duplicates

### Troubleshooting

**Problem: Function times out**
- Solution: Process smaller date ranges using `start_date` and `end_date`
- Solution: Check CloudWatch Logs to see where it stopped, then resume from that date

**Problem: Some files fail to process**
- Solution: Check CloudWatch Logs for specific error messages
- Solution: Verify S3 permissions and file accessibility
- Solution: Check if CSV files are malformed or empty

**Problem: No files found**
- Solution: Verify the S3 bucket structure matches the expected format
- Solution: Check environment variables (BUCKET, ACCOUNT, REGION, PREFIX)
- Solution: Verify date range parameters are correct

**Problem: DynamoDB write failures**
- Solution: Check DynamoDB table permissions
- Solution: Verify table exists and is in the correct region
- Solution: Check for throttling in CloudWatch metrics

## Architecture

### S3 Structure

Reports are organized hierarchically in S3:

```
{PREFIX}/AWSLogs/{ACCOUNT}/QDeveloperLogs/by_user_analytic/{REGION}/
  ├── 2025/
  │   ├── 01/
  │   │   ├── 01/00/*.csv
  │   │   ├── 02/00/*.csv
  │   │   └── ...
  │   ├── 02/
  │   └── ...
```

### Processing Flow

1. **Scan S3** - Traverse year/month/day hierarchy to discover report files
2. **Filter by date** - Apply date range filtering if specified
3. **Process each file**:
   - Read CSV from S3
   - Validate and sanitize records
   - Enrich with IAM Identity Center user data
   - Aggregate by user and month
   - Write to DynamoDB (upsert)
4. **Return summary** - Report statistics and per-file results

### Shared Processing Logic

Both the daily and historical processors use the same core functions:
- `read_csv_from_s3()` - CSV reading and parsing
- `validate_and_sanitize_record()` - Input validation
- `get_user_details()` - IAM Identity Center lookups with caching
- `aggregate_by_user_month()` - Data aggregation
- `write_to_dynamodb()` - Database writes with upsert logic

This ensures consistency regardless of which function processes the data.

## Deployment

Deploy the stack using AWS CDK:

```bash
cdk deploy
```

This creates:
- Daily processor Lambda function (scheduled)
- Historical processor Lambda function (manual invocation)
- DynamoDB table for aggregated data
- IAM roles and permissions
- Lambda layer with dependencies (boto3, pandas, numpy)

## Requirements

- Python 3.13
- AWS CDK
- boto3
- pandas
- numpy

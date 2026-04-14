"""
Lambda Handler — Serverless ETL Pipeline
Entry point triggered by S3 PutObject events.

Flow:
  S3 upload → Lambda triggered → validate schema → route to Glue job
  Valid files   → Glue transform → S3 processed → Snowpipe → Snowflake
  Invalid files → S3 quarantine → CloudWatch alert
"""

import json
import logging
import os
import urllib.parse
from typing import Any

import boto3

from validator import SchemaValidator
from router import GlueJobRouter

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

# AWS clients — initialized outside handler for Lambda execution context reuse
s3_client = boto3.client("s3")
glue_client = boto3.client("glue")
cloudwatch = boto3.client("cloudwatch")

QUARANTINE_BUCKET = os.environ["QUARANTINE_BUCKET"]
GLUE_ROLE_ARN = os.environ["GLUE_ROLE_ARN"]
PROCESSED_BUCKET = os.environ["PROCESSED_BUCKET"]
ENVIRONMENT = os.environ.get("ENVIRONMENT", "prod")


def handler(event: dict, context: Any) -> dict:
    """
    Main Lambda entry point. Processes one S3 event record at a time.
    Lambda is configured with batch size = 1 so each invocation handles
    exactly one file, keeping error isolation clean.
    """
    records_processed = 0
    records_failed = 0

    for record in event.get("Records", []):
        source_bucket = record["s3"]["bucket"]["name"]
        object_key = urllib.parse.unquote_plus(
            record["s3"]["object"]["key"], encoding="utf-8"
        )
        file_size_bytes = record["s3"]["object"].get("size", 0)

        logger.info(
            "Processing file",
            extra={
                "bucket": source_bucket,
                "key": object_key,
                "size_bytes": file_size_bytes,
            },
        )

        try:
            _process_file(source_bucket, object_key, file_size_bytes)
            records_processed += 1
            _emit_metric("FilesProcessed", 1, "Count")

        except ValidationError as e:
            logger.warning(
                "Validation failed — quarantining file",
                extra={"key": object_key, "reason": str(e)},
            )
            _quarantine_file(source_bucket, object_key, reason=str(e))
            _emit_metric("FilesQuarantined", 1, "Count")
            records_failed += 1

        except Exception as e:
            logger.error(
                "Unexpected error processing file",
                extra={"key": object_key, "error": str(e)},
                exc_info=True,
            )
            _emit_metric("FilesErrored", 1, "Count")
            records_failed += 1
            # Re-raise so Lambda marks invocation as failed → triggers DLQ
            raise

    logger.info(
        "Batch complete",
        extra={"processed": records_processed, "failed": records_failed},
    )
    return {"statusCode": 200, "processed": records_processed, "failed": records_failed}


def _process_file(bucket: str, key: str, size_bytes: int) -> None:
    """
    Core processing logic:
    1. Read file metadata (avoid loading full file into Lambda memory for large files)
    2. Validate schema
    3. Route to appropriate Glue job
    4. Trigger Glue job with job parameters
    """
    # Infer source type from S3 key prefix
    # Convention: raw/<source_type>/<date_partition>/<filename>
    source_type = _extract_source_type(key)
    if not source_type:
        raise ValidationError(f"Cannot determine source type from key: {key}")

    # Validate schema — reads first 1MB of file to check structure
    # Avoids loading full file (can be hundreds of GB) into Lambda's 128–10240MB memory
    validator = SchemaValidator(source_type)
    sample = _read_file_sample(bucket, key, max_bytes=1024 * 1024)
    validator.validate(sample)

    # Route to the right Glue job for this source type
    router = GlueJobRouter()
    job_name = router.get_job_name(source_type)

    # Trigger Glue job — pass S3 location as job argument, not file contents
    job_run_id = _trigger_glue_job(
        job_name=job_name,
        source_bucket=bucket,
        source_key=key,
        source_type=source_type,
    )

    logger.info(
        "Glue job triggered",
        extra={
            "job_name": job_name,
            "job_run_id": job_run_id,
            "source_key": key,
        },
    )


def _extract_source_type(key: str) -> str | None:
    """
    Extract source type from S3 key.
    Expected format: raw/<source_type>/year=YYYY/month=MM/day=DD/<file>
    Example: raw/sales/year=2025/month=04/day=13/sales_20250413.json → 'sales'
    """
    parts = key.strip("/").split("/")
    if len(parts) >= 2 and parts[0] == "raw":
        return parts[1]
    return None


def _read_file_sample(bucket: str, key: str, max_bytes: int = 1024 * 1024) -> bytes:
    """
    Read the first N bytes of a file using S3 Range request.
    Much more memory efficient than GetObject for large files.
    """
    response = s3_client.get_object(
        Bucket=bucket,
        Key=key,
        Range=f"bytes=0-{max_bytes - 1}",
    )
    return response["Body"].read()


def _trigger_glue_job(
    job_name: str,
    source_bucket: str,
    source_key: str,
    source_type: str,
) -> str:
    """
    Start a Glue job run with source file details as arguments.
    Glue jobs are idempotent — safe to re-trigger on failure.
    Returns the Glue job run ID for tracking.
    """
    response = glue_client.start_job_run(
        JobName=job_name,
        Arguments={
            "--source_bucket": source_bucket,
            "--source_key": source_key,
            "--source_type": source_type,
            "--processed_bucket": PROCESSED_BUCKET,
            "--environment": ENVIRONMENT,
            # Glue-specific settings
            "--enable-metrics": "true",
            "--enable-continuous-cloudwatch-log": "true",
        },
    )
    return response["JobRunId"]


def _quarantine_file(bucket: str, key: str, reason: str) -> None:
    """
    Move invalid file to quarantine bucket and tag with failure reason.
    Quarantine key preserves original path for debugging.
    """
    quarantine_key = f"quarantine/{key}"

    # Copy to quarantine
    s3_client.copy_object(
        CopySource={"Bucket": bucket, "Key": key},
        Bucket=QUARANTINE_BUCKET,
        Key=quarantine_key,
        Tagging=f"failure_reason={urllib.parse.quote(reason)}&source_key={urllib.parse.quote(key)}",
        TaggingDirective="REPLACE",
    )

    # Delete from raw (optional — comment out to keep original)
    # s3_client.delete_object(Bucket=bucket, Key=key)

    # Write quarantine manifest for audit trail
    manifest = {
        "source_bucket": bucket,
        "source_key": key,
        "quarantine_key": quarantine_key,
        "reason": reason,
    }
    s3_client.put_object(
        Bucket=QUARANTINE_BUCKET,
        Key=f"{quarantine_key}.manifest.json",
        Body=json.dumps(manifest, indent=2),
        ContentType="application/json",
    )

    logger.warning("File quarantined", extra={"quarantine_key": quarantine_key, "reason": reason})


def _emit_metric(metric_name: str, value: float, unit: str) -> None:
    """
    Publish a custom CloudWatch metric for pipeline observability.
    Metrics feed into the CloudWatch dashboard and alert rules.
    """
    try:
        cloudwatch.put_metric_data(
            Namespace=f"ETLPipeline/{ENVIRONMENT}",
            MetricData=[
                {
                    "MetricName": metric_name,
                    "Value": value,
                    "Unit": unit,
                }
            ],
        )
    except Exception as e:
        # Never let metric emission failure break the main pipeline flow
        logger.warning(f"Failed to emit metric {metric_name}: {e}")


class ValidationError(Exception):
    """Raised when a file fails schema validation. Results in quarantine."""
    pass

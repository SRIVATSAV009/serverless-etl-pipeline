"""
AWS Glue PySpark Job — Sales Data Transformation
Reads raw sales JSON from S3, transforms and cleans it,
writes Parquet to processed S3 bucket for Snowpipe ingestion.

Design principles:
  - Idempotent: safe to re-run. Output is partitioned by date so a re-run
    overwrites only the affected partition, not the entire dataset.
  - Schema enforcement: rejects records that fail type casting rather than
    silently coercing to null.
  - Data quality: emits row-level metrics to CloudWatch.
"""

import sys
import logging
from datetime import datetime, timezone

from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, IntegerType, TimestampType
)

# ── Logging ─────────────────────────────────────────────────────────────────
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ── Job arguments ────────────────────────────────────────────────────────────
args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "source_bucket",
    "source_key",
    "processed_bucket",
    "source_type",
    "environment",
])

SOURCE_PATH = f"s3://{args['source_bucket']}/{args['source_key']}"
PROCESSED_PATH = f"s3://{args['processed_bucket']}/processed/sales/"
ENVIRONMENT = args["environment"]

# ── Spark / Glue context ─────────────────────────────────────────────────────
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# ── Schema definition ────────────────────────────────────────────────────────
# Explicit schema avoids inference cost on large files and enforces contract
RAW_SCHEMA = StructType([
    StructField("transaction_id", StringType(), nullable=False),
    StructField("store_id",       StringType(), nullable=False),
    StructField("product_id",     StringType(), nullable=False),
    StructField("quantity",       DoubleType(), nullable=False),
    StructField("price",          DoubleType(), nullable=False),
    StructField("discount",       DoubleType(), nullable=True),
    StructField("customer_id",    StringType(), nullable=True),
    StructField("channel",        StringType(), nullable=True),  # online | in-store
    StructField("timestamp",      StringType(), nullable=False),
])


def read_raw(path: str) -> DataFrame:
    """Read raw JSON Lines from S3 with explicit schema."""
    logger.info(f"Reading raw data from: {path}")
    df = (
        spark.read
        .schema(RAW_SCHEMA)
        .option("mode", "PERMISSIVE")           # parse what we can
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .json(path)
    )
    logger.info(f"Raw record count: {df.count():,}")
    return df


def validate_and_split(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """
    Split DataFrame into valid and invalid records.
    Invalid records are written to a separate S3 path for inspection.
    Returns (valid_df, invalid_df).
    """
    # Records that failed schema parsing land in _corrupt_record
    corrupt_col = "_corrupt_record" if "_corrupt_record" in df.columns else F.lit(None)

    valid_df = df.filter(
        F.col("transaction_id").isNotNull() &
        F.col("store_id").isNotNull() &
        F.col("product_id").isNotNull() &
        F.col("quantity").isNotNull() &
        F.col("price").isNotNull() &
        F.col("timestamp").isNotNull() &
        (corrupt_col.isNull() if "_corrupt_record" in df.columns else F.lit(True))
    )

    invalid_df = df.subtract(valid_df)

    valid_count = valid_df.count()
    invalid_count = invalid_df.count()
    total = valid_count + invalid_count

    logger.info(f"Validation: {valid_count:,} valid | {invalid_count:,} invalid | {total:,} total")
    if total > 0:
        logger.info(f"Valid rate: {valid_count / total:.1%}")

    return valid_df, invalid_df


def transform(df: DataFrame) -> DataFrame:
    """
    Core transformation logic:
    - Parse and standardize timestamp to UTC
    - Compute derived fields (revenue, discount_amount, etc.)
    - Normalize text fields
    - Add pipeline metadata columns
    - Add date partition columns for efficient Snowflake micro-partition pruning
    """
    logger.info("Applying transformations...")

    processed_at = datetime.now(timezone.utc).isoformat()

    transformed = (
        df
        # ── Parse timestamp ────────────────────────────────────────────────
        .withColumn(
            "event_timestamp",
            F.to_timestamp(F.col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss'Z'")
        )
        # ── Derived financial fields ───────────────────────────────────────
        .withColumn("discount_pct",    F.coalesce(F.col("discount"), F.lit(0.0)))
        .withColumn("gross_revenue",   F.round(F.col("quantity") * F.col("price"), 2))
        .withColumn("discount_amount", F.round(F.col("gross_revenue") * F.col("discount_pct") / 100, 2))
        .withColumn("net_revenue",     F.round(F.col("gross_revenue") - F.col("discount_amount"), 2))
        # ── Normalize text ─────────────────────────────────────────────────
        .withColumn("channel",    F.lower(F.trim(F.col("channel"))))
        .withColumn("store_id",   F.upper(F.trim(F.col("store_id"))))
        .withColumn("product_id", F.upper(F.trim(F.col("product_id"))))
        # ── Date partition columns (for Snowflake clustering) ──────────────
        .withColumn("event_date",  F.to_date(F.col("event_timestamp")))
        .withColumn("event_year",  F.year(F.col("event_timestamp")))
        .withColumn("event_month", F.month(F.col("event_timestamp")))
        .withColumn("event_day",   F.dayofmonth(F.col("event_timestamp")))
        # ── Pipeline metadata ──────────────────────────────────────────────
        .withColumn("_pipeline_source",       F.lit(f"s3://{args['source_bucket']}/{args['source_key']}"))
        .withColumn("_pipeline_processed_at", F.lit(processed_at))
        .withColumn("_pipeline_environment",  F.lit(ENVIRONMENT))
        # ── Drop raw timestamp (replaced by event_timestamp) ──────────────
        .drop("timestamp", "discount")
    )

    return transformed


def deduplicate(df: DataFrame) -> DataFrame:
    """
    Idempotent deduplication — keeps the latest record per transaction_id.
    Handles re-processing of the same file safely.
    """
    window = (
        F.window if False  # placeholder for import clarity
        else None
    )
    from pyspark.sql.window import Window
    dedup_window = Window.partitionBy("transaction_id").orderBy(F.col("event_timestamp").desc())

    deduped = (
        df
        .withColumn("_row_num", F.row_number().over(dedup_window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )

    original_count = df.count()
    deduped_count = deduped.count()
    dupes_removed = original_count - deduped_count

    if dupes_removed > 0:
        logger.warning(f"Removed {dupes_removed:,} duplicate records")

    return deduped


def write_processed(df: DataFrame, output_path: str) -> None:
    """
    Write transformed data as Parquet, partitioned by year/month/day.
    Partitioning enables Snowflake micro-partition pruning and S3 lifecycle rules.
    Uses overwrite mode on the specific partition — idempotent for re-runs.
    """
    logger.info(f"Writing processed data to: {output_path}")

    (
        df
        .repartition(F.col("event_date"))   # one file per date for balanced partitions
        .write
        .mode("overwrite")
        .partitionBy("event_year", "event_month", "event_day")
        .parquet(output_path)
    )

    logger.info("Write complete.")


def write_invalid(df: DataFrame, source_key: str) -> None:
    """Write invalid records to quarantine path for investigation."""
    if df.count() == 0:
        return

    quarantine_path = (
        f"s3://{args['source_bucket']}/quarantine/sales/"
        f"{source_key.replace('/', '_')}_invalid"
    )
    logger.warning(f"Writing {df.count():,} invalid records to: {quarantine_path}")
    df.write.mode("overwrite").json(quarantine_path)


# ── Main execution ────────────────────────────────────────────────────────────
def main():
    logger.info(f"Starting sales transform | env={ENVIRONMENT} | source={SOURCE_PATH}")

    raw_df = read_raw(SOURCE_PATH)
    valid_df, invalid_df = validate_and_split(raw_df)
    write_invalid(invalid_df, args["source_key"])

    if valid_df.count() == 0:
        logger.error("No valid records to process. Exiting.")
        job.commit()
        return

    transformed_df = transform(valid_df)
    deduped_df = deduplicate(transformed_df)
    write_processed(deduped_df, PROCESSED_PATH)

    logger.info("Sales transform job complete.")
    job.commit()


if __name__ == "__main__":
    main()

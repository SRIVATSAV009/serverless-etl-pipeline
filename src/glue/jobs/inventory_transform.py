"""
AWS Glue PySpark Job — Inventory Data Transformation
Reads raw inventory JSON from S3, computes reorder flags and days-of-supply,
writes Parquet to processed bucket for Snowpipe ingestion into Snowflake.
"""

import sys
import logging
from datetime import datetime, timezone

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, TimestampType
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

args = getResolvedOptions(sys.argv, [
    "JOB_NAME", "source_bucket", "source_key",
    "processed_bucket", "source_type", "environment",
])

SOURCE_PATH    = f"s3://{args['source_bucket']}/{args['source_key']}"
PROCESSED_PATH = f"s3://{args['processed_bucket']}/processed/inventory/"
ENVIRONMENT    = args["environment"]

sc         = SparkContext()
glueContext = GlueContext(sc)
spark      = glueContext.spark_session
job        = Job(glueContext)
job.init(args["JOB_NAME"], args)

RAW_SCHEMA = StructType([
    StructField("sku",              StringType(), nullable=False),
    StructField("store_id",         StringType(), nullable=False),
    StructField("quantity_on_hand", DoubleType(), nullable=False),
    StructField("reorder_point",    DoubleType(), nullable=False),
    StructField("unit_cost",        DoubleType(), nullable=True),
    StructField("daily_sales_avg",  DoubleType(), nullable=True),
    StructField("last_updated",     StringType(), nullable=False),
])


def read_raw(path: str) -> DataFrame:
    logger.info(f"Reading inventory from: {path}")
    return (
        spark.read
        .schema(RAW_SCHEMA)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .json(path)
    )


def transform(df: DataFrame) -> DataFrame:
    processed_at = datetime.now(timezone.utc).isoformat()
    return (
        df
        .filter(
            F.col("sku").isNotNull() &
            F.col("store_id").isNotNull() &
            F.col("quantity_on_hand").isNotNull() &
            F.col("reorder_point").isNotNull()
        )
        .withColumn("last_updated",       F.to_timestamp("last_updated", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
        .withColumn("update_date",        F.to_date("last_updated"))
        .withColumn("update_year",        F.year("last_updated"))
        .withColumn("update_month",       F.month("last_updated"))
        # Derived: is stock below reorder threshold?
        .withColumn("is_below_reorder",   F.col("quantity_on_hand") < F.col("reorder_point"))
        # Derived: days of supply = qty_on_hand / daily_sales_avg (null-safe)
        .withColumn("days_of_supply",
            F.when(
                F.col("daily_sales_avg").isNotNull() & (F.col("daily_sales_avg") > 0),
                F.round(F.col("quantity_on_hand") / F.col("daily_sales_avg"), 1)
            ).otherwise(F.lit(None))
        )
        # Derived: inventory value
        .withColumn("inventory_value",
            F.when(
                F.col("unit_cost").isNotNull(),
                F.round(F.col("quantity_on_hand") * F.col("unit_cost"), 2)
            ).otherwise(F.lit(None))
        )
        .withColumn("store_id",           F.upper(F.trim("store_id")))
        .withColumn("sku",                F.upper(F.trim("sku")))
        .withColumn("_pipeline_source",       F.lit(SOURCE_PATH))
        .withColumn("_pipeline_processed_at", F.lit(processed_at))
        .withColumn("_pipeline_environment",  F.lit(ENVIRONMENT))
    )


def write_processed(df: DataFrame) -> None:
    logger.info(f"Writing to: {PROCESSED_PATH}")
    (
        df
        .write
        .mode("overwrite")
        .partitionBy("update_year", "update_month")
        .parquet(PROCESSED_PATH)
    )
    logger.info("Write complete.")


def main():
    logger.info(f"Starting inventory transform | env={ENVIRONMENT}")
    raw_df         = read_raw(SOURCE_PATH)
    transformed_df = transform(raw_df)
    write_processed(transformed_df)
    logger.info("Inventory transform job complete.")
    job.commit()


if __name__ == "__main__":
    main()

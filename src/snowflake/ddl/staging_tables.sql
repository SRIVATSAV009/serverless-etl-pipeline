-- ============================================================
-- Snowflake DDL — Staging Tables
-- Run this ONCE to set up the Snowflake side of the pipeline.
-- Snowpipe will auto-ingest Parquet files from S3 into these tables.
-- ============================================================

-- Database and schema setup
CREATE DATABASE IF NOT EXISTS ETL_DB;
CREATE SCHEMA IF NOT EXISTS ETL_DB.STAGING;
CREATE SCHEMA IF NOT EXISTS ETL_DB.MARTS;
CREATE SCHEMA IF NOT EXISTS ETL_DB.AUDIT;

USE DATABASE ETL_DB;
USE SCHEMA STAGING;

-- ── Storage Integration (run once per AWS account) ──────────────────────────
-- Replace <AWS_ACCOUNT_ID> and <ROLE_NAME> with your values
CREATE STORAGE INTEGRATION IF NOT EXISTS s3_integration
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::<AWS_ACCOUNT_ID>:role/<ROLE_NAME>'
  STORAGE_ALLOWED_LOCATIONS = ('s3://<YOUR_PROCESSED_BUCKET>/processed/');

-- Run this to get the IAM values to configure in AWS
-- DESC INTEGRATION s3_integration;

-- ── File Format ─────────────────────────────────────────────────────────────
CREATE FILE FORMAT IF NOT EXISTS parquet_format
  TYPE = PARQUET
  SNAPPY_COMPRESSION = TRUE
  BINARY_AS_TEXT = FALSE;

-- ── External Stage ───────────────────────────────────────────────────────────
CREATE STAGE IF NOT EXISTS s3_processed_stage
  STORAGE_INTEGRATION = s3_integration
  URL = 's3://<YOUR_PROCESSED_BUCKET>/processed/'
  FILE_FORMAT = parquet_format;

-- ── Sales Staging Table ──────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS STAGING.STG_SALES (
    -- Business keys
    TRANSACTION_ID          VARCHAR(100)    NOT NULL,
    STORE_ID                VARCHAR(50)     NOT NULL,
    PRODUCT_ID              VARCHAR(50)     NOT NULL,
    CUSTOMER_ID             VARCHAR(100),

    -- Measures
    QUANTITY                NUMBER(18, 4)   NOT NULL,
    PRICE                   NUMBER(18, 4)   NOT NULL,
    GROSS_REVENUE           NUMBER(18, 4)   NOT NULL,
    DISCOUNT_PCT            NUMBER(8, 4)    NOT NULL DEFAULT 0,
    DISCOUNT_AMOUNT         NUMBER(18, 4)   NOT NULL DEFAULT 0,
    NET_REVENUE             NUMBER(18, 4)   NOT NULL,

    -- Dimensions
    CHANNEL                 VARCHAR(50),    -- 'online' | 'in-store'

    -- Time
    EVENT_TIMESTAMP         TIMESTAMP_TZ    NOT NULL,
    EVENT_DATE              DATE            NOT NULL,
    EVENT_YEAR              INTEGER         NOT NULL,
    EVENT_MONTH             INTEGER         NOT NULL,
    EVENT_DAY               INTEGER         NOT NULL,

    -- Pipeline metadata
    _PIPELINE_SOURCE        VARCHAR(500),
    _PIPELINE_PROCESSED_AT  TIMESTAMP_TZ,
    _PIPELINE_ENVIRONMENT   VARCHAR(20),
    _SNOWPIPE_LOADED_AT     TIMESTAMP_TZ    DEFAULT CURRENT_TIMESTAMP()
)
CLUSTER BY (EVENT_DATE, STORE_ID)  -- Clustering for common query patterns
COMMENT = 'Staging table for sales transactions. Auto-ingested via Snowpipe from S3.';

-- ── Inventory Staging Table ──────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS STAGING.STG_INVENTORY (
    SKU                     VARCHAR(100)    NOT NULL,
    STORE_ID                VARCHAR(50)     NOT NULL,
    QUANTITY_ON_HAND        NUMBER(18, 4)   NOT NULL,
    REORDER_POINT           NUMBER(18, 4)   NOT NULL,
    IS_BELOW_REORDER        BOOLEAN         NOT NULL,
    DAYS_OF_SUPPLY          NUMBER(10, 2),
    LAST_UPDATED            TIMESTAMP_TZ    NOT NULL,
    UPDATE_DATE             DATE            NOT NULL,
    _PIPELINE_SOURCE        VARCHAR(500),
    _PIPELINE_PROCESSED_AT  TIMESTAMP_TZ,
    _SNOWPIPE_LOADED_AT     TIMESTAMP_TZ    DEFAULT CURRENT_TIMESTAMP()
)
CLUSTER BY (UPDATE_DATE, STORE_ID)
COMMENT = 'Staging table for inventory snapshots.';

-- ── Snowpipe — Sales ─────────────────────────────────────────────────────────
CREATE PIPE IF NOT EXISTS STAGING.PIPE_SALES
  AUTO_INGEST = TRUE
  COMMENT = 'Auto-ingest pipe for sales data from S3 processed bucket'
AS
COPY INTO STAGING.STG_SALES
FROM (
    SELECT
        $1:transaction_id::VARCHAR(100),
        $1:store_id::VARCHAR(50),
        $1:product_id::VARCHAR(50),
        $1:customer_id::VARCHAR(100),
        $1:quantity::NUMBER(18,4),
        $1:price::NUMBER(18,4),
        $1:gross_revenue::NUMBER(18,4),
        $1:discount_pct::NUMBER(8,4),
        $1:discount_amount::NUMBER(18,4),
        $1:net_revenue::NUMBER(18,4),
        $1:channel::VARCHAR(50),
        $1:event_timestamp::TIMESTAMP_TZ,
        $1:event_date::DATE,
        $1:event_year::INTEGER,
        $1:event_month::INTEGER,
        $1:event_day::INTEGER,
        $1:_pipeline_source::VARCHAR(500),
        $1:_pipeline_processed_at::TIMESTAMP_TZ,
        $1:_pipeline_environment::VARCHAR(20)
    FROM @s3_processed_stage/sales/
)
FILE_FORMAT = (FORMAT_NAME = 'parquet_format')
ON_ERROR = CONTINUE;  -- Skip bad records, don't fail entire load

-- After creating the pipe, run this to get the SQS ARN for S3 event notification:
-- SHOW PIPES LIKE 'PIPE_SALES';
-- Copy the notification_channel value → configure in S3 bucket event notifications

-- ── Snowpipe — Inventory ─────────────────────────────────────────────────────
CREATE PIPE IF NOT EXISTS STAGING.PIPE_INVENTORY
  AUTO_INGEST = TRUE
  COMMENT = 'Auto-ingest pipe for inventory data from S3 processed bucket'
AS
COPY INTO STAGING.STG_INVENTORY
FROM (
    SELECT
        $1:sku::VARCHAR(100),
        $1:store_id::VARCHAR(50),
        $1:quantity_on_hand::NUMBER(18,4),
        $1:reorder_point::NUMBER(18,4),
        $1:is_below_reorder::BOOLEAN,
        $1:days_of_supply::NUMBER(10,2),
        $1:last_updated::TIMESTAMP_TZ,
        $1:update_date::DATE,
        $1:_pipeline_source::VARCHAR(500),
        $1:_pipeline_processed_at::TIMESTAMP_TZ
    FROM @s3_processed_stage/inventory/
)
FILE_FORMAT = (FORMAT_NAME = 'parquet_format')
ON_ERROR = CONTINUE;

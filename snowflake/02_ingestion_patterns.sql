-- =====================================================================================
-- Reference ingestion patterns on Snowflake (production shape of src/c360/ingest/*).
-- Sections marked [TRIAL-RUNNABLE] work on a plain trial account after the loader has run;
-- sections marked [NEEDS AWS] need an S3 bucket + IAM role and are templates.
-- =====================================================================================
USE ROLE C360_LOADER;
USE WAREHOUSE C360_LOAD_WH;
USE DATABASE DXP_DEV;

-- ---------- FILE pattern: S3 landing -> Snowpipe auto-ingest [NEEDS AWS] ------------
-- USE ROLE ACCOUNTADMIN;
-- CREATE STORAGE INTEGRATION S3_DXP_LANDING TYPE = EXTERNAL_STAGE STORAGE_PROVIDER = 'S3' ENABLED = TRUE
--   STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::<acct>:role/snowflake-dxp-landing'
--   STORAGE_ALLOWED_LOCATIONS = ('s3://<bucket>/landing/');
-- GRANT USAGE ON INTEGRATION S3_DXP_LANDING TO ROLE C360_LOADER;
-- USE ROLE C360_LOADER;
-- CREATE STAGE BRONZE.S3_LANDING URL = 's3://<bucket>/landing/' STORAGE_INTEGRATION = S3_DXP_LANDING;
-- CREATE FILE FORMAT BRONZE.FF_BILLING_CSV TYPE = CSV PARSE_HEADER = TRUE FIELD_OPTIONALLY_ENCLOSED_BY = '"'
--   NULL_IF = ('') EMPTY_FIELD_AS_NULL = TRUE ERROR_ON_COLUMN_COUNT_MISMATCH = TRUE;
-- CREATE PIPE BRONZE.PIPE_BILLING_INVOICES AUTO_INGEST = TRUE
--   ERROR_INTEGRATION = DXP_PIPE_ERRORS               -- SNS/SQS notification on load errors
-- AS COPY INTO BRONZE.BILLING_INVOICES_RAW
--    FROM @BRONZE.S3_LANDING/billing/
--    FILE_FORMAT = (FORMAT_NAME = 'BRONZE.FF_BILLING_CSV')
--    MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
--    INCLUDE_METADATA = (_source = METADATA$FILENAME, _ingested_at = METADATA$START_SCAN_TIME)
--    ON_ERROR = CONTINUE;                               -- rejected rows: SELECT * FROM TABLE(VALIDATE_PIPE_LOAD(...))
-- Contract checks that COPY cannot express run in dbt tests on SILVER (same contract, enforced twice).

-- ---------- CDC pattern: current state as a DYNAMIC TABLE [TRIAL-RUNNABLE] ----------
-- Declarative alternative to a stream + task MERGE: Snowflake keeps it within TARGET_LAG of the CDC log.
USE ROLE C360_TRANSFORMER;
USE WAREHOUSE C360_TRANSFORM_WH;
CREATE OR REPLACE DYNAMIC TABLE SILVER.CRM_CUSTOMER_CURRENT
  TARGET_LAG = '15 minutes'
  WAREHOUSE  = C360_TRANSFORM_WH
  REFRESH_MODE = AUTO
AS
SELECT customer_id, first_name, last_name, email, phone, segment, city, status,
       "_LSN" AS cdc_lsn, "_SOURCE_TS" AS changed_at
FROM BRONZE.CRM_CUSTOMERS_CDC
QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY "_LSN" DESC) = 1;
-- NOTE: bronze column names come from Parquet via INFER_SCHEMA; if your loader created
-- case-sensitive names, keep the quotes above; otherwise drop them.

-- Stream + task alternative (imperative, for complex merges):
-- CREATE STREAM BRONZE.CRM_CDC_STREAM ON TABLE BRONZE.CRM_CUSTOMERS_CDC APPEND_ONLY = TRUE;
-- CREATE TASK SILVER.T_MERGE_CUSTOMERS WAREHOUSE = C360_TRANSFORM_WH SCHEDULE = '5 MINUTE'
--   WHEN SYSTEM$STREAM_HAS_DATA('BRONZE.CRM_CDC_STREAM')
-- AS MERGE INTO SILVER.CUSTOMER_STATE t USING (SELECT ... FROM BRONZE.CRM_CDC_STREAM QUALIFY ...) s ON ...;

-- ---------- STREAMING pattern [NEEDS KAFKA/MSK] ---------------------------------------
-- Snowflake Kafka connector in SNOWPIPE_STREAMING mode -> BRONZE.USAGE_EVENTS_RAW (seconds latency),
-- or Openflow (managed NiFi) Kafka -> Snowflake. Dedupe stays in SILVER (stg_network__usage_events).
--   snowflake.ingestion.method=SNOWPIPE_STREAMING
--   snowflake.role.name=C360_LOADER
--   snowflake.enable.schematization=true
--   buffer.flush.time=10

-- ---------- OPEN TABLE FORMAT: Iceberg [NEEDS AWS] -------------------------------------
-- Bronze/Silver as Snowflake-managed Iceberg tables on S3: Spark/EMR, Athena and SageMaker read the
-- same data without copies (ADR-0002).
-- CREATE EXTERNAL VOLUME DXP_ICEBERG_VOL STORAGE_LOCATIONS = ((NAME = 'dxp-s3'
--   STORAGE_PROVIDER = 'S3' STORAGE_BASE_URL = 's3://<bucket>/iceberg/'
--   STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::<acct>:role/snowflake-iceberg'));
-- CREATE ICEBERG TABLE SILVER.USAGE_EVENTS_ICEBERG (
--   event_id STRING, msisdn STRING, event_type STRING, event_ts TIMESTAMP_NTZ(6),
--   volume_mb DOUBLE, duration_s INT, cell_id STRING)
--   CATALOG = 'SNOWFLAKE' EXTERNAL_VOLUME = 'DXP_ICEBERG_VOL' BASE_LOCATION = 'silver/usage_events';
-- Expose to engines outside Snowflake via the Horizon Iceberg REST catalog / Polaris (Open Catalog).

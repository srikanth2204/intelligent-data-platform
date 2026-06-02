-- ============================================================================
-- Snowflake Database and Warehouses Initialization Script
-- Configures databases, storage integration, external staging, and raw schemas.
-- ============================================================================

USE ROLE ACCOUNTADMIN;

-- 1. Warehouses configuration for compute isolation
CREATE OR REPLACE WAREHOUSE INGEST_WH
    WITH WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    COMMENT = 'Dedicated ingestion/loading warehouse';

CREATE OR REPLACE WAREHOUSE ANALYTICS_WH
    WITH WAREHOUSE_SIZE = 'SMALL'
    AUTO_SUSPEND = 120
    AUTO_RESUME = TRUE
    COMMENT = 'Dedicated Business Intelligence and transformations (dbt) warehouse';

-- 2. Databases setup
CREATE OR REPLACE DATABASE INTEL_DATA_PLATFORM;
CREATE OR REPLACE SCHEMA INTEL_DATA_PLATFORM.STAGING;
CREATE OR REPLACE SCHEMA INTEL_DATA_PLATFORM.ANALYTICS;

-- 3. Cloud storage integration (S3 to Snowflake secure external stage connection)
-- In production, the AWS role ARN and external ID are derived from Terraform outputs
CREATE OR REPLACE STORAGE INTEGRATION s3_lake_integration
    TYPE = EXTERNAL_STAGE
    STORAGE_PROVIDER = 'S3'
    ENABLED = TRUE
    STORAGE_ALLOWED_LOCATIONS = ('s3://production-intelligent-data-lake-bucket/')
    STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::123456789012:role/production-snowflake-integration-role';

DESCRIBE INTEGRATION s3_lake_integration;

-- 4. External staging pointing to S3 raw Delta Lake output folder
CREATE OR REPLACE STAGE INTEL_DATA_PLATFORM.STAGING.s3_raw_transactions_stage
    STORAGE_INTEGRATION = s3_lake_integration
    URL = 's3://production-intelligent-data-lake-bucket/bronze_transactions/'
    FILE_FORMAT = (TYPE = 'PARQUET');

-- 5. Staging landing table mapping transactions records from Parquet
CREATE OR REPLACE TABLE INTEL_DATA_PLATFORM.STAGING.transactions (
    transaction_id VARCHAR(100) NOT NULL,
    user_id VARCHAR(50) NOT NULL,
    amount DOUBLE NOT NULL,
    timestamp TIMESTAMP_NTZ NOT NULL,
    location VARCHAR(10),
    device_id VARCHAR(100),
    merchant_category VARCHAR(50),
    card_present BOOLEAN,
    is_anomaly_ground_truth BOOLEAN,
    sys_ingested_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- 6. Snowpipe setup for real-time automated S3 ingest triggers
CREATE OR REPLACE PIPE INTEL_DATA_PLATFORM.STAGING.transactions_ingest_pipe
    AUTO_INGEST = TRUE
    AS
    COPY INTO INTEL_DATA_PLATFORM.STAGING.transactions (
        transaction_id, user_id, amount, timestamp, location,
        device_id, merchant_category, card_present, is_anomaly_ground_truth
    )
    FROM (
        SELECT
            $1:transaction_id::VARCHAR,
            $1:user_id::VARCHAR,
            $1:amount::DOUBLE,
            $1:timestamp::TIMESTAMP_NTZ,
            $1:location::VARCHAR,
            $1:device_id::VARCHAR,
            $1:merchant_category::VARCHAR,
            $1:card_present::BOOLEAN,
            $1:is_anomaly_ground_truth::BOOLEAN
        FROM @INTEL_DATA_PLATFORM.STAGING.s3_raw_transactions_stage
    );

-- 7. Database access privilege roles
CREATE OR REPLACE ROLE data_engineer_role;
GRANT USAGE ON DATABASE INTEL_DATA_PLATFORM TO ROLE data_engineer_role;
GRANT USAGE ON SCHEMA INTEL_DATA_PLATFORM.STAGING TO ROLE data_engineer_role;
GRANT USAGE ON SCHEMA INTEL_DATA_PLATFORM.ANALYTICS TO ROLE data_engineer_role;
GRANT ALL PRIVILEGES ON TABLE INTEL_DATA_PLATFORM.STAGING.transactions TO ROLE data_engineer_role;
GRANT ALL PRIVILEGES ON SCHEMA INTEL_DATA_PLATFORM.ANALYTICS TO ROLE data_engineer_role;
GRANT USAGE ON WAREHOUSE ANALYTICS_WH TO ROLE data_engineer_role;
GRANT USAGE ON WAREHOUSE INGEST_WH TO ROLE data_engineer_role;

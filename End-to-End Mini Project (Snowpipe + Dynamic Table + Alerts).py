-- 1. Create Storage Integration
CREATE OR REPLACE STORAGE INTEGRATION s3_integration
    TYPE = EXTERNAL_STAGE
    STORAGE_PROVIDER = 'S3'
    ENABLED = TRUE
    STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::123456789012:role/snowflake-access'
    STORAGE_ALLOWED_LOCATIONS = ('s3://my-bucket/landing/');

-- 2. Create File Format
CREATE OR REPLACE FILE FORMAT csv_format
    TYPE = CSV
    FIELD_DELIMITER = ','
    SKIP_HEADER = 1
    NULL_IF = ('NULL', 'null')
    ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE;

-- 3. Create Stage
CREATE OR REPLACE STAGE landing_stage
    URL = 's3://my-bucket/landing/'
    STORAGE_INTEGRATION = s3_integration
    FILE_FORMAT = csv_format;

-- 4. Create Target Table
CREATE OR REPLACE TABLE raw_customers (
    CUSTOMER_ID VARCHAR,
    NAME VARCHAR,
    EMAIL VARCHAR,
    SIGNUP_DATE DATE,
    PLAN_TYPE VARCHAR,
    LOAD_TIMESTAMP TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(),
    FILE_NAME VARCHAR
);

-- 5. Create Snowpipe for Auto-Ingestion
CREATE OR REPLACE PIPE customer_pipe
    AUTO_INGEST = TRUE
    INTEGRATION = s3_integration
AS
    COPY INTO raw_customers (CUSTOMER_ID, NAME, EMAIL, SIGNUP_DATE, PLAN_TYPE, FILE_NAME)
    FROM (
        SELECT $1, $2, $3, TRY_TO_DATE($4, 'YYYY-MM-DD'), $5, METADATA$FILENAME
        FROM @landing_stage
    )
    ON_ERROR = 'CONTINUE';

-- 6. Create Dynamic Table for Transformations
CREATE OR REPLACE DYNAMIC TABLE customer_summary
    TARGET_LAG = '1 minute'
    WAREHOUSE = COMPUTE_WH
AS
    SELECT 
        DATE_TRUNC('DAY', SIGNUP_DATE) AS SIGNUP_DAY,
        PLAN_TYPE,
        COUNT(*) AS TOTAL_CUSTOMERS,
        COUNT(DISTINCT EMAIL) AS UNIQUE_EMAILS,
        MIN(LOAD_TIMESTAMP) AS FIRST_LOAD,
        MAX(LOAD_TIMESTAMP) AS LAST_LOAD
    FROM raw_customers
    WHERE SIGNUP_DATE IS NOT NULL
    GROUP BY 1, 2;

-- 7. Create Alert for Data Quality
CREATE OR REPLACE ALERT data_quality_alert
    WAREHOUSE = COMPUTE_WH
    SCHEDULE = '5 MINUTE'
    IF (EXISTS (
        SELECT 1 
        FROM raw_customers
        WHERE EMAIL NOT RLIKE '^[^@]+@[^@]+\.[^@]+$'
        AND LOAD_TIMESTAMP > DATEADD(minute, -10, CURRENT_TIMESTAMP())
    ))
    THEN
        CALL SYSTEM$SEND_EMAIL(
            'alert_email',
            'data-team@company.com',
            'Data Quality Alert - Invalid Emails',
            'Invalid email addresses detected in raw_customers table.'
        );

-- 8. Create Monitoring Dashboard
CREATE OR REPLACE VIEW ingestion_monitor AS
SELECT 
    'Snowpipe' AS COMPONENT,
    COUNT(*) AS FILES_PROCESSED,
    SUM(PIPE_RECEIVED_TIME IS NOT NULL) AS FILES_LOADED,
    MIN(PIPE_RECEIVED_TIME) AS FIRST_FILE_TIME,
    MAX(LAST_LOAD_TIME) AS LAST_LOAD_TIME
FROM (
    SELECT 
        FILE_NAME,
        MAX(LOAD_TIMESTAMP) AS LAST_LOAD_TIME,
        (SELECT MAX(PIPE_RECEIVED_TIME) 
         FROM TABLE(INFORMATION_SCHEMA.PIPE_USAGE_HISTORY(
             DATE_RANGE_START => DATEADD(hour, -24, CURRENT_TIMESTAMP())))
         WHERE PIPE_NAME = 'CUSTOMER_PIPE'
         AND FILENAME LIKE '%' || FILE_NAME || '%'
        ) AS PIPE_RECEIVED_TIME
    FROM raw_customers
    WHERE LOAD_TIMESTAMP > DATEADD(hour, -24, CURRENT_TIMESTAMP())
    GROUP BY FILE_NAME
);

-- 9. Create Cleanup Task
CREATE OR REPLACE TASK cleanup_processed_files
    WAREHOUSE = COMPUTE_WH
    SCHEDULE = '1 HOUR'
AS
    BEGIN
        -- Move processed files to archive
        EXECUTE IMMEDIATE '
            COPY INTO @archive_stage/
            FROM (
                SELECT $1 
                FROM @landing_stage
                WHERE METADATA$FILENAME IN (
                    SELECT DISTINCT FILE_NAME 
                    FROM raw_customers
                    WHERE LOAD_TIMESTAMP < DATEADD(hour, -1, CURRENT_TIMESTAMP())
                )
            )
            OVERWRITE = TRUE';
        
        -- Remove processed files from landing
        EXECUTE IMMEDIATE '
            REMOVE @landing_stage PATTERN = ''.*''
            WHERE METADATA$FILENAME IN (
                SELECT DISTINCT FILE_NAME 
                FROM raw_customers
                WHERE LOAD_TIMESTAMP < DATEADD(hour, -1, CURRENT_TIMESTAMP())
            )';
    END;

-- 10. Enable all tasks
ALTER TASK cleanup_processed_files RESUME;
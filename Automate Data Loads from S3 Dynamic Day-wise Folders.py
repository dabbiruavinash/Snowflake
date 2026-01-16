# Automate Data Loads from S3 Dynamic Day-wise Folders

CREATE OR REPLACE PROCEDURE load_daywise_folders(
    s3_base_url STRING,
    date_pattern STRING,  -- 'YYYY/MM/DD' or 'YYYY-MM-DD'
    target_table STRING,
    lookback_days INTEGER DEFAULT 7
)
RETURNS TABLE (load_date DATE, files_loaded NUMBER, rows_inserted NUMBER, status VARCHAR)
LANGUAGE SQL
AS
$$
DECLARE
    current_date DATE := CURRENT_DATE();
    process_date DATE;
    folder_path VARCHAR;
    file_count NUMBER;
    row_count NUMBER;
    result_rows ARRAY DEFAULT [];
BEGIN
    -- Create staging table if not exists
    EXECUTE IMMEDIATE '
        CREATE TABLE IF NOT EXISTS ' || target_table || '_STAGING
        AS SELECT * FROM ' || target_table || ' WHERE 1=0';
    
    -- Process each day
    FOR i IN 0 TO lookback_days LOOP
        process_date := DATEADD(day, -i, current_date);
        
        -- Build folder path based on pattern
        folder_path := REPLACE(REPLACE(date_pattern,
            'YYYY', YEAR(process_date)::VARCHAR),
            'MM', LPAD(MONTH(process_date)::VARCHAR, 2, '0'));
        folder_path := REPLACE(REPLACE(folder_path,
            'DD', LPAD(DAY(process_date)::VARCHAR, 2, '0')),
            'MM', LPAD(MONTH(process_date)::VARCHAR, 2, '0'));
        
        -- Check if folder exists and has files
        BEGIN
            -- List files in the day folder
            LET file_list RESULTSET := (
                LIST @MY_S3_STAGE/path=:'s3_base_url' || folder_path || '/'
            );
            
            file_count := (SELECT COUNT(*) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())));
            
            IF file_count > 0 THEN
                -- Load files from this date folder
                EXECUTE IMMEDIATE '
                    COPY INTO ' || target_table || '_STAGING
                    FROM ''' || s3_base_url || folder_path || '/'
                    FILE_FORMAT = (TYPE = CSV, SKIP_HEADER = 1)
                    PATTERN = ''.*\.csv''
                    ON_ERROR = CONTINUE';
                
                -- Get load results
                LET load_results RESULTSET := (
                    SELECT COUNT(*) as rows_loaded
                    FROM TABLE(VALIDATE(' || target_table || '_STAGING', 
                            JOB_ID => LAST_QUERY_ID()))
                );
                
                row_count := (SELECT rows_loaded FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())));
                
                -- Merge into target table (deduplicate)
                EXECUTE IMMEDIATE '
                    MERGE INTO ' || target_table || ' AS target
                    USING ' || target_table || '_STAGING AS source
                    ON target.ID = source.ID 
                    AND target.LOAD_DATE = ''' || process_date || '''
                    WHEN NOT MATCHED THEN
                        INSERT (ID, DATA, LOAD_DATE, SOURCE_FILE)
                        VALUES (source.ID, source.DATA, 
                                ''' || process_date || ''', source.SOURCE_FILE)';
                
                -- Clear staging
                EXECUTE IMMEDIATE 'TRUNCATE TABLE ' || target_table || '_STAGING';
                
                -- Add to results
                result_rows := ARRAY_APPEND(result_rows, 
                    OBJECT_CONSTRUCT(
                        'load_date', process_date,
                        'files_loaded', file_count,
                        'rows_inserted', row_count,
                        'status', 'SUCCESS'
                    ));
            ELSE
                -- No files for this date
                result_rows := ARRAY_APPEND(result_rows,
                    OBJECT_CONSTRUCT(
                        'load_date', process_date,
                        'files_loaded', 0,
                        'rows_inserted', 0,
                        'status', 'NO_FILES'
                    ));
            END IF;
            
        EXCEPTION
            WHEN OTHER THEN
                -- Error loading this date
                result_rows := ARRAY_APPEND(result_rows,
                    OBJECT_CONSTRUCT(
                        'load_date', process_date,
                        'files_loaded', file_count,
                        'rows_inserted', 0,
                        'status', 'ERROR'
                    ));
        END;
    END LOOP;
    
    -- Return results
    RETURN SELECT
        value:load_date::DATE,
        value:files_loaded::NUMBER,
        value:rows_inserted::NUMBER,
        value:status::VARCHAR
    FROM TABLE(FLATTEN(INPUT => result_rows));
END;
$$;

-- Enhanced version with Snowpark for complex logic
CREATE OR REPLACE PROCEDURE automated_daywise_loader(
    config_table STRING
)
RETURNS STRING
LANGUAGE PYTHON
RUNTIME_VERSION = '3.8'
PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'main'
AS
$$
import snowflake.snowpark as snowpark
from snowflake.snowpark.types import *
from snowflake.snowpark.functions import *
from datetime import datetime, timedelta
import json

def main(session: snowpark.Session, config_table: str):
    
    # Read configuration
    config = session.table(config_table).collect()[0]
    
    base_path = config['BASE_PATH']
    date_format = config['DATE_FORMAT']
    target_table = config['TARGET_TABLE']
    file_pattern = config['FILE_PATTERN']
    lookback = config['LOOKBACK_DAYS']
    
    results = []
    today = datetime.now()
    
    for i in range(lookback + 1):
        process_date = today - timedelta(days=i)
        
        # Format date according to pattern
        folder_date = process_date.strftime(
            date_format.replace('YYYY', '%Y')
                      .replace('MM', '%m')
                      .replace('DD', '%d')
        )
        
        # Build full path
        full_path = f"{base_path}/{folder_date}/"
        
        # Check for files
        try:
            # Create stage for this date
            stage_name = f"STG_{process_date.strftime('%Y%m%d')}"
            
            session.sql(f"""
                CREATE OR REPLACE STAGE {stage_name}
                URL = '{full_path}'
                FILE_FORMAT = (FORMAT_NAME = 'CSV_FORMAT')
            """).collect()
            
            # List files
            files = session.sql(f"""
                LIST @{stage_name}
                PATTERN = '{file_pattern}'
            """).collect()
            
            if files:
                # Load files
                copy_result = session.sql(f"""
                    COPY INTO {target_table}
                    FROM @{stage_name}
                    PATTERN = '{file_pattern}'
                    ON_ERROR = 'CONTINUE'
                    FORCE = TRUE
                """).collect()
                
                rows_loaded = sum(row['rows_loaded'] for row in copy_result)
                
                # Update load tracking
                session.sql(f"""
                    MERGE INTO LOAD_TRACKING t
                    USING (SELECT '{process_date.date()}' as LOAD_DATE) s
                    ON t.LOAD_DATE = s.LOAD_DATE
                    AND t.TABLE_NAME = '{target_table}'
                    WHEN MATCHED THEN
                        UPDATE SET 
                            LAST_LOAD = CURRENT_TIMESTAMP(),
                            ROWS_LOADED = {rows_loaded},
                            STATUS = 'SUCCESS'
                    WHEN NOT MATCHED THEN
                        INSERT (TABLE_NAME, LOAD_DATE, LAST_LOAD, ROWS_LOADED, STATUS)
                        VALUES ('{target_table}', '{process_date.date()}', 
                                CURRENT_TIMESTAMP(), {rows_loaded}, 'SUCCESS')
                """).collect()
                
                results.append(f"Date {process_date.date()}: Loaded {rows_loaded} rows")
            else:
                results.append(f"Date {process_date.date()}: No files found")
                
        except Exception as e:
            results.append(f"Date {process_date.date()}: Error - {str(e)}")
    
    return "\n".join(results)
$$;

-- Create tracking table
CREATE OR REPLACE TABLE LOAD_TRACKING (
    TABLE_NAME VARCHAR,
    LOAD_DATE DATE,
    LAST_LOAD TIMESTAMP_LTZ,
    ROWS_LOADED NUMBER,
    STATUS VARCHAR,
    PRIMARY KEY (TABLE_NAME, LOAD_DATE)
);

-- Schedule daily execution
CREATE OR REPLACE TASK daily_s3_loader
    WAREHOUSE = COMPUTE_WH
    SCHEDULE = 'USING CRON 0 2 * * * America/New_York'  -- Daily at 2 AM
AS
    CALL load_daywise_folders(
        's3://my-bucket/data/',
        'YYYY/MM/DD',
        'DAILY_SALES',
        1  -- Process yesterday only
    );

ALTER TASK daily_s3_loader RESUME;
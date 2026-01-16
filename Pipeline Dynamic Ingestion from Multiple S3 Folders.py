# Pipeline Dynamic Ingestion from Multiple S3 Folders

CREATE OR REPLACE PROCEDURE dynamic_s3_ingestion_pipeline(
    s3_base_path STRING,
    config_table STRING
)
RETURNS STRING
LANGUAGE PYTHON
RUNTIME_VERSION = '3.8'
PACKAGES = ('snowflake-snowpark-python', 'boto3')
HANDLER = 'main'
EXTERNAL_ACCESS_INTEGRATIONS = (MY_S3_INTEGRATION)
AS
$$
import snowflake.snowpark as snowpark
from snowflake.snowpark.types import *
from snowflake.snowpark.functions import *
import json
import re

def main(session: snowpark.Session, 
         s3_base_path: str,
         config_table: str):
    
    # Read configuration
    config_df = session.table(config_table)
    config_rows = config_df.collect()
    
    results = []
    
    for config in config_rows:
        s3_folder = config['S3_FOLDER']
        target_table = config['TARGET_TABLE']
        file_pattern = config['FILE_PATTERN']
        file_format = config['FILE_FORMAT']
        incremental = config['INCREMENTAL_LOAD']
        
        # Build full S3 path
        full_path = f"{s3_base_path}/{s3_folder}/"
        
        # Check for new files
        files = session.sql(f"""
            LIST @MY_S3_STAGE/{s3_folder}
            PATTERN = '{file_pattern}'
        """).collect()
        
        if incremental:
            # Get already processed files
            processed_files = session.sql(f"""
                SELECT DISTINCT SOURCE_FILE
                FROM {target_table}
                WHERE SOURCE_FILE IS NOT NULL
            """).collect()
            
            processed_set = {row['SOURCE_FILE'] for row in processed_files}
            new_files = [f for f in files if f['name'] not in processed_set]
        else:
            new_files = files
        
        if not new_files:
            results.append(f"No new files for {target_table}")
            continue
        
        # Create external stage for this folder
        stage_name = f"STG_{target_table}"
        session.sql(f"""
            CREATE OR REPLACE STAGE {stage_name}
            URL = '{full_path}'
            FILE_FORMAT = (FORMAT_NAME = '{file_format}')
        """).collect()
        
        # Dynamic copy command
        copy_sql = f"""
            COPY INTO {target_table}
            FROM @{stage_name}
            PATTERN = '{file_pattern}'
            ON_ERROR = 'CONTINUE'
        """
        
        if incremental and 'INCREMENTAL_COLUMN' in config:
            copy_sql += f"""
                MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
                FORCE = TRUE
            """
        
        # Execute copy
        copy_result = session.sql(copy_sql).collect()
        rows_loaded = sum(row['rows_loaded'] for row in copy_result)
        
        # Log the ingestion
        session.sql(f"""
            INSERT INTO INGESTION_LOG 
            VALUES ('{target_table}', '{s3_folder}', 
                    CURRENT_TIMESTAMP(), {len(new_files)}, 
                    {rows_loaded}, 'SUCCESS')
        """).collect()
        
        results.append(f"Loaded {rows_loaded} rows into {target_table}")
    
    return "\n".join(results)
$$;

-- Configuration table
CREATE OR REPLACE TABLE INGESTION_CONFIG (
    S3_FOLDER VARCHAR,
    TARGET_TABLE VARCHAR,
    FILE_PATTERN VARCHAR,
    FILE_FORMAT VARCHAR,
    INCREMENTAL_LOAD BOOLEAN,
    INCREMENTAL_COLUMN VARCHAR,
    LOAD_FREQUENCY VARCHAR,
    LAST_LOAD_TIMESTAMP TIMESTAMP
);

-- Schedule pipeline execution
CREATE OR REPLACE TASK run_dynamic_ingestion
    WAREHOUSE = COMPUTE_WH
    SCHEDULE = '5 MINUTE'
AS
    CALL dynamic_s3_ingestion_pipeline(
        's3://my-bucket/data/',
        'INGESTION_CONFIG'
    );

-- Monitor task
CREATE OR REPLACE TASK monitor_ingestion
    WAREHOUSE = COMPUTE_WH
    AFTER run_dynamic_ingestion
AS
    CALL check_ingestion_health();
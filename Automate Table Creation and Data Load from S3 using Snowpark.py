# Automate Table Creation and Data Load from S3 using Snowpark

-- Create a Stored Procedure for dynamic table creation and data load
CREATE OR REPLACE PROCEDURE automate_s3_to_snowflake(
    stage_name STRING,
    file_pattern STRING,
    table_name STRING,
    file_format_name STRING
)
RETURNS STRING
LANGUAGE PYTHON
RUNTIME_VERSION = '3.8'
PACKAGES = ('snowflake-snowpark-python', 'pandas', 'pyarrow')
HANDLER = 'main'
AS
$$
import snowflake.snowpark as snowpark
from snowflake.snowpark.types import *
from snowflake.snowpark.functions import *
import json

def main(session: snowpark.Session, 
         stage_name: str, 
         file_pattern: str, 
         table_name: str, 
         file_format_name: str):
    
    try:
        # 1. List files in stage
        files = session.sql(f"LIST @{stage_name} PATTERN = '{file_pattern}'").collect()
        
        if len(files) == 0:
            return f"No files found with pattern {file_pattern}"
        
        # 2. Infer schema from first file
        first_file = files[0]['name']
        
        # Read sample data to infer schema
        sample_df = session.read \
            .option("INFER_SCHEMA", True) \
            .option("SAMPLE_SIZE", 1000) \
            .csv(f"@{stage_name}/{first_file}")
        
        # 3. Create table if not exists
        schema = sample_df.schema
        create_table_sql = f"""
            CREATE OR REPLACE TABLE {table_name} (
                {', '.join([f'{field.name} {field.datatype}' for field in schema.fields])},
                LOAD_TIMESTAMP TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
                SOURCE_FILE_NAME VARCHAR
            )
        """
        session.sql(create_table_sql).collect()
        
        # 4. Load data from all files
        for file in files:
            filename = file['name']
            df = session.read \
                .schema(schema) \
                .csv(f"@{stage_name}/{filename}")
            
            # Add metadata columns
            df = df.with_column("SOURCE_FILE_NAME", lit(filename))
            
            # Write to table
            df.write.mode("append").save_as_table(table_name)
        
        # 5. Log the operation
        session.sql(f"""
            INSERT INTO LOAD_AUDIT_LOG 
            VALUES ('{table_name}', '{stage_name}', '{file_pattern}', 
                    CURRENT_TIMESTAMP(), 'SUCCESS', {len(files)})
        """).collect()
        
        return f"Successfully loaded {len(files)} files into {table_name}"
        
    except Exception as e:
        # Log error
        session.sql(f"""
            INSERT INTO LOAD_AUDIT_LOG 
            VALUES ('{table_name}', '{stage_name}', '{file_pattern}', 
                    CURRENT_TIMESTAMP(), 'FAILED', 0)
        """).collect()
        raise e
$$;

-- Create audit log table
CREATE OR REPLACE TABLE LOAD_AUDIT_LOG (
    TABLE_NAME VARCHAR,
    STAGE_NAME VARCHAR,
    FILE_PATTERN VARCHAR,
    LOAD_TIMESTAMP TIMESTAMP_NTZ,
    STATUS VARCHAR,
    FILES_LOADED NUMBER
);

-- Execute the procedure
CALL automate_s3_to_snowflake(
    'MY_S3_STAGE',
    '.*\.csv$',
    'MY_TARGET_TABLE',
    'MY_CSV_FORMAT'
);
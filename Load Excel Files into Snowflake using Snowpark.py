# Load Excel Files into Snowflake using Snowpark

CREATE OR REPLACE PROCEDURE load_excel_to_snowflake(
    stage_name STRING,
    excel_file_pattern STRING,
    target_table STRING,
    sheet_name STRING DEFAULT NULL
)
RETURNS STRING
LANGUAGE PYTHON
RUNTIME_VERSION = '3.8'
PACKAGES = (
    'snowflake-snowpark-python',
    'pandas',
    'openpyxl',
    'xlrd'
)
HANDLER = 'main'
AS
$$
import snowflake.snowpark as snowpark
from snowflake.snowpark.types import *
from snowflake.snowpark.functions import *
import pandas as pd
import io

def main(session: snowpark.Session, 
         stage_name: str, 
         excel_file_pattern: str, 
         target_table: str, 
         sheet_name: str = None):
    
    try:
        # List Excel files in stage
        files = session.sql(f"""
            LIST @{stage_name} 
            PATTERN = '{excel_file_pattern}'
        """).collect()
        
        if not files:
            return "No Excel files found"
        
        for file_record in files:
            file_path = file_record['name']
            
            # Read file from stage as binary
            file_content = session.file.get(file_path, as_str=False)
            
            # Use pandas to read Excel
            if sheet_name:
                df_pandas = pd.read_excel(
                    io.BytesIO(file_content[0][1]), 
                    sheet_name=sheet_name,
                    engine='openpyxl'
                )
            else:
                # Read all sheets
                excel_file = pd.ExcelFile(
                    io.BytesIO(file_content[0][1]), 
                    engine='openpyxl'
                )
                df_pandas = pd.concat(
                    [excel_file.parse(sheet) 
                     for sheet in excel_file.sheet_names],
                    ignore_index=True
                )
            
            # Convert pandas DataFrame to Snowpark DataFrame
            snowpark_df = session.create_dataframe(df_pandas)
            
            # Add metadata columns
            snowpark_df = snowpark_df.with_column(
                "EXCEL_FILE_NAME", 
                lit(file_path.split('/')[-1])
            ).with_column(
                "LOAD_TIMESTAMP", 
                current_timestamp()
            )
            
            # Write to Snowflake table
            snowpark_df.write.mode("append").save_as_table(target_table)
        
        return f"Successfully loaded {len(files)} Excel files"
        
    except Exception as e:
        return f"Error loading Excel files: {str(e)}"
$$;

-- Execute for single sheet
CALL load_excel_to_snowflake(
    'EXCEL_STAGE',
    '.*\.xlsx$',
    'EXCEL_DATA',
    'Sheet1'
);

-- Execute for all sheets
CALL load_excel_to_snowflake(
    'EXCEL_STAGE',
    '.*\.xlsx$',
    'EXCEL_DATA_ALL_SHEETS',
    NULL
);
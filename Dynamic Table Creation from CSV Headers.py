# Dynamic Table Creation from CSV Headers

CREATE OR REPLACE PROCEDURE create_table_from_csv_headers(
    stage_path STRING,
    csv_file_name STRING,
    target_table STRING,
    sample_rows INTEGER DEFAULT 100
)
RETURNS STRING
LANGUAGE PYTHON
RUNTIME_VERSION = '3.8'
PACKAGES = ('snowflake-snowpark-python', 'pandas')
HANDLER = 'main'
AS
$$
import snowflake.snowpark as snowpark
from snowflake.snowpark.types import *
from snowflake.snowpark.functions import *
import pandas as pd

def main(session: snowpark.Session,
         stage_path: str,
         csv_file_name: str,
         target_table: str,
         sample_rows: int = 100):
    
    try:
        # Read first few rows to get headers and infer types
        df_sample = session.read \
            .option("INFER_SCHEMA", True) \
            .option("SAMPLE_SIZE", sample_rows) \
            .csv(f"@{stage_path}/{csv_file_name}")
        
        # Get inferred schema
        inferred_schema = df_sample.schema
        
        # Alternative: Read just headers
        df_headers = session.read \
            .option("HEADER_ROW", True) \
            .option("INFER_SCHEMA", False) \
            .csv(f"@{stage_path}/{csv_file_name}") \
            .limit(1)
        
        headers = df_headers.columns
        
        # Determine data types by sampling data
        column_types = {}
        
        for col in headers:
            # Sample data for this column
            sample_data = session.sql(f"""
                SELECT TRIM(${headers.index(col) + 1}) as sample_value
                FROM @{stage_path}/{csv_file_name}
                (FILE_FORMAT => 'CSV_NO_HEADER')
                LIMIT {sample_rows}
            """).collect()
            
            # Analyze samples to determine type
            detected_type = detect_data_type([row['SAMPLE_VALUE'] for row in sample_data])
            column_types[col] = detected_type
        
        # Build CREATE TABLE statement
        create_columns = []
        for col, col_type in column_types.items():
            # Clean column name (remove special chars, ensure valid SQL)
            clean_col = col.replace(' ', '_').replace('-', '_').replace('.', '_')
            clean_col = ''.join(c for c in clean_col if c.isalnum() or c == '_')
            
            create_columns.append(f"{clean_col} {col_type}")
        
        # Add metadata columns
        create_columns.extend([
            "LOAD_TIMESTAMP TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()",
            "SOURCE_FILE VARCHAR",
            "ROW_NUMBER NUMBER AUTOINCREMENT"
        ])
        
        create_sql = f"""
            CREATE OR REPLACE TABLE {target_table} (
                {', '.join(create_columns)}
            )
        """
        
        # Execute creation
        session.sql(create_sql).collect()
        
        # Load data with proper casting
        load_sql = f"""
            COPY INTO {target_table} ({', '.join(column_types.keys())}, SOURCE_FILE)
            FROM (
                SELECT {build_select_cast(column_types)},
                       METADATA$FILENAME
                FROM @{stage_path}/{csv_file_name}
                (FILE_FORMAT => 'CSV_HEADER')
            )
            ON_ERROR = 'CONTINUE'
        """
        
        session.sql(load_sql).collect()
        
        return f"Table {target_table} created with {len(column_types)} columns"
        
    except Exception as e:
        return f"Error: {str(e)}"

def detect_data_type(samples):
    """Detect Snowflake data type from sample values"""
    if not samples:
        return "VARCHAR"
    
    # Check for boolean
    if all(str(val).upper() in ['TRUE', 'FALSE', '1', '0', 'Y', 'N', 'YES', 'NO', ''] for val in samples):
        return "BOOLEAN"
    
    # Check for integer
    try:
        if all(val == '' or (val is not None and str(val).replace('.', '').replace('-', '').isdigit()) for val in samples):
            if all(val == '' or '.' not in str(val) for val in samples):
                return "INTEGER"
            else:
                return "FLOAT"
    except:
        pass
    
    # Check for date
    date_patterns = [
        r'\d{4}-\d{2}-\d{2}',
        r'\d{2}/\d{2}/\d{4}',
        r'\d{2}-\d{2}-\d{4}'
    ]
    
    import re
    date_count = sum(1 for val in samples 
                     if val and any(re.match(pattern, str(val)) 
                                   for pattern in date_patterns))
    if date_count > len(samples) * 0.8:  # 80% look like dates
        return "DATE"
    
    # Default to VARCHAR
    return "VARCHAR"

def build_select_cast(column_types):
    """Build SELECT with appropriate casting"""
    casts = []
    for col, col_type in column_types.items():
        clean_col = col.replace(' ', '_').replace('-', '_').replace('.', '_')
        clean_col = ''.join(c for c in clean_col if c.isalnum() or c == '_')
        
        if col_type == 'INTEGER':
            casts.append(f"TRY_CAST(${list(column_types.keys()).index(col) + 1} AS INTEGER) AS {clean_col}")
        elif col_type == 'FLOAT':
            casts.append(f"TRY_CAST(${list(column_types.keys()).index(col) + 1} AS FLOAT) AS {clean_col}")
        elif col_type == 'BOOLEAN':
            casts.append(f"TRY_CAST(${list(column_types.keys()).index(col) + 1} AS BOOLEAN) AS {clean_col}")
        elif col_type == 'DATE':
            casts.append(f"TRY_TO_DATE(${list(column_types.keys()).index(col) + 1}) AS {clean_col}")
        else:
            casts.append(f"${list(column_types.keys()).index(col) + 1} AS {clean_col}")
    
    return ', '.join(casts)
$$;

-- Execute the procedure
CALL create_table_from_csv_headers(
    'MY_S3_STAGE',
    'customers.csv',
    'DYNAMIC_CUSTOMERS',
    1000
);
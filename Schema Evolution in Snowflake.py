CREATE OR REPLACE PROCEDURE handle_schema_evolution(
    source_table STRING,
    target_table STRING,
    action STRING  -- 'ADD', 'REMOVE', 'MODIFY'
)
RETURNS STRING
LANGUAGE SQL
AS
$$
DECLARE
    source_columns ARRAY;
    target_columns ARRAY;
    col_name VARCHAR;
    col_type VARCHAR;
    sql_stmt VARCHAR;
    new_columns ARRAY DEFAULT ARRAY_CONSTRUCT();
    missing_columns ARRAY DEFAULT ARRAY_CONSTRUCT();
BEGIN
    -- Get source table columns
    SELECT ARRAY_AGG(OBJECT_CONSTRUCT(
        'name', COLUMN_NAME,
        'type', DATA_TYPE,
        'nullable', IS_NULLABLE
    ))
    INTO source_columns
    FROM INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_NAME = UPPER(source_table)
    ORDER BY ORDINAL_POSITION;
    
    -- Get target table columns
    SELECT ARRAY_AGG(OBJECT_CONSTRUCT(
        'name', COLUMN_NAME,
        'type', DATA_TYPE,
        'nullable', IS_NULLABLE
    ))
    INTO target_columns
    FROM INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_NAME = UPPER(target_table)
    ORDER BY ORDINAL_POSITION;
    
    -- Find new columns in source
    FOR i IN 1 TO ARRAY_SIZE(source_columns) LOOP
        col_name := source_columns[i]:name;
        
        -- Check if column exists in target
        IF (SELECT COUNT(*) FROM TABLE(FLATTEN(target_columns))
            WHERE value:name = col_name) = 0 THEN
            
            new_columns := ARRAY_APPEND(new_columns, 
                source_columns[i]:name || ' ' || source_columns[i]:type);
        END IF;
    END LOOP;
    
    -- Handle based on action
    CASE (UPPER(action))
        WHEN 'ADD' THEN
            -- Add new columns to target
            FOR i IN 1 TO ARRAY_SIZE(new_columns) LOOP
                sql_stmt := 'ALTER TABLE ' || target_table || 
                           ' ADD COLUMN ' || new_columns[i];
                EXECUTE IMMEDIATE sql_stmt;
            END LOOP;
            
            RETURN 'Added ' || ARRAY_SIZE(new_columns) || ' columns';
            
        WHEN 'AUTO_MERGE' THEN
            -- Create new table with merged schema
            CREATE OR REPLACE TABLE target_table || '_NEW' AS
            SELECT * FROM source_table WHERE 1=0;
            
            -- Copy data with schema evolution
            INSERT INTO target_table || '_NEW'
            SELECT * FROM target_table;
            
            -- Swap tables
            ALTER TABLE target_table SWAP WITH target_table || '_NEW';
            DROP TABLE target_table || '_NEW';
            
            RETURN 'Auto-merged schema evolution completed';
            
        WHEN 'REPORT' THEN
            -- Return evolution report
            RETURN OBJECT_CONSTRUCT(
                'new_columns', new_columns,
                'missing_columns', missing_columns,
                'source_column_count', ARRAY_SIZE(source_columns),
                'target_column_count', ARRAY_SIZE(target_columns)
            );
    END CASE;
END;
$$;

-- Automated schema evolution with Snowpark
CREATE OR REPLACE PROCEDURE auto_schema_evolution(
    stage_location STRING,
    file_pattern STRING,
    target_table STRING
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
import json

def main(session: snowpark.Session, 
         stage_location: str,
         file_pattern: str,
         target_table: str):
    
    # Read sample to infer schema
    df = session.read \
        .option("INFER_SCHEMA", True) \
        .option("SAMPLE_SIZE", 5000) \
        .csv(f"@{stage_location}")
    
    new_schema = df.schema
    
    # Check if target exists
    try:
        target_df = session.table(target_table)
        current_schema = target_df.schema
        
        # Compare schemas
        current_cols = {field.name.upper(): field.datatype for field in current_schema.fields}
        new_cols = {field.name.upper(): field.datatype for field in new_schema.fields}
        
        # Find differences
        added_cols = set(new_cols.keys()) - set(current_cols.keys())
        removed_cols = set(current_cols.keys()) - set(new_cols.keys())
        
        if added_cols or removed_cols:
            # Create new version of table
            new_table_name = f"{target_table}_V{int(session.sql('SELECT UNIX_TIMESTAMP()').collect()[0][0])}"
            
            # Build CREATE TABLE with new schema
            create_sql = f"CREATE OR REPLACE TABLE {new_table_name} ("
            
            # Preserve existing columns, add new ones
            columns = []
            for field in new_schema.fields:
                col_def = f"{field.name} {field.datatype}"
                columns.append(col_def)
            
            create_sql += ", ".join(columns) + ")"
            session.sql(create_sql).collect()
            
            # Copy data with schema evolution
            copy_sql = f"""
                INSERT INTO {new_table_name}
                SELECT {', '.join([
                    col if col in new_cols 
                    else f"NULL AS {col}" if col in added_cols
                    else col
                    for col in new_cols.keys()
                ])}
                FROM {target_table}
            """
            session.sql(copy_sql).collect()
            
            # Swap tables
            session.sql(f"ALTER TABLE {target_table} SWAP WITH {new_table_name}")
            session.sql(f"DROP TABLE {new_table_name}")
            
            return f"Schema evolved. Added: {added_cols}, Removed: {removed_cols}"
        else:
            return "No schema changes detected"
            
    except Exception as e:
        # Table doesn't exist, create it
        df.write.mode("overwrite").save_as_table(target_table)
        return "Created new table with inferred schema"
$$;
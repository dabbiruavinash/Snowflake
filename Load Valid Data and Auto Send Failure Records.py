# Load Valid Data and Auto Send Failure Records

CREATE OR REPLACE PROCEDURE load_with_validation(
    stage_name STRING,
    file_pattern STRING,
    target_table STRING,
    error_table STRING,
    client_email STRING,
    validation_rules VARIANT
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
import json

def main(session: snowpark.Session, 
         stage_name: str,
         file_pattern: str,
         target_table: str,
         error_table: str,
         client_email: str,
         validation_rules: dict):
    
    # Create staging table
    staging_table = f"STG_{target_table}"
    
    # Copy data into staging
    copy_result = session.sql(f"""
        COPY INTO {staging_table}
        FROM @{stage_name}
        PATTERN = '{file_pattern}'
        FILE_FORMAT = (TYPE = 'CSV', SKIP_HEADER = 1)
        ON_ERROR = 'CONTINUE'
    """).collect()
    
    # Apply validation rules
    conditions = []
    for rule in validation_rules.get('rules', []):
        col = rule['column']
        rule_type = rule['type']
        
        if rule_type == 'NOT_NULL':
            conditions.append(f"{col} IS NOT NULL")
        elif rule_type == 'DATA_TYPE':
            conditions.append(f"TRY_CAST({col} AS {rule['data_type']}) IS NOT NULL")
        elif rule_type == 'RANGE':
            conditions.append(f"{col} BETWEEN {rule['min']} AND {rule['max']}")
        elif rule_type == 'PATTERN':
            conditions.append(f"REGEXP_LIKE({col}, '{rule['pattern']}')")
    
    where_clause = " AND ".join(conditions) if conditions else "1=1"
    
    # Split data into valid and invalid
    valid_data = session.table(staging_table).filter(where_clause)
    invalid_data = session.table(staging_table).filter(f"NOT ({where_clause})")
    
    # Add error reasons to invalid data
    invalid_with_reasons = invalid_data.with_column(
        "ERROR_REASON",
        build_error_reason_udf(invalid_data, validation_rules)
    )
    
    # Write valid data to target
    valid_data.write.mode("append").save_as_table(target_table)
    
    # Write invalid data to error table
    invalid_with_reasons.write.mode("append").save_as_table(error_table)
    
    # Send email notification
    invalid_count = invalid_with_reasons.count()
    if invalid_count > 0:
        # Generate error report
        error_summary = invalid_with_reasons.group_by("ERROR_REASON") \
            .agg(count("*").alias("ERROR_COUNT")) \
            .collect()
        
        # Send email
        session.sql(f"""
            CALL SYSTEM$SEND_EMAIL(
                'email_int',
                '{client_email}',
                'Data Load Validation Failures',
                CONCAT(
                    'Total records failed: {invalid_count}\n\n',
                    'Error Summary:\n',
                    '{json.dumps([dict(row) for row in error_summary], indent=2)}'
                )
            )
        """).collect()
    
    # Cleanup staging
    session.sql(f"DROP TABLE IF EXISTS {staging_table}")
    
    return f"Processed: Valid={valid_data.count()}, Invalid={invalid_count}"
$$;

-- Create UDF for error reason generation
CREATE OR REPLACE FUNCTION build_error_reason_udf(row OBJECT, rules VARIANT)
RETURNS STRING
LANGUAGE JAVASCRIPT
AS
$$
    let reasons = [];
    let rowData = JSON.parse(ROW);
    
    RULES.rules.forEach(rule => {
        let value = rowData[rule.column];
        
        switch(rule.type) {
            case 'NOT_NULL':
                if (value === null || value === '') {
                    reasons.push(`${rule.column} is null`);
                }
                break;
            case 'DATA_TYPE':
                try {
                    // Try conversion
                    if (rule.data_type.includes('INT')) {
                        if (isNaN(parseInt(value))) reasons.push(`${rule.column} invalid int`);
                    } else if (rule.data_type.includes('DATE')) {
                        if (isNaN(Date.parse(value))) reasons.push(`${rule.column} invalid date`);
                    }
                } catch(e) {
                    reasons.push(`${rule.column} type mismatch`);
                }
                break;
        }
    });
    
    return reasons.join('; ');
$$;

-- Usage
CALL load_with_validation(
    'DATA_STAGE',
    'data_.*\\.csv',
    'CUSTOMERS',
    'CUSTOMERS_ERRORS',
    'client@company.com',
    PARSE_JSON('{
        "rules": [
            {"column": "CUSTOMER_ID", "type": "NOT_NULL"},
            {"column": "EMAIL", "type": "PATTERN", "pattern": "^[^@]+@[^@]+\\.[^@]+$"},
            {"column": "AGE", "type": "RANGE", "min": "18", "max": "100"}
        ]
    }')
);
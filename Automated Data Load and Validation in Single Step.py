# Automated Data Load and Validation in Single Step

CREATE OR REPLACE PROCEDURE automated_load_validate(
    stage_name STRING,
    file_format_name STRING,
    target_schema STRING,
    table_prefix STRING
)
RETURNS TABLE (table_name VARCHAR, status VARCHAR, rows_loaded NUMBER, errors NUMBER)
LANGUAGE SQL
AS
$$
DECLARE
    file_record VARIANT;
    target_table VARCHAR;
    load_results VARIANT;
    validation_results VARIANT;
    result_row VARIANT;
    results_array ARRAY DEFAULT [];
BEGIN
    -- Process each file in stage
    FOR file_record IN (
        SELECT RELATIVE_PATH, 
               $1, $2, $3, $4, $5  -- Sample columns
        FROM @stage_name
        (FILE_FORMAT => file_format_name)
        SAMPLE (1000 ROWS)
    ) LOOP
        
        -- Extract table name from file
        target_table := table_prefix || '_' || 
                       SPLIT_PART(file_record['RELATIVE_PATH'], '/', -1);
        target_table := REPLACE(target_table, '.csv', '');
        
        -- Create table if not exists
        EXECUTE IMMEDIATE '
            CREATE TABLE IF NOT EXISTS ' || target_schema || '.' || target_table || ' (
                RAW_DATA VARIANT,
                LOAD_TIMESTAMP TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(),
                VALIDATION_STATUS VARCHAR,
                SOURCE_FILE VARCHAR
            )';
        
        -- Load data with validation
        load_results := (CALL VALIDATE_AND_LOAD(
            '@' || stage_name || '/' || file_record['RELATIVE_PATH'],
            target_schema || '.' || target_table,
            file_format_name
        ));
        
        -- Perform data quality checks
        validation_results := (CALL RUN_DATA_QUALITY_CHECKS(
            target_schema || '.' || target_table
        ));
        
        -- Build result row
        result_row := OBJECT_CONSTRUCT(
            'table_name', target_table,
            'status', IFF(load_results:errors = 0, 'SUCCESS', 'PARTIAL'),
            'rows_loaded', load_results:rows_loaded,
            'errors', load_results:errors,
            'quality_score', validation_results:score,
            'checks_passed', validation_results:passed,
            'checks_failed', validation_results:failed
        );
        
        results_array := ARRAY_APPEND(results_array, result_row);
        
        -- Send notification if errors
        IF load_results:errors > 0 THEN
            CALL SYSTEM$SEND_EMAIL(
                'alert_email',
                'data_team@company.com',
                'Data Load Issues - ' || target_table,
                CONCAT(
                    'File: ', file_record['RELATIVE_PATH'], '\n',
                    'Errors: ', load_results:errors, '\n',
                    'Please check error table for details.'
                )
            );
        END IF;
        
    END FOR;
    
    -- Return results
    RETURN SELECT 
        value:table_name::VARCHAR,
        value:status::VARCHAR,
        value:rows_loaded::NUMBER,
        value:errors::NUMBER
    FROM TABLE(FLATTEN(INPUT => results_array));
END;
$$;

-- Supporting validation procedure
CREATE OR REPLACE PROCEDURE VALIDATE_AND_LOAD(
    file_path STRING,
    target_table STRING,
    file_format STRING
)
RETURNS VARIANT
LANGUAGE SQL
AS
$$
DECLARE
    copy_result VARIANT;
    error_count NUMBER;
BEGIN
    -- Copy with error tracking
    COPY INTO target_table
    FROM file_path
    FILE_FORMAT = (FORMAT_NAME = file_format)
    ON_ERROR = 'CONTINUE';
    
    -- Get copy results
    SELECT * INTO copy_result
    FROM TABLE(VALIDATE(target_table, JOB_ID => LAST_QUERY_ID()));
    
    -- Extract error count
    error_count := (SELECT COUNT(*) 
                   FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))
                   WHERE "status" = 'Loaded');
    
    RETURN OBJECT_CONSTRUCT(
        'rows_loaded', error_count,
        'errors', copy_result:error_count,
        'first_error', copy_result:first_error
    );
END;
$$;
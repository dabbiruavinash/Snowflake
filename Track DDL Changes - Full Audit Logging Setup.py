-- Create audit database and schema
CREATE OR REPLACE DATABASE AUDIT_DB;
CREATE OR REPLACE SCHEMA AUDIT_DB.AUDIT_SCHEMA;

-- Create DDL audit table
CREATE OR REPLACE TABLE AUDIT_DB.AUDIT_SCHEMA.DDL_AUDIT_LOG (
    EVENT_TIMESTAMP TIMESTAMP_LTZ,
    EVENT_ID NUMBER,
    EVENT_TYPE VARCHAR,
    DATABASE_NAME VARCHAR,
    SCHEMA_NAME VARCHAR,
    OBJECT_NAME VARCHAR,
    OBJECT_TYPE VARCHAR,
    OPERATION VARCHAR,
    USER_NAME VARCHAR,
    USER_ROLE VARCHAR,
    CLIENT_IP VARCHAR,
    SQL_TEXT VARCHAR,
    TAGS VARIANT,
    RECORD_TIMESTAMP TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Enable DDL tracking at account level
CREATE OR REPLACE EVENT TABLE AUDIT_DB.AUDIT_SCHEMA.DDL_EVENTS;

ALTER ACCOUNT SET EVENT_TABLE = AUDIT_DB.AUDIT_SCHEMA.DDL_EVENTS;

-- Create procedure to process and enrich DDL events
CREATE OR REPLACE PROCEDURE process_ddl_audit()
RETURNS STRING
LANGUAGE SQL
AS
$$
DECLARE
    row_count INTEGER;
BEGIN
    -- Move events from event table to audit log
    INSERT INTO AUDIT_DB.AUDIT_SCHEMA.DDL_AUDIT_LOG
    SELECT 
        TIMESTAMP AS EVENT_TIMESTAMP,
        EVENT_ID,
        EVENT_TYPE,
        DATABASE_NAME,
        SCHEMA_NAME,
        OBJECT_NAME,
        OBJECT_TYPE,
        OPERATION,
        USER_NAME,
        ROLE_NAME AS USER_ROLE,
        CLIENT_IP,
        SQL_TEXT,
        TAGS,
        CURRENT_TIMESTAMP()
    FROM TABLE(INFORMATION_SCHEMA.EVENT_TABLE(
        START_TIMESTAMP => DATEADD(hour, -24, CURRENT_TIMESTAMP()),
        END_TIMESTAMP => CURRENT_TIMESTAMP()
    ))
    WHERE EVENT_TYPE IN (
        'CREATE_TABLE', 'ALTER_TABLE', 'DROP_TABLE',
        'CREATE_VIEW', 'ALTER_VIEW', 'DROP_VIEW',
        'CREATE_PROCEDURE', 'ALTER_PROCEDURE', 'DROP_PROCEDURE'
    );
    
    GET DIAGNOSTICS row_count = ROW_COUNT;
    
    -- Clear processed events (optional)
    -- ALTER EVENT TABLE AUDIT_DB.AUDIT_SCHEMA.DDL_EVENTS CLEAR;
    
    RETURN 'Processed ' || row_count || ' DDL events';
END;
$$;

-- Create alert for critical DDL changes
CREATE OR REPLACE ALERT critical_ddl_alert
    WAREHOUSE = COMPUTE_WH
    SCHEDULE = '5 MINUTE'
    IF (EXISTS (
        SELECT 1 FROM AUDIT_DB.AUDIT_SCHEMA.DDL_AUDIT_LOG
        WHERE OPERATION IN ('DROP', 'ALTER')
        AND RECORD_TIMESTAMP > DATEADD(minute, -5, CURRENT_TIMESTAMP())
        AND USER_NAME NOT IN ('SYSADMIN', 'SECURITYADMIN')
    ))
    THEN
        CALL SYSTEM$SEND_EMAIL(
            'my_email_integration',
            'admin@company.com',
            'Critical DDL Alert',
            'Unauthorized DDL operations detected. Check DDL_AUDIT_LOG table.'
        );

-- Schedule the audit processing
CREATE OR REPLACE TASK process_audit_task
    WAREHOUSE = COMPUTE_WH
    SCHEDULE = '15 MINUTE'
AS
    CALL process_ddl_audit();

ALTER TASK process_audit_task RESUME;
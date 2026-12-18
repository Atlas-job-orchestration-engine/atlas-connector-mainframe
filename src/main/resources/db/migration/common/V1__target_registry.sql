-- Target Configuration Registry stored durably in PostgreSQL.
-- Maps immutable (tenant_id, target_ref, target_version) references to target LPAR and mainframe JCL dataset (jcl_dsn).

CREATE TABLE target_configuration (
    schema_version          INT NOT NULL DEFAULT 1,
    tenant_id               TEXT NOT NULL,
    application_id          TEXT NOT NULL,
    target_ref              TEXT NOT NULL,
    target_version          INT NOT NULL,
    connector_type          TEXT NOT NULL,
    job_type                TEXT NOT NULL,
    job_definition_version  INT NOT NULL DEFAULT 1,
    integration_strategy    TEXT NOT NULL DEFAULT 'AGENT',
    credential_ref          TEXT NOT NULL,
    lpar_id                 TEXT NOT NULL,
    system_ref              TEXT NOT NULL DEFAULT 'TK5',
    lpar_ref                TEXT NOT NULL,
    jcl_dsn                 TEXT NOT NULL,
    parameter_schema_ref    TEXT NOT NULL DEFAULT 'mainframe-params-v1',
    allowed_parameter_keys  TEXT NOT NULL DEFAULT '',
    required_parameter_keys TEXT NOT NULL DEFAULT '',
    observation_policy_ref  TEXT NOT NULL DEFAULT 'mainframe-monitor-v1',
    exit_criteria_ref       TEXT NOT NULL DEFAULT 'default-exit-v1',
    cancellation_supported  BOOLEAN NOT NULL DEFAULT TRUE,
    max_parameters_bytes    INT NOT NULL DEFAULT 8192,
    active                  BOOLEAN NOT NULL DEFAULT TRUE,
    seeded_default          BOOLEAN NOT NULL DEFAULT FALSE,
    created_at              TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at              TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (tenant_id, target_ref, target_version)
);

CREATE INDEX ix_target_configuration_active
    ON target_configuration (tenant_id, target_ref, target_version, active);

INSERT INTO target_configuration (
    schema_version, tenant_id, application_id, target_ref, target_version,
    connector_type, job_type, job_definition_version, integration_strategy,
    credential_ref, lpar_id, system_ref, lpar_ref, jcl_dsn,
    parameter_schema_ref, allowed_parameter_keys, required_parameter_keys,
    observation_policy_ref, exit_criteria_ref, cancellation_supported,
    max_parameters_bytes, active, seeded_default
) VALUES
(
    1, 'finance', 'reconciliation', 'finance-mainframe-test', 3,
    'MAINFRAME', 'JCL_BATCH_JOB', 1, 'AGENT',
    'finance-mainframe-credential', 'prod', 'TK5', 'LPAR-01', 'HERC01.TEST.CNTL(HELLO)',
    'mainframe-params-v1', '', '',
    'mainframe-monitor-v1', 'finance-exit-v1', TRUE,
    8192, TRUE, TRUE
),
(
    1, 'finance', 'reconciliation', 'finance-mainframe-uat', 1,
    'MAINFRAME', 'JCL_BATCH_JOB', 1, 'AGENT',
    'finance-uat-credential', 'uat', 'TK5', 'LPAR-02', 'HERC01.TEST.CNTL(HELLO)',
    'mainframe-params-v1', '', '',
    'mainframe-monitor-v1', 'finance-exit-v1', TRUE,
    8192, TRUE, TRUE
),
(
    1, 'finance', 'reconciliation', 'finance-mainframe-batch', 1,
    'MAINFRAME', 'JCL_BATCH_JOB', 1, 'AGENT',
    'finance-batch-credential', 'batch', 'TK5', 'LPAR-03', 'HERC01.TEST.CNTL(HELLO)',
    'mainframe-params-v1', '', '',
    'mainframe-monitor-v1', 'finance-exit-v1', TRUE,
    8192, TRUE, TRUE
),
(
    1, 'finance', 'reconciliation', 'zxp-cobhello', 1,
    'MAINFRAME', 'JCL_BATCH_JOB', 1, 'AGENT',
    'zos-agent-cred', 'zos', 'IBMZXP', 'LPAR-ZOS', 'ZXP.PUBLIC.JCL(COBHELLO)',
    'mainframe-params-v1', '', '',
    'mainframe-monitor-v1', 'finance-exit-v1', FALSE,
    8192, TRUE, TRUE
);

CREATE TABLE lpar_connection (
    lpar_id             TEXT PRIMARY KEY,
    lpar_name           TEXT NOT NULL,
    sid                 TEXT NOT NULL,
    agent_url           TEXT NOT NULL,
    agent_type          TEXT NOT NULL,
    auth_mode           TEXT NOT NULL,
    client_cert_ref     TEXT NOT NULL,
    ca_trust_ref        TEXT NOT NULL,
    connect_timeout_ms  INT NOT NULL DEFAULT 5000,
    request_timeout_ms  INT NOT NULL DEFAULT 15000,
    active              BOOLEAN NOT NULL DEFAULT TRUE,
    created_at          TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE target_configuration (
    tenant_id               TEXT NOT NULL,
    application_id          TEXT NOT NULL,
    target_ref              TEXT NOT NULL,
    target_version          INT NOT NULL,
    job_definition_version  INT NOT NULL,
    lpar_id                 TEXT NOT NULL REFERENCES lpar_connection(lpar_id),
    system_ref              TEXT NOT NULL,
    jcl_dsn                 TEXT NOT NULL,
    max_allowed_rc          INT NOT NULL DEFAULT 0,
    active                  BOOLEAN NOT NULL DEFAULT TRUE,
    created_at              TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at              TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (tenant_id, target_ref, target_version)
);

CREATE INDEX ix_target_configuration_active
    ON target_configuration (tenant_id, target_ref, target_version, active);

CREATE ROLE atlas_ro WITH LOGIN PASSWORD 'atlas_ro_dev_only';
GRANT CONNECT ON DATABASE atlas_mainframe TO atlas_ro;
GRANT USAGE ON SCHEMA public TO atlas_ro;
GRANT SELECT ON lpar_connection, target_configuration TO atlas_ro;
REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON lpar_connection, target_configuration FROM atlas_ro;

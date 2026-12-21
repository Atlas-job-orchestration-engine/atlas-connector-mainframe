INSERT INTO lpar_connection (
    lpar_id, lpar_name, sid, agent_url, agent_type, auth_mode,
    client_cert_ref, ca_trust_ref, connect_timeout_ms, request_timeout_ms, active
) VALUES (
    't001',
    'T001',
    'PRD1',
    'https://127.0.0.1:8443',
    'HERCULES_AGENT',
    'MTLS',
    'vault://secret/data/mainframe/lpars/t001/connector-mtls',
    'vault://secret/data/mainframe/lpars/t001/connector-mtls',
    5000,
    15000,
    TRUE
);

INSERT INTO target_configuration (
    tenant_id, application_id, target_ref, target_version,
    job_definition_version, lpar_id, system_ref, jcl_dsn, max_allowed_rc, active
) VALUES (
    'finance',
    'reconciliation',
    't001-prdtest1',
    1,
    1,
    't001',
    'TK5',
    'HERC01.TEST.CNTL(PRDTEST1)',
    0,
    TRUE
);

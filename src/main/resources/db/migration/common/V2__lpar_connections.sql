-- Minimal LPAR connection registry stored in PostgreSQL.
-- Stores only the connection endpoint needed to reach each LPAR agent (no usernames or passwords).

CREATE TABLE lpar_connection (
    lpar_id     TEXT PRIMARY KEY,
    lpar_name   TEXT NOT NULL,
    sid         TEXT NOT NULL,
    agent_url   TEXT NOT NULL,
    auth_mode   TEXT NOT NULL DEFAULT 'BASIC',
    active      BOOLEAN NOT NULL DEFAULT TRUE,
    created_at  TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at  TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO lpar_connection (lpar_id, lpar_name, sid, agent_url, auth_mode, active) VALUES
    ('prod',  'PROD',  'PRD1', 'http://127.0.0.1:8080', 'BASIC', TRUE),
    ('uat',   'UAT',   'UAT1', 'http://127.0.0.1:8081', 'BASIC', TRUE),
    ('batch', 'BATCH', 'BAT1', 'http://127.0.0.1:8082', 'BASIC', TRUE),
    ('zos',   'IBMZXP','ZXPL', 'http://204.90.115.200:8090', 'ZOS_AGENT', TRUE);

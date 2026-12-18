-- Minimal LPAR connection registry stored in PostgreSQL (read-only for connector).
-- Stores only the connection endpoint needed to reach each LPAR agent (no usernames or passwords).

CREATE TABLE lpar_connection (
    lpar_id     TEXT PRIMARY KEY,
    lpar_name   TEXT NOT NULL,
    sid         TEXT NOT NULL,
    agent_url   TEXT NOT NULL,
    auth_mode   TEXT NOT NULL DEFAULT 'ZOS_AGENT',
    active      BOOLEAN NOT NULL DEFAULT TRUE,
    created_at  TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at  TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO lpar_connection (lpar_id, lpar_name, sid, agent_url, auth_mode, active) VALUES
    ('zos', 'IBMZXP', 'ZXPL', 'http://204.90.115.200:8090', 'ZOS_AGENT', TRUE);

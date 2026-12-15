-- Atlas Mainframe Connector Durable State Schema (v1.0)
-- Portable across PostgreSQL 16+ and H2 (MODE=PostgreSQL) test databases.

CREATE TABLE command_inbox (
    tenant_id            TEXT NOT NULL,
    event_id             TEXT NOT NULL,
    event_type           TEXT NOT NULL,
    payload_fingerprint  TEXT NOT NULL,
    kafka_topic          TEXT NOT NULL,
    kafka_partition      INT NOT NULL,
    kafka_offset         BIGINT NOT NULL,
    received_at          TIMESTAMP WITH TIME ZONE NOT NULL,
    processing_status    TEXT NOT NULL,
    rejection_reason     TEXT,
    raw_redacted_payload TEXT,
    PRIMARY KEY (tenant_id, event_id)
);

CREATE INDEX ix_command_inbox_status_time ON command_inbox (processing_status, received_at);

CREATE TABLE submission_intent (
    intent_id                 UUID PRIMARY KEY,
    tenant_id                 TEXT NOT NULL,
    application_id            TEXT NOT NULL,
    workflow_run_id           TEXT NOT NULL,
    node_id                   TEXT NOT NULL,
    job_run_id                TEXT NOT NULL,
    attempt_id                TEXT NOT NULL,
    attempt_number            INT NOT NULL,
    idempotency_key           TEXT NOT NULL,
    request_event_id          TEXT NOT NULL,
    connector_type            TEXT NOT NULL,
    job_type                  TEXT NOT NULL,
    target_ref                TEXT NOT NULL,
    target_version            INT NOT NULL,
    job_definition_version    INT NOT NULL,
    correlation_id            TEXT NOT NULL,
    causation_id              TEXT,
    effective_priority        TEXT NOT NULL,
    submission_deadline_at    TIMESTAMP WITH TIME ZONE NOT NULL,
    request_payload           TEXT NOT NULL,
    native_execution_id       TEXT,
    internal_processing_state TEXT NOT NULL,
    execution_status          TEXT NOT NULL,
    observation_sequence      BIGINT NOT NULL DEFAULT 0,
    lease_owner               TEXT,
    lease_expires_at          TIMESTAMP WITH TIME ZONE,
    fencing_token             BIGINT NOT NULL DEFAULT 0,
    started_at                TIMESTAMP WITH TIME ZONE,
    ended_at                  TIMESTAMP WITH TIME ZONE,
    cancel_requested          BOOLEAN NOT NULL DEFAULT FALSE,
    cancel_control_request_id TEXT,
    created_at                TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at                TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT uq_submission_intent_attempt UNIQUE (tenant_id, job_run_id, attempt_id),
    CONSTRAINT uq_submission_intent_idemp UNIQUE (tenant_id, idempotency_key),
    CONSTRAINT uq_submission_intent_native UNIQUE (native_execution_id)
);

CREATE INDEX ix_submission_pending ON submission_intent (internal_processing_state, submission_deadline_at, created_at);
CREATE INDEX ix_submission_lease ON submission_intent (internal_processing_state, lease_expires_at);
CREATE INDEX ix_submission_active ON submission_intent (execution_status, updated_at);

CREATE TABLE observation_cursor (
    tenant_id                 TEXT NOT NULL,
    attempt_id                TEXT NOT NULL,
    native_execution_id       TEXT,
    native_event_id           TEXT,
    native_source_version     BIGINT NOT NULL DEFAULT 0,
    native_observed_at        TIMESTAMP WITH TIME ZONE,
    last_native_status        TEXT,
    last_execution_status     TEXT NOT NULL,
    last_evidence             TEXT,
    last_observation_sequence BIGINT NOT NULL,
    conflict_audit_count      INT NOT NULL DEFAULT 0,
    last_conflict_note        TEXT,
    updated_at                TIMESTAMP WITH TIME ZONE NOT NULL,
    PRIMARY KEY (tenant_id, attempt_id)
);

CREATE TABLE observation_audit (
    audit_id            UUID PRIMARY KEY,
    tenant_id           TEXT NOT NULL,
    attempt_id          TEXT NOT NULL,
    native_execution_id TEXT,
    reason              TEXT NOT NULL,
    raw_evidence        TEXT NOT NULL,
    recorded_at         TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE INDEX ix_observation_audit_attempt ON observation_audit (tenant_id, attempt_id, recorded_at);

CREATE TABLE connector_outbox (
    outbox_id            UUID PRIMARY KEY,
    tenant_id            TEXT NOT NULL,
    event_id             TEXT NOT NULL,
    attempt_id           TEXT NOT NULL,
    observation_sequence BIGINT NOT NULL,
    destination_topic    TEXT NOT NULL,
    message_key          TEXT NOT NULL,
    message_payload      TEXT NOT NULL,
    publish_status       TEXT NOT NULL,
    publish_attempts     INT NOT NULL DEFAULT 0,
    next_retry_at        TIMESTAMP WITH TIME ZONE NOT NULL,
    lease_owner          TEXT,
    lease_expires_at     TIMESTAMP WITH TIME ZONE,
    last_error           TEXT,
    created_at           TIMESTAMP WITH TIME ZONE NOT NULL,
    published_at         TIMESTAMP WITH TIME ZONE,
    CONSTRAINT uq_outbox_event_id UNIQUE (event_id),
    CONSTRAINT uq_outbox_attempt_seq UNIQUE (tenant_id, attempt_id, observation_sequence)
);

CREATE INDEX ix_outbox_dispatch ON connector_outbox (publish_status, next_retry_at, created_at);
CREATE INDEX ix_outbox_lease ON connector_outbox (publish_status, lease_expires_at);

CREATE TABLE control_inbox (
    tenant_id           TEXT NOT NULL,
    event_id            TEXT NOT NULL,
    control_request_id  TEXT NOT NULL,
    job_run_id          TEXT NOT NULL,
    attempt_id          TEXT NOT NULL,
    control_action      TEXT NOT NULL,
    native_execution_id TEXT,
    target_ref          TEXT NOT NULL,
    target_version      INT NOT NULL,
    correlation_id      TEXT NOT NULL,
    reason              TEXT,
    request_payload     TEXT NOT NULL,
    processing_status   TEXT NOT NULL,
    rejection_reason    TEXT,
    received_at         TIMESTAMP WITH TIME ZONE NOT NULL,
    processed_at        TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (tenant_id, event_id),
    CONSTRAINT uq_control_req_id UNIQUE (tenant_id, control_request_id)
);

CREATE INDEX ix_control_inbox_attempt ON control_inbox (tenant_id, attempt_id, processing_status, received_at);

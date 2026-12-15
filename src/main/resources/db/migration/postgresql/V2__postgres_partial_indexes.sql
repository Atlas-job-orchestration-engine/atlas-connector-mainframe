-- PostgreSQL-specific filtered partial indexes for high-throughput recovery & outbox claiming

CREATE INDEX ix_pg_submission_pending_only
    ON submission_intent (submission_deadline_at, created_at)
    WHERE internal_processing_state = 'PENDING_DISPATCH';

CREATE INDEX ix_pg_submission_claimed_lease
    ON submission_intent (lease_expires_at)
    WHERE internal_processing_state = 'CLAIMED';

CREATE INDEX ix_pg_outbox_pending_only
    ON connector_outbox (next_retry_at, created_at)
    WHERE publish_status = 'PENDING';

CREATE INDEX ix_pg_outbox_claimed_lease
    ON connector_outbox (lease_expires_at)
    WHERE publish_status = 'CLAIMED';

CREATE INDEX ix_pg_control_deferred
    ON control_inbox (tenant_id, attempt_id, received_at)
    WHERE processing_status = 'DEFERRED_NO_INTENT';

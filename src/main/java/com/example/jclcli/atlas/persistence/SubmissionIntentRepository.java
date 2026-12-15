package com.example.jclcli.atlas.persistence;

import com.example.jclcli.atlas.contract.ExecutionStatus;
import com.example.jclcli.atlas.port.SubmissionIntent;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class SubmissionIntentRepository {

    public record SubmissionIntentRecord(
            UUID intentId,
            String tenantId,
            String applicationId,
            String workflowRunId,
            String nodeId,
            String jobRunId,
            String attemptId,
            int attemptNumber,
            String idempotencyKey,
            String requestEventId,
            String connectorType,
            String jobType,
            String targetRef,
            int targetVersion,
            int jobDefinitionVersion,
            String correlationId,
            String causationId,
            String effectivePriority,
            Instant submissionDeadlineAt,
            String requestPayload,
            String nativeExecutionId,
            String internalProcessingState,
            ExecutionStatus executionStatus,
            long observationSequence,
            String leaseOwner,
            Instant leaseExpiresAt,
            long fencingToken,
            Instant startedAt,
            Instant endedAt,
            boolean cancelRequested,
            String cancelControlRequestId,
            Instant createdAt,
            Instant updatedAt
    ) {
        public SubmissionIntent toPortIntent() {
            return new SubmissionIntent(
                    intentId, tenantId, applicationId, workflowRunId, nodeId,
                    jobRunId, attemptId, attemptNumber, idempotencyKey, targetRef,
                    targetVersion, correlationId, nativeExecutionId, executionStatus,
                    internalProcessingState, startedAt);
        }
    }

    private static final RowMapper<SubmissionIntentRecord> ROW_MAPPER = (rs, n) -> new SubmissionIntentRecord(
            rs.getObject("intent_id", UUID.class),
            rs.getString("tenant_id"),
            rs.getString("application_id"),
            rs.getString("workflow_run_id"),
            rs.getString("node_id"),
            rs.getString("job_run_id"),
            rs.getString("attempt_id"),
            rs.getInt("attempt_number"),
            rs.getString("idempotency_key"),
            rs.getString("request_event_id"),
            rs.getString("connector_type"),
            rs.getString("job_type"),
            rs.getString("target_ref"),
            rs.getInt("target_version"),
            rs.getInt("job_definition_version"),
            rs.getString("correlation_id"),
            rs.getString("causation_id"),
            rs.getString("effective_priority"),
            toInstant(rs.getTimestamp("submission_deadline_at")),
            rs.getString("request_payload"),
            rs.getString("native_execution_id"),
            rs.getString("internal_processing_state"),
            ExecutionStatus.valueOf(rs.getString("execution_status")),
            rs.getLong("observation_sequence"),
            rs.getString("lease_owner"),
            toInstant(rs.getTimestamp("lease_expires_at")),
            rs.getLong("fencing_token"),
            toInstant(rs.getTimestamp("started_at")),
            toInstant(rs.getTimestamp("ended_at")),
            rs.getBoolean("cancel_requested"),
            rs.getString("cancel_control_request_id"),
            toInstant(rs.getTimestamp("created_at")),
            toInstant(rs.getTimestamp("updated_at")));

    private static final String BASE_SELECT = """
            SELECT intent_id, tenant_id, application_id, workflow_run_id, node_id, job_run_id,
                   attempt_id, attempt_number, idempotency_key, request_event_id, connector_type,
                   job_type, target_ref, target_version, job_definition_version, correlation_id,
                   causation_id, effective_priority, submission_deadline_at, request_payload,
                   native_execution_id, internal_processing_state, execution_status,
                   observation_sequence, lease_owner, lease_expires_at, fencing_token,
                   started_at, ended_at, cancel_requested, cancel_control_request_id,
                   created_at, updated_at
            FROM submission_intent
            """;

    private final JdbcTemplate jdbc;

    public SubmissionIntentRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void insertIntent(SubmissionIntentRecord row) {
        jdbc.update("""
                INSERT INTO submission_intent (
                    intent_id, tenant_id, application_id, workflow_run_id, node_id, job_run_id,
                    attempt_id, attempt_number, idempotency_key, request_event_id, connector_type,
                    job_type, target_ref, target_version, job_definition_version, correlation_id,
                    causation_id, effective_priority, submission_deadline_at, request_payload,
                    native_execution_id, internal_processing_state, execution_status,
                    observation_sequence, lease_owner, lease_expires_at, fencing_token,
                    started_at, ended_at, cancel_requested, cancel_control_request_id,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                row.intentId(),
                row.tenantId(),
                row.applicationId(),
                row.workflowRunId(),
                row.nodeId(),
                row.jobRunId(),
                row.attemptId(),
                row.attemptNumber(),
                row.idempotencyKey(),
                row.requestEventId(),
                row.connectorType(),
                row.jobType(),
                row.targetRef(),
                row.targetVersion(),
                row.jobDefinitionVersion(),
                row.correlationId(),
                row.causationId(),
                row.effectivePriority(),
                Timestamp.from(row.submissionDeadlineAt()),
                row.requestPayload(),
                row.nativeExecutionId(),
                row.internalProcessingState(),
                row.executionStatus().name(),
                row.observationSequence(),
                row.leaseOwner(),
                toTimestamp(row.leaseExpiresAt()),
                row.fencingToken(),
                toTimestamp(row.startedAt()),
                toTimestamp(row.endedAt()),
                row.cancelRequested(),
                row.cancelControlRequestId(),
                Timestamp.from(row.createdAt()),
                Timestamp.from(row.updatedAt()));
    }

    public Optional<SubmissionIntentRecord> findByTenantAndAttempt(String tenantId, String jobRunId, String attemptId) {
        List<SubmissionIntentRecord> rows = jdbc.query(
                BASE_SELECT + " WHERE tenant_id = ? AND job_run_id = ? AND attempt_id = ?",
                ROW_MAPPER, tenantId, jobRunId, attemptId);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    public Optional<SubmissionIntentRecord> findByTenantAndAttemptId(String tenantId, String attemptId) {
        List<SubmissionIntentRecord> rows = jdbc.query(
                BASE_SELECT + " WHERE tenant_id = ? AND attempt_id = ?",
                ROW_MAPPER, tenantId, attemptId);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    public Optional<SubmissionIntentRecord> findByTenantAndIdempotencyKey(String tenantId, String idempotencyKey) {
        List<SubmissionIntentRecord> rows = jdbc.query(
                BASE_SELECT + " WHERE tenant_id = ? AND idempotency_key = ?",
                ROW_MAPPER, tenantId, idempotencyKey);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    public Optional<SubmissionIntentRecord> findByNativeExecutionId(String nativeExecutionId) {
        if (nativeExecutionId == null || nativeExecutionId.isBlank()) {
            return Optional.empty();
        }
        List<SubmissionIntentRecord> rows = jdbc.query(
                BASE_SELECT + " WHERE native_execution_id = ?",
                ROW_MAPPER, nativeExecutionId);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    public Optional<SubmissionIntentRecord> findByNativeTrackingSuffix(String lparId, String trackingId) {
        if (lparId == null || lparId.isBlank() || trackingId == null || trackingId.isBlank()) {
            return Optional.empty();
        }
        String pattern = "%:" + lparId + ":%:" + trackingId;
        List<SubmissionIntentRecord> rows = jdbc.query(
                BASE_SELECT + " WHERE native_execution_id LIKE ? ORDER BY created_at DESC",
                ROW_MAPPER, pattern);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    public Optional<SubmissionIntentRecord> findByIntentId(UUID intentId) {
        List<SubmissionIntentRecord> rows = jdbc.query(
                BASE_SELECT + " WHERE intent_id = ?",
                ROW_MAPPER, intentId);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    public List<SubmissionIntentRecord> claimPendingIntents(
            String leaseOwner,
            Instant leaseUntil,
            Instant now,
            int limit) {
        int candidateLimit = Math.min(Math.max(limit * 4, limit + 8), 200);
        List<SubmissionIntentRecord> candidates = jdbc.query(
                BASE_SELECT + """
                        WHERE internal_processing_state = 'PENDING_DISPATCH'
                          AND submission_deadline_at > ?
                          AND cancel_requested = FALSE
                        ORDER BY created_at, intent_id
                        LIMIT ?
                        """,
                ROW_MAPPER, Timestamp.from(now), candidateLimit);

        java.util.List<SubmissionIntentRecord> claimed = new java.util.ArrayList<>();
        for (SubmissionIntentRecord c : candidates) {
            if (claimed.size() >= limit) {
                break;
            }
            int updated = jdbc.update("""
                    UPDATE submission_intent
                    SET internal_processing_state = 'CLAIMED',
                        lease_owner = ?,
                        lease_expires_at = ?,
                        fencing_token = fencing_token + 1,
                        updated_at = ?
                    WHERE intent_id = ?
                      AND internal_processing_state = 'PENDING_DISPATCH'
                      AND cancel_requested = FALSE
                      AND fencing_token = ?
                    """,
                    leaseOwner,
                    Timestamp.from(leaseUntil),
                    Timestamp.from(now),
                    c.intentId(),
                    c.fencingToken());
            if (updated == 1) {
                findByIntentId(c.intentId()).ifPresent(claimed::add);
            }
        }
        return claimed;
    }

    public List<SubmissionIntentRecord> claimExpiredPendingDeadlines(Instant now, int limit) {
        List<SubmissionIntentRecord> candidates = jdbc.query(
                BASE_SELECT + """
                        WHERE internal_processing_state = 'PENDING_DISPATCH'
                          AND submission_deadline_at <= ?
                        ORDER BY created_at
                        LIMIT ?
                        """,
                ROW_MAPPER, Timestamp.from(now), limit);
        java.util.List<SubmissionIntentRecord> claimed = new java.util.ArrayList<>();
        for (SubmissionIntentRecord c : candidates) {
            long nextSeq = c.observationSequence() + 1;
            int updated = jdbc.update("""
                    UPDATE submission_intent
                    SET internal_processing_state = 'REJECTED',
                        execution_status = 'FAILED',
                        observation_sequence = ?,
                        fencing_token = fencing_token + 1,
                        ended_at = ?,
                        updated_at = ?
                    WHERE intent_id = ?
                      AND internal_processing_state = 'PENDING_DISPATCH'
                      AND fencing_token = ?
                    """,
                    nextSeq,
                    Timestamp.from(now),
                    Timestamp.from(now),
                    c.intentId(),
                    c.fencingToken());
            if (updated == 1) {
                findByIntentId(c.intentId()).ifPresent(claimed::add);
            }
        }
        return claimed;
    }

    public boolean recordSubmissionOutcomeWithFencing(
            UUID intentId,
            long expectedFencingToken,
            String newInternalState,
            ExecutionStatus newStatus,
            String nativeExecutionId,
            Instant startedAt,
            long nextObservationSequence,
            Instant now) {
        int updated = jdbc.update("""
                UPDATE submission_intent
                SET internal_processing_state = ?,
                    execution_status = ?,
                    native_execution_id = COALESCE(?, native_execution_id),
                    started_at = COALESCE(?, started_at),
                    observation_sequence = ?,
                    lease_owner = NULL,
                    lease_expires_at = NULL,
                    fencing_token = fencing_token + 1,
                    updated_at = ?
                WHERE intent_id = ?
                  AND fencing_token = ?
                """,
                newInternalState,
                newStatus.name(),
                nativeExecutionId,
                toTimestamp(startedAt),
                nextObservationSequence,
                Timestamp.from(now),
                intentId,
                expectedFencingToken);
        return updated == 1;
    }

    public List<SubmissionIntentRecord> fenceAndMarkExpiredClaimedLeases(Instant now, int limit) {
        List<SubmissionIntentRecord> expired = jdbc.query(
                BASE_SELECT + """
                        WHERE internal_processing_state = 'CLAIMED'
                          AND lease_expires_at < ?
                        ORDER BY lease_expires_at
                        LIMIT ?
                        """,
                ROW_MAPPER, Timestamp.from(now), limit);
        java.util.List<SubmissionIntentRecord> marked = new java.util.ArrayList<>();
        for (SubmissionIntentRecord row : expired) {
            long nextSeq = row.observationSequence() + 1;
            int updated = jdbc.update("""
                    UPDATE submission_intent
                    SET internal_processing_state = 'UNCERTAIN',
                        execution_status = 'UNKNOWN',
                        observation_sequence = ?,
                        lease_owner = NULL,
                        lease_expires_at = NULL,
                        fencing_token = fencing_token + 1,
                        updated_at = ?
                    WHERE intent_id = ?
                      AND internal_processing_state = 'CLAIMED'
                      AND fencing_token = ?
                    """,
                    nextSeq,
                    Timestamp.from(now),
                    row.intentId(),
                    row.fencingToken());
            if (updated == 1) {
                findByIntentId(row.intentId()).ifPresent(marked::add);
            }
        }
        return marked;
    }

    public List<SubmissionIntentRecord> findActiveMonitoringCandidates(int limit) {
        return jdbc.query(
                BASE_SELECT + """
                        WHERE internal_processing_state IN ('DISPATCHED', 'UNCERTAIN', 'CANCEL_REQUESTED')
                          AND execution_status IN ('SUBMITTED', 'QUEUED', 'RUNNING', 'UNKNOWN')
                        ORDER BY updated_at
                        LIMIT ?
                        """,
                ROW_MAPPER, limit);
    }

    public Optional<SubmissionIntentRecord> cancelPendingBeforeDispatch(
            UUID intentId,
            long expectedFence,
            String controlRequestId,
            Instant now) {
        int updated = jdbc.update("""
                UPDATE submission_intent
                SET internal_processing_state = 'TERMINAL',
                    execution_status = 'CANCELLED',
                    cancel_requested = TRUE,
                    cancel_control_request_id = COALESCE(cancel_control_request_id, ?),
                    observation_sequence = observation_sequence + 1,
                    ended_at = ?,
                    fencing_token = fencing_token + 1,
                    updated_at = ?
                WHERE intent_id = ?
                  AND internal_processing_state = 'PENDING_DISPATCH'
                  AND fencing_token = ?
                """,
                controlRequestId,
                Timestamp.from(now),
                Timestamp.from(now),
                intentId,
                expectedFence);
        return updated == 1 ? findByIntentId(intentId) : Optional.empty();
    }

    public void markCancelRequested(String tenantId, String attemptId, String controlRequestId, Instant now) {
        jdbc.update("""
                UPDATE submission_intent
                SET cancel_requested = TRUE,
                    cancel_control_request_id = COALESCE(cancel_control_request_id, ?),
                    internal_processing_state = CASE
                        WHEN internal_processing_state = 'DISPATCHED' THEN 'CANCEL_REQUESTED'
                        ELSE internal_processing_state
                    END,
                    updated_at = ?
                WHERE tenant_id = ? AND attempt_id = ?
                """,
                controlRequestId, Timestamp.from(now), tenantId, attemptId);
    }

    public long allocateNextSequenceAndUpdateStatus(
            UUID intentId,
            String newInternalState,
            ExecutionStatus newStatus,
            String nativeExecutionId,
            Instant startedAt,
            Instant endedAt,
            Instant now) {
        SubmissionIntentRecord current = findByIntentId(intentId)
                .orElseThrow(() -> new IllegalStateException("Intent not found: " + intentId));
        long nextSeq = current.observationSequence() + 1;
        jdbc.update("""
                UPDATE submission_intent
                SET internal_processing_state = ?,
                    execution_status = ?,
                    native_execution_id = COALESCE(?, native_execution_id),
                    started_at = COALESCE(?, started_at),
                    ended_at = COALESCE(?, ended_at),
                    observation_sequence = ?,
                    updated_at = ?
                WHERE intent_id = ?
                """,
                newInternalState,
                newStatus.name(),
                nativeExecutionId,
                toTimestamp(startedAt),
                toTimestamp(endedAt),
                nextSeq,
                Timestamp.from(now),
                intentId);
        return nextSeq;
    }

    public long allocateControlOnlySequence(UUID intentId, Instant now) {
        SubmissionIntentRecord current = findByIntentId(intentId)
                .orElseThrow(() -> new IllegalStateException("Intent not found: " + intentId));
        long nextSeq = current.observationSequence() + 1;
        jdbc.update("""
                UPDATE submission_intent
                SET observation_sequence = ?,
                    updated_at = ?
                WHERE intent_id = ?
                """, nextSeq, Timestamp.from(now), intentId);
        return nextSeq;
    }

    public int countByInternalState(String state) {
        Integer n = jdbc.queryForObject(
                "SELECT count(*) FROM submission_intent WHERE internal_processing_state = ?",
                Integer.class, state);
        return n != null ? n : 0;
    }

    public int countActiveAttempts() {
        Integer n = jdbc.queryForObject(
                "SELECT count(*) FROM submission_intent WHERE execution_status IN ('SUBMITTED', 'QUEUED', 'RUNNING')",
                Integer.class);
        return n != null ? n : 0;
    }

    public int countUncertainAttempts() {
        Integer n = jdbc.queryForObject(
                "SELECT count(*) FROM submission_intent WHERE execution_status = 'UNKNOWN'",
                Integer.class);
        return n != null ? n : 0;
    }

    private static Instant toInstant(Timestamp ts) {
        return ts != null ? ts.toInstant() : null;
    }

    private static Timestamp toTimestamp(Instant instant) {
        return instant != null ? Timestamp.from(instant) : null;
    }
}

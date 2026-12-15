package com.example.jclcli.atlas.persistence;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

@Repository
public class ControlInboxRepository {

    public record ControlInboxRecord(
            String tenantId,
            String eventId,
            String controlRequestId,
            String jobRunId,
            String attemptId,
            String controlAction,
            String nativeExecutionId,
            String targetRef,
            int targetVersion,
            String correlationId,
            String reason,
            String requestPayload,
            String processingStatus,
            String rejectionReason,
            Instant receivedAt,
            Instant processedAt
    ) {
    }

    private static final RowMapper<ControlInboxRecord> ROW_MAPPER = (rs, n) -> new ControlInboxRecord(
            rs.getString("tenant_id"),
            rs.getString("event_id"),
            rs.getString("control_request_id"),
            rs.getString("job_run_id"),
            rs.getString("attempt_id"),
            rs.getString("control_action"),
            rs.getString("native_execution_id"),
            rs.getString("target_ref"),
            rs.getInt("target_version"),
            rs.getString("correlation_id"),
            rs.getString("reason"),
            rs.getString("request_payload"),
            rs.getString("processing_status"),
            rs.getString("rejection_reason"),
            toInstant(rs.getTimestamp("received_at")),
            toInstant(rs.getTimestamp("processed_at")));

    private final JdbcTemplate jdbc;

    public ControlInboxRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<ControlInboxRecord> findByEventId(String tenantId, String eventId) {
        List<ControlInboxRecord> rows = jdbc.query("""
                SELECT tenant_id, event_id, control_request_id, job_run_id, attempt_id,
                       control_action, native_execution_id, target_ref, target_version,
                       correlation_id, reason, request_payload, processing_status,
                       rejection_reason, received_at, processed_at
                FROM control_inbox
                WHERE tenant_id = ? AND event_id = ?
                """, ROW_MAPPER, tenantId, eventId);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    public Optional<ControlInboxRecord> findByControlRequestId(String tenantId, String controlRequestId) {
        List<ControlInboxRecord> rows = jdbc.query("""
                SELECT tenant_id, event_id, control_request_id, job_run_id, attempt_id,
                       control_action, native_execution_id, target_ref, target_version,
                       correlation_id, reason, request_payload, processing_status,
                       rejection_reason, received_at, processed_at
                FROM control_inbox
                WHERE tenant_id = ? AND control_request_id = ?
                """, ROW_MAPPER, tenantId, controlRequestId);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    public void insert(ControlInboxRecord rec) {
        jdbc.update("""
                INSERT INTO control_inbox (
                    tenant_id, event_id, control_request_id, job_run_id, attempt_id,
                    control_action, native_execution_id, target_ref, target_version,
                    correlation_id, reason, request_payload, processing_status,
                    rejection_reason, received_at, processed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rec.tenantId(),
                rec.eventId(),
                rec.controlRequestId(),
                rec.jobRunId(),
                rec.attemptId(),
                rec.controlAction(),
                rec.nativeExecutionId(),
                rec.targetRef(),
                rec.targetVersion(),
                rec.correlationId(),
                rec.reason(),
                rec.requestPayload(),
                rec.processingStatus(),
                rec.rejectionReason(),
                Timestamp.from(rec.receivedAt()),
                rec.processedAt() != null ? Timestamp.from(rec.processedAt()) : null);
    }

    public void updateStatus(
            String tenantId,
            String eventId,
            String processingStatus,
            String rejectionReason,
            Instant processedAt) {
        jdbc.update("""
                UPDATE control_inbox
                SET processing_status = ?,
                    rejection_reason = ?,
                    processed_at = ?
                WHERE tenant_id = ? AND event_id = ?
                """,
                processingStatus,
                rejectionReason,
                processedAt != null ? Timestamp.from(processedAt) : null,
                tenantId,
                eventId);
    }

    public List<ControlInboxRecord> findDeferredByAttempt(String tenantId, String attemptId) {
        return jdbc.query("""
                SELECT tenant_id, event_id, control_request_id, job_run_id, attempt_id,
                       control_action, native_execution_id, target_ref, target_version,
                       correlation_id, reason, request_payload, processing_status,
                       rejection_reason, received_at, processed_at
                FROM control_inbox
                WHERE tenant_id = ? AND attempt_id = ? AND processing_status = 'DEFERRED_NO_INTENT'
                ORDER BY received_at
                """, ROW_MAPPER, tenantId, attemptId);
    }

    public List<ControlInboxRecord> findDeferredAll(int limit) {
        return jdbc.query("""
                SELECT tenant_id, event_id, control_request_id, job_run_id, attempt_id,
                       control_action, native_execution_id, target_ref, target_version,
                       correlation_id, reason, request_payload, processing_status,
                       rejection_reason, received_at, processed_at
                FROM control_inbox
                WHERE processing_status = 'DEFERRED_NO_INTENT'
                ORDER BY received_at
                LIMIT ?
                """, ROW_MAPPER, limit);
    }

    private static Instant toInstant(Timestamp ts) {
        return ts != null ? ts.toInstant() : null;
    }
}

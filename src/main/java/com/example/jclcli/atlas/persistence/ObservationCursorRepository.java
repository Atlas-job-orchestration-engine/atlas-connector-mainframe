package com.example.jclcli.atlas.persistence;

import com.example.jclcli.atlas.contract.ExecutionStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class ObservationCursorRepository {

    public record CursorRecord(
            String tenantId,
            String attemptId,
            String nativeExecutionId,
            String nativeEventId,
            long nativeSourceVersion,
            Instant nativeObservedAt,
            String lastNativeStatus,
            ExecutionStatus lastExecutionStatus,
            String lastEvidence,
            long lastObservationSequence,
            int conflictAuditCount,
            String lastConflictNote,
            Instant updatedAt
    ) {
    }

    private final JdbcTemplate jdbc;

    public ObservationCursorRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<CursorRecord> find(String tenantId, String attemptId) {
        List<CursorRecord> rows = jdbc.query("""
                SELECT tenant_id, attempt_id, native_execution_id, native_event_id,
                       native_source_version, native_observed_at, last_native_status,
                       last_execution_status, last_evidence, last_observation_sequence,
                       conflict_audit_count, last_conflict_note, updated_at
                FROM observation_cursor
                WHERE tenant_id = ? AND attempt_id = ?
                """,
                (rs, n) -> new CursorRecord(
                        rs.getString("tenant_id"),
                        rs.getString("attempt_id"),
                        rs.getString("native_execution_id"),
                        rs.getString("native_event_id"),
                        rs.getLong("native_source_version"),
                        toInstant(rs.getTimestamp("native_observed_at")),
                        rs.getString("last_native_status"),
                        ExecutionStatus.valueOf(rs.getString("last_execution_status")),
                        rs.getString("last_evidence"),
                        rs.getLong("last_observation_sequence"),
                        rs.getInt("conflict_audit_count"),
                        rs.getString("last_conflict_note"),
                        toInstant(rs.getTimestamp("updated_at"))),
                tenantId, attemptId);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    public void upsert(
            String tenantId,
            String attemptId,
            String nativeExecutionId,
            String nativeEventId,
            long nativeSourceVersion,
            Instant nativeObservedAt,
            String lastNativeStatus,
            ExecutionStatus lastExecutionStatus,
            String lastEvidence,
            long lastObservationSequence,
            Instant now) {
        int updated = jdbc.update("""
                UPDATE observation_cursor
                SET native_execution_id = COALESCE(?, native_execution_id),
                    native_event_id = COALESCE(?, native_event_id),
                    native_source_version = ?,
                    native_observed_at = COALESCE(?, native_observed_at),
                    last_native_status = COALESCE(?, last_native_status),
                    last_execution_status = ?,
                    last_evidence = COALESCE(?, last_evidence),
                    last_observation_sequence = ?,
                    updated_at = ?
                WHERE tenant_id = ? AND attempt_id = ?
                """,
                nativeExecutionId,
                nativeEventId,
                nativeSourceVersion,
                toTimestamp(nativeObservedAt),
                lastNativeStatus,
                lastExecutionStatus.name(),
                lastEvidence,
                lastObservationSequence,
                Timestamp.from(now),
                tenantId,
                attemptId);
        if (updated == 0) {
            jdbc.update("""
                    INSERT INTO observation_cursor (
                        tenant_id, attempt_id, native_execution_id, native_event_id,
                        native_source_version, native_observed_at, last_native_status,
                        last_execution_status, last_evidence, last_observation_sequence,
                        conflict_audit_count, last_conflict_note, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, NULL, ?)
                    """,
                    tenantId,
                    attemptId,
                    nativeExecutionId,
                    nativeEventId,
                    nativeSourceVersion,
                    toTimestamp(nativeObservedAt),
                    lastNativeStatus,
                    lastExecutionStatus.name(),
                    lastEvidence,
                    lastObservationSequence,
                    Timestamp.from(now));
        }
    }

    public void recordConflictAudit(
            String tenantId,
            String attemptId,
            String nativeExecutionId,
            String reason,
            String rawEvidence,
            Instant now) {
        jdbc.update("""
                INSERT INTO observation_audit (
                    audit_id, tenant_id, attempt_id, native_execution_id, reason, raw_evidence, recorded_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                UUID.randomUUID(),
                tenantId,
                attemptId,
                nativeExecutionId,
                reason,
                rawEvidence,
                Timestamp.from(now));
        jdbc.update("""
                UPDATE observation_cursor
                SET conflict_audit_count = conflict_audit_count + 1,
                    last_conflict_note = ?,
                    updated_at = ?
                WHERE tenant_id = ? AND attempt_id = ?
                """,
                reason,
                Timestamp.from(now),
                tenantId,
                attemptId);
    }

    public int countAuditRecords(String tenantId, String attemptId) {
        Integer n = jdbc.queryForObject(
                "SELECT count(*) FROM observation_audit WHERE tenant_id = ? AND attempt_id = ?",
                Integer.class, tenantId, attemptId);
        return n != null ? n : 0;
    }

    private static Instant toInstant(Timestamp ts) {
        return ts != null ? ts.toInstant() : null;
    }

    private static Timestamp toTimestamp(Instant instant) {
        return instant != null ? Timestamp.from(instant) : null;
    }
}

package com.example.jclcli.atlas.persistence;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Repository
public class ConnectorOutboxRepository {

    public record OutboxRecord(
            UUID outboxId,
            String tenantId,
            String eventId,
            String attemptId,
            long observationSequence,
            String destinationTopic,
            String messageKey,
            String messagePayload,
            String publishStatus,
            int publishAttempts,
            Instant nextRetryAt,
            String leaseOwner,
            Instant leaseExpiresAt,
            String lastError,
            Instant createdAt,
            Instant publishedAt
    ) {
    }

    private static final RowMapper<OutboxRecord> ROW_MAPPER = (rs, n) -> new OutboxRecord(
            rs.getObject("outbox_id", UUID.class),
            rs.getString("tenant_id"),
            rs.getString("event_id"),
            rs.getString("attempt_id"),
            rs.getLong("observation_sequence"),
            rs.getString("destination_topic"),
            rs.getString("message_key"),
            rs.getString("message_payload"),
            rs.getString("publish_status"),
            rs.getInt("publish_attempts"),
            toInstant(rs.getTimestamp("next_retry_at")),
            rs.getString("lease_owner"),
            toInstant(rs.getTimestamp("lease_expires_at")),
            rs.getString("last_error"),
            toInstant(rs.getTimestamp("created_at")),
            toInstant(rs.getTimestamp("published_at")));

    private final JdbcTemplate jdbc;

    public ConnectorOutboxRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void insert(
            UUID outboxId,
            String tenantId,
            String eventId,
            String attemptId,
            long observationSequence,
            String destinationTopic,
            String messageKey,
            String messagePayload,
            Instant now) {
        jdbc.update("""
                INSERT INTO connector_outbox (
                    outbox_id, tenant_id, event_id, attempt_id, observation_sequence,
                    destination_topic, message_key, message_payload, publish_status,
                    publish_attempts, next_retry_at, lease_owner, lease_expires_at,
                    last_error, created_at, published_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', 0, ?, NULL, NULL, NULL, ?, NULL)
                """,
                outboxId,
                tenantId,
                eventId,
                attemptId,
                observationSequence,
                destinationTopic,
                messageKey,
                messagePayload,
                Timestamp.from(now),
                Timestamp.from(now));
    }

    public List<OutboxRecord> claimPending(String leaseOwner, Instant leaseUntil, Instant now, int limit) {
        List<OutboxRecord> candidates = jdbc.query("""
                SELECT outbox_id, tenant_id, event_id, attempt_id, observation_sequence,
                       destination_topic, message_key, message_payload, publish_status,
                       publish_attempts, next_retry_at, lease_owner, lease_expires_at,
                       last_error, created_at, published_at
                FROM connector_outbox
                WHERE (publish_status = 'PENDING' AND next_retry_at <= ?)
                   OR (publish_status = 'CLAIMED' AND lease_expires_at < ?)
                ORDER BY created_at, observation_sequence
                LIMIT ?
                """, ROW_MAPPER, Timestamp.from(now), Timestamp.from(now), limit);

        java.util.List<OutboxRecord> claimed = new java.util.ArrayList<>();
        for (OutboxRecord rec : candidates) {
            int updated = jdbc.update("""
                    UPDATE connector_outbox
                    SET publish_status = 'CLAIMED',
                        lease_owner = ?,
                        lease_expires_at = ?
                    WHERE outbox_id = ?
                      AND publish_status = ?
                    """,
                    leaseOwner,
                    Timestamp.from(leaseUntil),
                    rec.outboxId(),
                    rec.publishStatus());
            if (updated == 1) {
                jdbc.query("""
                        SELECT outbox_id, tenant_id, event_id, attempt_id, observation_sequence,
                               destination_topic, message_key, message_payload, publish_status,
                               publish_attempts, next_retry_at, lease_owner, lease_expires_at,
                               last_error, created_at, published_at
                        FROM connector_outbox WHERE outbox_id = ?
                        """, ROW_MAPPER, rec.outboxId()).stream().findFirst().ifPresent(claimed::add);
            }
        }
        return claimed;
    }

    public void markPublished(UUID outboxId, String leaseOwner, Instant publishedAt) {
        jdbc.update("""
                UPDATE connector_outbox
                SET publish_status = 'PUBLISHED',
                    published_at = ?,
                    lease_owner = NULL,
                    lease_expires_at = NULL
                WHERE outbox_id = ? AND lease_owner = ? AND publish_status = 'CLAIMED'
                """,
                Timestamp.from(publishedAt), outboxId, leaseOwner);
    }

    public void markRetry(
            UUID outboxId,
            String leaseOwner,
            int nextAttempts,
            Instant nextRetryAt,
            String lastError) {
        String truncatedError = lastError != null && lastError.length() > 1000
                ? lastError.substring(0, 1000)
                : lastError;
        jdbc.update("""
                UPDATE connector_outbox
                SET publish_status = 'PENDING',
                    publish_attempts = ?,
                    next_retry_at = ?,
                    lease_owner = NULL,
                    lease_expires_at = NULL,
                    last_error = ?
                WHERE outbox_id = ? AND lease_owner = ? AND publish_status = 'CLAIMED'
                """,
                nextAttempts, Timestamp.from(nextRetryAt), truncatedError, outboxId, leaseOwner);
    }

    public List<OutboxRecord> findAllByAttempt(String tenantId, String attemptId) {
        return jdbc.query("""
                SELECT outbox_id, tenant_id, event_id, attempt_id, observation_sequence,
                       destination_topic, message_key, message_payload, publish_status,
                       publish_attempts, next_retry_at, lease_owner, lease_expires_at,
                       last_error, created_at, published_at
                FROM connector_outbox
                WHERE tenant_id = ? AND attempt_id = ?
                ORDER BY observation_sequence
                """, ROW_MAPPER, tenantId, attemptId);
    }

    public int countPendingBacklog() {
        Integer n = jdbc.queryForObject(
                "SELECT count(*) FROM connector_outbox WHERE publish_status IN ('PENDING', 'CLAIMED')",
                Integer.class);
        return n != null ? n : 0;
    }

    public double oldestPendingAgeSeconds(Instant now) {
        Timestamp oldest = jdbc.queryForObject(
                "SELECT min(created_at) FROM connector_outbox WHERE publish_status IN ('PENDING', 'CLAIMED')",
                Timestamp.class);
        if (oldest == null) {
            return 0.0;
        }
        return Math.max(0.0, Duration.between(oldest.toInstant(), now).toMillis() / 1000.0);
    }

    private static Instant toInstant(Timestamp ts) {
        return ts != null ? ts.toInstant() : null;
    }
}

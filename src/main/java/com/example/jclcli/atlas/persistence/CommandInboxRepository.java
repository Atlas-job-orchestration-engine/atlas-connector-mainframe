package com.example.jclcli.atlas.persistence;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

@Repository
public class CommandInboxRepository {

    public record CommandInboxRecord(
            String tenantId,
            String eventId,
            String eventType,
            String payloadFingerprint,
            String kafkaTopic,
            int kafkaPartition,
            long kafkaOffset,
            Instant receivedAt,
            String processingStatus,
            String rejectionReason
    ) {
    }

    private final JdbcTemplate jdbc;

    public CommandInboxRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<CommandInboxRecord> findByEventId(String tenantId, String eventId) {
        List<CommandInboxRecord> rows = jdbc.query("""
                SELECT tenant_id, event_id, event_type, payload_fingerprint, kafka_topic,
                       kafka_partition, kafka_offset, received_at, processing_status, rejection_reason
                FROM command_inbox
                WHERE tenant_id = ? AND event_id = ?
                """,
                (rs, n) -> new CommandInboxRecord(
                        rs.getString("tenant_id"),
                        rs.getString("event_id"),
                        rs.getString("event_type"),
                        rs.getString("payload_fingerprint"),
                        rs.getString("kafka_topic"),
                        rs.getInt("kafka_partition"),
                        rs.getLong("kafka_offset"),
                        toInstant(rs.getTimestamp("received_at")),
                        rs.getString("processing_status"),
                        rs.getString("rejection_reason")),
                tenantId, eventId);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    public void insert(
            String tenantId,
            String eventId,
            String eventType,
            String payloadFingerprint,
            String kafkaTopic,
            int kafkaPartition,
            long kafkaOffset,
            Instant receivedAt,
            String processingStatus,
            String rejectionReason,
            String rawRedactedPayload) {
        jdbc.update("""
                INSERT INTO command_inbox (
                    tenant_id, event_id, event_type, payload_fingerprint, kafka_topic,
                    kafka_partition, kafka_offset, received_at, processing_status,
                    rejection_reason, raw_redacted_payload
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                tenantId,
                eventId,
                eventType,
                payloadFingerprint,
                kafkaTopic,
                kafkaPartition,
                kafkaOffset,
                Timestamp.from(receivedAt),
                processingStatus,
                rejectionReason,
                rawRedactedPayload);
    }

    public int countByStatus(String status) {
        Integer count = jdbc.queryForObject(
                "SELECT count(*) FROM command_inbox WHERE processing_status = ?",
                Integer.class, status);
        return count != null ? count : 0;
    }

    private static Instant toInstant(Timestamp ts) {
        return ts != null ? ts.toInstant() : null;
    }
}

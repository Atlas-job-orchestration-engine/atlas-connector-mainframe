package com.example.jclcli.atlas.worker;

import com.example.jclcli.atlas.configuration.AtlasConnectorProperties;
import com.example.jclcli.atlas.kafka.ObservationPublisher;
import com.example.jclcli.atlas.observability.ConnectorMetrics;
import com.example.jclcli.atlas.persistence.ConnectorOutboxRepository;
import com.example.jclcli.atlas.persistence.ConnectorOutboxRepository.OutboxRecord;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Transactional outbox relay guaranteeing at-least-once observation delivery with bounded concurrency,
 * stable eventId/key/payload preservation, and exponential backoff + jitter on broker outages.
 */
@Component
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final String relayInstanceId = "outbox-" + UUID.randomUUID().toString().substring(0, 8);
    private final AtlasConnectorProperties properties;
    private final ConnectorOutboxRepository outboxRepo;
    private final ObservationPublisher publisher;
    private final TransactionTemplate txTemplate;
    private final Clock clock;
    private final ConnectorMetrics metrics;
    private final ExecutorService executor;

    public OutboxRelay(
            AtlasConnectorProperties properties,
            ConnectorOutboxRepository outboxRepo,
            ObservationPublisher publisher,
            TransactionTemplate txTemplate,
            Clock clock,
            ConnectorMetrics metrics) {
        this.properties = properties;
        this.outboxRepo = outboxRepo;
        this.publisher = publisher;
        this.txTemplate = txTemplate;
        this.clock = clock;
        this.metrics = metrics;
        int concurrency = Math.max(1, properties.getWorkers().getMaxOutboxPublishConcurrency());
        this.executor = Executors.newFixedThreadPool(concurrency);
    }

    @Scheduled(fixedDelayString = "${atlas.connector-runtime.workers.outbox-delay-ms:100}")
    public void scheduledRelay() {
        if (!properties.isEnabled() || !properties.getWorkers().isSchedulingEnabled()) {
            return;
        }
        publishPendingOnce();
    }

    public int publishPendingOnce() {
        Instant now = clock.instant();
        Instant leaseUntil = now.plusMillis(Math.max(5000L, properties.getWorkers().getOutboxLeaseDurationMs()));
        List<OutboxRecord> claimed = txTemplate.execute(s ->
                outboxRepo.claimPending(relayInstanceId, leaseUntil, now,
                        properties.getWorkers().getOutboxBatchSize()));
        if (claimed == null || claimed.isEmpty()) {
            return 0;
        }

        // Preserve per-attempt sequence ordering while bounding across-attempt parallelism
        java.util.Map<String, List<OutboxRecord>> byAttempt = new java.util.LinkedHashMap<>();
        for (OutboxRecord rec : claimed) {
            byAttempt.computeIfAbsent(rec.tenantId() + ":" + rec.attemptId(), k -> new java.util.ArrayList<>()).add(rec);
        }

        java.util.List<CompletableFuture<Integer>> futures = new java.util.ArrayList<>();
        for (List<OutboxRecord> attemptItems : byAttempt.values()) {
            attemptItems.sort(java.util.Comparator.comparingLong(OutboxRecord::observationSequence));
            futures.add(CompletableFuture.supplyAsync(() -> publishAttemptSequence(attemptItems), executor));
        }

        int published = 0;
        for (CompletableFuture<Integer> f : futures) {
            published += f.join();
        }
        return published;
    }

    private int publishAttemptSequence(List<OutboxRecord> items) {
        int publishedCount = 0;
        for (int idx = 0; idx < items.size(); idx++) {
            OutboxRecord item = items.get(idx);
            try {
                publisher.publishBlocking(item.destinationTopic(), item.messageKey(), item.messagePayload());
                outboxRepo.markPublished(item.outboxId(), relayInstanceId, clock.instant());
                publishedCount++;
            } catch (Exception ex) {
                metrics.incrementOutboxPublishFailures();
                scheduleBackoff(item, ex.getMessage());
                // Preserve per-attempt ordering: defer remaining sequences for this attempt until earlier one succeeds
                for (int rem = idx + 1; rem < items.size(); rem++) {
                    scheduleBackoff(items.get(rem), "Deferred after earlier sequence failure");
                }
                break;
            }
        }
        return publishedCount;
    }

    private void scheduleBackoff(OutboxRecord item, String reason) {
        int nextAttempt = item.publishAttempts() + 1;
        long baseSeconds = Math.min(300L, 1L << Math.min(8, nextAttempt));
        long jitterMs = ThreadLocalRandom.current().nextLong(50L, 500L);
        Instant nextRetryAt = clock.instant().plusSeconds(baseSeconds).plusMillis(jitterMs);
        outboxRepo.markRetry(item.outboxId(), relayInstanceId, nextAttempt, nextRetryAt, reason);
        log.warn("Outbox publish failed for eventId={} attemptId={} seq={} (retry #{}, nextRetryAt={}): {}",
                item.eventId(), item.attemptId(), item.observationSequence(), nextAttempt, nextRetryAt, reason);
    }

    @PreDestroy
    public void shutdown() {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            executor.shutdownNow();
        }
    }
}

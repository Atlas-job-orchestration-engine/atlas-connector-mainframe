package com.example.jclcli.atlas.worker;

import com.example.jclcli.atlas.configuration.AtlasConnectorProperties;
import com.example.jclcli.atlas.persistence.SubmissionIntentRepository;
import com.example.jclcli.atlas.persistence.SubmissionIntentRepository.SubmissionIntentRecord;
import com.example.jclcli.atlas.service.ExecutionLifecycleService;
import com.example.jclcli.atlas.service.ObservationService;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * Bounded async dispatcher worker claiming pending execution intents with leases and fencing tokens.
 */
@Component
public class SubmissionWorker {

    private static final Logger log = LoggerFactory.getLogger(SubmissionWorker.class);

    private final String workerInstanceId = "sub-" + UUID.randomUUID().toString().substring(0, 8);
    private final AtlasConnectorProperties properties;
    private final SubmissionIntentRepository intentRepo;
    private final ExecutionLifecycleService lifecycleService;
    private final ObservationService observationService;
    private final TransactionTemplate txTemplate;
    private final Clock clock;
    private final ExecutorService executor;
    private final Semaphore concurrencyBudget;

    public SubmissionWorker(
            AtlasConnectorProperties properties,
            SubmissionIntentRepository intentRepo,
            ExecutionLifecycleService lifecycleService,
            ObservationService observationService,
            TransactionTemplate txTemplate,
            Clock clock) {
        this.properties = properties;
        this.intentRepo = intentRepo;
        this.lifecycleService = lifecycleService;
        this.observationService = observationService;
        this.txTemplate = txTemplate;
        this.clock = clock;
        int maxConcurrent = Math.max(1, properties.getWorkers().getMaxConcurrentDispatches());
        this.executor = Executors.newFixedThreadPool(maxConcurrent);
        this.concurrencyBudget = new Semaphore(maxConcurrent);
    }

    @Scheduled(fixedDelayString = "${atlas.connector-runtime.workers.dispatch-delay-ms:200}")
    public void scheduledTick() {
        if (!properties.isEnabled() || !properties.getWorkers().isSchedulingEnabled()) {
            return;
        }
        dispatchOnce();
    }

    public int dispatchOnce() {
        Instant now = clock.instant();
        // Close expired deadlines without dispatching remote execution
        List<SubmissionIntentRecord> expired = txTemplate.execute(
                s -> intentRepo.claimExpiredPendingDeadlines(now, properties.getWorkers().getClaimBatchSize()));
        if (expired != null) {
            for (SubmissionIntentRecord exp : expired) {
                lifecycleService.recordExpiredDeadline(exp, now);
            }
        }

        int availablePermits = concurrencyBudget.availablePermits();
        if (availablePermits <= 0) {
            return 0;
        }
        int claimLimit = Math.min(properties.getWorkers().getClaimBatchSize(), availablePermits);
        Instant leaseUntil = now.plusMillis(Math.max(1000L, properties.getWorkers().getLeaseDurationMs()));
        List<SubmissionIntentRecord> claimed = txTemplate.execute(
                s -> intentRepo.claimPendingIntents(workerInstanceId, leaseUntil, now, claimLimit));
        if (claimed == null || claimed.isEmpty()) {
            return 0;
        }

        int submittedCount = 0;
        for (SubmissionIntentRecord intent : claimed) {
            if (!concurrencyBudget.tryAcquire()) {
                log.debug("Dispatch concurrency budget saturated; leaving {} claimed until next tick/lease",
                        intent.intentId());
                break;
            }
            submittedCount++;
            executor.submit(() -> {
                try {
                    lifecycleService.dispatchClaimedIntent(intent);
                } catch (Exception ex) {
                    log.error("Unhandled dispatch error for attemptId={}: {}",
                            intent.attemptId(), ex.getMessage(), ex);
                } finally {
                    concurrencyBudget.release();
                }
            });
        }
        return submittedCount;
    }

    public int maxConcurrentDispatches() {
        return Math.max(1, properties.getWorkers().getMaxConcurrentDispatches());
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

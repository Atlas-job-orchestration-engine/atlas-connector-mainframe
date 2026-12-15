package com.example.jclcli.atlas.worker;

import com.example.jclcli.atlas.configuration.AtlasConnectorProperties;
import com.example.jclcli.atlas.configuration.TargetConfigurationResolver;
import com.example.jclcli.atlas.contract.ErrorDetail;
import com.example.jclcli.atlas.contract.Evidence;
import com.example.jclcli.atlas.contract.ExecutionStatus;
import com.example.jclcli.atlas.contract.ObservationKind;
import com.example.jclcli.atlas.contract.TargetSnapshot;
import com.example.jclcli.atlas.observability.ConnectorMetrics;
import com.example.jclcli.atlas.persistence.SubmissionIntentRepository;
import com.example.jclcli.atlas.persistence.SubmissionIntentRepository.SubmissionIntentRecord;
import com.example.jclcli.atlas.port.NativeExecutionAdapter;
import com.example.jclcli.atlas.port.NativeExecutionRef;
import com.example.jclcli.atlas.port.NativeObservationAdapter;
import com.example.jclcli.atlas.port.ObservationResult;
import com.example.jclcli.atlas.service.ObservationService;
import com.example.jclcli.atlas.service.ReconciliationService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Instant;
import java.util.List;

/**
 * Recovers expired worker leases, reconciles uncertain submissions, and polls active attempts as adaptive fallback.
 */
@Component
public class RecoveryWorker {

    private static final Logger log = LoggerFactory.getLogger(RecoveryWorker.class);

    private final AtlasConnectorProperties properties;
    private final SubmissionIntentRepository intentRepo;
    private final TargetConfigurationResolver targetResolver;
    private final NativeObservationAdapter observationAdapter;
    private final NativeExecutionAdapter executionAdapter;
    private final ObservationService observationService;
    private final ReconciliationService reconciliationService;
    private final TransactionTemplate txTemplate;
    private final Clock clock;
    private final ConnectorMetrics metrics;

    public RecoveryWorker(
            AtlasConnectorProperties properties,
            SubmissionIntentRepository intentRepo,
            TargetConfigurationResolver targetResolver,
            NativeObservationAdapter observationAdapter,
            NativeExecutionAdapter executionAdapter,
            ObservationService observationService,
            ReconciliationService reconciliationService,
            TransactionTemplate txTemplate,
            Clock clock,
            ConnectorMetrics metrics) {
        this.properties = properties;
        this.intentRepo = intentRepo;
        this.targetResolver = targetResolver;
        this.observationAdapter = observationAdapter;
        this.executionAdapter = executionAdapter;
        this.observationService = observationService;
        this.reconciliationService = reconciliationService;
        this.txTemplate = txTemplate;
        this.clock = clock;
        this.metrics = metrics;
    }

    @Scheduled(fixedDelayString = "${atlas.connector-runtime.workers.recovery-delay-ms:1000}")
    public void scheduledRecover() {
        if (!properties.isEnabled() || !properties.getWorkers().isSchedulingEnabled()) {
            return;
        }
        recoverOnce();
    }

    public int recoverOnce() {
        Instant now = clock.instant();
        int recovered = 0;

        // 1. Fence expired CLAIMED leases -> mark UNCERTAIN / UNKNOWN (never blind re-dispatch)
        List<SubmissionIntentRecord> fenced = txTemplate.execute(s ->
                intentRepo.fenceAndMarkExpiredClaimedLeases(now, properties.getWorkers().getClaimBatchSize()));
        if (fenced != null) {
            for (SubmissionIntentRecord item : fenced) {
                recovered++;
                txTemplate.executeWithoutResult(s -> observationService.enqueueLifecycleObservation(
                        item,
                        item.observationSequence(),
                        ObservationKind.UNCERTAIN,
                        ExecutionStatus.UNKNOWN,
                        item.nativeExecutionId(),
                        null,
                        now,
                        item.requestEventId(),
                        new Evidence(properties.getConnector().getConnectorEvidenceSource(),
                                "intent:" + item.intentId(), null),
                        new ErrorDetail("WORKER_LEASE_EXPIRED",
                                "Submission worker lease expired; outcome uncertain until reconciled", true)));
                reconciliationService.reconcileAttempt(item.intentId(), item.requestEventId());
            }
        }

        // 2. Adaptive status observation / reconciliation for active and uncertain attempts
        List<SubmissionIntentRecord> candidates = intentRepo.findActiveMonitoringCandidates(
                properties.getWorkers().getClaimBatchSize());
        boolean anyAgentAvailable = false;
        for (SubmissionIntentRecord active : candidates) {
            if ("UNCERTAIN".equals(active.internalProcessingState())) {
                reconciliationService.reconcileAttempt(active.intentId(), active.requestEventId());
                recovered++;
                continue;
            }
            if (active.nativeExecutionId() == null || active.nativeExecutionId().isBlank()) {
                continue;
            }
            try {
                TargetSnapshot target = targetResolver.resolve(
                        active.tenantId(), active.targetRef(), active.targetVersion()).orElse(null);
                if (target == null) {
                    continue;
                }
                ObservationResult res = observationAdapter.observe(
                        new NativeExecutionRef(active.tenantId(), active.attemptId(),
                                active.nativeExecutionId(), active.startedAt()),
                        target);
                if (res.outcome() != ObservationResult.Outcome.UNAVAILABLE) {
                    anyAgentAvailable = true;
                }
                if (res.outcome() == ObservationResult.Outcome.OBSERVATION) {
                    if (observationService.recordNativeObservation(
                            active.intentId(), res, null, active.requestEventId())) {
                        recovered++;
                    }
                }
            } catch (Exception ex) {
                log.debug("Recovery observation failed for attemptId={}: {}", active.attemptId(), ex.getMessage());
            }
        }
        if (!candidates.isEmpty()) {
            metrics.setAgentAvailable(anyAgentAvailable);
        }
        return recovered;
    }
}

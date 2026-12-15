package com.example.jclcli.atlas.service;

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
import com.example.jclcli.atlas.port.ObservationResult;
import com.example.jclcli.atlas.port.ReconciliationResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.util.Optional;
import java.util.UUID;

/**
 * Reconciles uncertain or active execution attempts using existing LPAR agent evidence without initiating blind retries.
 */
@Service
public class ReconciliationService {

    private static final Logger log = LoggerFactory.getLogger(ReconciliationService.class);

    private final TargetConfigurationResolver targetResolver;
    private final NativeExecutionAdapter executionAdapter;
    private final SubmissionIntentRepository intentRepo;
    private final ObservationService observationService;
    private final AtlasConnectorProperties properties;
    private final ConnectorMetrics metrics;
    private final Clock clock;

    public ReconciliationService(
            TargetConfigurationResolver targetResolver,
            NativeExecutionAdapter executionAdapter,
            SubmissionIntentRepository intentRepo,
            ObservationService observationService,
            AtlasConnectorProperties properties,
            ConnectorMetrics metrics,
            Clock clock) {
        this.targetResolver = targetResolver;
        this.executionAdapter = executionAdapter;
        this.intentRepo = intentRepo;
        this.observationService = observationService;
        this.properties = properties;
        this.metrics = metrics;
        this.clock = clock;
    }

    public void reconcileAttempt(UUID intentId, String causationEventId) {
        Optional<SubmissionIntentRecord> intentOpt = intentRepo.findByIntentId(intentId);
        if (intentOpt.isEmpty()) {
            return;
        }
        SubmissionIntentRecord intent = intentOpt.get();
        metrics.incrementReconciliationAttempts();

        TargetSnapshot target;
        try {
            target = targetResolver.resolve(intent.tenantId(), intent.targetRef(), intent.targetVersion())
                    .orElse(null);
        } catch (TargetConfigurationResolver.RegistryUnavailableException ex) {
            log.warn("Target registry unavailable during reconciliation for attemptId={}: {}",
                    intent.attemptId(), ex.getMessage());
            publishUnknownReconciliation(intent, causationEventId,
                    new ErrorDetail("REGISTRY_UNAVAILABLE", ex.getMessage(), true));
            return;
        }

        if (target == null) {
            publishUnknownReconciliation(intent, causationEventId,
                    new ErrorDetail("TARGET_NOT_FOUND", "Target snapshot missing for reconciliation", false));
            return;
        }

        // Execute remote reconciliation query OUTSIDE DB transactions
        ReconciliationResult result = executionAdapter.reconcile(intent.toPortIntent(), target);
        if (!result.established()) {
            publishUnknownReconciliation(intent, causationEventId, result.error());
            return;
        }

        ObservationResult obsResult = new ObservationResult(
                ObservationResult.Outcome.OBSERVATION,
                result.executionStatus(),
                result.nativeExecutionId(),
                result.nativeStatus(),
                result.observedAt(),
                null,
                null,
                result.evidence(),
                result.timing(),
                result.metrics(),
                result.error());
        observationService.recordNativeObservation(
                intent.intentId(),
                obsResult,
                ObservationKind.RECONCILIATION,
                causationId(intent, causationEventId));
    }

    private void publishUnknownReconciliation(
            SubmissionIntentRecord intent,
            String causationEventId,
            ErrorDetail error) {
        if (intent.executionStatus().isTerminal()) {
            long seq = intentRepo.allocateControlOnlySequence(intent.intentId(), clock.instant());
            observationService.enqueueLifecycleObservation(
                    intent,
                    seq,
                    ObservationKind.RECONCILIATION,
                    intent.executionStatus(),
                    intent.nativeExecutionId(),
                    null,
                    clock.instant(),
                    causationId(intent, causationEventId),
                    new Evidence(properties.getConnector().getConnectorEvidenceSource(),
                            "intent:" + intent.intentId(), null),
                    null);
            return;
        }

        long seq = intentRepo.allocateNextSequenceAndUpdateStatus(
                intent.intentId(),
                "UNCERTAIN",
                ExecutionStatus.UNKNOWN,
                intent.nativeExecutionId(),
                null,
                null,
                clock.instant());
        observationService.enqueueLifecycleObservation(
                intent,
                seq,
                ObservationKind.RECONCILIATION,
                ExecutionStatus.UNKNOWN,
                intent.nativeExecutionId(),
                null,
                clock.instant(),
                causationId(intent, causationEventId),
                new Evidence(properties.getConnector().getEvidenceSource(),
                        intent.nativeExecutionId() != null ? intent.nativeExecutionId() : "intent:" + intent.intentId(),
                        null),
                error != null ? error : new ErrorDetail("RECONCILIATION_UNKNOWN",
                        "Unable to establish execution outcome", true));
    }

    private static String causationId(SubmissionIntentRecord intent, String causationEventId) {
        return causationEventId != null ? causationEventId : intent.requestEventId();
    }
}

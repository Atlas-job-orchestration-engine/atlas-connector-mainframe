package com.example.jclcli.atlas.service;

import com.example.jclcli.atlas.configuration.AtlasConnectorProperties;
import com.example.jclcli.atlas.configuration.TargetConfigurationResolver;
import com.example.jclcli.atlas.contract.ControlAction;
import com.example.jclcli.atlas.contract.ErrorDetail;
import com.example.jclcli.atlas.contract.Evidence;
import com.example.jclcli.atlas.contract.ExecutionControlRequest;
import com.example.jclcli.atlas.contract.ExecutionStatus;
import com.example.jclcli.atlas.contract.ObservationKind;
import com.example.jclcli.atlas.contract.TargetSnapshot;
import com.example.jclcli.atlas.observability.ConnectorMetrics;
import com.example.jclcli.atlas.observability.StructuredMdc;
import com.example.jclcli.atlas.persistence.ControlInboxRepository;
import com.example.jclcli.atlas.persistence.ControlInboxRepository.ControlInboxRecord;
import com.example.jclcli.atlas.persistence.ObservationCursorRepository;
import com.example.jclcli.atlas.persistence.SubmissionIntentRepository;
import com.example.jclcli.atlas.persistence.SubmissionIntentRepository.SubmissionIntentRecord;
import com.example.jclcli.atlas.port.ControlRequest;
import com.example.jclcli.atlas.port.ControlResult;
import com.example.jclcli.atlas.port.NativeExecutionAdapter;
import com.example.jclcli.atlas.security.PayloadRedactor;
import com.example.jclcli.atlas.validation.ControlRequestValidator;
import com.example.jclcli.atlas.validation.RequestValidationResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

import java.time.Clock;
import java.time.Instant;
import java.util.Optional;

/**
 * Handles inbound Atlas CANCEL and RECONCILE commands from atlas.execution.control.mainframe.v1.
 */
@Service
public class ControlCommandService {

    private static final Logger log = LoggerFactory.getLogger(ControlCommandService.class);

    public enum ControlHandlingOutcome {
        PROCESSED,
        DEFERRED,
        DUPLICATE,
        REJECTED,
        QUARANTINED
    }

    private record PersistDecision(
            ControlHandlingOutcome outcome,
            SubmissionIntentRecord intent,
            TargetSnapshot target,
            ControlAction action,
            ExecutionControlRequest req,
            boolean delegateRemoteCancel,
            boolean delegateReconcile
    ) {
    }

    private final ControlRequestValidator validator;
    private final ControlInboxRepository controlInboxRepo;
    private final SubmissionIntentRepository intentRepo;
    private final ObservationCursorRepository cursorRepo;
    private final ObservationService observationService;
    private final ReconciliationService reconciliationService;
    private final NativeExecutionAdapter executionAdapter;
    private final TargetConfigurationResolver targetResolver;
    private final AtlasConnectorProperties properties;
    private final TransactionTemplate txTemplate;
    private final ObjectMapper mapper;
    private final Clock clock;
    private final ConnectorMetrics metrics;

    public ControlCommandService(
            ControlRequestValidator validator,
            ControlInboxRepository controlInboxRepo,
            SubmissionIntentRepository intentRepo,
            ObservationCursorRepository cursorRepo,
            ObservationService observationService,
            ReconciliationService reconciliationService,
            NativeExecutionAdapter executionAdapter,
            TargetConfigurationResolver targetResolver,
            AtlasConnectorProperties properties,
            TransactionTemplate txTemplate,
            ObjectMapper mapper,
            Clock clock,
            ConnectorMetrics metrics) {
        this.validator = validator;
        this.controlInboxRepo = controlInboxRepo;
        this.intentRepo = intentRepo;
        this.cursorRepo = cursorRepo;
        this.observationService = observationService;
        this.reconciliationService = reconciliationService;
        this.executionAdapter = executionAdapter;
        this.targetResolver = targetResolver;
        this.properties = properties;
        this.txTemplate = txTemplate;
        this.mapper = mapper;
        this.clock = clock;
        this.metrics = metrics;
    }

    public ControlHandlingOutcome processRawControlRequest(
            String rawPayload,
            String kafkaKey,
            String topic,
            int partition,
            long offset) {
        metrics.incrementCommandsReceived();
        Instant now = clock.instant();
        String redacted = PayloadRedactor.redactJson(mapper, rawPayload);

        ExecutionControlRequest req;
        try {
            req = mapper.readValue(rawPayload, ExecutionControlRequest.class);
        } catch (Exception ex) {
            metrics.incrementControlFailures();
            metrics.incrementCommandsQuarantined();
            quarantineMalformedControl(now, redacted, "MALFORMED_JSON: " + ex.getMessage());
            return ControlHandlingOutcome.QUARANTINED;
        }

        try (StructuredMdc.Scope ignored = StructuredMdc.withIds(
                req.getEventId(), req.getTenantId(), req.getApplicationId(),
                req.getWorkflowRunId(), req.getNodeId(), req.getJobRunId(),
                req.getAttemptId(), req.getCorrelationId())) {

            PersistDecision decision = txTemplate.execute(status -> persistAndCoordinateInTx(req, kafkaKey, redacted, now));
            if (decision == null) {
                return ControlHandlingOutcome.REJECTED;
            }

            if (decision.delegateRemoteCancel()) {
                executeRemoteCancel(decision.intent(), decision.req(), decision.target());
            } else if (decision.delegateReconcile()) {
                reconciliationService.reconcileAttempt(decision.intent().intentId(), decision.req().getEventId());
                txTemplate.executeWithoutResult(s -> controlInboxRepo.updateStatus(
                        decision.req().getTenantId(), decision.req().getEventId(), "COMPLETED", null, clock.instant()));
            }
            return decision.outcome();
        }
    }

    private PersistDecision persistAndCoordinateInTx(
            ExecutionControlRequest req,
            String kafkaKey,
            String redacted,
            Instant now) {
        if (req.getTenantId() == null || req.getTenantId().isBlank()
                || req.getEventId() == null || req.getEventId().isBlank()) {
            metrics.incrementControlFailures();
            metrics.incrementCommandsQuarantined();
            quarantineMalformedControl(now, redacted, "MISSING_TENANT_OR_EVENT_ID");
            return new PersistDecision(ControlHandlingOutcome.QUARANTINED, null, null, null, req, false, false);
        }

        if (controlInboxRepo.findByEventId(req.getTenantId(), req.getEventId()).isPresent()) {
            metrics.incrementCommandsDuplicate();
            return new PersistDecision(ControlHandlingOutcome.DUPLICATE, null, null, null, req, false, false);
        }

        RequestValidationResult validation = validator.validate(req, kafkaKey);
        if (validation.status() == RequestValidationResult.Status.REGISTRY_UNAVAILABLE) {
            throw new ExecutionCommandService.TransientRegistryException(validation.reason());
        }
        if (validation.status() == RequestValidationResult.Status.REJECTED) {
            metrics.incrementControlFailures();
            insertControlSafe(new ControlInboxRecord(
                    req.getTenantId(),
                    req.getEventId(),
                    req.getControlRequestId() != null ? req.getControlRequestId() : req.getEventId(),
                    nonNull(req.getJobRunId()),
                    nonNull(req.getAttemptId()),
                    nonNull(req.getControlAction()),
                    req.getNativeExecutionId(),
                    nonNull(req.getTargetRef()),
                    req.getTargetVersion() != null ? req.getTargetVersion() : 0,
                    nonNull(req.getCorrelationId()),
                    req.getReason(),
                    redacted,
                    "REJECTED",
                    validation.errorCode() + ": " + validation.reason(),
                    now,
                    now));
            return new PersistDecision(ControlHandlingOutcome.REJECTED, null, null, null, req, false, false);
        }

        Optional<ControlInboxRecord> duplicateControlReq = controlInboxRepo.findByControlRequestId(
                req.getTenantId(), req.getControlRequestId());
        if (duplicateControlReq.isPresent()) {
            metrics.incrementCommandsDuplicate();
            log.info("Deduplicated duplicate controlRequestId={} tenantId={}",
                    req.getControlRequestId(), req.getTenantId());
            return new PersistDecision(ControlHandlingOutcome.DUPLICATE, null, null, null, req, false, false);
        }

        ControlAction action = ControlAction.valueOf(req.getControlAction());
        Optional<SubmissionIntentRecord> intentOpt = intentRepo.findByTenantAndAttempt(
                req.getTenantId(), req.getJobRunId(), req.getAttemptId());

        if (intentOpt.isEmpty()) {
            insertControlSafe(new ControlInboxRecord(
                    req.getTenantId(), req.getEventId(), req.getControlRequestId(),
                    req.getJobRunId(), req.getAttemptId(), action.name(),
                    req.getNativeExecutionId(), req.getTargetRef(), req.getTargetVersion(),
                    req.getCorrelationId(), req.getReason(), redacted,
                    "DEFERRED_NO_INTENT", "No execution intent persisted yet; deferred", now, null));
            log.info("Deferred early {} controlRequestId={} for attemptId={}",
                    action, req.getControlRequestId(), req.getAttemptId());
            return new PersistDecision(ControlHandlingOutcome.DEFERRED, null, validation.target(), action, req, false, false);
        }

        SubmissionIntentRecord intent = intentOpt.get();
        if (!intent.targetRef().equals(req.getTargetRef()) || intent.targetVersion() != req.getTargetVersion()) {
            metrics.incrementControlFailures();
            insertControlSafe(new ControlInboxRecord(
                    req.getTenantId(), req.getEventId(), req.getControlRequestId(),
                    req.getJobRunId(), req.getAttemptId(), action.name(),
                    req.getNativeExecutionId(), req.getTargetRef(), req.getTargetVersion(),
                    req.getCorrelationId(), req.getReason(), redacted,
                    "REJECTED", "TARGET_MISMATCH", now, now));
            return new PersistDecision(ControlHandlingOutcome.REJECTED, intent, validation.target(), action, req, false, false);
        }

        // Guard conflicting nativeExecutionId
        if (req.getNativeExecutionId() != null && !req.getNativeExecutionId().isBlank()
                && intent.nativeExecutionId() != null && !intent.nativeExecutionId().isBlank()
                && !req.getNativeExecutionId().equals(intent.nativeExecutionId())) {
            metrics.incrementControlFailures();
            metrics.incrementAuditConflicts();
            cursorRepo.recordConflictAudit(intent.tenantId(), intent.attemptId(), req.getNativeExecutionId(),
                    "CONFLICTING_CONTROL_NATIVE_ID",
                    "Control supplied " + req.getNativeExecutionId() + " != stored " + intent.nativeExecutionId(), now);
            insertControlSafe(new ControlInboxRecord(
                    req.getTenantId(), req.getEventId(), req.getControlRequestId(),
                    req.getJobRunId(), req.getAttemptId(), action.name(),
                    req.getNativeExecutionId(), req.getTargetRef(), req.getTargetVersion(),
                    req.getCorrelationId(), req.getReason(), redacted,
                    "CONFLICTING_NATIVE_ID", "Supplied nativeExecutionId conflicts with stored attempt", now, now));
            long seq = intentRepo.allocateControlOnlySequence(intent.intentId(), now);
            observationService.enqueueLifecycleObservation(
                    intent, seq, ObservationKind.CONTROL_OBSERVATION, intent.executionStatus(),
                    intent.nativeExecutionId(), null, now, req.getEventId(),
                    new Evidence(properties.getConnector().getConnectorEvidenceSource(),
                            "control:" + req.getControlRequestId(), null),
                    new ErrorDetail("CONFLICTING_NATIVE_ID",
                            "Supplied nativeExecutionId conflicts with durably stored identity", false));
            return new PersistDecision(ControlHandlingOutcome.REJECTED, intent, validation.target(), action, req, false, false);
        }

        insertControlSafe(new ControlInboxRecord(
                req.getTenantId(), req.getEventId(), req.getControlRequestId(),
                req.getJobRunId(), req.getAttemptId(), action.name(),
                req.getNativeExecutionId(), req.getTargetRef(), req.getTargetVersion(),
                req.getCorrelationId(), req.getReason(), redacted,
                "PROCESSING", null, now, null));

        if (action == ControlAction.RECONCILE) {
            return new PersistDecision(ControlHandlingOutcome.PROCESSED, intent, validation.target(), action, req, false, true);
        }

        // Handle CANCEL against current durable state
        if ("PENDING_DISPATCH".equals(intent.internalProcessingState())) {
            Optional<SubmissionIntentRecord> cancelled = intentRepo.cancelPendingBeforeDispatch(
                    intent.intentId(), intent.fencingToken(), req.getControlRequestId(), now);
            if (cancelled.isPresent()) {
                SubmissionIntentRecord updated = cancelled.get();
                observationService.enqueueLifecycleObservation(
                        updated, updated.observationSequence(), ObservationKind.CONTROL_OBSERVATION,
                        ExecutionStatus.CANCELLED, null, "CANCELLED_BEFORE_DISPATCH", now, req.getEventId(),
                        new Evidence(properties.getConnector().getConnectorEvidenceSource(),
                                "control:" + req.getControlRequestId(), null),
                        null);
                controlInboxRepo.updateStatus(req.getTenantId(), req.getEventId(), "COMPLETED", null, now);
                return new PersistDecision(ControlHandlingOutcome.PROCESSED, updated, validation.target(), action, req, false, false);
            }
            // Refresh if concurrent worker claimed meanwhile
            intent = intentRepo.findByIntentId(intent.intentId()).orElse(intent);
        }

        if (intent.executionStatus().isTerminal()) {
            long seq = intentRepo.allocateControlOnlySequence(intent.intentId(), now);
            observationService.enqueueLifecycleObservation(
                    intent, seq, ObservationKind.CONTROL_OBSERVATION, intent.executionStatus(),
                    intent.nativeExecutionId(), null, now, req.getEventId(),
                    new Evidence(properties.getConnector().getConnectorEvidenceSource(),
                            "control:" + req.getControlRequestId(), null),
                    null);
            controlInboxRepo.updateStatus(req.getTenantId(), req.getEventId(), "COMPLETED",
                    "Attempt already terminal: " + intent.executionStatus(), now);
            return new PersistDecision(ControlHandlingOutcome.PROCESSED, intent, validation.target(), action, req, false, false);
        }

        intentRepo.markCancelRequested(intent.tenantId(), intent.attemptId(), req.getControlRequestId(), now);
        return new PersistDecision(ControlHandlingOutcome.PROCESSED, intent, validation.target(), action, req, true, false);
    }

    private void executeRemoteCancel(
            SubmissionIntentRecord intent,
            ExecutionControlRequest req,
            TargetSnapshot target) {
        ControlRequest portReq = new ControlRequest(
                req.getTenantId(), req.getJobRunId(), req.getAttemptId(),
                req.getTargetRef(), req.getTargetVersion(), req.getCorrelationId(),
                ControlAction.CANCEL, req.getControlRequestId(),
                intent.nativeExecutionId() != null ? intent.nativeExecutionId() : req.getNativeExecutionId(),
                req.getReason());

        ControlResult result = executionAdapter.cancel(portReq, target);
        Instant now = clock.instant();

        txTemplate.executeWithoutResult(status -> {
            SubmissionIntentRecord fresh = intentRepo.findByIntentId(intent.intentId()).orElse(intent);
            if (fresh.executionStatus().isTerminal()) {
                // Cancellation raced with authoritative terminal execution (e.g., SUCCEEDED); report actual terminal outcome
                long seq = intentRepo.allocateControlOnlySequence(fresh.intentId(), now);
                observationService.enqueueLifecycleObservation(
                        fresh, seq, ObservationKind.CONTROL_OBSERVATION, fresh.executionStatus(),
                        fresh.nativeExecutionId(), null, now, req.getEventId(),
                        result.evidence() != null ? result.evidence()
                                : new Evidence(properties.getConnector().getConnectorEvidenceSource(),
                                "control:" + req.getControlRequestId(), null),
                        null);
                controlInboxRepo.updateStatus(req.getTenantId(), req.getEventId(), "COMPLETED", null, now);
                return;
            }

            switch (result.outcome()) {
                case ACKNOWLEDGED -> {
                    // Cancellation acknowledgment is NOT proof execution was cancelled; preserve active status until observed
                    long seq = intentRepo.allocateControlOnlySequence(fresh.intentId(), now);
                    observationService.enqueueLifecycleObservation(
                            fresh, seq, ObservationKind.CONTROL_OBSERVATION, fresh.executionStatus(),
                            fresh.nativeExecutionId(), result.nativeStatus(), now, req.getEventId(),
                            result.evidence(), null);
                    controlInboxRepo.updateStatus(req.getTenantId(), req.getEventId(), "COMPLETED", null, now);
                }
                case ALREADY_TERMINAL -> {
                    // Reconcile will publish authoritative terminal evidence
                    controlInboxRepo.updateStatus(req.getTenantId(), req.getEventId(), "COMPLETED", null, now);
                }
                case UNSUPPORTED -> {
                    metrics.incrementControlFailures();
                    long seq = intentRepo.allocateControlOnlySequence(fresh.intentId(), now);
                    observationService.enqueueLifecycleObservation(
                            fresh, seq, ObservationKind.CONTROL_OBSERVATION, fresh.executionStatus(),
                            fresh.nativeExecutionId(), result.nativeStatus(), now, req.getEventId(),
                            result.evidence(),
                            result.error() != null ? result.error()
                                    : new ErrorDetail("CANCEL_UNSUPPORTED", "Target does not support cancellation", false));
                    controlInboxRepo.updateStatus(req.getTenantId(), req.getEventId(), "UNSUPPORTED",
                            "Cancellation unsupported by target", now);
                }
                case REJECTED, FAILED_RETRYABLE -> {
                    metrics.incrementControlFailures();
                    long seq = intentRepo.allocateControlOnlySequence(fresh.intentId(), now);
                    observationService.enqueueLifecycleObservation(
                            fresh, seq, ObservationKind.CONTROL_OBSERVATION, ExecutionStatus.UNKNOWN,
                            fresh.nativeExecutionId(), result.nativeStatus(), now, req.getEventId(),
                            result.evidence(), result.error());
                    controlInboxRepo.updateStatus(req.getTenantId(), req.getEventId(), "REJECTED",
                            result.error() != null ? result.error().message() : "Control failed", now);
                }
            }
        });

        if (result.outcome() == ControlResult.Outcome.ALREADY_TERMINAL) {
            reconciliationService.reconcileAttempt(intent.intentId(), req.getEventId());
        }
    }

    private void quarantineMalformedControl(Instant now, String redacted, String reason) {
        String id = "malformed:" + java.util.UUID.randomUUID();
        insertControlSafe(new ControlInboxRecord(
                "__INVALID__", id, id, "", "", "", null, "", 0, "", reason,
                redacted, "QUARANTINED", reason, now, now));
    }

    private void insertControlSafe(ControlInboxRecord rec) {
        try {
            controlInboxRepo.insert(rec);
        } catch (DuplicateKeyException ignored) {
            log.debug("Concurrent control_inbox insert for {}:{}", rec.tenantId(), rec.eventId());
        }
    }

    private static String nonNull(String s) {
        return s != null ? s : "";
    }
}

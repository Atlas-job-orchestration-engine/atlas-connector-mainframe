package com.example.jclcli.atlas.service;

import com.example.jclcli.atlas.configuration.AtlasConnectorProperties;
import com.example.jclcli.atlas.contract.ControlAction;
import com.example.jclcli.atlas.contract.ErrorDetail;
import com.example.jclcli.atlas.contract.Evidence;
import com.example.jclcli.atlas.contract.ExecutionRequest;
import com.example.jclcli.atlas.contract.ExecutionStatus;
import com.example.jclcli.atlas.contract.ObservationKind;
import com.example.jclcli.atlas.observability.ConnectorMetrics;
import com.example.jclcli.atlas.observability.StructuredMdc;
import com.example.jclcli.atlas.persistence.CommandInboxRepository;
import com.example.jclcli.atlas.persistence.CommandInboxRepository.CommandInboxRecord;
import com.example.jclcli.atlas.persistence.ControlInboxRepository;
import com.example.jclcli.atlas.persistence.ControlInboxRepository.ControlInboxRecord;
import com.example.jclcli.atlas.persistence.ObservationCursorRepository;
import com.example.jclcli.atlas.persistence.SubmissionIntentRepository;
import com.example.jclcli.atlas.persistence.SubmissionIntentRepository.SubmissionIntentRecord;
import com.example.jclcli.atlas.security.CanonicalFingerprint;
import com.example.jclcli.atlas.security.PayloadRedactor;
import com.example.jclcli.atlas.validation.ExecutionRequestValidator;
import com.example.jclcli.atlas.validation.RequestValidationResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Durable Phase 1 & Phase 2 handler for inbound Atlas EXECUTION_REQUESTED messages.
 */
@Service
public class ExecutionCommandService {

    private static final Logger log = LoggerFactory.getLogger(ExecutionCommandService.class);

    public enum CommandHandlingOutcome {
        ACCEPTED,
        DUPLICATE,
        REJECTED,
        QUARANTINED
    }

    public static final class TransientRegistryException extends RuntimeException {
        public TransientRegistryException(String message) {
            super(message);
        }
    }

    private final ExecutionRequestValidator validator;
    private final CommandInboxRepository commandInboxRepo;
    private final SubmissionIntentRepository intentRepo;
    private final ControlInboxRepository controlInboxRepo;
    private final ObservationCursorRepository cursorRepo;
    private final ObservationService observationService;
    private final AtlasConnectorProperties properties;
    private final ObjectMapper mapper;
    private final Clock clock;
    private final ConnectorMetrics metrics;

    public ExecutionCommandService(
            ExecutionRequestValidator validator,
            CommandInboxRepository commandInboxRepo,
            SubmissionIntentRepository intentRepo,
            ControlInboxRepository controlInboxRepo,
            ObservationCursorRepository cursorRepo,
            ObservationService observationService,
            AtlasConnectorProperties properties,
            ObjectMapper mapper,
            Clock clock,
            ConnectorMetrics metrics) {
        this.validator = validator;
        this.commandInboxRepo = commandInboxRepo;
        this.intentRepo = intentRepo;
        this.controlInboxRepo = controlInboxRepo;
        this.cursorRepo = cursorRepo;
        this.observationService = observationService;
        this.properties = properties;
        this.mapper = mapper;
        this.clock = clock;
        this.metrics = metrics;
    }

    @Transactional
    public CommandHandlingOutcome processRawExecutionRequest(
            String rawPayload,
            String kafkaKey,
            String topic,
            int partition,
            long offset) {
        long startNanos = System.nanoTime();
        metrics.incrementCommandsReceived();
        Instant now = clock.instant();
        String fingerprint = CanonicalFingerprint.sha256(mapper, rawPayload);
        String redacted = PayloadRedactor.redactJson(mapper, rawPayload);

        ExecutionRequest req;
        try {
            req = mapper.readValue(rawPayload, ExecutionRequest.class);
        } catch (Exception ex) {
            metrics.incrementCommandsQuarantined();
            quarantineUnparseable("EXECUTION_REQUESTED", fingerprint, topic, partition, offset, now,
                    "MALFORMED_JSON: " + ex.getMessage(), redacted);
            metrics.recordCommandLatencyNanos(System.nanoTime() - startNanos);
            return CommandHandlingOutcome.QUARANTINED;
        }

        try (StructuredMdc.Scope ignored = StructuredMdc.withIds(
                req.getEventId(), req.getTenantId(), req.getApplicationId(),
                req.getWorkflowRunId(), req.getNodeId(), req.getJobRunId(),
                req.getAttemptId(), req.getCorrelationId())) {

            if (req.getTenantId() == null || req.getTenantId().isBlank()
                    || req.getEventId() == null || req.getEventId().isBlank()) {
                metrics.incrementCommandsQuarantined();
                quarantineUnparseable("EXECUTION_REQUESTED", fingerprint, topic, partition, offset, now,
                        "MISSING_TENANT_OR_EVENT_ID", redacted);
                return CommandHandlingOutcome.QUARANTINED;
            }

            Optional<CommandInboxRecord> existingEvent = commandInboxRepo.findByEventId(req.getTenantId(), req.getEventId());
            if (existingEvent.isPresent()) {
                CommandInboxRecord prev = existingEvent.get();
                if (fingerprint.equals(prev.payloadFingerprint())) {
                    metrics.incrementCommandsDuplicate();
                    log.info("Deduplicated EXECUTION_REQUESTED eventId={} tenantId={}", req.getEventId(), req.getTenantId());
                    return CommandHandlingOutcome.DUPLICATE;
                }
                metrics.incrementCommandsQuarantined();
                log.warn("Conflicting payload for duplicate eventId={} tenantId={}", req.getEventId(), req.getTenantId());
                if (req.getAttemptId() != null && !req.getAttemptId().isBlank()) {
                    cursorRepo.recordConflictAudit(req.getTenantId(), req.getAttemptId(), null,
                            "CONFLICTING_EVENT_ID_PAYLOAD",
                            "Existing fingerprint " + prev.payloadFingerprint() + " != " + fingerprint, now);
                }
                return CommandHandlingOutcome.QUARANTINED;
            }

            RequestValidationResult validation = validator.validate(req, kafkaKey);
            if (validation.status() == RequestValidationResult.Status.REGISTRY_UNAVAILABLE) {
                throw new TransientRegistryException(validation.reason());
            }
            if (validation.status() == RequestValidationResult.Status.REJECTED) {
                metrics.incrementCommandsRejected();
                insertInboxSafe(req.getTenantId(), req.getEventId(),
                        req.getEventType() != null ? req.getEventType() : "EXECUTION_REQUESTED",
                        fingerprint, topic, partition, offset, now,
                        "REJECTED", validation.errorCode() + ": " + validation.reason(), redacted);
                log.warn("Rejected EXECUTION_REQUESTED {}: {}", validation.errorCode(), validation.reason());
                return CommandHandlingOutcome.REJECTED;
            }

            // Execution-level idempotency: (tenantId, jobRunId, attemptId)
            Optional<SubmissionIntentRecord> existingAttempt = intentRepo.findByTenantAndAttempt(
                    req.getTenantId(), req.getJobRunId(), req.getAttemptId());
            if (existingAttempt.isPresent()) {
                SubmissionIntentRecord prevIntent = existingAttempt.get();
                if (isSameExecutionAttemptPayload(prevIntent, req)) {
                    metrics.incrementCommandsDuplicate();
                    insertInboxSafe(req.getTenantId(), req.getEventId(), req.getEventType(),
                            fingerprint, topic, partition, offset, now,
                            "DUPLICATE", "Attempt already accepted under eventId " + prevIntent.requestEventId(), redacted);
                    log.info("Deduplicated new eventId={} for existing attemptId={}", req.getEventId(), req.getAttemptId());
                    return CommandHandlingOutcome.DUPLICATE;
                } else {
                    metrics.incrementCommandsQuarantined();
                    insertInboxSafe(req.getTenantId(), req.getEventId(), req.getEventType(),
                            fingerprint, topic, partition, offset, now,
                            "QUARANTINED", "CONFLICTING_ATTEMPT_PAYLOAD", redacted);
                    cursorRepo.recordConflictAudit(req.getTenantId(), req.getAttemptId(), prevIntent.nativeExecutionId(),
                            "CONFLICTING_ATTEMPT_PAYLOAD",
                            "Attempt " + req.getAttemptId() + " received conflicting idempotencyKey/target/params", now);
                    return CommandHandlingOutcome.QUARANTINED;
                }
            }

            // Check tenant-scoped idempotencyKey uniqueness against other attempts
            Optional<SubmissionIntentRecord> existingIdemp = intentRepo.findByTenantAndIdempotencyKey(
                    req.getTenantId(), req.getIdempotencyKey());
            if (existingIdemp.isPresent()) {
                metrics.incrementCommandsQuarantined();
                insertInboxSafe(req.getTenantId(), req.getEventId(), req.getEventType(),
                        fingerprint, topic, partition, offset, now,
                        "QUARANTINED", "CONFLICTING_IDEMPOTENCY_KEY_REUSE", redacted);
                log.warn("Rejected conflicting idempotencyKey={} reuse across attempts", req.getIdempotencyKey());
                return CommandHandlingOutcome.QUARANTINED;
            }

            // Durable acceptance transaction: inbox + intent + COMMAND_ACCEPTED outbox
            insertInboxSafe(req.getTenantId(), req.getEventId(), req.getEventType(),
                    fingerprint, topic, partition, offset, now,
                    "ACCEPTED", null, redacted);

            SubmissionIntentRecord intent = new SubmissionIntentRecord(
                    UUID.randomUUID(),
                    req.getTenantId(),
                    req.getApplicationId(),
                    req.getWorkflowRunId(),
                    req.getNodeId(),
                    req.getJobRunId(),
                    req.getAttemptId(),
                    req.getAttemptNumber(),
                    req.getIdempotencyKey(),
                    req.getEventId(),
                    req.getConnectorType(),
                    req.getJobType(),
                    req.getTargetRef(),
                    req.getTargetVersion(),
                    req.getJobDefinitionVersion(),
                    req.getCorrelationId(),
                    req.getCausationId(),
                    req.getEffectivePriority(),
                    req.getSubmissionDeadlineAt(),
                    rawPayload,
                    null,
                    "PENDING_DISPATCH",
                    ExecutionStatus.SUBMITTING,
                    1L,
                    null,
                    null,
                    0L,
                    null,
                    null,
                    false,
                    null,
                    now,
                    now);
            intentRepo.insertIntent(intent);
            observationService.enqueueInitialCommandAccepted(intent, now);

            // Coordinate any early out-of-order control requests (e.g. CANCEL arriving before EXECUTION_REQUESTED)
            List<ControlInboxRecord> deferredControls = controlInboxRepo.findDeferredByAttempt(
                    req.getTenantId(), req.getAttemptId());
            for (ControlInboxRecord ctrl : deferredControls) {
                if (ControlAction.CANCEL.name().equals(ctrl.controlAction())
                        && ctrl.jobRunId().equals(req.getJobRunId())) {
                    Optional<SubmissionIntentRecord> cancelled = intentRepo.cancelPendingBeforeDispatch(
                            intent.intentId(), 0L, ctrl.controlRequestId(), now);
                    if (cancelled.isPresent()) {
                        SubmissionIntentRecord updated = cancelled.get();
                        observationService.enqueueLifecycleObservation(
                                updated,
                                updated.observationSequence(),
                                ObservationKind.CONTROL_OBSERVATION,
                                ExecutionStatus.CANCELLED,
                                null,
                                "CANCELLED_BEFORE_DISPATCH",
                                now,
                                ctrl.eventId(),
                                new Evidence(properties.getConnector().getConnectorEvidenceSource(),
                                        "control:" + ctrl.controlRequestId(), null),
                                new ErrorDetail("CANCELLED_BEFORE_DISPATCH",
                                        "Cancelled by deferred early CANCEL control request", false));
                        controlInboxRepo.updateStatus(ctrl.tenantId(), ctrl.eventId(), "COMPLETED", null, now);
                    }
                }
            }

            metrics.incrementCommandsAccepted();
            log.info("Durably accepted EXECUTION_REQUESTED attemptId={} target={}:v{}",
                    req.getAttemptId(), req.getTargetRef(), req.getTargetVersion());
            return CommandHandlingOutcome.ACCEPTED;
        } finally {
            metrics.recordCommandLatencyNanos(System.nanoTime() - startNanos);
        }
    }

    private void quarantineUnparseable(
            String eventType,
            String fingerprint,
            String topic,
            int partition,
            long offset,
            Instant now,
            String reason,
            String redactedPayload) {
        String syntheticEventId = "malformed:" + topic + ":" + partition + ":" + offset + ":" + fingerprint.substring(0, 12);
        insertInboxSafe("__INVALID__", syntheticEventId, eventType, fingerprint, topic, partition, offset,
                now, "QUARANTINED", reason, redactedPayload);
    }

    private void insertInboxSafe(
            String tenantId,
            String eventId,
            String eventType,
            String fingerprint,
            String topic,
            int partition,
            long offset,
            Instant now,
            String status,
            String rejectionReason,
            String redactedPayload) {
        try {
            commandInboxRepo.insert(
                    tenantId, eventId, eventType, fingerprint, topic, partition, offset,
                    now, status, rejectionReason, redactedPayload);
        } catch (DuplicateKeyException ignored) {
            log.debug("Concurrent inbox insert already recorded for {}:{}", tenantId, eventId);
        }
    }

    private boolean isSameExecutionAttemptPayload(SubmissionIntentRecord existing, ExecutionRequest incoming) {
        try {
            ExecutionRequest prev = mapper.readValue(existing.requestPayload(), ExecutionRequest.class);
            return Objects.equals(existing.idempotencyKey(), incoming.getIdempotencyKey())
                    && Objects.equals(existing.targetRef(), incoming.getTargetRef())
                    && existing.targetVersion() == incoming.getTargetVersion()
                    && existing.jobDefinitionVersion() == incoming.getJobDefinitionVersion()
                    && existing.attemptNumber() == incoming.getAttemptNumber()
                    && Objects.equals(prev.getParameters(), incoming.getParameters());
        } catch (Exception ex) {
            return false;
        }
    }
}

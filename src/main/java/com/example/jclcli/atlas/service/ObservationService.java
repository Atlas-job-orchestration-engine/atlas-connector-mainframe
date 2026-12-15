package com.example.jclcli.atlas.service;

import com.example.jclcli.atlas.configuration.AtlasConnectorProperties;
import com.example.jclcli.atlas.contract.BusinessOutcome;
import com.example.jclcli.atlas.contract.ErrorDetail;
import com.example.jclcli.atlas.contract.Evidence;
import com.example.jclcli.atlas.contract.ExecutionMetric;
import com.example.jclcli.atlas.contract.ExecutionObservation;
import com.example.jclcli.atlas.contract.ExecutionStatus;
import com.example.jclcli.atlas.contract.ExecutionTiming;
import com.example.jclcli.atlas.contract.ObservationKind;
import com.example.jclcli.atlas.observability.ConnectorMetrics;
import com.example.jclcli.atlas.persistence.ConnectorOutboxRepository;
import com.example.jclcli.atlas.persistence.ObservationCursorRepository;
import com.example.jclcli.atlas.persistence.ObservationCursorRepository.CursorRecord;
import com.example.jclcli.atlas.persistence.SubmissionIntentRepository;
import com.example.jclcli.atlas.persistence.SubmissionIntentRepository.SubmissionIntentRecord;
import com.example.jclcli.atlas.port.ObservationResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Normalizes execution facts into the Atlas observation contract and commits durable outbox records transactionally.
 */
@Service
public class ObservationService {

    private static final Logger log = LoggerFactory.getLogger(ObservationService.class);
    private static final String EVENT_TYPE = "EXECUTION_OBSERVED";

    private final AtlasConnectorProperties properties;
    private final SubmissionIntentRepository intentRepo;
    private final ObservationCursorRepository cursorRepo;
    private final ConnectorOutboxRepository outboxRepo;
    private final ObjectMapper mapper;
    private final Clock clock;
    private final ConnectorMetrics metrics;

    public ObservationService(
            AtlasConnectorProperties properties,
            SubmissionIntentRepository intentRepo,
            ObservationCursorRepository cursorRepo,
            ConnectorOutboxRepository outboxRepo,
            ObjectMapper mapper,
            Clock clock,
            ConnectorMetrics metrics) {
        this.properties = properties;
        this.intentRepo = intentRepo;
        this.cursorRepo = cursorRepo;
        this.outboxRepo = outboxRepo;
        this.mapper = mapper;
        this.clock = clock;
        this.metrics = metrics;
    }

    @Transactional
    public void enqueueInitialCommandAccepted(SubmissionIntentRecord intent, Instant acceptedAt) {
        Evidence evidence = new Evidence(
                properties.getConnector().getConnectorEvidenceSource(),
                "intent:" + intent.intentId(),
                null);
        ExecutionObservation obs = new ExecutionObservation(
                properties.getConnector().getSchemaVersion(),
                UUID.randomUUID().toString(),
                EVENT_TYPE,
                acceptedAt,
                intent.tenantId(),
                intent.applicationId(),
                intent.workflowRunId(),
                intent.nodeId(),
                intent.jobRunId(),
                intent.attemptId(),
                intent.connectorType(),
                intent.targetRef(),
                intent.targetVersion(),
                intent.correlationId(),
                intent.requestEventId(),
                ObservationKind.COMMAND_ACCEPTED,
                ExecutionStatus.SUBMITTING,
                null,
                null,
                acceptedAt,
                intent.observationSequence(),
                evidence,
                null,
                BusinessOutcome.undetermined(),
                List.of(),
                null);

        cursorRepo.upsert(
                intent.tenantId(),
                intent.attemptId(),
                null,
                null,
                0L,
                acceptedAt,
                null,
                ExecutionStatus.SUBMITTING,
                writeJson(evidence),
                intent.observationSequence(),
                acceptedAt);

        enqueueOutbox(intent, obs, acceptedAt);
    }

    @Transactional
    public boolean recordNativeObservation(
            UUID intentId,
            ObservationResult obsResult,
            ObservationKind kindOverride,
            String causationId) {
        Optional<SubmissionIntentRecord> intentOpt = intentRepo.findByIntentId(intentId);
        if (intentOpt.isEmpty()) {
            return false;
        }
        SubmissionIntentRecord intent = intentOpt.get();
        Instant now = clock.instant();

        if (obsResult == null || obsResult.outcome() == ObservationResult.Outcome.NO_CHANGE) {
            return false;
        }
        if (obsResult.outcome() == ObservationResult.Outcome.INVALID) {
            metrics.incrementAuditConflicts();
            cursorRepo.recordConflictAudit(
                    intent.tenantId(),
                    intent.attemptId(),
                    obsResult.nativeExecutionId(),
                    "INVALID_OBSERVATION_EVIDENCE",
                    obsResult.error() != null ? obsResult.error().message() : "Invalid native observation",
                    now);
            return false;
        }
        if (obsResult.outcome() == ObservationResult.Outcome.UNAVAILABLE) {
            if (kindOverride == ObservationKind.RECONCILIATION) {
                return emitReconciliationUnknown(intent, obsResult, causationId, now);
            }
            return false;
        }

        if (intent.nativeExecutionId() != null
                && obsResult.nativeExecutionId() != null
                && !intent.nativeExecutionId().equals(obsResult.nativeExecutionId())) {
            metrics.incrementAuditConflicts();
            cursorRepo.recordConflictAudit(
                    intent.tenantId(),
                    intent.attemptId(),
                    obsResult.nativeExecutionId(),
                    "NATIVE_IDENTITY_MISMATCH",
                    "Expected " + intent.nativeExecutionId() + ", got " + obsResult.nativeExecutionId(),
                    now);
            return false;
        }

        Optional<CursorRecord> cursorOpt = cursorRepo.find(intent.tenantId(), intent.attemptId());
        if (cursorOpt.isPresent()) {
            CursorRecord cursor = cursorOpt.get();
            if (obsResult.nativeEventId() != null
                    && obsResult.nativeEventId().equals(cursor.nativeEventId())) {
                log.debug("Ignoring duplicate nativeEventId={} for attemptId={}",
                        obsResult.nativeEventId(), intent.attemptId());
                return false;
            }
            if (obsResult.nativeSourceVersion() != null
                    && obsResult.nativeSourceVersion() < cursor.nativeSourceVersion()) {
                metrics.incrementAuditConflicts();
                cursorRepo.recordConflictAudit(
                        intent.tenantId(),
                        intent.attemptId(),
                        obsResult.nativeExecutionId(),
                        "STALE_SOURCE_VERSION",
                        "Version " + obsResult.nativeSourceVersion() + " < " + cursor.nativeSourceVersion(),
                        now);
                return false;
            }
            if (obsResult.observedAt() != null
                    && cursor.nativeObservedAt() != null
                    && obsResult.observedAt().isBefore(cursor.nativeObservedAt())
                    && !obsResult.executionStatus().isTerminal()) {
                metrics.incrementAuditConflicts();
                cursorRepo.recordConflictAudit(
                        intent.tenantId(),
                        intent.attemptId(),
                        obsResult.nativeExecutionId(),
                        "OUT_OF_ORDER_OBSERVATION",
                        "ObservedAt " + obsResult.observedAt() + " before " + cursor.nativeObservedAt(),
                        now);
                return false;
            }
        }

        ExecutionStatus incomingStatus = obsResult.executionStatus();
        if (intent.executionStatus().isTerminal()) {
            if (!incomingStatus.isTerminal()) {
                metrics.incrementAuditConflicts();
                cursorRepo.recordConflictAudit(
                        intent.tenantId(),
                        intent.attemptId(),
                        obsResult.nativeExecutionId(),
                        "TERMINAL_REGRESSION_BLOCKED",
                        "Rejected late status " + incomingStatus + " after terminal " + intent.executionStatus(),
                        now);
                return false;
            }
            if (incomingStatus != intent.executionStatus()) {
                metrics.incrementAuditConflicts();
                cursorRepo.recordConflictAudit(
                        intent.tenantId(),
                        intent.attemptId(),
                        obsResult.nativeExecutionId(),
                        "CONFLICTING_TERMINAL_EVIDENCE",
                        "Conflicting terminal status " + incomingStatus + " vs " + intent.executionStatus(),
                        now);
            }
            return false;
        }

        if (incomingStatus == intent.executionStatus()
                && kindOverride == null
                && obsResult.nativeEventId() == null) {
            return false;
        }

        ObservationKind kind = kindOverride != null
                ? kindOverride
                : determineKind(incomingStatus);

        String nextInternalState = incomingStatus.isTerminal()
                ? "TERMINAL"
                : (incomingStatus == ExecutionStatus.UNKNOWN ? "UNCERTAIN" : "DISPATCHED");

        Instant startedAt = obsResult.timing() != null ? obsResult.timing().startedAt() : null;
        Instant endedAt = incomingStatus.isTerminal()
                ? (obsResult.timing() != null && obsResult.timing().endedAt() != null
                    ? obsResult.timing().endedAt() : obsResult.observedAt())
                : null;

        long seq = intentRepo.allocateNextSequenceAndUpdateStatus(
                intent.intentId(),
                nextInternalState,
                incomingStatus,
                obsResult.nativeExecutionId(),
                startedAt,
                endedAt,
                now);

        long nextSourceVersion = obsResult.nativeSourceVersion() != null
                ? obsResult.nativeSourceVersion()
                : cursorOpt.map(CursorRecord::nativeSourceVersion).orElse(0L);

        ExecutionTiming timing = buildTiming(intent, startedAt, endedAt, obsResult.timing());
        Evidence evidence = obsResult.evidence() != null
                ? obsResult.evidence()
                : new Evidence(properties.getConnector().getEvidenceSource(), obsResult.nativeExecutionId(), obsResult.nativeEventId());

        cursorRepo.upsert(
                intent.tenantId(),
                intent.attemptId(),
                obsResult.nativeExecutionId() != null ? obsResult.nativeExecutionId() : intent.nativeExecutionId(),
                obsResult.nativeEventId(),
                nextSourceVersion,
                obsResult.observedAt() != null ? obsResult.observedAt() : now,
                obsResult.nativeStatus(),
                incomingStatus,
                writeJson(evidence),
                seq,
                now);

        ExecutionObservation observation = new ExecutionObservation(
                properties.getConnector().getSchemaVersion(),
                UUID.randomUUID().toString(),
                EVENT_TYPE,
                now,
                intent.tenantId(),
                intent.applicationId(),
                intent.workflowRunId(),
                intent.nodeId(),
                intent.jobRunId(),
                intent.attemptId(),
                intent.connectorType(),
                intent.targetRef(),
                intent.targetVersion(),
                intent.correlationId(),
                causationId != null ? causationId : intent.requestEventId(),
                kind,
                incomingStatus,
                obsResult.nativeExecutionId() != null ? obsResult.nativeExecutionId() : intent.nativeExecutionId(),
                obsResult.nativeStatus(),
                obsResult.observedAt() != null ? obsResult.observedAt() : now,
                seq,
                evidence,
                timing,
                BusinessOutcome.undetermined(),
                obsResult.metrics() != null ? obsResult.metrics() : List.of(),
                obsResult.error());

        enqueueOutbox(intent, observation, now);
        return true;
    }

    @Transactional
    public void enqueueLifecycleObservation(
            SubmissionIntentRecord intent,
            long sequence,
            ObservationKind kind,
            ExecutionStatus status,
            String nativeExecutionId,
            String nativeStatus,
            Instant observedAt,
            String causationId,
            Evidence evidence,
            ErrorDetail error) {
        Instant now = clock.instant();
        Evidence finalEvidence = evidence != null
                ? evidence
                : new Evidence(properties.getConnector().getConnectorEvidenceSource(), "intent:" + intent.intentId(), null);

        cursorRepo.upsert(
                intent.tenantId(),
                intent.attemptId(),
                nativeExecutionId,
                finalEvidence.nativeEventId(),
                0L,
                observedAt != null ? observedAt : now,
                nativeStatus,
                status,
                writeJson(finalEvidence),
                sequence,
                now);

        ExecutionObservation observation = new ExecutionObservation(
                properties.getConnector().getSchemaVersion(),
                UUID.randomUUID().toString(),
                EVENT_TYPE,
                now,
                intent.tenantId(),
                intent.applicationId(),
                intent.workflowRunId(),
                intent.nodeId(),
                intent.jobRunId(),
                intent.attemptId(),
                intent.connectorType(),
                intent.targetRef(),
                intent.targetVersion(),
                intent.correlationId(),
                causationId != null ? causationId : intent.requestEventId(),
                kind,
                status,
                nativeExecutionId,
                nativeStatus,
                observedAt != null ? observedAt : now,
                sequence,
                finalEvidence,
                null,
                BusinessOutcome.undetermined(),
                List.of(),
                error);

        enqueueOutbox(intent, observation, now);
    }

    private boolean emitReconciliationUnknown(
            SubmissionIntentRecord intent,
            ObservationResult obsResult,
            String causationId,
            Instant now) {
        if (intent.executionStatus().isTerminal()) {
            return false;
        }
        long seq = intentRepo.allocateNextSequenceAndUpdateStatus(
                intent.intentId(),
                "UNCERTAIN",
                ExecutionStatus.UNKNOWN,
                intent.nativeExecutionId(),
                null,
                null,
                now);
        Evidence evidence = obsResult.evidence() != null
                ? obsResult.evidence()
                : new Evidence(properties.getConnector().getEvidenceSource(),
                        intent.nativeExecutionId() != null ? intent.nativeExecutionId() : "intent:" + intent.intentId(),
                        null);
        enqueueLifecycleObservation(
                intent,
                seq,
                ObservationKind.RECONCILIATION,
                ExecutionStatus.UNKNOWN,
                intent.nativeExecutionId(),
                obsResult.nativeStatus(),
                obsResult.observedAt() != null ? obsResult.observedAt() : now,
                causationId,
                evidence,
                obsResult.error());
        return true;
    }

    private static ObservationKind determineKind(ExecutionStatus status) {
        return switch (status) {
            case SUBMITTING -> ObservationKind.COMMAND_ACCEPTED;
            case SUBMITTED -> ObservationKind.SUBMISSION_ACKNOWLEDGED;
            case QUEUED, RUNNING -> ObservationKind.NATIVE_PROGRESS;
            case SUCCEEDED, FAILED, CANCELLED, TIMED_OUT -> ObservationKind.NATIVE_TERMINAL;
            case UNKNOWN -> ObservationKind.UNCERTAIN;
        };
    }

    private static ExecutionTiming buildTiming(
            SubmissionIntentRecord intent,
            Instant startedAt,
            Instant endedAt,
            ExecutionTiming incoming) {
        if (incoming != null && (incoming.startedAt() != null || incoming.endedAt() != null || incoming.executionDurationMs() != null)) {
            return incoming;
        }
        Instant effStart = startedAt != null ? startedAt : intent.startedAt();
        if (effStart == null && endedAt == null) {
            return null;
        }
        Long dur = (effStart != null && endedAt != null)
                ? Math.max(0L, Duration.between(effStart, endedAt).toMillis())
                : null;
        return new ExecutionTiming(effStart, endedAt, dur);
    }

    private void enqueueOutbox(SubmissionIntentRecord intent, ExecutionObservation obs, Instant now) {
        String key = intent.tenantId() + ":" + intent.jobRunId();
        outboxRepo.insert(
                UUID.randomUUID(),
                intent.tenantId(),
                obs.eventId(),
                intent.attemptId(),
                obs.observationSequence(),
                properties.getKafka().getTopics().getExecutionObserved(),
                key,
                writeJson(obs),
                now);
    }

    private String writeJson(Object obj) {
        try {
            return mapper.writeValueAsString(obj);
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to serialize JSON", ex);
        }
    }
}

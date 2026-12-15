package com.example.jclcli.atlas.service;

import com.example.jclcli.atlas.configuration.AtlasConnectorProperties;
import com.example.jclcli.atlas.configuration.TargetConfigurationResolver;
import com.example.jclcli.atlas.configuration.TargetConfigurationResolver.RegistryUnavailableException;
import com.example.jclcli.atlas.contract.ErrorDetail;
import com.example.jclcli.atlas.contract.Evidence;
import com.example.jclcli.atlas.contract.ExecutionRequest;
import com.example.jclcli.atlas.contract.ExecutionStatus;
import com.example.jclcli.atlas.contract.ObservationKind;
import com.example.jclcli.atlas.contract.TargetSnapshot;
import com.example.jclcli.atlas.observability.ConnectorMetrics;
import com.example.jclcli.atlas.observability.StructuredMdc;
import com.example.jclcli.atlas.persistence.ObservationCursorRepository;
import com.example.jclcli.atlas.persistence.SubmissionIntentRepository;
import com.example.jclcli.atlas.persistence.SubmissionIntentRepository.SubmissionIntentRecord;
import com.example.jclcli.atlas.port.NativeEvent;
import com.example.jclcli.atlas.port.NativeExecutionAdapter;
import com.example.jclcli.atlas.port.NativeObservationAdapter;
import com.example.jclcli.atlas.port.ObservationResult;
import com.example.jclcli.atlas.port.SubmissionReceipt;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

import java.time.Clock;
import java.time.Instant;
import java.util.Deque;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedDeque;

/**
 * Coordinates Phase 3 (bounded dispatch outside DB transactions), Phase 4 (fenced receipt recording),
 * and Phase 5 (authoritative native event normalization & correlation).
 */
@Service
public class ExecutionLifecycleService {

    private static final Logger log = LoggerFactory.getLogger(ExecutionLifecycleService.class);

    private record BufferedNativeEvent(NativeEvent event, Instant receivedAt) {
    }

    private final TargetConfigurationResolver targetResolver;
    private final NativeExecutionAdapter executionAdapter;
    private final NativeObservationAdapter observationAdapter;
    private final SubmissionIntentRepository intentRepo;
    private final ObservationCursorRepository cursorRepo;
    private final ObservationService observationService;
    private final AtlasConnectorProperties properties;
    private final TransactionTemplate txTemplate;
    private final ObjectMapper mapper;
    private final Clock clock;
    private final ConnectorMetrics metrics;
    private final Deque<BufferedNativeEvent> earlyNativeEvents = new ConcurrentLinkedDeque<>();

    public ExecutionLifecycleService(
            TargetConfigurationResolver targetResolver,
            NativeExecutionAdapter executionAdapter,
            NativeObservationAdapter observationAdapter,
            SubmissionIntentRepository intentRepo,
            ObservationCursorRepository cursorRepo,
            ObservationService observationService,
            AtlasConnectorProperties properties,
            TransactionTemplate txTemplate,
            ObjectMapper mapper,
            Clock clock,
            ConnectorMetrics metrics) {
        this.targetResolver = targetResolver;
        this.executionAdapter = executionAdapter;
        this.observationAdapter = observationAdapter;
        this.intentRepo = intentRepo;
        this.cursorRepo = cursorRepo;
        this.observationService = observationService;
        this.properties = properties;
        this.txTemplate = txTemplate;
        this.mapper = mapper;
        this.clock = clock;
        this.metrics = metrics;
    }

    public void dispatchClaimedIntent(SubmissionIntentRecord claimed) {
        try (StructuredMdc.Scope ignored = StructuredMdc.withIntent(claimed, claimed.requestEventId(), null)) {
            Instant now = clock.instant();
            if (claimed.submissionDeadlineAt().isBefore(now)) {
                recordExpiredDeadline(claimed, now);
                return;
            }
            if (claimed.cancelRequested()) {
                recordCancelledBeforeDispatch(claimed, now);
                return;
            }

            ExecutionRequest req;
            try {
                req = mapper.readValue(claimed.requestPayload(), ExecutionRequest.class);
            } catch (Exception ex) {
                recordRejection(claimed, new ErrorDetail("CORRUPT_STORED_PAYLOAD", ex.getMessage(), false), now);
                return;
            }

            TargetSnapshot target;
            try {
                target = targetResolver.resolve(claimed.tenantId(), claimed.targetRef(), claimed.targetVersion())
                        .orElse(null);
            } catch (RegistryUnavailableException ex) {
                if (claimed.submissionDeadlineAt().isBefore(clock.instant())) {
                    recordRejection(claimed, new ErrorDetail("REGISTRY_UNAVAILABLE_DEADLINE_EXPIRED",
                            ex.getMessage(), false), clock.instant());
                } else {
                    releaseBackToPendingIfBeforeDispatch(claimed, clock.instant());
                }
                return;
            }

            if (target == null) {
                recordRejection(claimed, new ErrorDetail("UNKNOWN_TARGET",
                        "Target snapshot unavailable for immutable version", false), now);
                return;
            }

            // Re-check deadline and cancel immediately before remote native side effect
            Optional<SubmissionIntentRecord> fresh = intentRepo.findByIntentId(claimed.intentId());
            if (fresh.isPresent() && fresh.get().cancelRequested()) {
                recordCancelledBeforeDispatch(claimed, clock.instant());
                return;
            }
            if (claimed.submissionDeadlineAt().isBefore(clock.instant())) {
                recordExpiredDeadline(claimed, clock.instant());
                return;
            }

            // Remote native agent invocation MUST run outside DB transactions
            SubmissionReceipt receipt;
            try {
                receipt = executionAdapter.submit(req, target);
            } catch (Exception ex) {
                log.warn("Adapter submit threw unexpected exception for attemptId={}: {}",
                        claimed.attemptId(), ex.getMessage());
                receipt = new SubmissionReceipt(
                        SubmissionReceipt.Outcome.UNCERTAIN,
                        null,
                        null,
                        clock.instant(),
                        new Evidence(properties.getConnector().getEvidenceSource(),
                                "intent:" + claimed.intentId(), null),
                        new ErrorDetail("ADAPTER_TRANSPORT_EXCEPTION", ex.getMessage(), true));
            }

            recordSubmissionReceipt(claimed, receipt);
        }
    }

    public void recordExpiredDeadline(SubmissionIntentRecord intent, Instant now) {
        txTemplate.executeWithoutResult(status -> {
            Optional<SubmissionIntentRecord> freshOpt = intentRepo.findByIntentId(intent.intentId());
            if (freshOpt.isEmpty()) {
                return;
            }
            SubmissionIntentRecord fresh = freshOpt.get();
            if (fresh.executionStatus().isTerminal()) {
                return;
            }
            long nextSeq = fresh.observationSequence() + 1;
            boolean updated = intentRepo.recordSubmissionOutcomeWithFencing(
                    fresh.intentId(),
                    fresh.fencingToken(),
                    "REJECTED",
                    ExecutionStatus.FAILED,
                    null,
                    null,
                    nextSeq,
                    now);
            if (!updated) {
                return;
            }
            observationService.enqueueLifecycleObservation(
                    fresh,
                    nextSeq,
                    ObservationKind.SUBMISSION_REJECTED,
                    ExecutionStatus.FAILED,
                    null,
                    null,
                    now,
                    fresh.requestEventId(),
                    new Evidence(properties.getConnector().getConnectorEvidenceSource(),
                            "intent:" + fresh.intentId(), null),
                    new ErrorDetail("SUBMISSION_DEADLINE_EXPIRED",
                            "Submission deadline expired before dispatch", false));
        });
    }

    public boolean onNativeEvent(NativeEvent event) {
        if (event == null || event.nativeExecutionId() == null || event.nativeExecutionId().isBlank()) {
            return false;
        }
        Optional<SubmissionIntentRecord> intentOpt = intentRepo.findByNativeExecutionId(event.nativeExecutionId());
        if (intentOpt.isEmpty()) {
            String[] parts = event.nativeExecutionId().split(":", 4);
            if (parts.length == 4 && !parts[1].isBlank() && !parts[3].isBlank()) {
                intentOpt = intentRepo.findByNativeTrackingSuffix(parts[1], parts[3]);
            }
        }
        if (intentOpt.isEmpty()) {
            pruneEarlyEvents();
            earlyNativeEvents.addLast(new BufferedNativeEvent(event, clock.instant()));
            log.debug("Buffered early native event for nativeExecutionId={}", event.nativeExecutionId());
            return false;
        }
        SubmissionIntentRecord intent = intentOpt.get();
        NativeEvent canonicalEvent = (intent.nativeExecutionId() != null
                && !intent.nativeExecutionId().isBlank()
                && !intent.nativeExecutionId().contains(":PENDING:")
                && !intent.nativeExecutionId().equals(event.nativeExecutionId()))
                ? new NativeEvent(
                        intent.nativeExecutionId(), event.nativeEventId(), event.nativeSourceVersion(),
                        event.nativeStatus(), event.returnCode(), event.failureCode(), event.detail(),
                        event.startedAt(), event.endedAt(), event.observedAt())
                : event;
        return processEventForIntent(intent, canonicalEvent);
    }

    private boolean processEventForIntent(SubmissionIntentRecord intent, NativeEvent event) {
        try (StructuredMdc.Scope ignored = StructuredMdc.withIntent(intent, event.nativeEventId(), null)) {
            TargetSnapshot target;
            try {
                target = targetResolver.resolve(intent.tenantId(), intent.targetRef(), intent.targetVersion())
                        .orElse(null);
            } catch (RegistryUnavailableException ex) {
                log.warn("Target registry unavailable when normalizing native event for attemptId={}", intent.attemptId());
                return false;
            }
            if (target == null) {
                return false;
            }
            ObservationResult obs = observationAdapter.normalize(event, target);
            return observationService.recordNativeObservation(intent.intentId(), obs, null, intent.requestEventId());
        }
    }

    private void recordSubmissionReceipt(SubmissionIntentRecord claimed, SubmissionReceipt receipt) {
        Instant now = clock.instant();
        txTemplate.executeWithoutResult(status -> {
            Optional<SubmissionIntentRecord> currentOpt = intentRepo.findByIntentId(claimed.intentId());
            if (currentOpt.isEmpty()) {
                return;
            }
            SubmissionIntentRecord current = currentOpt.get();
            long nextSeq = current.observationSequence() + 1;

            switch (receipt.outcome()) {
                case ACKNOWLEDGED -> {
                    boolean ok = intentRepo.recordSubmissionOutcomeWithFencing(
                            claimed.intentId(),
                            claimed.fencingToken(),
                            "DISPATCHED",
                            ExecutionStatus.SUBMITTED,
                            receipt.nativeExecutionId(),
                            receipt.observedAt() != null ? receipt.observedAt() : now,
                            nextSeq,
                            now);
                    if (!ok) {
                        metrics.incrementAuditConflicts();
                        cursorRepo.recordConflictAudit(claimed.tenantId(), claimed.attemptId(),
                                receipt.nativeExecutionId(), "STALE_WORKER_FENCED",
                                "Submission worker lease was fenced before recording ACKNOWLEDGED receipt", now);
                        return;
                    }
                    observationService.enqueueLifecycleObservation(
                            current,
                            nextSeq,
                            ObservationKind.SUBMISSION_ACKNOWLEDGED,
                            ExecutionStatus.SUBMITTED,
                            receipt.nativeExecutionId(),
                            receipt.nativeStatus(),
                            receipt.observedAt() != null ? receipt.observedAt() : now,
                            current.requestEventId(),
                            receipt.evidence(),
                            null);
                }
                case REJECTED -> {
                    boolean ok = intentRepo.recordSubmissionOutcomeWithFencing(
                            claimed.intentId(),
                            claimed.fencingToken(),
                            "REJECTED",
                            ExecutionStatus.FAILED,
                            null,
                            null,
                            nextSeq,
                            now);
                    if (!ok) {
                        return;
                    }
                    observationService.enqueueLifecycleObservation(
                            current,
                            nextSeq,
                            ObservationKind.SUBMISSION_REJECTED,
                            ExecutionStatus.FAILED,
                            null,
                            receipt.nativeStatus(),
                            receipt.observedAt() != null ? receipt.observedAt() : now,
                            current.requestEventId(),
                            receipt.evidence(),
                            receipt.error() != null
                                    ? receipt.error()
                                    : new ErrorDetail("SUBMISSION_REJECTED", "Target rejected submission", false));
                }
                case UNCERTAIN -> {
                    boolean ok = intentRepo.recordSubmissionOutcomeWithFencing(
                            claimed.intentId(),
                            claimed.fencingToken(),
                            "UNCERTAIN",
                            ExecutionStatus.UNKNOWN,
                            receipt.nativeExecutionId(),
                            null,
                            nextSeq,
                            now);
                    if (!ok) {
                        return;
                    }
                    observationService.enqueueLifecycleObservation(
                            current,
                            nextSeq,
                            ObservationKind.UNCERTAIN,
                            ExecutionStatus.UNKNOWN,
                            receipt.nativeExecutionId(),
                            receipt.nativeStatus(),
                            receipt.observedAt() != null ? receipt.observedAt() : now,
                            current.requestEventId(),
                            receipt.evidence(),
                            receipt.error() != null
                                    ? receipt.error()
                                    : new ErrorDetail("SUBMISSION_UNCERTAIN",
                                            "Native submission outcome could not be established", true));
                }
            }
        });

        // Drain any early buffered native events that arrived concurrently right before receipt persistence
        if (receipt.outcome() == SubmissionReceipt.Outcome.ACKNOWLEDGED && receipt.nativeExecutionId() != null) {
            drainEarlyEventsForNativeId(receipt.nativeExecutionId());
        }
    }

    private void recordRejection(SubmissionIntentRecord claimed, ErrorDetail error, Instant now) {
        txTemplate.executeWithoutResult(status -> {
            Optional<SubmissionIntentRecord> freshOpt = intentRepo.findByIntentId(claimed.intentId());
            if (freshOpt.isEmpty()) {
                return;
            }
            SubmissionIntentRecord fresh = freshOpt.get();
            long nextSeq = fresh.observationSequence() + 1;
            if (!intentRepo.recordSubmissionOutcomeWithFencing(
                    claimed.intentId(), claimed.fencingToken(), "REJECTED", ExecutionStatus.FAILED,
                    null, null, nextSeq, now)) {
                return;
            }
            observationService.enqueueLifecycleObservation(
                    fresh, nextSeq, ObservationKind.SUBMISSION_REJECTED, ExecutionStatus.FAILED,
                    null, null, now, fresh.requestEventId(),
                    new Evidence(properties.getConnector().getConnectorEvidenceSource(),
                            "intent:" + fresh.intentId(), null),
                    error);
        });
    }

    private void recordCancelledBeforeDispatch(SubmissionIntentRecord claimed, Instant now) {
        txTemplate.executeWithoutResult(status -> {
            Optional<SubmissionIntentRecord> freshOpt = intentRepo.findByIntentId(claimed.intentId());
            if (freshOpt.isEmpty()) {
                return;
            }
            SubmissionIntentRecord fresh = freshOpt.get();
            long nextSeq = fresh.observationSequence() + 1;
            if (!intentRepo.recordSubmissionOutcomeWithFencing(
                    claimed.intentId(), claimed.fencingToken(), "TERMINAL", ExecutionStatus.CANCELLED,
                    null, null, nextSeq, now)) {
                return;
            }
            observationService.enqueueLifecycleObservation(
                    fresh, nextSeq, ObservationKind.CONTROL_OBSERVATION, ExecutionStatus.CANCELLED,
                    null, "CANCELLED_BEFORE_DISPATCH", now, fresh.requestEventId(),
                    new Evidence(properties.getConnector().getConnectorEvidenceSource(),
                            "control:" + fresh.cancelControlRequestId(), null),
                    new ErrorDetail("CANCELLED_BEFORE_DISPATCH",
                            "Cancelled before native execution dispatch", false));
        });
    }

    private void releaseBackToPendingIfBeforeDispatch(SubmissionIntentRecord claimed, Instant now) {
        txTemplate.executeWithoutResult(status -> {
            intentRepo.recordSubmissionOutcomeWithFencing(
                    claimed.intentId(), claimed.fencingToken(), "PENDING_DISPATCH", ExecutionStatus.SUBMITTING,
                    null, null, claimed.observationSequence(), now);
        });
    }

    private void drainEarlyEventsForNativeId(String nativeExecutionId) {
        pruneEarlyEvents();
        for (BufferedNativeEvent item : earlyNativeEvents) {
            if (nativeExecutionId.equals(item.event().nativeExecutionId()) && earlyNativeEvents.remove(item)) {
                intentRepo.findByNativeExecutionId(nativeExecutionId)
                        .ifPresent(intent -> processEventForIntent(intent, item.event()));
            }
        }
    }

    private void pruneEarlyEvents() {
        Instant cutoff = clock.instant().minusSeconds(60);
        earlyNativeEvents.removeIf(item -> item.receivedAt().isBefore(cutoff));
    }
}

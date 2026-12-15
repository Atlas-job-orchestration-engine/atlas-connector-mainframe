package com.example.jclcli.atlas.integration;

import com.example.jclcli.atlas.configuration.AtlasConnectorProperties;
import com.example.jclcli.atlas.contract.CapabilityDescriptor;
import com.example.jclcli.atlas.contract.CapabilitySupport;
import com.example.jclcli.atlas.contract.ErrorDetail;
import com.example.jclcli.atlas.contract.Evidence;
import com.example.jclcli.atlas.contract.ExecutionMetric;
import com.example.jclcli.atlas.contract.ExecutionRequest;
import com.example.jclcli.atlas.contract.ExecutionStatus;
import com.example.jclcli.atlas.contract.ExecutionTiming;
import com.example.jclcli.atlas.contract.TargetSnapshot;
import com.example.jclcli.atlas.port.ControlRequest;
import com.example.jclcli.atlas.port.ControlResult;
import com.example.jclcli.atlas.port.NativeEvent;
import com.example.jclcli.atlas.port.NativeExecutionAdapter;
import com.example.jclcli.atlas.port.NativeExecutionRef;
import com.example.jclcli.atlas.port.NativeObservationAdapter;
import com.example.jclcli.atlas.port.ObservationResult;
import com.example.jclcli.atlas.port.ReconciliationResult;
import com.example.jclcli.atlas.port.SubmissionIntent;
import com.example.jclcli.atlas.port.SubmissionReceipt;
import com.example.jclcli.atlas.port.ValidationResult;
import org.springframework.context.annotation.Primary;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * Deterministic native-agent boundary simulator active only under local-simulator profile or integration tests.
 * Replaces only NativeExecutionAdapter / NativeObservationAdapter while exercising real Kafka, PostgreSQL,
 * inbox/outbox, workers, and lifecycle state machine.
 */
@Component
@Primary
@Profile("local-simulator")
public class SimulatedNativeAgentAdapter implements NativeExecutionAdapter, NativeObservationAdapter {

    public enum BehaviorMode {
        HAPPY_PATH_WITH_PROGRESS,
        FAST_SUCCESS_SKIP_PROGRESS,
        DEFINITE_REJECTION,
        EXECUTION_FAILURE,
        UNCERTAIN_SUBMISSION,
        UNAVAILABLE_STATUS,
        CANCEL_RACES_WITH_SUCCESS,
        UNSUPPORTED_CANCEL
    }

    private final AtlasConnectorProperties properties;
    private final Clock clock;
    private final AtomicInteger jobSeq = new AtomicInteger(1000);
    private final AtomicInteger submitCallCount = new AtomicInteger(0);
    private final AtomicInteger activeSubmitConcurrency = new AtomicInteger(0);
    private final AtomicInteger peakSubmitConcurrency = new AtomicInteger(0);
    private final Map<String, ExecutionStatus> nativeStates = new ConcurrentHashMap<>();
    private final Map<String, Integer> nativeReturnCodes = new ConcurrentHashMap<>();
    private final Map<String, Instant> nativeStartedAt = new ConcurrentHashMap<>();
    private final Map<String, Instant> nativeEndedAt = new ConcurrentHashMap<>();
    private final Map<String, BehaviorMode> attemptModes = new ConcurrentHashMap<>();
    private volatile BehaviorMode defaultMode = BehaviorMode.HAPPY_PATH_WITH_PROGRESS;
    private volatile long simulatedSubmitDelayMs = 0L;
    private volatile Function<ExecutionRequest, SubmissionReceipt> customSubmitHook;

    public SimulatedNativeAgentAdapter(AtlasConnectorProperties properties, Clock clock) {
        this.properties = properties;
        this.clock = clock;
    }

    public void reset() {
        jobSeq.set(1000);
        submitCallCount.set(0);
        activeSubmitConcurrency.set(0);
        peakSubmitConcurrency.set(0);
        nativeStates.clear();
        nativeReturnCodes.clear();
        nativeStartedAt.clear();
        nativeEndedAt.clear();
        attemptModes.clear();
        defaultMode = BehaviorMode.HAPPY_PATH_WITH_PROGRESS;
        simulatedSubmitDelayMs = 0L;
        customSubmitHook = null;
    }

    public void setDefaultMode(BehaviorMode mode) {
        this.defaultMode = mode;
    }

    public void setModeForAttempt(String attemptId, BehaviorMode mode) {
        attemptModes.put(attemptId, mode);
    }

    public void setSimulatedSubmitDelayMs(long delayMs) {
        this.simulatedSubmitDelayMs = delayMs;
    }

    public void setCustomSubmitHook(Function<ExecutionRequest, SubmissionReceipt> hook) {
        this.customSubmitHook = hook;
    }

    public int getSubmitCallCount() {
        return submitCallCount.get();
    }

    public int getPeakSubmitConcurrency() {
        return peakSubmitConcurrency.get();
    }

    public void seedNativeState(String nativeExecutionId, ExecutionStatus status, Integer rc) {
        nativeStates.put(nativeExecutionId, status);
        if (rc != null) {
            nativeReturnCodes.put(nativeExecutionId, rc);
        }
        Instant now = clock.instant();
        nativeStartedAt.putIfAbsent(nativeExecutionId, now.minusSeconds(5));
        if (status.isTerminal()) {
            nativeEndedAt.put(nativeExecutionId, now);
        }
    }

    @Override
    public CapabilityDescriptor capabilities() {
        return new CapabilityDescriptor(
                properties.getConnector().getType(),
                "1.0.0-simulator",
                List.of(1),
                List.of(properties.getConnector().getJobType()),
                List.of("SUBMIT", "OBSERVE", "CANCEL", "RECONCILE"),
                "SIM:<lparRef>:<jobId>",
                Map.of(
                        "execution.submit", CapabilitySupport.SUPPORTED,
                        "control.cancel", CapabilitySupport.CONDITIONAL,
                        "control.reconcile", CapabilitySupport.SUPPORTED,
                        "execution.nativeIdempotency", CapabilitySupport.UNSUPPORTED),
                List.of(
                        new CapabilityDescriptor.MetricDescriptor(
                                properties.getConnector().getReturnCodeMetricName(), "code",
                                properties.getConnector().getEvidenceSource(), CapabilitySupport.CONDITIONAL, "Simulated RC"),
                        new CapabilityDescriptor.MetricDescriptor(
                                properties.getConnector().getDurationMetricName(), "ms",
                                properties.getConnector().getEvidenceSource(), CapabilitySupport.CONDITIONAL, "Simulated duration")),
                "mainframe-params-v1",
                "mainframe-target-v1",
                List.of("Simulated scoped native ID"),
                List.of("Simulator double replaces only NativeExecutionAdapter / NativeObservationAdapter"));
    }

    @Override
    public ValidationResult validate(TargetSnapshot target) {
        if (target == null || target.nativeConfig() == null || !target.nativeConfig().containsKey("lparRef")) {
            return ValidationResult.invalid(List.of("Missing nativeConfig.lparRef"));
        }
        return ValidationResult.ok();
    }

    @Override
    public SubmissionReceipt submit(ExecutionRequest request, TargetSnapshot target) {
        submitCallCount.incrementAndGet();
        int conc = activeSubmitConcurrency.incrementAndGet();
        peakSubmitConcurrency.accumulateAndGet(conc, Math::max);
        try {
            if (simulatedSubmitDelayMs > 0) {
                try {
                    Thread.sleep(simulatedSubmitDelayMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }
            if (customSubmitHook != null) {
                SubmissionReceipt overridden = customSubmitHook.apply(request);
                if (overridden != null) {
                    return overridden;
                }
            }
            BehaviorMode mode = attemptModes.getOrDefault(request.getAttemptId(), defaultMode);
            Instant now = clock.instant();
            String lpar = target.nativeConfig().getOrDefault("lparRef", "LPAR-01");
            String nativeId = "SIM:" + lpar + ":JOB" + String.format("%05d", jobSeq.incrementAndGet());

            switch (mode) {
                case DEFINITE_REJECTION -> {
                    return new SubmissionReceipt(
                            SubmissionReceipt.Outcome.REJECTED,
                            null,
                            "REJECTED_BY_AGENT",
                            now,
                            new Evidence(properties.getConnector().getEvidenceSource(), "sim:" + lpar, null),
                            new ErrorDetail("AGENT_REJECTED", "Target rejected workload", false));
                }
                case UNCERTAIN_SUBMISSION -> {
                    return new SubmissionReceipt(
                            SubmissionReceipt.Outcome.UNCERTAIN,
                            null,
                            null,
                            now,
                            new Evidence(properties.getConnector().getEvidenceSource(), "sim:" + lpar, null),
                            new ErrorDetail("TRANSPORT_TIMEOUT", "Submission response timed out", true));
                }
                case FAST_SUCCESS_SKIP_PROGRESS -> {
                    nativeStates.put(nativeId, ExecutionStatus.SUCCEEDED);
                    nativeReturnCodes.put(nativeId, 0);
                    nativeStartedAt.put(nativeId, now);
                    nativeEndedAt.put(nativeId, now.plusMillis(250));
                    return new SubmissionReceipt(
                            SubmissionReceipt.Outcome.ACKNOWLEDGED,
                            nativeId,
                            "ACCEPTED",
                            now,
                            new Evidence(properties.getConnector().getEvidenceSource(), nativeId, null),
                            null);
                }
                case EXECUTION_FAILURE -> {
                    nativeStates.put(nativeId, ExecutionStatus.RUNNING);
                    nativeReturnCodes.put(nativeId, 12);
                    nativeStartedAt.put(nativeId, now);
                    return new SubmissionReceipt(
                            SubmissionReceipt.Outcome.ACKNOWLEDGED,
                            nativeId,
                            "ACCEPTED",
                            now,
                            new Evidence(properties.getConnector().getEvidenceSource(), nativeId, null),
                            null);
                }
                default -> {
                    nativeStates.put(nativeId, ExecutionStatus.SUBMITTED);
                    nativeReturnCodes.put(nativeId, 0);
                    nativeStartedAt.put(nativeId, now);
                    return new SubmissionReceipt(
                            SubmissionReceipt.Outcome.ACKNOWLEDGED,
                            nativeId,
                            "ACCEPTED",
                            now,
                            new Evidence(properties.getConnector().getEvidenceSource(), nativeId, null),
                            null);
                }
            }
        } finally {
            activeSubmitConcurrency.decrementAndGet();
        }
    }

    @Override
    public ReconciliationResult reconcile(SubmissionIntent intent, TargetSnapshot target) {
        Instant now = clock.instant();
        if (intent.nativeExecutionId() == null || !nativeStates.containsKey(intent.nativeExecutionId())) {
            return new ReconciliationResult(
                    ExecutionStatus.UNKNOWN,
                    intent.nativeExecutionId(),
                    null,
                    now,
                    new Evidence(properties.getConnector().getEvidenceSource(),
                            intent.nativeExecutionId() != null ? intent.nativeExecutionId() : "intent:" + intent.intentId(),
                            null),
                    null,
                    List.of(),
                    new ErrorDetail("NATIVE_OUTCOME_UNKNOWN", "Cannot confirm native state", true),
                    false);
        }
        ExecutionStatus st = nativeStates.get(intent.nativeExecutionId());
        Integer rc = nativeReturnCodes.get(intent.nativeExecutionId());
        Instant start = nativeStartedAt.get(intent.nativeExecutionId());
        Instant end = nativeEndedAt.get(intent.nativeExecutionId());
        ExecutionTiming timing = new ExecutionTiming(start, end,
                (start != null && end != null) ? Duration.between(start, end).toMillis() : null);
        return new ReconciliationResult(
                st,
                intent.nativeExecutionId(),
                st.name(),
                now,
                new Evidence(properties.getConnector().getEvidenceSource(), intent.nativeExecutionId(), null),
                timing,
                buildMetrics(rc, timing, now),
                st == ExecutionStatus.FAILED ? new ErrorDetail("MAINFRAME_RC_NONZERO", "CC " + rc, false) : null,
                true);
    }

    @Override
    public ControlResult cancel(ControlRequest request, TargetSnapshot target) {
        Instant now = clock.instant();
        BehaviorMode mode = attemptModes.getOrDefault(request.attemptId(), defaultMode);
        if (!target.cancellationSupported() || mode == BehaviorMode.UNSUPPORTED_CANCEL) {
            return new ControlResult(
                    ControlResult.Outcome.UNSUPPORTED,
                    ExecutionStatus.UNKNOWN,
                    request.nativeExecutionId(),
                    null,
                    now,
                    new Evidence(properties.getConnector().getEvidenceSource(), request.nativeExecutionId(), null),
                    new ErrorDetail("CANCEL_UNSUPPORTED", "Cancellation unsupported for target", false));
        }
        if (mode == BehaviorMode.CANCEL_RACES_WITH_SUCCESS && request.nativeExecutionId() != null) {
            nativeStates.put(request.nativeExecutionId(), ExecutionStatus.SUCCEEDED);
            nativeReturnCodes.put(request.nativeExecutionId(), 0);
            nativeEndedAt.put(request.nativeExecutionId(), now);
            return new ControlResult(
                    ControlResult.Outcome.ALREADY_TERMINAL,
                    ExecutionStatus.SUCCEEDED,
                    request.nativeExecutionId(),
                    "COMPLETED",
                    now,
                    new Evidence(properties.getConnector().getEvidenceSource(), request.nativeExecutionId(), null),
                    null);
        }
        if (request.nativeExecutionId() != null) {
            nativeStates.put(request.nativeExecutionId(), ExecutionStatus.CANCELLED);
            nativeEndedAt.put(request.nativeExecutionId(), now);
        }
        return new ControlResult(
                ControlResult.Outcome.ACKNOWLEDGED,
                ExecutionStatus.RUNNING,
                request.nativeExecutionId(),
                "CANCEL_SENT",
                now,
                new Evidence(properties.getConnector().getEvidenceSource(), request.nativeExecutionId(), null),
                null);
    }

    @Override
    public ObservationResult observe(NativeExecutionRef execution, TargetSnapshot target) {
        Instant now = clock.instant();
        BehaviorMode mode = attemptModes.getOrDefault(execution.attemptId(), defaultMode);
        if (mode == BehaviorMode.UNAVAILABLE_STATUS) {
            return new ObservationResult(
                    ObservationResult.Outcome.UNAVAILABLE,
                    ExecutionStatus.UNKNOWN,
                    execution.nativeExecutionId(),
                    null,
                    now,
                    null,
                    null,
                    new Evidence(properties.getConnector().getEvidenceSource(), execution.nativeExecutionId(), null),
                    null,
                    List.of(),
                    new ErrorDetail("STATUS_UNAVAILABLE", "Simulated LPAR status timeout", true));
        }

        ExecutionStatus current = nativeStates.get(execution.nativeExecutionId());
        if (current == null) {
            return new ObservationResult(
                    ObservationResult.Outcome.NO_CHANGE,
                    ExecutionStatus.UNKNOWN,
                    execution.nativeExecutionId(),
                    null,
                    now,
                    null,
                    null,
                    null,
                    null,
                    List.of(),
                    null);
        }

        // Advance deterministic lifecycle step per observation cycle
        if (current == ExecutionStatus.SUBMITTED) {
            current = ExecutionStatus.QUEUED;
            nativeStates.put(execution.nativeExecutionId(), current);
        } else if (current == ExecutionStatus.QUEUED) {
            current = ExecutionStatus.RUNNING;
            nativeStates.put(execution.nativeExecutionId(), current);
        } else if (current == ExecutionStatus.RUNNING) {
            current = (mode == BehaviorMode.EXECUTION_FAILURE)
                    ? ExecutionStatus.FAILED
                    : ExecutionStatus.SUCCEEDED;
            nativeStates.put(execution.nativeExecutionId(), current);
            nativeEndedAt.put(execution.nativeExecutionId(), now);
        }

        Integer rc = current.isTerminal() ? nativeReturnCodes.get(execution.nativeExecutionId()) : null;
        Instant start = nativeStartedAt.get(execution.nativeExecutionId());
        Instant end = nativeEndedAt.get(execution.nativeExecutionId());
        ExecutionTiming timing = new ExecutionTiming(start, end,
                (start != null && end != null) ? Math.max(0L, Duration.between(start, end).toMillis()) : null);
        ErrorDetail err = current == ExecutionStatus.FAILED
                ? new ErrorDetail("MAINFRAME_RC_NONZERO", "Non-zero return code CC " + rc, false)
                : null;
        return new ObservationResult(
                ObservationResult.Outcome.OBSERVATION,
                current,
                execution.nativeExecutionId(),
                current.name(),
                now,
                null,
                null,
                new Evidence(properties.getConnector().getEvidenceSource(), execution.nativeExecutionId(), null),
                timing,
                buildMetrics(rc, timing, now),
                err);
    }

    @Override
    public ObservationResult normalize(NativeEvent event, TargetSnapshot target) {
        Instant obsAt = event.observedAt() != null ? event.observedAt() : clock.instant();
        if (event.nativeStatus() == null || event.nativeStatus().equalsIgnoreCase("CORRUPT_EVIDENCE")) {
            return new ObservationResult(
                    ObservationResult.Outcome.INVALID,
                    ExecutionStatus.UNKNOWN,
                    event.nativeExecutionId(),
                    event.nativeStatus(),
                    obsAt,
                    event.nativeEventId(),
                    event.nativeSourceVersion(),
                    new Evidence(properties.getConnector().getEvidenceSource(),
                            event.nativeExecutionId(), event.nativeEventId()),
                    null,
                    List.of(),
                    new ErrorDetail("INVALID_EVIDENCE", "Unrecognized native observation evidence", false));
        }
        ExecutionStatus st = ExecutionStatus.valueOf(event.nativeStatus());
        ExecutionTiming timing = (event.startedAt() != null || event.endedAt() != null)
                ? new ExecutionTiming(event.startedAt(), event.endedAt(),
                (event.startedAt() != null && event.endedAt() != null)
                        ? Math.max(0L, Duration.between(event.startedAt(), event.endedAt()).toMillis())
                        : null)
                : null;
        return new ObservationResult(
                ObservationResult.Outcome.OBSERVATION,
                st,
                event.nativeExecutionId(),
                event.nativeStatus(),
                obsAt,
                event.nativeEventId(),
                event.nativeSourceVersion(),
                new Evidence(properties.getConnector().getEvidenceSource(),
                        event.nativeExecutionId(), event.nativeEventId()),
                timing,
                buildMetrics(event.returnCode(), timing, obsAt),
                st == ExecutionStatus.FAILED
                        ? new ErrorDetail(event.failureCode() != null ? event.failureCode() : "MAINFRAME_FAILED",
                        event.detail(), false)
                        : null);
    }

    private List<ExecutionMetric> buildMetrics(Integer rc, ExecutionTiming timing, Instant obsTime) {
        List<ExecutionMetric> list = new ArrayList<>();
        if (rc != null) {
            list.add(new ExecutionMetric(
                    properties.getConnector().getReturnCodeMetricName(), rc, "code",
                    obsTime, properties.getConnector().getEvidenceSource()));
        }
        if (timing != null && timing.executionDurationMs() != null) {
            list.add(new ExecutionMetric(
                    properties.getConnector().getDurationMetricName(), timing.executionDurationMs(), "ms",
                    obsTime, properties.getConnector().getEvidenceSource()));
        }
        return list;
    }
}

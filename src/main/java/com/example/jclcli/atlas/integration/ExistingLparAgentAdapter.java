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
import com.example.jclcli.atlas.service.ObservationService;
import com.example.jclcli.model.JobLifecycleState;
import com.example.jclcli.model.JobStatusResult;
import com.example.jclcli.model.JobSubmissionRequest;
import com.example.jclcli.model.LparHealthStatus;
import com.example.jclcli.service.LparOrchestratorService;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;
import java.util.regex.Pattern;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import org.springframework.stereotype.Component;
import java.util.regex.Pattern;

/**
 * Clean bridge adapting the Atlas NativeExecutionAdapter / NativeObservationAdapter boundary
 * to the repository's existing LparOrchestratorService + LPARAGNT / mvsMF / Hercules layer.
 */
@Component
public class ExistingLparAgentAdapter implements NativeExecutionAdapter, NativeObservationAdapter {

    private static final Logger log = LoggerFactory.getLogger(ExistingLparAgentAdapter.class);
    private static final Pattern CC_PATTERN = Pattern.compile("(?:CC|RC)\\s*[=:]?\\s*(\\d{1,4})");

    private record ParsedNativeId(String systemRef, String lparId, String jobId, String trackingId) {
    }

    private final LparOrchestratorService orchestrator;
    private final AtlasConnectorProperties properties;
    private final ObjectProvider<ObservationService> observationProvider;
    private final Clock clock;
    private final Map<String, String> scopedIdByTrackingKey = new java.util.concurrent.ConcurrentHashMap<>();

    public ExistingLparAgentAdapter(
            LparOrchestratorService orchestrator,
            AtlasConnectorProperties properties,
            ObjectProvider<ObservationService> observationProvider,
            Clock clock) {
        this.orchestrator = orchestrator;
        this.properties = properties;
        this.observationProvider = observationProvider;
        this.clock = clock;
    }

    @PostConstruct
    void registerAgentPushBridge() {
        orchestrator.addCompletionListener(this::onExistingAgentCompletion);
    }

    private void onExistingAgentCompletion(JobStatusResult status) {
        ObservationService observationService = observationProvider.getIfAvailable();
        if (observationService == null || status == null || status.trackingId() == null) {
            return;
        }
        String trackingKey = status.lparId() + ":" + status.trackingId();
        String scopedId = scopedIdByTrackingKey.get(trackingKey);
        if (scopedId == null || (scopedId.contains(":PENDING:") && status.jobId() != null && !status.jobId().isBlank())) {
            String systemRef = resolveSystemRef(status.lparId());
            scopedId = buildScopedNativeId(systemRef, status.lparId(), status.jobId(), status.trackingId());
        }
        if (status.state().isTerminal()) {
            scopedIdByTrackingKey.remove(trackingKey);
        }
        Integer rc = parseReturnCode(status.retcode());
        NativeEvent event = new NativeEvent(
                scopedId,
                status.lparId() + ":" + status.trackingId() + ":" + status.state().name(),
                1L,
                status.state().name(),
                rc,
                status.failureCode(),
                status.summary(),
                status.submittedAt(),
                status.state().isTerminal() ? status.updatedAt() : null,
                status.updatedAt() != null ? status.updatedAt() : clock.instant());
        observationService.onNativeEvent(event);
    }

    @Override
    public CapabilityDescriptor capabilities() {
        Map<String, CapabilitySupport> caps = new LinkedHashMap<>();
        caps.put("execution.submit", CapabilitySupport.SUPPORTED);
        caps.put("execution.scopedNativeIdentity", CapabilitySupport.SUPPORTED);
        caps.put("observation.nativePushEvents", CapabilitySupport.CONDITIONAL);
        caps.put("observation.statusLookup", CapabilitySupport.SUPPORTED);
        caps.put("control.cancel", CapabilitySupport.CONDITIONAL);
        caps.put("control.reconcile", CapabilitySupport.SUPPORTED);
        caps.put("execution.nativeIdempotency", CapabilitySupport.UNSUPPORTED);
        caps.put("metrics.returnCode", CapabilitySupport.CONDITIONAL);
        caps.put("metrics.executionDuration", CapabilitySupport.CONDITIONAL);
        caps.put("output.boundedRedactedReference", CapabilitySupport.SUPPORTED);

        return new CapabilityDescriptor(
                properties.getConnector().getType(),
                properties.getConnector().getImplementationVersion(),
                List.of(properties.getConnector().getSchemaVersion()),
                List.of(properties.getConnector().getJobType()),
                List.of("SUBMIT", "OBSERVE", "CANCEL", "RECONCILE"),
                "<systemRef>:<lparId>:<jesJobId>:<trackingId>",
                caps,
                List.of(
                        new CapabilityDescriptor.MetricDescriptor(
                                properties.getConnector().getReturnCodeMetricName(),
                                "code",
                                properties.getConnector().getEvidenceSource(),
                                CapabilitySupport.CONDITIONAL,
                                "Highest numeric step condition code (present only when CC nnnn is observed)"),
                        new CapabilityDescriptor.MetricDescriptor(
                                properties.getConnector().getDurationMetricName(),
                                "ms",
                                properties.getConnector().getEvidenceSource(),
                                CapabilitySupport.CONDITIONAL,
                                "Elapsed native duration between observed start and end timestamps")),
                "mainframe-params-v1",
                "mainframe-target-v1",
                List.of(
                        "Scoped nativeExecutionId including LPAR + JES job identifier",
                        "Authenticated agent evidence source and timestamp",
                        "BusinessOutcome remains UNDETERMINED; Atlas evaluates exit criteria"),
                List.of(
                        "JES2/mvsMF and 3505 socket submission do not support native idempotency tokens; deduplication and lease fencing happen in connector PostgreSQL before submission",
                        "Pre-execution transport crashes before receipt require reconciliation before any new Atlas attempt",
                        "Raw SYSOUT content is omitted from Kafka observations to prevent secret/data leakage"));
    }

    @Override
    public ValidationResult validate(TargetSnapshot target) {
        List<String> errors = new ArrayList<>();
        if (target == null) {
            return ValidationResult.invalid(List.of("TargetSnapshot cannot be null"));
        }
        String lparId = resolveLparId(target);
        if (lparId == null || lparId.isBlank()) {
            errors.add("Target nativeConfig must specify lparId or lparRef");
        } else {
            try {
                orchestrator.resolveTargetLparId(lparId);
            } catch (IllegalArgumentException ex) {
                errors.add("Unknown target LPAR '" + lparId + "'");
            }
        }
        String jclDsn = target.nativeConfig() != null ? target.nativeConfig().get("jclDsn") : null;
        if (jclDsn == null || jclDsn.isBlank()) {
            errors.add("Target nativeConfig must specify jclDsn");
        } else if (!isValidMvsDsn(jclDsn)) {
            errors.add("Invalid mainframe JCL dataset name (jclDsn) '" + jclDsn + "'");
        }
        return errors.isEmpty() ? ValidationResult.ok() : ValidationResult.invalid(errors);
    }

    @Override
    public SubmissionReceipt submit(ExecutionRequest request, TargetSnapshot target) {
        ValidationResult targetValidation = validate(target);
        Instant now = clock.instant();
        if (!targetValidation.valid()) {
            return new SubmissionReceipt(
                    SubmissionReceipt.Outcome.REJECTED,
                    null,
                    "INVALID_TARGET_CONFIGURATION",
                    now,
                    new Evidence(properties.getConnector().getEvidenceSource(),
                            "target:" + target.targetRef() + ":v" + target.targetVersion(), null),
                    new ErrorDetail("INVALID_TARGET_CONFIGURATION",
                            String.join("; ", targetValidation.errors()), false));
        }

        String lparId = orchestrator.resolveTargetLparId(resolveLparId(target));
        String systemRef = resolveSystemRef(target, lparId);
        String jclDsn = target.nativeConfig() != null ? target.nativeConfig().get("jclDsn") : null;
        String jobName = deriveSafeJobName(request.getAttemptId());

        Map<String, String> params = new LinkedHashMap<>();
        if (request.getParameters() != null) {
            request.getParameters().forEach((k, v) -> params.put(k, v == null ? "" : String.valueOf(v)));
        }
        params.putIfAbsent("CORRELATION_ID", request.getCorrelationId());
        params.putIfAbsent("ATTEMPT_ID", request.getAttemptId());
        params.putIfAbsent("LPAR_ID", lparId);

        JobSubmissionRequest submission = new JobSubmissionRequest(
                jobName, null, null, params, null, false, null, null, null, jclDsn);
        try {
            JobStatusResult result = orchestrator.submitJob(lparId, submission);
            String scopedId = buildScopedNativeId(systemRef, result.lparId(), result.jobId(), result.trackingId());
            if (result.trackingId() != null) {
                scopedIdByTrackingKey.put(result.lparId() + ":" + result.trackingId(), scopedId);
            }
            return new SubmissionReceipt(
                    SubmissionReceipt.Outcome.ACKNOWLEDGED,
                    scopedId,
                    result.state().name(),
                    result.submittedAt() != null ? result.submittedAt() : now,
                    new Evidence(properties.getConnector().getEvidenceSource(), scopedId, null),
                    null);
        } catch (IllegalArgumentException ex) {
            return new SubmissionReceipt(
                    SubmissionReceipt.Outcome.REJECTED,
                    null,
                    "REJECTED",
                    now,
                    new Evidence(properties.getConnector().getEvidenceSource(), "lpar:" + lparId, null),
                    new ErrorDetail("SUBMISSION_REJECTED", ex.getMessage(), false));
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return new SubmissionReceipt(
                    SubmissionReceipt.Outcome.UNCERTAIN,
                    null,
                    null,
                    now,
                    new Evidence(properties.getConnector().getEvidenceSource(), "lpar:" + lparId, null),
                    new ErrorDetail("SUBMISSION_INTERRUPTED", ex.getMessage(), true));
        } catch (IOException ex) {
            log.warn("Ambiguous/failed transport submitting attemptId={} to LPAR {}: {}",
                    request.getAttemptId(), lparId, ex.getMessage());
            return new SubmissionReceipt(
                    SubmissionReceipt.Outcome.UNCERTAIN,
                    null,
                    null,
                    now,
                    new Evidence(properties.getConnector().getEvidenceSource(), "lpar:" + lparId, null),
                    new ErrorDetail("AGENT_COMMUNICATION_ERROR", ex.getMessage(), true));
        }
    }

    @Override
    public ReconciliationResult reconcile(SubmissionIntent intent, TargetSnapshot target) {
        Instant now = clock.instant();
        if (intent.nativeExecutionId() == null || intent.nativeExecutionId().isBlank()) {
            return new ReconciliationResult(
                    ExecutionStatus.UNKNOWN,
                    null,
                    null,
                    now,
                    new Evidence(properties.getConnector().getEvidenceSource(),
                            "intent:" + intent.intentId(), null),
                    null,
                    List.of(),
                    new ErrorDetail("NO_NATIVE_EXECUTION_ID",
                            "Submission outcome could not be proven because nativeExecutionId was never persisted",
                            true),
                    false);
        }

        ObservationResult obs = observe(
                new NativeExecutionRef(intent.tenantId(), intent.attemptId(),
                        intent.nativeExecutionId(), intent.startedAt()),
                target);

        boolean established = obs.outcome() == ObservationResult.Outcome.OBSERVATION
                || obs.outcome() == ObservationResult.Outcome.NO_CHANGE;
        return new ReconciliationResult(
                established ? obs.executionStatus() : ExecutionStatus.UNKNOWN,
                intent.nativeExecutionId(),
                obs.nativeStatus(),
                obs.observedAt() != null ? obs.observedAt() : now,
                obs.evidence(),
                obs.timing(),
                obs.metrics(),
                obs.error(),
                established);
    }

    @Override
    public ControlResult cancel(ControlRequest request, TargetSnapshot target) {
        Instant now = clock.instant();
        if (target == null || !target.cancellationSupported()) {
            return new ControlResult(
                    ControlResult.Outcome.UNSUPPORTED,
                    ExecutionStatus.UNKNOWN,
                    request.nativeExecutionId(),
                    null,
                    now,
                    new Evidence(properties.getConnector().getEvidenceSource(),
                            request.nativeExecutionId() != null ? request.nativeExecutionId() : "control:" + request.controlRequestId(),
                            null),
                    new ErrorDetail("CANCEL_UNSUPPORTED", "Cancellation disabled for target " + request.targetRef(), false));
        }

        ParsedNativeId parsed = parseScopedNativeId(request.nativeExecutionId());
        if (parsed == null || parsed.jobId() == null || parsed.jobId().isBlank() || "PENDING".equals(parsed.jobId())) {
            return new ControlResult(
                    ControlResult.Outcome.FAILED_RETRYABLE,
                    ExecutionStatus.UNKNOWN,
                    request.nativeExecutionId(),
                    null,
                    now,
                    new Evidence(properties.getConnector().getEvidenceSource(),
                            request.nativeExecutionId() != null ? request.nativeExecutionId() : "control:" + request.controlRequestId(),
                            null),
                    new ErrorDetail("MISSING_NATIVE_JOB_ID", "Native JES jobId not yet available for cancellation", true));
        }

        try {
            JobStatusResult cur = orchestrator.getJobStatus(parsed.lparId(), parsed.trackingId(), false);
            if (cur.state().isTerminal()) {
                return new ControlResult(
                        ControlResult.Outcome.ALREADY_TERMINAL,
                        mapLifecycleState(cur.state()),
                        request.nativeExecutionId(),
                        cur.state().name(),
                        now,
                        new Evidence(properties.getConnector().getEvidenceSource(), request.nativeExecutionId(), null),
                        null);
            }
            JobStatusResult cancelRes = orchestrator.cancelJob(parsed.lparId(), cur.jobName(), parsed.jobId());
            return new ControlResult(
                    ControlResult.Outcome.ACKNOWLEDGED,
                    ExecutionStatus.RUNNING,
                    request.nativeExecutionId(),
                    "CANCEL_SUBMITTED:" + cancelRes.summary(),
                    now,
                    new Evidence(properties.getConnector().getEvidenceSource(), request.nativeExecutionId(), null),
                    null);
        } catch (IOException ex) {
            return new ControlResult(
                    ControlResult.Outcome.FAILED_RETRYABLE,
                    ExecutionStatus.UNKNOWN,
                    request.nativeExecutionId(),
                    null,
                    now,
                    new Evidence(properties.getConnector().getEvidenceSource(), request.nativeExecutionId(), null),
                    new ErrorDetail("AGENT_CANCEL_FAILED", ex.getMessage(), true));
        }
    }

    @Override
    public ObservationResult observe(NativeExecutionRef execution, TargetSnapshot target) {
        Instant now = clock.instant();
        ParsedNativeId parsed = parseScopedNativeId(execution.nativeExecutionId());
        if (parsed == null) {
            return new ObservationResult(
                    ObservationResult.Outcome.INVALID,
                    ExecutionStatus.UNKNOWN,
                    execution.nativeExecutionId(),
                    null,
                    now,
                    null,
                    null,
                    new Evidence(properties.getConnector().getEvidenceSource(), execution.nativeExecutionId(), null),
                    null,
                    List.of(),
                    new ErrorDetail("INVALID_NATIVE_EXECUTION_ID", "Malformed nativeExecutionId", false));
        }
        String lookupId = !isBlank(parsed.trackingId()) ? parsed.trackingId() : parsed.jobId();
        try {
            JobStatusResult status = orchestrator.getJobStatus(parsed.lparId(), lookupId, false);
            ExecutionStatus mappedStatus = mapLifecycleState(status.state());
            if (mappedStatus == ExecutionStatus.UNKNOWN) {
                return new ObservationResult(
                        ObservationResult.Outcome.UNAVAILABLE,
                        ExecutionStatus.UNKNOWN,
                        execution.nativeExecutionId(),
                        status.state().name(),
                        now,
                        null,
                        null,
                        new Evidence(properties.getConnector().getEvidenceSource(), execution.nativeExecutionId(), null),
                        null,
                        List.of(),
                        new ErrorDetail("STATUS_UNAVAILABLE", status.summary(), true));
            }
            Integer rc = parseReturnCode(status.retcode());
            Instant start = execution.startedAt() != null ? execution.startedAt() : status.submittedAt();
            Instant end = mappedStatus.isTerminal() ? (status.updatedAt() != null ? status.updatedAt() : now) : null;
            ExecutionTiming timing = (start != null || end != null)
                    ? new ExecutionTiming(start, end,
                    (start != null && end != null) ? Math.max(0L, Duration.between(start, end).toMillis()) : null)
                    : null;
            List<ExecutionMetric> metrics = buildObservedMetrics(rc, timing, end != null ? end : now);
            ErrorDetail err = mappedStatus == ExecutionStatus.FAILED
                    ? new ErrorDetail(
                            status.failureCode() != null ? status.failureCode() : "MAINFRAME_EXECUTION_FAILED",
                            sanitizeSummary(status.summary(), status.retcode()),
                            false)
                    : null;
            return new ObservationResult(
                    ObservationResult.Outcome.OBSERVATION,
                    mappedStatus,
                    execution.nativeExecutionId(),
                    status.retcode() != null ? status.retcode() : status.state().name(),
                    status.updatedAt() != null ? status.updatedAt() : now,
                    null,
                    null,
                    new Evidence(properties.getConnector().getEvidenceSource(), execution.nativeExecutionId(), null),
                    timing,
                    metrics,
                    err);
        } catch (IOException ex) {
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
                    new ErrorDetail("AGENT_STATUS_UNAVAILABLE", ex.getMessage(), true));
        }
    }

    @Override
    public ObservationResult normalize(NativeEvent event, TargetSnapshot target) {
        Instant obsTime = event.observedAt() != null ? event.observedAt() : clock.instant();
        ExecutionStatus status = parseNativeStatus(event.nativeStatus(), event.failureCode());
        ExecutionTiming timing = (event.startedAt() != null || event.endedAt() != null)
                ? new ExecutionTiming(event.startedAt(), event.endedAt(),
                (event.startedAt() != null && event.endedAt() != null)
                        ? Math.max(0L, Duration.between(event.startedAt(), event.endedAt()).toMillis())
                        : null)
                : null;
        List<ExecutionMetric> metrics = buildObservedMetrics(event.returnCode(), timing, obsTime);
        ErrorDetail error = status == ExecutionStatus.FAILED
                ? new ErrorDetail(
                        event.failureCode() != null && !event.failureCode().isBlank()
                                ? event.failureCode() : "MAINFRAME_EXECUTION_FAILED",
                        sanitizeSummary(event.detail(), event.nativeStatus()),
                        false)
                : null;

        return new ObservationResult(
                ObservationResult.Outcome.OBSERVATION,
                status,
                event.nativeExecutionId(),
                event.nativeStatus(),
                obsTime,
                event.nativeEventId(),
                event.nativeSourceVersion(),
                new Evidence(properties.getConnector().getEvidenceSource(),
                        event.nativeExecutionId(), event.nativeEventId()),
                timing,
                metrics,
                error);
    }

    public boolean isAnyLparAgentReachable() {
        try {
            for (LparHealthStatus h : orchestrator.listLparHealth()) {
                if (h.mvsmfReachable() || h.herculesHttpReachable() || h.pushAgentActive()) {
                    return true;
                }
            }
        } catch (Exception ignored) {
        }
        return false;
    }

    private List<ExecutionMetric> buildObservedMetrics(Integer rc, ExecutionTiming timing, Instant obsTime) {
        List<ExecutionMetric> metrics = new ArrayList<>();
        if (rc != null) {
            metrics.add(new ExecutionMetric(
                    properties.getConnector().getReturnCodeMetricName(),
                    rc,
                    "code",
                    obsTime,
                    properties.getConnector().getEvidenceSource()));
        }
        if (timing != null && timing.executionDurationMs() != null) {
            metrics.add(new ExecutionMetric(
                    properties.getConnector().getDurationMetricName(),
                    timing.executionDurationMs(),
                    "ms",
                    obsTime,
                    properties.getConnector().getEvidenceSource()));
        }
        return metrics;
    }

    private static ExecutionStatus mapLifecycleState(JobLifecycleState state) {
        return switch (state) {
            case SUBMITTED -> ExecutionStatus.SUBMITTED;
            case INPUT -> ExecutionStatus.QUEUED;
            case ACTIVE -> ExecutionStatus.RUNNING;
            case OUTPUT, SUCCEEDED -> ExecutionStatus.SUCCEEDED;
            case FAILED -> ExecutionStatus.FAILED;
            case CANCELLED -> ExecutionStatus.CANCELLED;
            case UNKNOWN -> ExecutionStatus.UNKNOWN;
        };
    }

    private static ExecutionStatus parseNativeStatus(String raw, String failureCode) {
        if (raw == null) {
            return ExecutionStatus.UNKNOWN;
        }
        String u = raw.trim().toUpperCase(Locale.ROOT);
        if ("SUCCEEDED".equals(u) || "COMPLETED".equals(u)) return ExecutionStatus.SUCCEEDED;
        if ("FAILED".equals(u) || "ABEND".equals(u) || "JCL_ERROR".equals(failureCode)) return ExecutionStatus.FAILED;
        if ("CANCELLED".equals(u)) return ExecutionStatus.CANCELLED;
        if ("TIMED_OUT".equals(u)) return ExecutionStatus.TIMED_OUT;
        if ("RUNNING".equals(u) || "ACTIVE".equals(u)) return ExecutionStatus.RUNNING;
        if ("QUEUED".equals(u) || "INPUT".equals(u)) return ExecutionStatus.QUEUED;
        if ("SUBMITTED".equals(u)) return ExecutionStatus.SUBMITTED;
        return ExecutionStatus.UNKNOWN;
    }

    private String resolveLparId(TargetSnapshot target) {
        if (target.nativeConfig() == null) {
            return null;
        }
        String direct = target.nativeConfig().get("lparId");
        if (direct != null && !direct.isBlank()) {
            return direct.trim();
        }
        String ref = target.nativeConfig().get("lparRef");
        if (ref != null && !ref.isBlank()) {
            return ref.trim().toLowerCase(Locale.ROOT);
        }
        return null;
    }

    private String resolveSystemRef(TargetSnapshot target, String lparId) {
        if (target.nativeConfig() != null && !isBlank(target.nativeConfig().get("systemRef"))) {
            return target.nativeConfig().get("systemRef").trim();
        }
        return resolveSystemRef(lparId);
    }

    private String resolveSystemRef(String lparId) {
        try {
            LparHealthStatus health = orchestrator.checkLparHealth(lparId);
            if (health != null && !isBlank(health.sid())) {
                return health.sid();
            }
        } catch (Exception ignored) {
        }
        return "TK5";
    }

    private static String buildScopedNativeId(String systemRef, String lparId, String jobId, String trackingId) {
        String safeJobId = !isBlank(jobId) ? jobId : "PENDING";
        return systemRef + ":" + lparId + ":" + safeJobId + ":" + trackingId;
    }

    private static ParsedNativeId parseScopedNativeId(String nativeExecutionId) {
        if (nativeExecutionId == null || nativeExecutionId.isBlank()) {
            return null;
        }
        String[] parts = nativeExecutionId.split(":", 4);
        if (parts.length < 3) {
            return null;
        }
        return new ParsedNativeId(parts[0], parts[1], parts[2], parts.length > 3 ? parts[3] : "");
    }

    private static Integer parseReturnCode(String retcode) {
        if (retcode == null) {
            return null;
        }
        Matcher m = CC_PATTERN.matcher(retcode.toUpperCase(Locale.ROOT));
        return m.find() ? Integer.parseInt(m.group(1)) : null;
    }

    private static String deriveSafeJobName(String attemptId) {
        String clean = (attemptId == null ? "ATLAS" : attemptId.replaceAll("[^A-Za-z0-9]", "")).toUpperCase(Locale.ROOT);
        String suffix = clean.length() > 6 ? clean.substring(0, 6) : clean;
        return "AT" + (suffix.isEmpty() ? "BATCH" : suffix);
    }

    private static String sanitizeSummary(String summary, String fallback) {
        String text = (summary != null && !summary.isBlank()) ? summary : fallback;
        if (text == null) {
            return null;
        }
        return text.length() > 256 ? text.substring(0, 256) : text;
    }

    private static final Pattern MVS_DSN_PATTERN = Pattern.compile(
            "^(?:[A-Z@#$][A-Z0-9@#$]{0,7}(?:\\.[A-Z@#$][A-Z0-9@#$]{0,7})*)(?:\\([A-Z@#$][A-Z0-9@#$]{0,7}\\))?$");

    private static boolean isValidMvsDsn(String raw) {
        if (raw == null || raw.isBlank()) {
            return false;
        }
        String s = raw.trim().toUpperCase(Locale.ROOT);
        if (s.startsWith("//'") && s.endsWith("'") && s.length() > 4) {
            s = s.substring(3, s.length() - 1);
        } else if (s.startsWith("'") && s.endsWith("'") && s.length() > 2) {
            s = s.substring(1, s.length() - 1);
        }
        int parenIdx = s.indexOf('(');
        String baseDsn = parenIdx >= 0 ? s.substring(0, parenIdx) : s;
        if (baseDsn.isEmpty() || baseDsn.length() > 44) {
            return false;
        }
        return MVS_DSN_PATTERN.matcher(s).matches();
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}

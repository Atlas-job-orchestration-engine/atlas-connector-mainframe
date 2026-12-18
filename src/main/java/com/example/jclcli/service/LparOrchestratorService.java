package com.example.jclcli.service;

import com.example.jclcli.client.LparDriver;
import com.example.jclcli.client.MvsmfLparDriver;
import com.example.jclcli.config.MainframeProperties;
import com.example.jclcli.config.MainframeProperties.LparConfig;
import com.example.jclcli.model.JobLifecycleState;
import com.example.jclcli.model.JobStatusResult;
import com.example.jclcli.model.JobSubmissionRequest;
import com.example.jclcli.model.LparAgentEvent;
import com.example.jclcli.model.LparBackendMode;
import com.example.jclcli.model.LparHealthStatus;
import com.example.jclcli.model.LparWaitMode;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.example.jclcli.atlas.persistence.LparConnectionRepository;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

@Service
public class LparOrchestratorService {

    private static final Logger log = LoggerFactory.getLogger(LparOrchestratorService.class);
    private static final Pattern CC_PATTERN = Pattern.compile("(?:CC|RC)\\s*[=:]?\\s*(\\d{1,4})");

    private final MainframeProperties properties;
    private final MvsmfLparDriver mvsmfDriver;
    private final LparConnectionRepository lparConnectionRepository;
    private final ObjectMapper mapper;
    private final HttpClient webhookClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();
    private final ExecutorService asyncExecutor = Executors.newCachedThreadPool();
    private final ScheduledExecutorService timeoutScheduler = Executors.newScheduledThreadPool(2);
    private final Map<String, TrackedJob> trackedJobs = new ConcurrentHashMap<>();
    private final Map<String, Deque<TrackedJob>> pendingByName = new ConcurrentHashMap<>();
    private final Deque<BufferedAgentEvent> recentEvents = new ConcurrentLinkedDeque<>();
    private final Map<String, Instant> agentHeartbeats = new ConcurrentHashMap<>();
    private final List<Consumer<JobStatusResult>> completionListeners = new CopyOnWriteArrayList<>();

    public void addCompletionListener(Consumer<JobStatusResult> listener) {
        if (listener != null) {
            completionListeners.add(listener);
        }
    }

    public LparOrchestratorService(
            MainframeProperties properties,
            MvsmfLparDriver mvsmfDriver) {
        this(properties, mvsmfDriver, null, new ObjectMapper());
    }

    public LparOrchestratorService(
            MainframeProperties properties,
            MvsmfLparDriver mvsmfDriver,
            ObjectMapper mapper) {
        this(properties, mvsmfDriver, null, mapper);
    }

    @Autowired
    public LparOrchestratorService(
            MainframeProperties properties,
            MvsmfLparDriver mvsmfDriver,
            ObjectProvider<LparConnectionRepository> lparConnectionRepositoryProvider,
            ObjectMapper mapper) {
        this.properties = properties;
        this.mvsmfDriver = mvsmfDriver;
        this.lparConnectionRepository = lparConnectionRepositoryProvider != null
                ? lparConnectionRepositoryProvider.getIfAvailable()
                : null;
        this.mapper = mapper;
    }

    @PreDestroy
    public void shutdown() {
        asyncExecutor.shutdown();
        timeoutScheduler.shutdown();
    }

    public List<LparHealthStatus> listLparHealth() {
        List<LparHealthStatus> statuses = new ArrayList<>();
        for (LparConfig lpar : visibleLpars()) {
            statuses.add(checkHealth(lpar));
        }
        return statuses;
    }

    public LparHealthStatus checkLparHealth(String lparId) {
        return checkHealth(resolveLpar(lparId));
    }

    private LparHealthStatus checkHealth(LparConfig lpar) {
        boolean mvsmfUp = mvsmfDriver.isReachable(lpar);
        String active = mvsmfDriver.backendName();

        Instant lastHeartbeat = agentHeartbeats.get(lpar.getId());
        boolean pushActive = lastHeartbeat != null && lastHeartbeat.isAfter(Instant.now().minusSeconds(120));
        LparWaitMode effectiveWait = effectiveWaitMode(lpar);

        String details = String.format("agentUrl=%s (%s), authMode=%s, lparAgent=%s, waitMode=%s",
                lpar.getMvsmfUrl(), mvsmfUp ? "UP" : "DOWN",
                lpar.getMvsmfAuthMode(),
                pushActive ? "UP" : "DOWN",
                effectiveWait);

        return new LparHealthStatus(
                lpar.getId(),
                lpar.getLparName(),
                lpar.getSid(),
                lpar.getDescription(),
                lpar.getMode(),
                active,
                mvsmfUp,
                false,
                false,
                details,
                pushActive,
                lastHeartbeat);
    }

    public boolean isAssignedTo(String lparId) {
        String assigned = properties.getAssignedLpar();
        if (assigned == null || assigned.isBlank() || "*".equals(assigned.trim())) {
            return true;
        }
        String target = (lparId == null || lparId.isBlank()) ? properties.getDefaultLpar() : lparId;
        return assigned.trim().equalsIgnoreCase(target.trim());
    }

    public String resolveTargetLparId(String requestedLparId) {
        return resolveLpar(requestedLparId).getId();
    }

    public JobStatusResult submitJob(String lparId, JobSubmissionRequest request)
            throws IOException, InterruptedException {
        LparConfig lpar = resolveLpar(lparId);
        LparDriver driver = selectDriver(lpar);
        boolean isDsnSubmission = !isBlank(request.jclDsn());
        String formattedJcl = isDsnSubmission ? null : request.jcl();
        String jobName = sanitizeJobName(request.jobName());

        int minPrtLine = 0;
        String trackingId = lpar.getId() + "-" + jobName + "-"
                + UUID.randomUUID().toString().substring(0, 8);
        int maxAllowedRc = request.maxAllowedRc() != null ? request.maxAllowedRc() : 0;
        String callbackUrl = (request.callbackUrl() != null && !request.callbackUrl().isBlank())
                ? request.callbackUrl().trim()
                : null;

        TrackedJob tracked = new TrackedJob(
                trackingId,
                lpar.getId(),
                driver,
                jobName,
                null,
                minPrtLine,
                maxAllowedRc,
                callbackUrl,
                Instant.now(),
                null);
        registerPending(tracked);

        JobStatusResult initial;
        try {
            initial = isDsnSubmission
                    ? driver.submitDataset(lpar, request.jclDsn().trim())
                    : driver.submitJob(lpar, jobName, formattedJcl);
        } catch (IOException | RuntimeException ex) {
            removeFromPending(tracked);
            throw ex;
        }

        if (!isBlank(initial.jobName())) {
            String resolvedJobName = initial.jobName().trim().toUpperCase(Locale.ROOT);
            if (!resolvedJobName.equals(tracked.jobName)) {
                removeFromPending(tracked);
                tracked.jobName = resolvedJobName;
                registerPending(tracked);
            }
        }

        tracked.jobId = initial.jobId();
        trackedJobs.put(trackingId, tracked);
        if (initial.jobId() != null && !initial.jobId().isBlank()) {
            trackedJobs.put(lpar.getId() + ":" + initial.jobId(), tracked);
        }

        JobStatusResult result = initial.withTrackingId(trackingId);
        tracked.lastStatus = result;

        BufferedAgentEvent early = consumeMatchingBufferedEvent(lpar.getId(), tracked.jobName(), tracked.jobId());
        if (early != null) {
            removeFromPending(tracked);
            completeTrackedFromAgentEvent(lpar, tracked, early.event());
        } else {
            long timeoutMs = request.timeoutMs() != null
                    ? request.timeoutMs()
                    : properties.getDefaultPollTimeoutMs();
            if (effectiveWaitMode(lpar) == LparWaitMode.POLL && (callbackUrl != null || !completionListeners.isEmpty())) {
                asyncExecutor.execute(() -> {
                    try {
                        waitForCompletion(lpar.getId(), trackingId, timeoutMs, properties.getDefaultPollIntervalMs());
                    } catch (Exception ex) {
                        log.warn("Async job wait failed for {}: {}", trackingId, ex.getMessage());
                    }
                });
            } else if (effectiveWaitMode(lpar) == LparWaitMode.PUSH && callbackUrl != null) {
                schedulePushTimeoutGuard(lpar, tracked, timeoutMs);
            }
        }

        if (Boolean.TRUE.equals(request.waitForCompletion())) {
            long timeoutMs = request.timeoutMs() != null
                    ? request.timeoutMs()
                    : properties.getDefaultPollTimeoutMs();
            return waitForCompletion(lpar.getId(), trackingId, timeoutMs, properties.getDefaultPollIntervalMs());
        }
        return tracked.lastStatus;
    }

    public CompletableFuture<JobStatusResult> submitAndAwaitAsync(
            String lparId,
            JobSubmissionRequest request,
            long timeoutMs,
            long pollIntervalMs) throws IOException, InterruptedException {
        JobSubmissionRequest asyncReq = new JobSubmissionRequest(
                request.jobName(),
                request.jcl(),
                request.template(),
                request.params(),
                request.message(),
                false,
                timeoutMs,
                request.maxAllowedRc(),
                request.callbackUrl());
        JobStatusResult submitted = submitJob(lparId, asyncReq);
        TrackedJob tracked = findTracked(submitted.lparId(), submitted.trackingId())
                .orElseThrow(() -> new IllegalStateException("Missing tracked job: " + submitted.trackingId()));
        LparConfig lpar = resolveLpar(tracked.lparId());

        if (tracked.completionFuture().isDone()) {
            return tracked.completionFuture();
        }

        long effectiveTimeout = Math.max(1000L, timeoutMs);
        if (effectiveWaitMode(lpar) == LparWaitMode.PUSH) {
            CompletableFuture<JobStatusResult> guarded = new CompletableFuture<>();
            ScheduledFuture<?> timer = timeoutScheduler.schedule(() -> {
                if (!tracked.completionFuture().isDone()) {
                    removeFromPending(tracked);
                    guarded.completeExceptionally(new IOException(
                            "Timed out after " + timeoutMs + "ms waiting for LPARAGNT push callback for job "
                                    + tracked.jobName() + " on LPAR " + lpar.getId()));
                }
            }, effectiveTimeout, TimeUnit.MILLISECONDS);
            tracked.completionFuture().whenComplete((res, ex) -> {
                timer.cancel(false);
                if (ex != null) {
                    guarded.completeExceptionally(ex);
                } else {
                    guarded.complete(res);
                }
            });
            return guarded;
        }

        return CompletableFuture.supplyAsync(() -> {
            try {
                return waitForCompletion(lpar.getId(), tracked.trackingId(), effectiveTimeout, pollIntervalMs);
            } catch (Exception ex) {
                throw new RuntimeException(ex);
            }
        }, asyncExecutor);
    }

    public JobStatusResult waitForCompletion(
            String lparId,
            String trackingId,
            long timeoutMs,
            long pollIntervalMs) throws IOException, InterruptedException {
        TrackedJob tracked = findTracked(lparId, trackingId)
                .orElseThrow(() -> new IllegalArgumentException("Unknown trackingId: " + trackingId));

        if (tracked.lastStatus != null && tracked.lastStatus.state().isTerminal()) {
            return tracked.lastStatus;
        }

        LparConfig lpar = resolveLpar(tracked.lparId());
        long effectiveTimeout = Math.max(1000L, timeoutMs);

        if (effectiveWaitMode(lpar) == LparWaitMode.PUSH) {
            try {
                return tracked.completionFuture().get(effectiveTimeout, TimeUnit.MILLISECONDS);
            } catch (TimeoutException ex) {
                removeFromPending(tracked);
                throw new IOException("Timed out after " + timeoutMs + "ms waiting for LPARAGNT push status for job "
                        + tracked.jobName() + " on LPAR " + lpar.getId(), ex);
            } catch (ExecutionException ex) {
                if (ex.getCause() instanceof IOException io) {
                    throw io;
                }
                throw new IOException("Job wait failed: " + ex.getMessage(), ex.getCause());
            }
        }

        long deadline = System.currentTimeMillis() + effectiveTimeout;

        while (System.currentTimeMillis() < deadline) {
            JobStatusResult status = refreshTrackedJob(lpar, tracked);
            if (status.state().isTerminal()) {
                if (status.output() == null || status.output().isBlank()) {
                    try {
                        String output = tracked.driver().fetchJobOutput(
                                lpar, status.jobName(), status.jobId(), tracked.minPrtLine());
                        status = status.withOutput(output);
                    } catch (IOException ignored) {
                        // Return terminal status even if spool read failed
                    }
                }
                tracked.lastStatus = status;
                tracked.completionFuture().complete(status);
                deliverWebhookIfConfigured(tracked, status);
                for (Consumer<JobStatusResult> listener : completionListeners) {
                    try {
                        listener.accept(status);
                    } catch (Exception ex) {
                        log.warn("Completion listener failed for {}: {}", trackingId, ex.getMessage());
                    }
                }
                return status;
            }
            Thread.sleep(Math.max(100L, pollIntervalMs));
        }

        throw new IOException("Timed out after " + timeoutMs + "ms waiting for job "
                + tracked.jobName() + " on LPAR " + lpar.getId());
    }

    public boolean handleAgentEvent(String pathLparId, LparAgentEvent event) {
        String rawLpar = (event != null && event.lparId() != null && !event.lparId().isBlank())
                ? event.lparId()
                : pathLparId;
        LparConfig lpar = resolveLpar(rawLpar);
        String evType = event != null && event.eventType() != null
                ? event.eventType().trim().toUpperCase(Locale.ROOT)
                : "";

        if ("AGENT_STOPPING".equals(evType)) {
            agentHeartbeats.remove(lpar.getId());
            log.info("LPAR agent stopping on {} (SID={})", lpar.getId(), lpar.getSid());
            return false;
        }

        agentHeartbeats.put(lpar.getId(), Instant.now());
        if ("AGENT_READY".equals(evType)) {
            log.info("In-LPAR agent READY on {} (SID={})", lpar.getId(), event.sid());
            return false;
        }
        if ("HEARTBEAT".equals(evType) || evType.isBlank()) {
            log.debug("In-LPAR agent heartbeat from {} (SID={})", lpar.getId(), event != null ? event.sid() : "");
            return false;
        }
        if (!"JOB_TERMINATED".equals(evType)) {
            return false;
        }

        String normJobId = normalizeJobId(event.jobId());
        String normJobName = event.jobName() != null ? event.jobName().trim().toUpperCase(Locale.ROOT) : "";

        TrackedJob tracked = findTrackedForCallback(lpar.getId(), normJobName, normJobId);
        if (tracked == null) {
            pruneRecentEvents();
            recentEvents.addLast(new BufferedAgentEvent(lpar.getId(), normJobName, normJobId, event, Instant.now()));
            log.info("Received untracked/early LPARAGNT event on {}: {} {} ({})",
                    lpar.getId(), normJobName, normJobId, event.retcode());
            return false;
        }

        asyncExecutor.execute(() -> completeTrackedFromAgentEvent(lpar, tracked, event));
        return true;
    }

    public JobStatusResult getJobStatus(String lparId, String idOrJobName, boolean includeOutput) throws IOException {
        if (idOrJobName == null || idOrJobName.isBlank()) {
            throw new IllegalArgumentException("Job identifier cannot be blank");
        }
        LparConfig lpar = resolveLpar(lparId);
        Optional<TrackedJob> trackedOpt = findTracked(lpar.getId(), idOrJobName);
        if (trackedOpt.isPresent()) {
            JobStatusResult status = refreshTrackedJob(lpar, trackedOpt.get());
            if (includeOutput && (status.output() == null || status.output().isBlank())) {
                String output = trackedOpt.get().driver().fetchJobOutput(
                        lpar, status.jobName(), status.jobId(), trackedOpt.get().minPrtLine());
                status = status.withOutput(output);
            }
            return status;
        }

        // Direct lookup by JOBnnnnn or JOBNAME even if submitted outside this process
        LparDriver driver = selectDriver(lpar);
        String upper = idOrJobName.trim().toUpperCase(Locale.ROOT);
        JobStatusResult status;
        if (upper.startsWith("JOB") && upper.length() > 3 && upper.substring(3).chars().allMatch(Character::isDigit)) {
            status = driver.getJobStatus(lpar, "", upper, 0, 0);
        } else {
            String jobName = sanitizeJobName(upper);
            status = driver.getJobStatus(lpar, jobName, null, 0, 0);
        }
        String output = "";
        if (includeOutput && (status.output() == null || status.output().isBlank())) {
            output = fetchJobOutput(lparId, idOrJobName);
            status = status.withOutput(output);
        }
        return status;
    }

    public String fetchJobOutput(String lparId, String idOrJobName) throws IOException {
        if (idOrJobName == null || idOrJobName.isBlank()) {
            throw new IllegalArgumentException("Job identifier cannot be blank");
        }
        LparConfig lpar = resolveLpar(lparId);
        Optional<TrackedJob> trackedOpt = findTracked(lpar.getId(), idOrJobName);
        if (trackedOpt.isPresent()) {
            TrackedJob tracked = trackedOpt.get();
            try {
                String out = tracked.driver().fetchJobOutput(
                        lpar, tracked.jobName(), tracked.jobId(), tracked.minPrtLine());
                if (out != null && !out.isBlank()) {
                    return out;
                }
            } catch (IOException ex) {
                if (!(tracked.driver() instanceof MvsmfLparDriver && isNotFound(ex))) {
                    throw ex;
                }
            }
            return "";
        }
        LparDriver driver = selectDriver(lpar);
        String upper = idOrJobName.trim().toUpperCase(Locale.ROOT);
        boolean isJobId = upper.startsWith("JOB") && upper.length() > 3
                && upper.substring(3).chars().allMatch(Character::isDigit);
        return isJobId
                ? driver.fetchJobOutput(lpar, "", upper, 0)
                : driver.fetchJobOutput(lpar, sanitizeJobName(upper), null, 0);
    }

    public List<JobStatusResult> listJobs(String lparId, String prefix) throws IOException {
        LparConfig lpar = resolveLpar(lparId);
        LparDriver driver = selectDriver(lpar);
        return driver.listJobs(lpar, prefix);
    }

    public JobStatusResult cancelJob(String lparId, String jobName, String jobId) throws IOException {
        LparConfig lpar = resolveLpar(lparId);
        LparDriver driver = selectDriver(lpar);
        return driver.cancelJob(lpar, sanitizeJobName(jobName), jobId);
    }

    private JobStatusResult refreshTrackedJob(LparConfig lpar, TrackedJob tracked) throws IOException {
        if (tracked.lastStatus != null && tracked.lastStatus.state().isTerminal()) {
            return tracked.lastStatus;
        }
        JobStatusResult current = tracked.driver().getJobStatus(
                lpar,
                tracked.jobName(),
                tracked.jobId(),
                tracked.minPrtLine(),
                tracked.maxAllowedRc());

        String jobId = (current.jobId() != null && !current.jobId().isBlank())
                ? current.jobId()
                : tracked.jobId();
        if (jobId != null && !jobId.isBlank() && (tracked.jobId() == null || tracked.jobId().isBlank())) {
            tracked.jobId = jobId;
            trackedJobs.put(lpar.getId() + ":" + jobId, tracked);
        }

        JobStatusResult enriched = new JobStatusResult(
                lpar.getId(),
                current.backendUsed(),
                tracked.trackingId(),
                current.jobName() != null && !current.jobName().isBlank() ? current.jobName() : tracked.jobName(),
                jobId,
                current.state(),
                current.retcode(),
                current.success(),
                current.failureCode(),
                tracked.submittedAt(),
                current.updatedAt() != null ? current.updatedAt() : Instant.now(),
                current.summary(),
                current.output());
        tracked.lastStatus = enriched;
        return enriched;
    }

    private static boolean isNotFound(IOException ex) {
        String msg = ex.getMessage();
        return msg != null && (msg.contains("HTTP 404") || msg.toLowerCase(Locale.ROOT).contains("not found"));
    }

    private Optional<TrackedJob> findTracked(String lparId, String key) {
        if (key == null || key.isBlank()) {
            return Optional.empty();
        }
        TrackedJob direct = trackedJobs.get(key.trim());
        if (direct != null && direct.lparId().equalsIgnoreCase(lparId)) {
            return Optional.of(direct);
        }
        TrackedJob byJobId = trackedJobs.get(lparId.toLowerCase(Locale.ROOT) + ":" + key.trim().toUpperCase(Locale.ROOT));
        return Optional.ofNullable(byJobId);
    }

    private boolean isPushAgentActive(String lparId) {
        Instant lastHb = agentHeartbeats.get(lparId);
        return lastHb != null && lastHb.isAfter(Instant.now().minusSeconds(120));
    }

    private LparWaitMode effectiveWaitMode(LparConfig lpar) {
        LparWaitMode mode = lpar.getWaitMode() != null ? lpar.getWaitMode() : LparWaitMode.POLL;
        if (mode == LparWaitMode.AUTO) {
            return isPushAgentActive(lpar.getId()) ? LparWaitMode.PUSH : LparWaitMode.POLL;
        }
        return mode;
    }

    private void registerPending(TrackedJob tracked) {
        String nameKey = pendingNameKey(tracked.lparId(), tracked.jobName());
        pendingByName.computeIfAbsent(nameKey, k -> new ConcurrentLinkedDeque<>()).addLast(tracked);
    }

    private void removeFromPending(TrackedJob tracked) {
        Deque<TrackedJob> deque = pendingByName.get(pendingNameKey(tracked.lparId(), tracked.jobName()));
        if (deque != null) {
            deque.remove(tracked);
        }
    }

    private TrackedJob findTrackedForCallback(String lparId, String normJobName, String normJobId) {
        if (normJobId != null && !normJobId.isBlank()) {
            TrackedJob exact = trackedJobs.get(lparId + ":" + normJobId);
            if (exact != null && !exact.completionFuture().isDone()) {
                removeFromPending(exact);
                return exact;
            }
        }
        if (normJobName != null && !normJobName.isBlank()) {
            Deque<TrackedJob> deque = pendingByName.get(pendingNameKey(lparId, normJobName));
            if (deque != null) {
                synchronized (deque) {
                    for (TrackedJob candidate : deque) {
                        if (candidate.completionFuture().isDone()) {
                            continue;
                        }
                        if (candidate.jobId() == null || candidate.jobId().isBlank()
                                || normJobId == null || normJobId.isBlank()
                                || candidate.jobId().equalsIgnoreCase(normJobId)) {
                            deque.remove(candidate);
                            return candidate;
                        }
                    }
                }
            }
        }
        return null;
    }

    private BufferedAgentEvent consumeMatchingBufferedEvent(String lparId, String jobName, String jobId) {
        pruneRecentEvents();
        String normId = normalizeJobId(jobId);
        String normName = jobName != null ? jobName.trim().toUpperCase(Locale.ROOT) : "";
        for (BufferedAgentEvent ev : recentEvents) {
            if (!ev.lparId().equalsIgnoreCase(lparId)) {
                continue;
            }
            boolean idMatch = normId != null && !normId.isBlank() && normId.equalsIgnoreCase(ev.jobId());
            boolean nameMatch = normId == null && normName.equalsIgnoreCase(ev.jobName());
            if ((idMatch || nameMatch) && recentEvents.remove(ev)) {
                return ev;
            }
        }
        return null;
    }

    private void pruneRecentEvents() {
        Instant cutoff = Instant.now().minusSeconds(60);
        recentEvents.removeIf(ev -> ev.receivedAt().isBefore(cutoff));
    }

    private void completeTrackedFromAgentEvent(LparConfig lpar, TrackedJob tracked, LparAgentEvent event) {
        String jobId = !isBlank(event.jobId()) ? normalizeJobId(event.jobId()) : tracked.jobId();
        if (!isBlank(jobId) && isBlank(tracked.jobId())) {
            tracked.jobId = jobId;
            trackedJobs.put(lpar.getId() + ":" + jobId, tracked);
        }

        String rawRet = event.retcode() != null ? event.retcode().trim() : "";
        String rawFail = event.failureCode() != null ? event.failureCode().trim().toUpperCase(Locale.ROOT) : "";
        String rawStatus = event.status() != null ? event.status().trim().toUpperCase(Locale.ROOT) : "";

        JobLifecycleState state;
        boolean success = false;
        String failureCode = null;
        String canonicalRet = rawRet;

        if ("JCL_ERROR".equals(rawFail) || rawRet.toUpperCase(Locale.ROOT).contains("JCL ERROR")) {
            state = JobLifecycleState.FAILED;
            failureCode = "JCL_ERROR";
            canonicalRet = "JCL ERROR";
        } else if ("CANCELLED".equals(rawFail) || "CANCELLED".equals(rawStatus)) {
            state = JobLifecycleState.CANCELLED;
            failureCode = "CANCELLED";
        } else if ("ABEND".equals(rawFail) || rawRet.toUpperCase(Locale.ROOT).contains("ABEND")) {
            state = JobLifecycleState.FAILED;
            failureCode = "ABEND";
        } else {
            Matcher m = CC_PATTERN.matcher(rawRet.toUpperCase(Locale.ROOT));
            if (m.find()) {
                int rc = Integer.parseInt(m.group(1));
                canonicalRet = String.format("CC %04d", rc);
                if (rc > tracked.maxAllowedRc()) {
                    state = JobLifecycleState.FAILED;
                    failureCode = "MAINFRAME_RC_NONZERO";
                } else {
                    state = JobLifecycleState.SUCCEEDED;
                    success = true;
                }
            } else if ("SUCCEEDED".equals(rawStatus) || "ENDED".equals(rawStatus)) {
                state = JobLifecycleState.SUCCEEDED;
                success = true;
            } else {
                state = JobLifecycleState.FAILED;
                failureCode = !rawFail.isBlank() ? rawFail : "MAINFRAME_ERROR";
            }
        }

        String backendLabel = tracked.driver().backendName() + "+LPARAGNT";
        String output = "";
        try {
            output = fetchOutputOnceForPush(lpar, tracked, jobId);
        } catch (IOException ex) {
            log.debug("Single spool fetch after LPARAGNT push failed for {} {}: {}",
                    lpar.getId(), tracked.jobName(), ex.getMessage());
        }

        String summary = "Pushed by LPARAGNT (" + (event.sid() != null ? event.sid() : lpar.getSid()) + "): "
                + (canonicalRet != null && !canonicalRet.isBlank() ? canonicalRet : state.name());

        JobStatusResult completed = new JobStatusResult(
                lpar.getId(),
                backendLabel,
                tracked.trackingId(),
                tracked.jobName(),
                jobId,
                state,
                canonicalRet,
                success,
                failureCode,
                tracked.submittedAt(),
                Instant.now(),
                summary,
                output);

        tracked.lastStatus = completed;
        if (tracked.completionFuture().complete(completed)) {
            deliverWebhookIfConfigured(tracked, completed);
            for (Consumer<JobStatusResult> listener : completionListeners) {
                try {
                    listener.accept(completed);
                } catch (Exception ex) {
                    log.debug("Completion listener error for {}: {}", tracked.trackingId(), ex.getMessage());
                }
            }
        }
    }

    private String fetchOutputOnceForPush(LparConfig lpar, TrackedJob tracked, String jobId) throws IOException {
        try {
            String out = tracked.driver().fetchJobOutput(lpar, tracked.jobName(), jobId, tracked.minPrtLine());
            if (out != null && !out.isBlank()) {
                return out;
            }
        } catch (IOException ex) {
            if (!(tracked.driver() instanceof MvsmfLparDriver && isNotFound(ex))) {
                throw ex;
            }
        }
        return "";
    }

    private void schedulePushTimeoutGuard(LparConfig lpar, TrackedJob tracked, long timeoutMs) {
        long effectiveTimeout = Math.max(1000L, timeoutMs);
        timeoutScheduler.schedule(() -> {
            if (!tracked.completionFuture().isDone()) {
                removeFromPending(tracked);
                JobStatusResult timedOut = new JobStatusResult(
                        lpar.getId(),
                        tracked.driver().backendName() + "+LPARAGNT",
                        tracked.trackingId(),
                        tracked.jobName(),
                        tracked.jobId(),
                        JobLifecycleState.FAILED,
                        null,
                        false,
                        "MAINFRAME_TIMEOUT",
                        tracked.submittedAt(),
                        Instant.now(),
                        "Timed out after " + timeoutMs + "ms waiting for LPARAGNT push callback",
                        null);
                tracked.lastStatus = timedOut;
                if (tracked.completionFuture().complete(timedOut)) {
                    deliverWebhookIfConfigured(tracked, timedOut);
                }
            }
        }, effectiveTimeout, TimeUnit.MILLISECONDS);
    }

    private void deliverWebhookIfConfigured(TrackedJob tracked, JobStatusResult result) {
        if (tracked.callbackUrl() == null || tracked.callbackUrl().isBlank()) {
            return;
        }
        asyncExecutor.execute(() -> {
            try {
                String payload = mapper.writeValueAsString(result);
                HttpRequest req = HttpRequest.newBuilder()
                        .uri(URI.create(tracked.callbackUrl()))
                        .timeout(Duration.ofSeconds(10))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(payload, StandardCharsets.UTF_8))
                        .build();
                HttpResponse<String> resp = webhookClient.send(req, HttpResponse.BodyHandlers.ofString());
                log.info("Delivered job webhook callback to {} for {} (HTTP {})",
                        tracked.callbackUrl(), tracked.trackingId(), resp.statusCode());
            } catch (Exception ex) {
                log.warn("Failed to deliver job webhook callback to {} for {}: {}",
                        tracked.callbackUrl(), tracked.trackingId(), ex.getMessage());
            }
        });
    }

    private static String pendingNameKey(String lparId, String jobName) {
        return (lparId == null ? "" : lparId.trim().toLowerCase(Locale.ROOT))
                + ":" + (jobName == null ? "" : jobName.trim().toUpperCase(Locale.ROOT));
    }

    private static String normalizeJobId(String jobId) {
        if (jobId == null || jobId.isBlank()) {
            return null;
        }
        String digits = jobId.replaceAll("\\D+", "");
        if (!digits.isEmpty() && jobId.trim().toUpperCase(Locale.ROOT).startsWith("JOB")) {
            return "JOB" + String.format("%05d", Integer.parseInt(digits));
        }
        return jobId.trim().toUpperCase(Locale.ROOT);
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }

    private static String sanitizeJobName(String raw) {
        if (raw == null || raw.isBlank()) {
            return "MFJOB001";
        }
        String cleaned = raw.trim().toUpperCase(Locale.ROOT).replaceAll("[^A-Z0-9@#$]", "");
        if (cleaned.isEmpty()) {
            return "MFJOB001";
        }
        if (Character.isDigit(cleaned.charAt(0))) {
            cleaned = "J" + cleaned;
        }
        return cleaned.length() > 8 ? cleaned.substring(0, 8) : cleaned;
    }

    private LparDriver selectDriver(LparConfig lpar) {
        return mvsmfDriver;
    }

    private List<LparConfig> visibleLpars() {
        String assigned = properties.getAssignedLpar();
        if (assigned == null || assigned.isBlank() || "*".equals(assigned.trim())) {
            if (!properties.getLpars().isEmpty()) {
                return new ArrayList<>(properties.getLpars().values());
            }
            return lparConnectionRepository != null ? lparConnectionRepository.findAllActive() : List.of();
        }
        return List.of(resolveLpar(assigned));
    }

    private LparConfig resolveLpar(String requestedLparId) {
        String target = (requestedLparId == null || requestedLparId.isBlank())
                ? ((properties.getAssignedLpar() != null && !properties.getAssignedLpar().isBlank()
                        && !"*".equals(properties.getAssignedLpar().trim()))
                        ? properties.getAssignedLpar()
                        : properties.getDefaultLpar())
                : requestedLparId;

        String key = target.trim().toLowerCase(Locale.ROOT);
        if (!isAssignedTo(key)) {
            throw new IllegalArgumentException(
                    "This agent instance is pinned to LPAR '" + properties.getAssignedLpar()
                            + "' and cannot serve LPAR '" + key + "'");
        }
        LparConfig cfg = properties.getLpars().get(key);
        if (cfg == null && lparConnectionRepository != null) {
            cfg = lparConnectionRepository.findActiveById(key).orElse(null);
        }
        if (cfg == null) {
            throw new IllegalArgumentException("Unknown LPAR '" + key + "' in PostgreSQL lpar_connection");
        }
        return cfg;
    }

    private record BufferedAgentEvent(
            String lparId,
            String jobName,
            String jobId,
            LparAgentEvent event,
            Instant receivedAt) {
    }

    private static final class TrackedJob {
        private final String trackingId;
        private final String lparId;
        private final LparDriver driver;
        private volatile String jobName;
        private volatile String jobId;
        private final int minPrtLine;
        private final int maxAllowedRc;
        private final String callbackUrl;
        private final Instant submittedAt;
        private final CompletableFuture<JobStatusResult> completionFuture = new CompletableFuture<>();
        private volatile JobStatusResult lastStatus;

        private TrackedJob(
                String trackingId,
                String lparId,
                LparDriver driver,
                String jobName,
                String jobId,
                int minPrtLine,
                int maxAllowedRc,
                String callbackUrl,
                Instant submittedAt,
                JobStatusResult lastStatus) {
            this.trackingId = trackingId;
            this.lparId = lparId;
            this.driver = driver;
            this.jobName = jobName;
            this.jobId = jobId;
            this.minPrtLine = minPrtLine;
            this.maxAllowedRc = maxAllowedRc;
            this.callbackUrl = callbackUrl;
            this.submittedAt = submittedAt;
            this.lastStatus = lastStatus;
        }

        public String trackingId() {
            return trackingId;
        }

        public String lparId() {
            return lparId;
        }

        public LparDriver driver() {
            return driver;
        }

        public String jobName() {
            return jobName;
        }

        public String jobId() {
            return jobId;
        }

        public int minPrtLine() {
            return minPrtLine;
        }

        public int maxAllowedRc() {
            return maxAllowedRc;
        }

        public String callbackUrl() {
            return callbackUrl;
        }

        public Instant submittedAt() {
            return submittedAt;
        }

        public CompletableFuture<JobStatusResult> completionFuture() {
            return completionFuture;
        }
    }
}

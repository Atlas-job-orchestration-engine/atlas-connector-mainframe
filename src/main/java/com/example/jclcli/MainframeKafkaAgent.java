// MainframeKafkaAgent.java
package com.example.jclcli;

import com.example.jclcli.jcl.JclFormatter;
import com.example.jclcli.model.JobStatusResult;
import com.example.jclcli.model.JobSubmissionRequest;
import com.example.jclcli.service.LparOrchestratorService;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

@Component
public class MainframeKafkaAgent {

    private static final Logger log = LoggerFactory.getLogger(MainframeKafkaAgent.class);

    private final LparOrchestratorService orchestrator;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;
    private final String signalTopic;
    private final String connectorType;
    private final long pollTimeoutMs;
    private final long pollIntervalMs;
    private final Set<String> seenJobRunIds = ConcurrentHashMap.newKeySet();

    public MainframeKafkaAgent(
            LparOrchestratorService orchestrator,
            KafkaTemplate<String, String> kafka,
            ObjectMapper mapper,
            @Value("${atlas.kafka.signal-topic}") String signalTopic,
            @Value("${atlas.agent.connector-type:MAINFRAME}") String connectorType,
            @Value("${tk5.job.poll-timeout-ms:30000}") long pollTimeoutMs,
            @Value("${tk5.job.poll-interval-ms:500}") long pollIntervalMs) {
        this.orchestrator = orchestrator;
        this.kafka = kafka;
        this.mapper = mapper;
        this.signalTopic = signalTopic;
        this.connectorType = connectorType;
        this.pollTimeoutMs = pollTimeoutMs;
        this.pollIntervalMs = pollIntervalMs;
    }

    @KafkaListener(
            topics = "#{'${atlas.kafka.ready-topics}'.split(',')}",
            autoStartup = "${mainframe.kafka.enabled:false}")
    public void onJobReady(
            String payload,
            @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) String key,
            @Header(name = KafkaHeaders.RECEIVED_TOPIC, required = false) String topic,
            Acknowledgment ack) {
        JobReadyEvent event;
        try {
            event = mapper.readValue(payload, JobReadyEvent.class);
        } catch (Exception ex) {
            log.error("Ignoring unparseable message from {}: {}", topic, ex.getMessage());
            ack.acknowledge();
            return;
        }

        if (!connectorType.equalsIgnoreCase(event.connectorType())) {
            log.debug("Skipping non-{} event {} (connectorType={})",
                    connectorType, event.jobRunId(), event.connectorType());
            ack.acknowledge();
            return;
        }

        // If this agent is pinned to a specific LPAR, ignore events targeting other LPARs
        if (!orchestrator.isAssignedTo(event.executionDomain())) {
            log.debug("Skipping event {} for executionDomain={} (agent assigned to another LPAR)",
                    event.jobRunId(), event.executionDomain());
            ack.acknowledge();
            return;
        }

        if (event.jobRunId() == null || !seenJobRunIds.add(event.jobRunId())) {
            log.info("Skipping duplicate/invalid jobRunId={}", event.jobRunId());
            ack.acknowledge();
            return;
        }

        String replyKey = key != null ? key : event.tenantId() + ":" + event.workflowRunId();
        String targetLpar;
        try {
            targetLpar = orchestrator.resolveTargetLparId(event.executionDomain());
        } catch (IllegalArgumentException ex) {
            log.error("Unknown executionDomain={} for jobRunId={}: {}",
                    event.executionDomain(), event.jobRunId(), ex.getMessage());
            ack.acknowledge();
            sendTerminalSignal(
                    event,
                    replyKey,
                    nonNull(event.executionDomain()),
                    buildMvsJobName(event.jobRunId()),
                    null,
                    null,
                    "FAILED",
                    "UNKNOWN_LPAR");
            return;
        }

        log.info("Accepted MAINFRAME job from {} | lpar={} nodeId={} targetRef={} jobRunId={}",
                topic, targetLpar, event.nodeId(), event.targetRef(), event.jobRunId());

        ack.acknowledge();

        executeAndReportAsync(event, targetLpar, replyKey);
    }

    private void executeAndReportAsync(JobReadyEvent event, String targetLpar, String key) {
        String mvsJobName = buildMvsJobName(event.jobRunId());
        try {
            String template = orchestrator.resolveTemplatePath(event.targetRef()).isPresent()
                    ? event.targetRef()
                    : null;

            Map<String, String> params = new LinkedHashMap<>();
            if (event.params() != null) {
                params.putAll(event.params());
            }
            params.putIfAbsent("NODE_ID", nonNull(event.nodeId()));
            params.putIfAbsent("TARGET_REF", nonNull(event.targetRef()));
            params.putIfAbsent("JOB_RUN_ID", nonNull(event.jobRunId()));
            params.putIfAbsent("LPAR_ID", targetLpar);

            String jclMessage = "ATLAS " + targetLpar.toUpperCase() + " "
                    + nonNull(event.nodeId()) + " " + nonNull(event.targetRef()) + " " + event.jobRunId();

            JobSubmissionRequest request = new JobSubmissionRequest(
                    mvsJobName,
                    event.jcl(),
                    template,
                    params,
                    jclMessage,
                    false,
                    pollTimeoutMs,
                    event.maxAllowedRc(),
                    null);

            orchestrator.submitAndAwaitAsync(targetLpar, request, pollTimeoutMs, pollIntervalMs)
                    .whenComplete((completed, err) -> {
                        if (err != null) {
                            Throwable cause = err instanceof CompletionException && err.getCause() != null
                                    ? err.getCause()
                                    : err;
                            log.error("Mainframe job {} on LPAR {} errored for jobRunId={}: {}",
                                    mvsJobName, targetLpar, event.jobRunId(), cause.getMessage(), cause);
                            String outcomeCode = cause.getMessage() != null && cause.getMessage().contains("Timed out")
                                    ? "MAINFRAME_TIMEOUT"
                                    : "MAINFRAME_ERROR";
                            sendTerminalSignal(event, key, targetLpar, mvsJobName, null, null, "FAILED", outcomeCode);
                            return;
                        }

                        String status = completed.success() ? "SUCCEEDED" : "FAILED";
                        String outcomeCode = completed.success()
                                ? "SUCCESS"
                                : (completed.failureCode() != null ? completed.failureCode() : "MAINFRAME_ERROR");
                        if (!completed.success()) {
                            log.warn("Mainframe job {} ({}) on LPAR {} failed: {} ({})",
                                    mvsJobName, completed.jobId(), targetLpar, completed.retcode(), completed.summary());
                        } else {
                            int outLen = completed.output() != null ? completed.output().length() : 0;
                            log.info("Mainframe job {} ({}) on LPAR {} completed [{}] for jobRunId={} (output {} chars)",
                                    mvsJobName, completed.jobId(), targetLpar, completed.retcode(), event.jobRunId(), outLen);
                        }
                        sendTerminalSignal(event, key, targetLpar, mvsJobName,
                                completed.jobId(), completed.retcode(), status, outcomeCode);
                    });
        } catch (Exception ex) {
            log.error("Mainframe job {} submission on LPAR {} failed for jobRunId={}: {}",
                    mvsJobName, targetLpar, event.jobRunId(), ex.getMessage(), ex);
            sendTerminalSignal(event, key, targetLpar, mvsJobName, null, null, "FAILED", "MAINFRAME_ERROR");
        }
    }

    private void sendTerminalSignal(
            JobReadyEvent event,
            String key,
            String targetLpar,
            String attemptId,
            String jobId,
            String retcode,
            String status,
            String outcomeCode) {
        try {
            Map<String, Object> signal = new LinkedHashMap<>();
            signal.put("schemaVersion", 1);
            signal.put("eventId", UUID.randomUUID().toString());
            signal.put("eventType", "JOB_TERMINAL");
            signal.put("tenantId", event.tenantId());
            signal.put("workflowRunId", event.workflowRunId());
            signal.put("jobRunId", event.jobRunId());
            signal.put("nodeId", event.nodeId());
            signal.put("attemptId", attemptId);
            signal.put("lparId", targetLpar);
            if (jobId != null) {
                signal.put("mainframeJobId", jobId);
            }
            if (retcode != null) {
                signal.put("retcode", retcode);
            }
            signal.put("execution", Map.of("status", status));
            signal.put("businessOutcome", Map.of("code", outcomeCode));

            String json = mapper.writeValueAsString(signal);
            kafka.send(signalTopic, key, json).get(10, TimeUnit.SECONDS);
            log.info("Published JOB_TERMINAL ({}) to {} for jobRunId={} (lpar={})",
                    status, signalTopic, event.jobRunId(), targetLpar);
        } catch (Exception ex) {
            log.error("Failed to publish JOB_TERMINAL for jobRunId={}: {}",
                    event.jobRunId(), ex.getMessage(), ex);
        }
    }

    private static String buildMvsJobName(String jobRunId) {
        String hex = jobRunId.replace("-", "").toUpperCase();
        String suffix = hex.length() >= 6 ? hex.substring(0, 6) : hex;
        return JclFormatter.sanitizeJobName("MF" + suffix);
    }

    private static String nonNull(String value) {
        return value == null ? "" : value;
    }

    @PreDestroy
    public void shutdown() {
        // Completion futures are managed asynchronously by LparOrchestratorService
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record JobReadyEvent(
            int schemaVersion,
            String eventId,
            String eventType,
            String tenantId,
            String workflowRunId,
            String nodeId,
            String jobRunId,
            String targetRef,
            String connectorType,
            String requestedPriority,
            String executionDomain,
            String jcl,
            Map<String, String> params,
            Integer maxAllowedRc) {
    }
}

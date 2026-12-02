// MainframeKafkaAgent.java
package com.example.jclcli;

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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

@Component
public class MainframeKafkaAgent {

    private static final Logger log = LoggerFactory.getLogger(MainframeKafkaAgent.class);

    private final Tk5JobService jobService;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;
    private final String signalTopic;
    private final String connectorType;
    private final long pollTimeoutMs;
    private final long pollIntervalMs;
    private final Set<String> seenJobRunIds = ConcurrentHashMap.newKeySet();
    private final ExecutorService workers = Executors.newFixedThreadPool(4);

    public MainframeKafkaAgent(
            Tk5JobService jobService,
            KafkaTemplate<String, String> kafka,
            ObjectMapper mapper,
            @Value("${atlas.kafka.signal-topic}") String signalTopic,
            @Value("${atlas.agent.connector-type:MAINFRAME}") String connectorType,
            @Value("${tk5.job.poll-timeout-ms:15000}") long pollTimeoutMs,
            @Value("${tk5.job.poll-interval-ms:500}") long pollIntervalMs) {
        this.jobService = jobService;
        this.kafka = kafka;
        this.mapper = mapper;
        this.signalTopic = signalTopic;
        this.connectorType = connectorType;
        this.pollTimeoutMs = pollTimeoutMs;
        this.pollIntervalMs = pollIntervalMs;
    }

    @KafkaListener(topics = "#{'${atlas.kafka.ready-topics}'.split(',')}")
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

        if (event.jobRunId() == null || !seenJobRunIds.add(event.jobRunId())) {
            log.info("Skipping duplicate/invalid jobRunId={}", event.jobRunId());
            ack.acknowledge();
            return;
        }

        log.info("Accepted MAINFRAME job from {} | nodeId={} targetRef={} jobRunId={}",
                topic, event.nodeId(), event.targetRef(), event.jobRunId());

        ack.acknowledge();

        String replyKey = key != null ? key : event.tenantId() + ":" + event.workflowRunId();
        workers.submit(() -> executeAndReport(event, replyKey));
    }

    private void executeAndReport(JobReadyEvent event, String key) {
        String mvsJobName = buildMvsJobName(event.jobRunId());
        String jclMessage = "ATLAS " + event.nodeId() + " " + event.targetRef() + " " + event.jobRunId();
        String status = "SUCCEEDED";
        String outcomeCode = "SUCCESS";

        try {
            String output = jobService.submitAndWaitForCompletion(
                    mvsJobName, jclMessage, pollTimeoutMs, pollIntervalMs);
            log.info("Mainframe job {} completed for jobRunId={} (output {} chars)",
                    mvsJobName, event.jobRunId(), output.length());
        } catch (Exception ex) {
            log.error("Mainframe job {} failed for jobRunId={}: {}",
                    mvsJobName, event.jobRunId(), ex.getMessage(), ex);
            status = "FAILED";
            outcomeCode = "MAINFRAME_ERROR";
        }

        sendTerminalSignal(event, key, mvsJobName, status, outcomeCode);
    }

    private void sendTerminalSignal(JobReadyEvent event, String key,
            String attemptId, String status, String outcomeCode) {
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
            signal.put("execution", Map.of("status", status));
            signal.put("businessOutcome", Map.of("code", outcomeCode));

            String json = mapper.writeValueAsString(signal);
            kafka.send(signalTopic, key, json).get(10, TimeUnit.SECONDS);
            log.info("Published JOB_TERMINAL ({}) to {} for jobRunId={}",
                    status, signalTopic, event.jobRunId());
        } catch (Exception ex) {
            log.error("Failed to publish JOB_TERMINAL for jobRunId={}: {}",
                    event.jobRunId(), ex.getMessage(), ex);
        }
    }

    private static String buildMvsJobName(String jobRunId) {
        String hex = jobRunId.replace("-", "").toUpperCase();
        String suffix = hex.length() >= 6 ? hex.substring(0, 6) : hex;
        return "MF" + suffix;
    }

    @PreDestroy
    public void shutdown() {
        workers.shutdown();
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
            String executionDomain) {
    }
}

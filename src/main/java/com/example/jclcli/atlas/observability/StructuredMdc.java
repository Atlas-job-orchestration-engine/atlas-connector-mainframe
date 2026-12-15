package com.example.jclcli.atlas.observability;

import com.example.jclcli.atlas.persistence.SubmissionIntentRepository.SubmissionIntentRecord;
import org.slf4j.MDC;

import java.util.Map;

/**
 * Structured logging correlation context across Kafka listeners, workers, and outbox publishing.
 */
public final class StructuredMdc {

    private StructuredMdc() {
    }

    public static Scope withIntent(SubmissionIntentRecord intent, String eventId, Long observationSequence) {
        Map<String, String> previous = MDC.getCopyOfContextMap();
        putIfPresent("eventId", eventId);
        if (intent != null) {
            putIfPresent("tenantId", intent.tenantId());
            putIfPresent("applicationId", intent.applicationId());
            putIfPresent("workflowRunId", intent.workflowRunId());
            putIfPresent("nodeId", intent.nodeId());
            putIfPresent("jobRunId", intent.jobRunId());
            putIfPresent("attemptId", intent.attemptId());
            putIfPresent("correlationId", intent.correlationId());
            putIfPresent("nativeExecutionId", intent.nativeExecutionId());
        }
        if (observationSequence != null) {
            MDC.put("observationSequence", String.valueOf(observationSequence));
        }
        return new Scope(previous);
    }

    public static Scope withIds(
            String eventId,
            String tenantId,
            String applicationId,
            String workflowRunId,
            String nodeId,
            String jobRunId,
            String attemptId,
            String correlationId) {
        Map<String, String> previous = MDC.getCopyOfContextMap();
        putIfPresent("eventId", eventId);
        putIfPresent("tenantId", tenantId);
        putIfPresent("applicationId", applicationId);
        putIfPresent("workflowRunId", workflowRunId);
        putIfPresent("nodeId", nodeId);
        putIfPresent("jobRunId", jobRunId);
        putIfPresent("attemptId", attemptId);
        putIfPresent("correlationId", correlationId);
        return new Scope(previous);
    }

    private static void putIfPresent(String key, String value) {
        if (value != null && !value.isBlank()) {
            MDC.put(key, value);
        }
    }

    public static final class Scope implements AutoCloseable {
        private final Map<String, String> previous;

        private Scope(Map<String, String> previous) {
            this.previous = previous;
        }

        @Override
        public void close() {
            if (previous == null) {
                MDC.clear();
            } else {
                MDC.setContextMap(previous);
            }
        }
    }
}

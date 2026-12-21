package com.example.jclcli.kafka;

import com.example.jclcli.client.AgentClient.AgentResponseException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import tools.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.BiConsumer;

public final class DispatchFailureReporter {
    private final ObjectMapper mapper;

    public DispatchFailureReporter(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public void report(ConsumerRecord<?, ?> record, Exception failure, BiConsumer<String, String> publish) {
        if (!(record.value() instanceof String raw))
            return;
        tools.jackson.databind.JsonNode request;
        try {
            request = mapper.readTree(raw);
        } catch (tools.jackson.core.JacksonException malformed) {
            return;
        }
        if (!"EXECUTION_REQUESTED".equals(request.path("eventType").asString(""))
                || request.path("schemaVersion").asInt(0) != 1
                || request.path("targetVersion").asInt(0) < 1)
            return;
        var event = mapper.createObjectNode();
        for (String field : List.of("tenantId", "applicationId", "workflowRunId", "nodeId", "jobRunId",
                "attemptId", "targetRef", "correlationId", "eventId")) {
            var value = request.path(field);
            if (!value.isString() || value.asString().isBlank())
                return;
            event.put(field.equals("eventId") ? "causationId" : field, value.asString());
        }
        String code = "DISPATCH_UNCONFIRMED";
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof AgentResponseException response) {
                code = switch (response.status) {
                    case 503 -> "AGENT_UNAVAILABLE";
                    case 409 -> "ATTEMPT_CONFLICT_OR_UNCERTAIN";
                    case 410 -> "DEADLINE_EXPIRED";
                    case 400, 404, 422 -> "AGENT_REJECTED";
                    default -> "DISPATCH_UNCONFIRMED";
                };
                break;
            }
            if (cause instanceof IllegalArgumentException)
                code = "REQUEST_INVALID_OR_EXPIRED";
            if (cause instanceof IllegalStateException)
                code = "ROUTE_UNAVAILABLE";
        }
        String origin = record.topic() + "/" + record.partition() + "/" + record.offset()
                + "/" + request.get("eventId").asString();
        String now = Instant.now().toString();
        event.put("schemaVersion", 1).put("eventType", "EXECUTION_OBSERVED")
                .put("eventId", UUID.nameUUIDFromBytes(origin.getBytes(StandardCharsets.UTF_8)).toString())
                .put("connectorType", "MAINFRAME").put("targetVersion", request.get("targetVersion").asInt())
                .put("occurredAt", now).put("observedAt", now).put("observationSequence", 0)
                .put("observationKind", "DISPATCH_UNCONFIRMED").put("executionStatus", "UNKNOWN");
        event.set("error", mapper.valueToTree(Map.of("code", code, "retryable", false,
                "message", "Check native acceptance before authorizing a new attempt")));
        publish.accept(request.get("tenantId").asString() + ":" + request.get("jobRunId").asString(),
                mapper.writeValueAsString(event));
    }
}

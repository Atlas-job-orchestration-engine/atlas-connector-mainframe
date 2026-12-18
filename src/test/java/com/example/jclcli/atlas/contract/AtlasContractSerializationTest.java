package com.example.jclcli.atlas.contract;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Verifies JSON Schema files, sample fixtures under examples/, camelCase formatting,
 * UTC ISO-8601 timestamps, and strict prohibition of Java type headers or JOB_TERMINAL events.
 */
class AtlasContractSerializationTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void exampleFixturesDeserializeAndMatchContractInvariants() throws Exception {
        String reqJson = Files.readString(Path.of("src/test/resources/examples/execution-request.json"));
        ExecutionRequest req = mapper.readValue(reqJson, ExecutionRequest.class);
        assertEquals(1, req.getSchemaVersion());
        assertEquals("EXECUTION_REQUESTED", req.getEventType());
        assertEquals("MAINFRAME", req.getConnectorType());
        assertEquals("JCL_BATCH_JOB", req.getJobType());
        assertTrue(reqJson.contains("2026-12-12T03:30:00Z"));

        String obsJson = Files.readString(Path.of("src/test/resources/examples/execution-observation.json"));
        ExecutionObservation obs = mapper.readValue(obsJson, ExecutionObservation.class);
        assertEquals(1, obs.schemaVersion());
        assertEquals("EXECUTION_OBSERVED", obs.eventType());
        assertEquals(ObservationKind.NATIVE_TERMINAL, obs.observationKind());
        assertEquals(ExecutionStatus.SUCCEEDED, obs.executionStatus());
        assertEquals("UNDETERMINED", obs.businessOutcome().code());
        assertFalse(obsJson.contains("JOB_TERMINAL"));
        assertFalse(obsJson.contains("@class"));

        String roundTrip = mapper.writeValueAsString(obs);
        assertTrue(roundTrip.contains("\"observedAt\":\"2026-12-12T03:31:00Z\""));
        assertTrue(roundTrip.contains("\"occurredAt\":\"2026-12-12T03:31:00Z\""));
        assertFalse(roundTrip.contains("@class"));

        ExecutionControlRequest cancel = mapper.readValue(
                Files.readString(Path.of("src/test/resources/examples/cancellation-request.json")), ExecutionControlRequest.class);
        assertEquals("EXECUTION_CONTROL_REQUESTED", cancel.getEventType());
        assertEquals("CANCEL", cancel.getControlAction());

        ExecutionControlRequest reconcile = mapper.readValue(
                Files.readString(Path.of("src/test/resources/examples/reconciliation-request.json")), ExecutionControlRequest.class);
        assertEquals("RECONCILE", reconcile.getControlAction());

        TargetSnapshot target = mapper.readValue(
                Files.readString(Path.of("src/test/resources/examples/target-configuration.json")), TargetSnapshot.class);
        assertEquals(3, target.targetVersion());
        assertEquals("JCL_BATCH_JOB", target.jobType());
    }

    @Test
    void schemaFilesDefineAllRequiredContractFieldsAndAllowedEnums() throws Exception {
        JsonNode reqSchema = mapper.readTree(Path.of("src/test/resources/contracts/execution-request-v1.schema.json").toFile());
        assertEquals(1, reqSchema.path("properties").path("schemaVersion").path("const").asInt());
        assertTrue(reqSchema.path("required").toString().contains("submissionDeadlineAt"));

        JsonNode obsSchema = mapper.readTree(Path.of("src/test/resources/contracts/execution-observation-v1.schema.json").toFile());
        List<String> obsRequired = new java.util.ArrayList<>();
        obsSchema.path("required").forEach(n -> obsRequired.add(n.asString()));
        assertTrue(obsRequired.containsAll(List.of(
                "schemaVersion", "eventId", "eventType", "occurredAt", "tenantId",
                "applicationId", "workflowRunId", "nodeId", "jobRunId", "attemptId",
                "connectorType", "targetRef", "targetVersion", "correlationId",
                "observationKind", "executionStatus", "observedAt", "observationSequence", "evidence")));
        assertEquals("UNDETERMINED", obsSchema.path("properties").path("businessOutcome")
                .path("properties").path("code").path("const").asString());

        JsonNode ctrlSchema = mapper.readTree(Path.of("src/test/resources/contracts/execution-control-v1.schema.json").toFile());
        assertTrue(ctrlSchema.path("properties").path("controlAction").path("enum").toString().contains("CANCEL"));
        assertTrue(ctrlSchema.path("properties").path("controlAction").path("enum").toString().contains("RECONCILE"));
    }

    @Test
    void observationSerializationUsesUtcIso8601Timestamps() throws Exception {
        ExecutionObservation obs = new ExecutionObservation(
                1, "evt-obs-1", "EXECUTION_OBSERVED", Instant.parse("2026-12-12T04:00:00Z"),
                "finance", "app", "wf", "n1", "job-1", "att-1",
                "MAINFRAME", "target", 1, "corr", "evt-1",
                ObservationKind.COMMAND_ACCEPTED, ExecutionStatus.SUBMITTING,
                null, null, Instant.parse("2026-12-12T04:00:00Z"), 1L,
                new Evidence("CONNECTOR_DURABLE_INBOX", "intent:1", null),
                null, BusinessOutcome.undetermined(), List.of(), null);
        String json = mapper.writeValueAsString(obs);
        assertTrue(json.contains("\"occurredAt\":\"2026-12-12T04:00:00Z\""));
        assertTrue(json.contains("\"observationKind\":\"COMMAND_ACCEPTED\""));
        assertTrue(json.contains("\"executionStatus\":\"SUBMITTING\""));
    }
}

package com.example.jclcli;

import com.example.jclcli.model.JobLifecycleState;
import com.example.jclcli.model.JobStatusResult;
import com.example.jclcli.service.LparOrchestratorService;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class MainframeKafkaAgentTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    @SuppressWarnings("unchecked")
    void acknowledgesAndEmitsFailureForUnknownLparWithoutThrowing() throws Exception {
        LparOrchestratorService orchestrator = mock(LparOrchestratorService.class);
        when(orchestrator.isAssignedTo("qa")).thenReturn(true);
        when(orchestrator.resolveTargetLparId("qa")).thenThrow(new IllegalArgumentException("Unknown LPAR 'qa'"));

        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        AtomicReference<String> sentPayload = new AtomicReference<>();
        when(kafka.send(eq("atlas.workflow.signal.standard.v1"), anyString(), anyString()))
                .thenAnswer(inv -> {
                    sentPayload.set(inv.getArgument(2));
                    return CompletableFuture.completedFuture(null);
                });

        MainframeKafkaAgent agent = new MainframeKafkaAgent(
                orchestrator, kafka, mapper,
                "atlas.workflow.signal.standard.v1", "MAINFRAME", 5000, 50);

        AtomicBoolean acked = new AtomicBoolean(false);
        Acknowledgment ack = () -> acked.set(true);

        String eventJson = """
                {
                  "schemaVersion": 1,
                  "eventId": "evt-1",
                  "eventType": "JOB_READY",
                  "tenantId": "t1",
                  "workflowRunId": "wf-1",
                  "nodeId": "n1",
                  "jobRunId": "11111111-2222-3333-4444-555555555555",
                  "targetRef": "verify-lpar",
                  "connectorType": "MAINFRAME",
                  "executionDomain": "qa"
                }
                """;

        assertDoesNotThrow(() -> agent.onJobReady(eventJson, "k1", "atlas.job.ready.standard.v1", ack));
        assertTrue(acked.get());
        assertNotNull(sentPayload.get());

        JsonNode signal = mapper.readTree(sentPayload.get());
        assertEquals("FAILED", signal.path("execution").path("status").asString());
        assertEquals("UNKNOWN_LPAR", signal.path("businessOutcome").path("code").asString());
    }

    @Test
    @SuppressWarnings("unchecked")
    void routesToTargetLparAndPublishesJobTerminalWithRetcode() throws Exception {
        LparOrchestratorService orchestrator = mock(LparOrchestratorService.class);
        when(orchestrator.isAssignedTo("uat")).thenReturn(true);
        when(orchestrator.resolveTargetLparId("uat")).thenReturn("uat");
        when(orchestrator.resolveTemplatePath("verify-lpar")).thenReturn(Optional.empty());
        when(orchestrator.submitAndAwaitAsync(eq("uat"), any(), anyLong(), anyLong())).thenReturn(
                CompletableFuture.completedFuture(
                        new JobStatusResult("uat", "MVSMF+LPARAGNT", "uat-MFABCDEF-1", "MFABCDEF", "JOB00215",
                                JobLifecycleState.SUCCEEDED, "CC 0000", true, null,
                                Instant.now(), Instant.now(), "Completed", "OK")));

        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> sentPayload = new AtomicReference<>();
        when(kafka.send(eq("atlas.workflow.signal.standard.v1"), anyString(), anyString()))
                .thenAnswer(inv -> {
                    sentPayload.set(inv.getArgument(2));
                    latch.countDown();
                    return CompletableFuture.completedFuture(null);
                });

        MainframeKafkaAgent agent = new MainframeKafkaAgent(
                orchestrator, kafka, mapper,
                "atlas.workflow.signal.standard.v1", "MAINFRAME", 5000, 50);

        AtomicBoolean acked = new AtomicBoolean(false);
        String eventJson = """
                {
                  "schemaVersion": 1,
                  "eventId": "evt-2",
                  "eventType": "JOB_READY",
                  "tenantId": "t1",
                  "workflowRunId": "wf-2",
                  "nodeId": "n2",
                  "jobRunId": "abcdef12-2222-3333-4444-555555555555",
                  "targetRef": "verify-lpar",
                  "connectorType": "MAINFRAME",
                  "executionDomain": "uat"
                }
                """;

        agent.onJobReady(eventJson, "k2", "atlas.job.ready.standard.v1", () -> acked.set(true));
        assertTrue(acked.get());
        assertTrue(latch.await(5, TimeUnit.SECONDS));

        JsonNode signal = mapper.readTree(sentPayload.get());
        assertEquals("SUCCEEDED", signal.path("execution").path("status").asString());
        assertEquals("uat", signal.path("lparId").asString());
        assertEquals("JOB00215", signal.path("mainframeJobId").asString());
        assertEquals("CC 0000", signal.path("retcode").asString());
    }
}

package com.example.jclcli.atlas.integration;

import com.example.jclcli.atlas.contract.ExecutionObservation;
import com.example.jclcli.atlas.contract.ExecutionRequest;
import com.example.jclcli.atlas.contract.ExecutionStatus;
import com.example.jclcli.atlas.contract.ObservationKind;
import com.example.jclcli.atlas.service.ExecutionCommandService;
import com.example.jclcli.model.JobLifecycleState;
import com.example.jclcli.model.JobStatusResult;
import com.example.jclcli.model.LparBackendMode;
import com.example.jclcli.model.LparHealthStatus;
import com.example.jclcli.service.LparOrchestratorService;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Integration test proving ExistingLparAgentAdapter cleanly bridges LparOrchestratorService and
 * LPARAGNT push completion callbacks directly to Kafka EXECUTION_OBSERVED without DB writes.
 */
@SpringBootTest(properties = {
        "atlas.connector-runtime.kafka.enabled=false",
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.datasource.url=jdbc:h2:mem:atlas_bridge_it;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH;DB_CLOSE_DELAY=-1"
})
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = {"atlas.execution.observed.v1"})
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ExistingLparAgentAdapterBridgeTest {

    @Value("${spring.embedded.kafka.brokers}")
    private String embeddedBrokers;

    @MockitoBean
    private LparOrchestratorService orchestrator;

    @Autowired
    private ExecutionCommandService executionCommandService;

    @Autowired
    private ObjectMapper mapper;

    private java.util.function.Consumer<JobStatusResult> agentPushListener;
    private Consumer<String, String> observationConsumer;

    @BeforeAll
    @SuppressWarnings("unchecked")
    void capturePostConstructListenerAndInitConsumer() {
        ArgumentCaptor<java.util.function.Consumer<JobStatusResult>> captor =
                ArgumentCaptor.forClass(java.util.function.Consumer.class);
        verify(orchestrator, atLeastOnce()).addCompletionListener(captor.capture());
        agentPushListener = captor.getValue();
        assertNotNull(agentPushListener, "ExistingLparAgentAdapter must register push listener on @PostConstruct");

        Map<String, Object> props = new java.util.HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedBrokers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "bridge-verifier-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        observationConsumer = new DefaultKafkaConsumerFactory<>(
                props, new StringDeserializer(), new StringDeserializer()).createConsumer();
        observationConsumer.subscribe(Collections.singletonList("atlas.execution.observed.v1"));
    }

    @AfterAll
    void closeConsumer() {
        if (observationConsumer != null) {
            observationConsumer.close();
        }
    }

    @BeforeEach
    void setUp() {
        when(orchestrator.resolveTargetLparId("prod")).thenReturn("prod");
        when(orchestrator.checkLparHealth("prod")).thenReturn(new LparHealthStatus(
                "prod", "PROD", "PRD1", "Production", LparBackendMode.MVSMF, "MVSMF", true, false, false, "OK"));
    }

    @Test
    void agentPushCallbackDrivesObservedTerminalEventWithoutPollingOrRawSysout() throws Exception {
        String attemptId = "ATT-BRG-01";
        Instant submittedAt = Instant.parse("2026-12-12T04:00:00Z");
        when(orchestrator.submitJob(eq("prod"), any())).thenReturn(new JobStatusResult(
                "prod", "MVSMF", "prod-ATTBRG01-9001", "ATTBRG01", "JOB00991",
                JobLifecycleState.ACTIVE, null, false, null, submittedAt, submittedAt, "Active on prod", null));

        ExecutionRequest req = buildRequest("evt-brg-1", "run-brg-1", attemptId);
        executionCommandService.processRawExecutionRequest(
                mapper.writeValueAsString(req), "finance:run-brg-1", "atlas.execution.requested.mainframe.v1", 0, 1L);

        List<ExecutionObservation> prePush = pollObservations(attemptId, 2);
        assertEquals(ObservationKind.COMMAND_ACCEPTED, prePush.get(0).observationKind());
        assertEquals(ObservationKind.SUBMISSION_ACKNOWLEDGED, prePush.get(1).observationKind());
        assertEquals("TK5:prod:JOB00991:prod-ATTBRG01-9001", prePush.get(1).nativeExecutionId());

        // Existing LPARAGNT push notification arrives from LparOrchestratorService listener
        Instant completedAt = submittedAt.plusSeconds(12);
        agentPushListener.accept(new JobStatusResult(
                "prod", "LPARAGNT", "prod-ATTBRG01-9001", "ATTBRG01", "JOB00991",
                JobLifecycleState.SUCCEEDED, "CC 0000", true, null,
                submittedAt, completedAt, "Job completed", "PRIVATE SYSOUT BUFFER SHOULD NEVER APPEAR"));

        List<ExecutionObservation> terminalObs = pollObservations(attemptId, 1);
        ExecutionObservation terminal = terminalObs.get(0);
        assertEquals(ObservationKind.NATIVE_TERMINAL, terminal.observationKind());
        assertEquals(ExecutionStatus.SUCCEEDED, terminal.executionStatus());
        assertEquals("UNDETERMINED", terminal.businessOutcome().code());
        assertEquals(0, terminal.metrics().get(0).value().intValue());
        assertFalse(mapper.writeValueAsString(terminal).contains("PRIVATE SYSOUT BUFFER"));
    }

    private List<ExecutionObservation> pollObservations(String attemptId, int expectedCount) throws Exception {
        List<ExecutionObservation> found = new ArrayList<>();
        Instant deadline = Instant.now().plusSeconds(10);
        while (Instant.now().isBefore(deadline) && found.size() < expectedCount) {
            ConsumerRecords<String, String> recs = observationConsumer.poll(Duration.ofMillis(100));
            for (ConsumerRecord<String, String> rec : recs) {
                if (rec.value().contains("\"attemptId\":\"" + attemptId + "\"")) {
                    found.add(mapper.readValue(rec.value(), ExecutionObservation.class));
                }
            }
        }
        assertEquals(expectedCount, found.size(), "Expected " + expectedCount + " observations for " + attemptId);
        return found;
    }

    private ExecutionRequest buildRequest(String eventId, String jobRunId, String attemptId) {
        ExecutionRequest req = new ExecutionRequest();
        req.setSchemaVersion(1);
        req.setEventId(eventId);
        req.setEventType("EXECUTION_REQUESTED");
        req.setOccurredAt(Instant.now());
        req.setTenantId("finance");
        req.setApplicationId("reconciliation");
        req.setWorkflowRunId("wf-brg");
        req.setNodeId("mainframe-batch");
        req.setJobRunId(jobRunId);
        req.setAttemptId(attemptId);
        req.setAttemptNumber(1);
        req.setConnectorType("MAINFRAME");
        req.setJobType("JCL_BATCH_JOB");
        req.setTargetRef("finance-mainframe-test");
        req.setTargetVersion(3);
        req.setJobDefinitionVersion(1);
        req.setIdempotencyKey("finance:" + jobRunId + ":1");
        req.setCorrelationId("corr-" + attemptId);
        req.setEffectivePriority("STANDARD");
        req.setParameters(new LinkedHashMap<>(Map.of("businessDate", "2026-12-12")));
        req.setSubmissionDeadlineAt(Instant.now().plusSeconds(300));
        return req;
    }
}

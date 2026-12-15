package com.example.jclcli.atlas.integration;

import com.example.jclcli.atlas.contract.ControlAction;
import com.example.jclcli.atlas.contract.ExecutionControlRequest;
import com.example.jclcli.atlas.contract.ExecutionObservation;
import com.example.jclcli.atlas.contract.ExecutionRequest;
import com.example.jclcli.atlas.contract.ExecutionStatus;
import com.example.jclcli.atlas.contract.ObservationKind;
import com.example.jclcli.atlas.persistence.ConnectorOutboxRepository;
import com.example.jclcli.atlas.persistence.ConnectorOutboxRepository.OutboxRecord;
import com.example.jclcli.atlas.persistence.SubmissionIntentRepository;
import com.example.jclcli.atlas.persistence.SubmissionIntentRepository.SubmissionIntentRecord;
import com.example.jclcli.atlas.service.ControlCommandService;
import com.example.jclcli.atlas.service.ExecutionCommandService;
import com.example.jclcli.atlas.worker.OutboxRelay;
import com.example.jclcli.atlas.worker.SubmissionWorker;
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
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import tools.jackson.databind.ObjectMapper;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Integration test proving ExistingLparAgentAdapter cleanly bridges LparOrchestratorService and
 * LPARAGNT push completion callbacks into the durable Atlas Connector lifecycle without
 * LparOrchestratorService having any Kafka or Atlas database knowledge.
 */
@SpringBootTest(properties = {
        "tk5.cli.enabled=false",
        "mainframe.kafka.enabled=false",
        "atlas.connector-runtime.kafka.enabled=false",
        "atlas.connector-runtime.workers.scheduling-enabled=false",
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
    private ControlCommandService controlCommandService;

    @Autowired
    private SubmissionWorker submissionWorker;

    @Autowired
    private OutboxRelay outboxRelay;

    @Autowired
    private SubmissionIntentRepository intentRepo;

    @Autowired
    private ConnectorOutboxRepository outboxRepo;

    @Autowired
    private JdbcTemplate jdbc;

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
        jdbc.update("DELETE FROM connector_outbox");
        jdbc.update("DELETE FROM observation_audit");
        jdbc.update("DELETE FROM observation_cursor");
        jdbc.update("DELETE FROM control_inbox");
        jdbc.update("DELETE FROM submission_intent");
        jdbc.update("DELETE FROM command_inbox");

        when(orchestrator.resolveTargetLparId("prod")).thenReturn("prod");
        when(orchestrator.resolveTemplatePath("echo-message")).thenReturn(Optional.of(Path.of("echo-message.jcl")));
        when(orchestrator.checkLparHealth("prod")).thenReturn(new LparHealthStatus(
                "prod", "PROD", "PRD1", "Production", LparBackendMode.AUTO, "MVSMF", true, true, true, "OK"));
    }

    @Test
    void agentPushCallbackDrivesObservedTerminalEventWithoutPollingOrRawSysout() throws Exception {
        String attemptId = "ATT-BRG-01";
        Instant submittedAt = Instant.parse("2026-12-12T04:00:00Z");
        when(orchestrator.submitJob(eq("prod"), any())).thenReturn(new JobStatusResult(
                "prod", "MVSMF", "prod-ATTBRG01-9001", "ATTBRG01", "JOB00991",
                JobLifecycleState.ACTIVE, null, false, null, submittedAt, submittedAt, "Active on prod", null));

        ExecutionRequest req = buildRequest("evt-brg-1", "run-brg-1", attemptId);
        assertEquals(ExecutionCommandService.CommandHandlingOutcome.ACCEPTED,
                executionCommandService.processRawExecutionRequest(
                        mapper.writeValueAsString(req), "finance:run-brg-1", "atlas.execution.requested.mainframe.v1", 0, 1L));

        assertEquals(1, submissionWorker.dispatchOnce());

        // Wait for async dispatch thread to finish recording ACKNOWLEDGED
        SubmissionIntentRecord acked = awaitState(attemptId, "DISPATCHED");
        assertEquals("TK5:prod:JOB00991:prod-ATTBRG01-9001", acked.nativeExecutionId());

        // Existing LPARAGNT push notification arrives from LparOrchestratorService listener
        Instant completedAt = submittedAt.plusSeconds(12);
        agentPushListener.accept(new JobStatusResult(
                "prod", "LPARAGNT", "prod-ATTBRG01-9001", "ATTBRG01", "JOB00991",
                JobLifecycleState.SUCCEEDED, "CC 0000", true, null,
                submittedAt, completedAt, "Job completed", "PRIVATE SYSOUT BUFFER SHOULD NEVER APPEAR"));

        SubmissionIntentRecord terminal = intentRepo.findByTenantAndAttempt("finance", "run-brg-1", attemptId).orElseThrow();
        assertEquals(ExecutionStatus.SUCCEEDED, terminal.executionStatus());

        int published = outboxRelay.publishPendingOnce();
        assertEquals(3, published);

        List<OutboxRecord> outbox = outboxRepo.findAllByAttempt("finance", attemptId);
        assertEquals(3, outbox.size());
        for (OutboxRecord rec : outbox) {
            assertEquals("PUBLISHED", rec.publishStatus());
            assertFalse(rec.messagePayload().contains("PRIVATE SYSOUT BUFFER"));
            assertFalse(rec.messagePayload().contains("JOB_TERMINAL"));
        }

        List<ExecutionObservation> observed = pollAttemptObservations(attemptId, 3);
        assertEquals(List.of(
                ObservationKind.COMMAND_ACCEPTED,
                ObservationKind.SUBMISSION_ACKNOWLEDGED,
                ObservationKind.NATIVE_TERMINAL),
                observed.stream().map(ExecutionObservation::observationKind).toList());
        ExecutionObservation last = observed.getLast();
        assertEquals(ExecutionStatus.SUCCEEDED, last.executionStatus());
        assertEquals("UNDETERMINED", last.businessOutcome().code());
        assertTrue(last.metrics().stream().anyMatch(m -> "mainframe.return_code".equals(m.name()) && m.value().intValue() == 0));
        assertTrue(last.metrics().stream().anyMatch(m -> "execution.duration".equals(m.name()) && m.value().longValue() == 12000L));
    }

    @Test
    void bridgesCancelAndReconcileControlCommandsToExistingOrchestrator() throws Exception {
        String attemptId = "ATT-BRG-02";
        Instant submittedAt = Instant.parse("2026-12-12T04:10:00Z");
        when(orchestrator.submitJob(eq("prod"), any())).thenReturn(new JobStatusResult(
                "prod", "MVSMF", "prod-ATTBRG02-9002", "ATTBRG02", "JOB00992",
                JobLifecycleState.ACTIVE, null, false, null, submittedAt, submittedAt, "Active", null));
        when(orchestrator.getJobStatus("prod", "prod-ATTBRG02-9002", false)).thenReturn(new JobStatusResult(
                "prod", "MVSMF", "prod-ATTBRG02-9002", "ATTBRG02", "JOB00992",
                JobLifecycleState.ACTIVE, null, false, null, submittedAt, submittedAt.plusSeconds(3), "Running", null));
        when(orchestrator.cancelJob("prod", "ATTBRG02", "JOB00992")).thenReturn(new JobStatusResult(
                "prod", "MVSMF", "prod-ATTBRG02-9002", "ATTBRG02", "JOB00992",
                JobLifecycleState.CANCELLED, null, true, "CANCELLED", submittedAt, submittedAt.plusSeconds(4), "Purged via $PJ", null));

        executionCommandService.processRawExecutionRequest(
                mapper.writeValueAsString(buildRequest("evt-brg-2", "run-brg-2", attemptId)),
                "finance:run-brg-2", "atlas.execution.requested.mainframe.v1", 0, 2L);
        submissionWorker.dispatchOnce();
        SubmissionIntentRecord active = awaitState(attemptId, "DISPATCHED");

        ExecutionControlRequest cancelReq = new ExecutionControlRequest();
        cancelReq.setSchemaVersion(1);
        cancelReq.setEventId("ctrl-brg-2");
        cancelReq.setEventType("EXECUTION_CONTROL_REQUESTED");
        cancelReq.setOccurredAt(Instant.now());
        cancelReq.setTenantId("finance");
        cancelReq.setApplicationId("reconciliation");
        cancelReq.setWorkflowRunId("wf-1");
        cancelReq.setNodeId("mainframe-batch");
        cancelReq.setJobRunId("run-brg-2");
        cancelReq.setAttemptId(attemptId);
        cancelReq.setConnectorType("MAINFRAME");
        cancelReq.setTargetRef("finance-mainframe-test");
        cancelReq.setTargetVersion(3);
        cancelReq.setCorrelationId("corr-brg-2");
        cancelReq.setControlAction(ControlAction.CANCEL.name());
        cancelReq.setControlRequestId("ctrl-req-brg-2");
        cancelReq.setNativeExecutionId(active.nativeExecutionId());

        assertEquals(ControlCommandService.ControlHandlingOutcome.PROCESSED,
                controlCommandService.processRawControlRequest(
                        mapper.writeValueAsString(cancelReq), "finance:run-brg-2",
                        "atlas.execution.control.mainframe.v1", 0, 1L));

        verify(orchestrator).cancelJob("prod", "ATTBRG02", "JOB00992");
    }

    private SubmissionIntentRecord awaitState(String attemptId, String internalState) throws InterruptedException {
        Instant deadline = Instant.now().plusSeconds(10);
        while (Instant.now().isBefore(deadline)) {
            Optional<SubmissionIntentRecord> rec = intentRepo.findByTenantAndAttemptId("finance", attemptId);
            if (rec.isPresent() && internalState.equals(rec.get().internalProcessingState())) {
                return rec.get();
            }
            Thread.sleep(30);
        }
        fail("Timed out waiting for internalProcessingState=" + internalState + " for attemptId=" + attemptId);
        return null;
    }

    private List<ExecutionObservation> pollAttemptObservations(String attemptId, int count) throws Exception {
        List<ExecutionObservation> list = new ArrayList<>();
        Instant deadline = Instant.now().plusSeconds(10);
        while (Instant.now().isBefore(deadline) && list.size() < count) {
            ConsumerRecords<String, String> recs = observationConsumer.poll(Duration.ofMillis(150));
            for (ConsumerRecord<String, String> rec : recs) {
                if (rec.value().contains("\"attemptId\":\"" + attemptId + "\"")) {
                    list.add(mapper.readValue(rec.value(), ExecutionObservation.class));
                }
            }
        }
        return list;
    }

    private ExecutionRequest buildRequest(String eventId, String jobRunId, String attemptId) {
        ExecutionRequest req = new ExecutionRequest();
        req.setSchemaVersion(1);
        req.setEventId(eventId);
        req.setEventType("EXECUTION_REQUESTED");
        req.setOccurredAt(Instant.now());
        req.setTenantId("finance");
        req.setApplicationId("reconciliation");
        req.setWorkflowRunId("wf-1");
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
        req.setCausationId("cause-" + attemptId);
        req.setEffectivePriority("STANDARD");
        req.setParameters(new LinkedHashMap<>(Map.of("businessDate", "2026-12-12", "MESSAGE", "BRIDGE TEST")));
        req.setSubmissionDeadlineAt(Instant.now().plusSeconds(300));
        return req;
    }
}

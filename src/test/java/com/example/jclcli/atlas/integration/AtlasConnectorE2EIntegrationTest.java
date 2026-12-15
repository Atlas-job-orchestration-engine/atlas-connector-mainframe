package com.example.jclcli.atlas.integration;

import com.example.jclcli.atlas.contract.ControlAction;
import com.example.jclcli.atlas.contract.ExecutionControlRequest;
import com.example.jclcli.atlas.contract.ExecutionObservation;
import com.example.jclcli.atlas.contract.ExecutionRequest;
import com.example.jclcli.atlas.contract.ExecutionStatus;
import com.example.jclcli.atlas.contract.ObservationKind;
import com.example.jclcli.atlas.persistence.SubmissionIntentRepository;
import com.example.jclcli.atlas.persistence.SubmissionIntentRepository.SubmissionIntentRecord;
import com.example.jclcli.atlas.worker.OutboxRelay;
import com.example.jclcli.atlas.worker.RecoveryWorker;
import com.example.jclcli.atlas.worker.SubmissionWorker;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.ActiveProfiles;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end integration test against real Spring Kafka (@EmbeddedKafka), real Flyway + Spring JDBC,
 * real scheduled/driven workers, and real HTTP Actuator/Capabilities endpoints using SimulatedNativeAgentAdapter.
 * Covers Mandatory Cases #17-#25, #47, Mock Atlas flow, multi-attempt preservation, and multi-LPAR targets.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "tk5.cli.enabled=false",
                "mainframe.kafka.enabled=false",
                "atlas.connector-runtime.kafka.enabled=true",
                "atlas.connector-runtime.workers.scheduling-enabled=false",
                "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
                "spring.datasource.url=jdbc:h2:mem:atlas_e2e_it;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH;DB_CLOSE_DELAY=-1"
        })
@ActiveProfiles({"test", "local-simulator"})
@EmbeddedKafka(
        partitions = 3,
        topics = {
                "atlas.execution.requested.mainframe.v1",
                "atlas.execution.control.mainframe.v1",
                "atlas.execution.observed.v1"
        })
class AtlasConnectorE2EIntegrationTest {

    @LocalServerPort
    private int port;

    @Value("${spring.embedded.kafka.brokers}")
    private String embeddedBrokers;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private KafkaListenerEndpointRegistry listenerRegistry;

    @Autowired
    private SimulatedNativeAgentAdapter simulator;

    @Autowired
    private SubmissionWorker submissionWorker;

    @Autowired
    private RecoveryWorker recoveryWorker;

    @Autowired
    private OutboxRelay outboxRelay;

    @Autowired
    private SubmissionIntentRepository intentRepo;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private ObjectMapper mapper;

    private Consumer<String, String> observationConsumer;
    private final HttpClient httpClient = HttpClient.newHttpClient();

    @BeforeEach
    void setUp() {
        jdbc.update("DELETE FROM connector_outbox");
        jdbc.update("DELETE FROM observation_audit");
        jdbc.update("DELETE FROM observation_cursor");
        jdbc.update("DELETE FROM control_inbox");
        jdbc.update("DELETE FROM submission_intent");
        jdbc.update("DELETE FROM command_inbox");
        simulator.reset();

        MessageListenerContainer reqContainer = listenerRegistry.getListenerContainer("atlasExecutionRequestListener");
        if (reqContainer != null) {
            ContainerTestUtils.waitForAssignment(reqContainer, 3);
        }
        MessageListenerContainer ctrlContainer = listenerRegistry.getListenerContainer("atlasExecutionControlListener");
        if (ctrlContainer != null) {
            ContainerTestUtils.waitForAssignment(ctrlContainer, 3);
        }

        Map<String, Object> props = KafkaTestUtils.consumerProps(
                embeddedBrokers, "mock-atlas-verifier-" + UUID.randomUUID(), true);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        observationConsumer = new DefaultKafkaConsumerFactory<>(
                props, new StringDeserializer(), new StringDeserializer()).createConsumer();
        observationConsumer.subscribe(Collections.singletonList("atlas.execution.observed.v1"));
        // Drain any prior records from earlier test methods in the shared embedded broker
        observationConsumer.poll(Duration.ofMillis(250));
    }

    @AfterEach
    void tearDown() {
        if (observationConsumer != null) {
            observationConsumer.close();
        }
    }

    @Test
    void mockAtlasEndToEndKafkaHappyPathThroughProgressiveStatesAndMetrics() throws Exception {
        String tenant = "finance";
        String jobRunId = "333333";
        String attemptId = "ATT-HAPPY-" + UUID.randomUUID().toString().substring(0, 6);
        String key = tenant + ":" + jobRunId;

        ExecutionRequest req = buildRequest("evt-" + attemptId, tenant, "finance-mainframe-test", 3, jobRunId, attemptId, 1);
        kafkaTemplate.send("atlas.execution.requested.mainframe.v1", key, mapper.writeValueAsString(req)).get();

        // Wait for real Kafka listener to commit durable intent + COMMAND_ACCEPTED outbox row
        SubmissionIntentRecord accepted = awaitIntent(tenant, jobRunId, attemptId);
        assertEquals("PENDING_DISPATCH", accepted.internalProcessingState());

        // Drive bounded dispatch + observation polling + outbox relay cleanly across lifecycle progression
        driveUntilTerminal(tenant, jobRunId, attemptId);

        List<ConsumerRecord<String, String>> records = pollObservationsForAttempt(attemptId, 5, Duration.ofSeconds(10));
        assertEquals(5, records.size(), "Expected COMMAND_ACCEPTED, SUBMISSION_ACKNOWLEDGED, QUEUED, RUNNING, NATIVE_TERMINAL");

        List<ObservationKind> kinds = new ArrayList<>();
        List<ExecutionStatus> statuses = new ArrayList<>();
        long lastSeq = 0L;
        for (ConsumerRecord<String, String> rec : records) {
            assertEquals(key, rec.key(), "Kafka observation key must stay tenantId:jobRunId");
            assertFalse(rec.value().contains("JOB_TERMINAL"), "Connector must never emit forbidden JOB_TERMINAL");
            ExecutionObservation obs = mapper.readValue(rec.value(), ExecutionObservation.class);
            assertEquals("UNDETERMINED", obs.businessOutcome().code());
            assertTrue(obs.observationSequence() > lastSeq, "observationSequence must be strictly monotonic");
            lastSeq = obs.observationSequence();
            kinds.add(obs.observationKind());
            statuses.add(obs.executionStatus());
        }

        assertEquals(List.of(
                ObservationKind.COMMAND_ACCEPTED,
                ObservationKind.SUBMISSION_ACKNOWLEDGED,
                ObservationKind.NATIVE_PROGRESS,
                ObservationKind.NATIVE_PROGRESS,
                ObservationKind.NATIVE_TERMINAL), kinds);
        assertEquals(List.of(
                ExecutionStatus.SUBMITTING,
                ExecutionStatus.SUBMITTED,
                ExecutionStatus.QUEUED,
                ExecutionStatus.RUNNING,
                ExecutionStatus.SUCCEEDED), statuses);

        ExecutionObservation terminalObs = mapper.readValue(records.getLast().value(), ExecutionObservation.class);
        assertNotNull(terminalObs.nativeExecutionId());
        assertNotNull(terminalObs.timing());
        assertTrue(terminalObs.metrics().stream().anyMatch(m -> "mainframe.return_code".equals(m.name()) && m.value().intValue() == 0));
        assertTrue(terminalObs.metrics().stream().anyMatch(m -> "execution.duration".equals(m.name())));
    }

    @Test
    void fastExecutionSkipsQueuedAndRunningWithoutSyntheticProgressAndHandlesRejectionsAndFailures() throws Exception {
        // 1. Fast success directly to NATIVE_TERMINAL (Case #22)
        String fastAttempt = "ATT-FAST-" + UUID.randomUUID().toString().substring(0, 6);
        simulator.setModeForAttempt(fastAttempt, SimulatedNativeAgentAdapter.BehaviorMode.FAST_SUCCESS_SKIP_PROGRESS);
        ExecutionRequest fastReq = buildRequest("evt-" + fastAttempt, "finance", "finance-mainframe-test", 3, "run-fast", fastAttempt, 1);
        kafkaTemplate.send("atlas.execution.requested.mainframe.v1", "finance:run-fast", mapper.writeValueAsString(fastReq)).get();

        awaitIntent("finance", "run-fast", fastAttempt);
        driveUntilTerminal("finance", "run-fast", fastAttempt);

        List<ConsumerRecord<String, String>> fastRecs = pollObservationsForAttempt(fastAttempt, 3, Duration.ofSeconds(10));
        assertEquals(3, fastRecs.size());
        List<ExecutionObservation> fastObs = deserialize(fastRecs);
        assertEquals(List.of(ObservationKind.COMMAND_ACCEPTED, ObservationKind.SUBMISSION_ACKNOWLEDGED, ObservationKind.NATIVE_TERMINAL),
                fastObs.stream().map(ExecutionObservation::observationKind).toList());
        assertEquals(ExecutionStatus.SUCCEEDED, fastObs.getLast().executionStatus());

        // 2. Definite native rejection (Case #24)
        String rejAttempt = "ATT-REJ-" + UUID.randomUUID().toString().substring(0, 6);
        simulator.setModeForAttempt(rejAttempt, SimulatedNativeAgentAdapter.BehaviorMode.DEFINITE_REJECTION);
        ExecutionRequest rejReq = buildRequest("evt-" + rejAttempt, "finance", "finance-mainframe-test", 3, "run-rej", rejAttempt, 1);
        kafkaTemplate.send("atlas.execution.requested.mainframe.v1", "finance:run-rej", mapper.writeValueAsString(rejReq)).get();

        awaitIntent("finance", "run-rej", rejAttempt);
        driveUntilTerminal("finance", "run-rej", rejAttempt);

        List<ExecutionObservation> rejObs = deserialize(pollObservationsForAttempt(rejAttempt, 2, Duration.ofSeconds(10)));
        assertEquals(ObservationKind.SUBMISSION_REJECTED, rejObs.getLast().observationKind());
        assertEquals(ExecutionStatus.FAILED, rejObs.getLast().executionStatus());
        assertNotNull(rejObs.getLast().error());
        assertFalse(rejObs.getLast().error().retryable());

        // 3. Execution failure RC=12 (Case #23)
        String failAttempt = "ATT-FAIL-" + UUID.randomUUID().toString().substring(0, 6);
        simulator.setModeForAttempt(failAttempt, SimulatedNativeAgentAdapter.BehaviorMode.EXECUTION_FAILURE);
        ExecutionRequest failReq = buildRequest("evt-" + failAttempt, "finance", "finance-mainframe-test", 3, "run-fail", failAttempt, 1);
        kafkaTemplate.send("atlas.execution.requested.mainframe.v1", "finance:run-fail", mapper.writeValueAsString(failReq)).get();

        awaitIntent("finance", "run-fail", failAttempt);
        driveUntilTerminal("finance", "run-fail", failAttempt);

        List<ExecutionObservation> failObs = deserialize(pollObservationsForAttempt(failAttempt, 3, Duration.ofSeconds(10)));
        ExecutionObservation failTerm = failObs.getLast();
        assertEquals(ObservationKind.NATIVE_TERMINAL, failTerm.observationKind());
        assertEquals(ExecutionStatus.FAILED, failTerm.executionStatus());
        assertTrue(failTerm.metrics().stream().anyMatch(m -> "mainframe.return_code".equals(m.name()) && m.value().intValue() == 12));
    }

    @Test
    void separatesRetriesUnderSameJobRunIdAndRoutesConcurrentLparTargets() throws Exception {
        String sharedJobRun = "run-shared-" + UUID.randomUUID().toString().substring(0, 6);
        String att1 = "ATT-1-" + UUID.randomUUID().toString().substring(0, 6);
        String att2 = "ATT-2-" + UUID.randomUUID().toString().substring(0, 6);
        String uatAtt = "ATT-UAT-" + UUID.randomUUID().toString().substring(0, 6);

        simulator.setModeForAttempt(att1, SimulatedNativeAgentAdapter.BehaviorMode.EXECUTION_FAILURE);
        simulator.setModeForAttempt(att2, SimulatedNativeAgentAdapter.BehaviorMode.HAPPY_PATH_WITH_PROGRESS);
        simulator.setModeForAttempt(uatAtt, SimulatedNativeAgentAdapter.BehaviorMode.HAPPY_PATH_WITH_PROGRESS);

        kafkaTemplate.send("atlas.execution.requested.mainframe.v1", "finance:" + sharedJobRun,
                mapper.writeValueAsString(buildRequest("evt-" + att1, "finance", "finance-mainframe-test", 3, sharedJobRun, att1, 1))).get();
        kafkaTemplate.send("atlas.execution.requested.mainframe.v1", "finance:run-uat",
                mapper.writeValueAsString(buildRequest("evt-" + uatAtt, "finance", "finance-mainframe-uat", 1, "run-uat", uatAtt, 1))).get();

        awaitIntent("finance", sharedJobRun, att1);
        awaitIntent("finance", "run-uat", uatAtt);

        driveUntilTerminal("finance", sharedJobRun, att1);
        driveUntilTerminal("finance", "run-uat", uatAtt);

        // Atlas creates attempt 2 for the same jobRunId
        kafkaTemplate.send("atlas.execution.requested.mainframe.v1", "finance:" + sharedJobRun,
                mapper.writeValueAsString(buildRequest("evt-" + att2, "finance", "finance-mainframe-test", 3, sharedJobRun, att2, 2))).get();
        awaitIntent("finance", sharedJobRun, att2);
        driveUntilTerminal("finance", sharedJobRun, att2);

        SubmissionIntentRecord r1 = intentRepo.findByTenantAndAttempt("finance", sharedJobRun, att1).orElseThrow();
        SubmissionIntentRecord r2 = intentRepo.findByTenantAndAttempt("finance", sharedJobRun, att2).orElseThrow();
        SubmissionIntentRecord uatRec = intentRepo.findByTenantAndAttempt("finance", "run-uat", uatAtt).orElseThrow();

        assertEquals(ExecutionStatus.FAILED, r1.executionStatus());
        assertEquals(ExecutionStatus.SUCCEEDED, r2.executionStatus());
        assertEquals(ExecutionStatus.SUCCEEDED, uatRec.executionStatus());
        assertNotEquals(r1.nativeExecutionId(), r2.nativeExecutionId());
        assertTrue(r1.nativeExecutionId().contains("LPAR-01"));
        assertTrue(uatRec.nativeExecutionId().contains("LPAR-02"));

        // Verify capability descriptor & Prometheus/Actuator observability endpoints (Case #47 & Section 29)
        HttpResponse<String> capResp = httpClient.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/atlas/capabilities")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, capResp.statusCode());
        JsonNode capJson = mapper.readTree(capResp.body());
        assertEquals("MAINFRAME", capJson.get("connectorType").asText());
        assertEquals("UNSUPPORTED", capJson.get("capabilities").get("execution.nativeIdempotency").asText());

        HttpResponse<String> healthResp = httpClient.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator/health")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, healthResp.statusCode());

        HttpResponse<String> promResp = httpClient.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator/prometheus")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, promResp.statusCode());
        assertTrue(promResp.body().contains("atlas_connector_commands_received"));
        assertTrue(promResp.body().contains("atlas_connector_commands_accepted"));
        assertTrue(promResp.body().contains("atlas_connector_outbox_backlog"));
    }

    @Test
    void processesControlCancelCommandOverRealKafkaTopic() throws Exception {
        String attempt = "ATT-CTRL-" + UUID.randomUUID().toString().substring(0, 6);
        String key = "finance:run-ctrl";
        simulator.setModeForAttempt(attempt, SimulatedNativeAgentAdapter.BehaviorMode.HAPPY_PATH_WITH_PROGRESS);

        ExecutionRequest req = buildRequest("evt-" + attempt, "finance", "finance-mainframe-test", 3, "run-ctrl", attempt, 1);
        kafkaTemplate.send("atlas.execution.requested.mainframe.v1", key, mapper.writeValueAsString(req)).get();

        awaitIntent("finance", "run-ctrl", attempt);
        submissionWorker.dispatchOnce();
        awaitSubmitted(attempt);
        // Move native execution to QUEUED/RUNNING without completing yet
        recoveryWorker.recoverOnce();

        SubmissionIntentRecord active = intentRepo.findByTenantAndAttempt("finance", "run-ctrl", attempt).orElseThrow();
        assertNotNull(active.nativeExecutionId());

        ExecutionControlRequest cancel = new ExecutionControlRequest();
        cancel.setSchemaVersion(1);
        cancel.setEventId("ctrl-evt-" + attempt);
        cancel.setEventType("EXECUTION_CONTROL_REQUESTED");
        cancel.setOccurredAt(Instant.now());
        cancel.setTenantId("finance");
        cancel.setApplicationId("reconciliation");
        cancel.setWorkflowRunId("wf-1");
        cancel.setNodeId("mainframe-batch");
        cancel.setJobRunId("run-ctrl");
        cancel.setAttemptId(attempt);
        cancel.setConnectorType("MAINFRAME");
        cancel.setTargetRef("finance-mainframe-test");
        cancel.setTargetVersion(3);
        cancel.setCorrelationId("corr-1");
        cancel.setControlAction(ControlAction.CANCEL.name());
        cancel.setControlRequestId("ctrl-req-" + attempt);
        cancel.setNativeExecutionId(active.nativeExecutionId());
        cancel.setReason("Operator requested abort");

        kafkaTemplate.send("atlas.execution.control.mainframe.v1", key, mapper.writeValueAsString(cancel)).get();

        // Wait for ExecutionControlConsumer to commit cancelRequested before driving recovery observation
        Instant ctrlDeadline = Instant.now().plusSeconds(10);
        while (Instant.now().isBefore(ctrlDeadline)) {
            if (intentRepo.findByTenantAndAttempt("finance", "run-ctrl", attempt)
                    .map(SubmissionIntentRecord::cancelRequested).orElse(false)) {
                break;
            }
            Thread.sleep(30);
        }

        Instant deadline = Instant.now().plusSeconds(10);
        while (Instant.now().isBefore(deadline)) {
            recoveryWorker.recoverOnce();
            outboxRelay.publishPendingOnce();
            SubmissionIntentRecord cur = intentRepo.findByTenantAndAttempt("finance", "run-ctrl", attempt).orElseThrow();
            if (cur.executionStatus() == ExecutionStatus.CANCELLED && outboxAllPublished("finance", attempt)) {
                break;
            }
            Thread.sleep(50);
        }

        SubmissionIntentRecord finalRec = intentRepo.findByTenantAndAttempt("finance", "run-ctrl", attempt).orElseThrow();
        assertEquals(ExecutionStatus.CANCELLED, finalRec.executionStatus());

        List<ExecutionObservation> obs = deserialize(pollObservationsForAttempt(attempt, 5, Duration.ofSeconds(10)));
        assertTrue(obs.stream().anyMatch(o -> o.observationKind() == ObservationKind.CONTROL_OBSERVATION));
        assertTrue(obs.stream().anyMatch(o -> o.observationKind() == ObservationKind.NATIVE_TERMINAL
                && o.executionStatus() == ExecutionStatus.CANCELLED));
    }

    private ExecutionRequest buildRequest(
            String eventId,
            String tenantId,
            String targetRef,
            int targetVersion,
            String jobRunId,
            String attemptId,
            int attemptNumber) {
        ExecutionRequest req = new ExecutionRequest();
        req.setSchemaVersion(1);
        req.setEventId(eventId);
        req.setEventType("EXECUTION_REQUESTED");
        req.setOccurredAt(Instant.now());
        req.setTenantId(tenantId);
        req.setApplicationId("reconciliation");
        req.setWorkflowRunId("wf-1");
        req.setNodeId("mainframe-batch");
        req.setJobRunId(jobRunId);
        req.setAttemptId(attemptId);
        req.setAttemptNumber(attemptNumber);
        req.setConnectorType("MAINFRAME");
        req.setJobType("JCL_BATCH_JOB");
        req.setTargetRef(targetRef);
        req.setTargetVersion(targetVersion);
        req.setJobDefinitionVersion(1);
        req.setIdempotencyKey(tenantId + ":" + jobRunId + ":" + attemptNumber);
        req.setCorrelationId("corr-" + attemptId);
        req.setCausationId("cause-" + attemptId);
        req.setEffectivePriority("STANDARD");
        req.setParameters(new LinkedHashMap<>(Map.of("businessDate", "2026-12-12", "MESSAGE", "ATLAS E2E")));
        req.setSubmissionDeadlineAt(Instant.now().plusSeconds(300));
        return req;
    }

    private SubmissionIntentRecord awaitIntent(String tenantId, String jobRunId, String attemptId) throws InterruptedException {
        Instant deadline = Instant.now().plusSeconds(10);
        while (Instant.now().isBefore(deadline)) {
            var opt = intentRepo.findByTenantAndAttempt(tenantId, jobRunId, attemptId);
            if (opt.isPresent()) {
                return opt.get();
            }
            Thread.sleep(50);
        }
        fail("Timed out waiting for submission_intent for attemptId=" + attemptId);
        return null;
    }

    private void awaitSubmitted(String attemptId) throws InterruptedException {
        Instant deadline = Instant.now().plusSeconds(10);
        while (Instant.now().isBefore(deadline)) {
            var opt = intentRepo.findByTenantAndAttemptId("finance", attemptId);
            if (opt.isPresent() && opt.get().executionStatus() != ExecutionStatus.SUBMITTING) {
                return;
            }
            Thread.sleep(50);
        }
    }

    private void driveUntilTerminal(String tenantId, String jobRunId, String attemptId) throws InterruptedException {
        Instant deadline = Instant.now().plusSeconds(15);
        while (Instant.now().isBefore(deadline)) {
            submissionWorker.dispatchOnce();
            recoveryWorker.recoverOnce();
            outboxRelay.publishPendingOnce();
            SubmissionIntentRecord rec = intentRepo.findByTenantAndAttempt(tenantId, jobRunId, attemptId).orElseThrow();
            if (rec.executionStatus().isTerminal() && outboxAllPublished(tenantId, attemptId)) {
                return;
            }
            Thread.sleep(40);
        }
        fail("Timed out driving attemptId=" + attemptId + " to terminal & published");
    }

    private boolean outboxAllPublished(String tenantId, String attemptId) {
        Integer pending = jdbc.queryForObject(
                "SELECT count(*) FROM connector_outbox WHERE tenant_id = ? AND attempt_id = ? AND publish_status != 'PUBLISHED'",
                Integer.class, tenantId, attemptId);
        return pending == null || pending == 0;
    }

    private List<ConsumerRecord<String, String>> pollObservationsForAttempt(
            String attemptId, int expectedCount, Duration timeout) {
        List<ConsumerRecord<String, String>> matched = new ArrayList<>();
        Instant deadline = Instant.now().plus(timeout);
        while (Instant.now().isBefore(deadline) && matched.size() < expectedCount) {
            ConsumerRecords<String, String> polled = observationConsumer.poll(Duration.ofMillis(200));
            for (ConsumerRecord<String, String> rec : polled) {
                if (rec.value().contains("\"attemptId\":\"" + attemptId + "\"")) {
                    matched.add(rec);
                }
            }
        }
        return matched;
    }

    private List<ExecutionObservation> deserialize(List<ConsumerRecord<String, String>> recs) throws Exception {
        List<ExecutionObservation> out = new ArrayList<>();
        for (ConsumerRecord<String, String> rec : recs) {
            out.add(mapper.readValue(rec.value(), ExecutionObservation.class));
        }
        return out;
    }
}

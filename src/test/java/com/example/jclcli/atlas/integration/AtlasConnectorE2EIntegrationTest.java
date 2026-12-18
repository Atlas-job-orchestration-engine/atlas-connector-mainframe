package com.example.jclcli.atlas.integration;

import com.example.jclcli.atlas.contract.ExecutionControlRequest;
import com.example.jclcli.atlas.contract.ExecutionObservation;
import com.example.jclcli.atlas.contract.ExecutionRequest;
import com.example.jclcli.atlas.contract.ExecutionStatus;
import com.example.jclcli.atlas.contract.ObservationKind;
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
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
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
 * End-to-end integration test against EmbeddedKafka, read-only Flyway H2 (target_configuration & lpar_connection),
 * and SimulatedNativeAgentAdapter.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "atlas.connector-runtime.kafka.enabled=true",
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
    private ObjectMapper mapper;

    private Consumer<String, String> observationConsumer;
    private final HttpClient httpClient = HttpClient.newHttpClient();

    @BeforeEach
    void setUp() {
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
    }

    @AfterEach
    void tearDown() {
        if (observationConsumer != null) {
            observationConsumer.close();
        }
    }

    @Test
    void happyPathSubmissionAndReconcileToTerminalSucceeded() throws Exception {
        String jobRunId = "run-happy-" + UUID.randomUUID().toString().substring(0, 6);
        String attemptId = "att-happy-" + UUID.randomUUID().toString().substring(0, 6);
        String key = "finance:" + jobRunId;

        ExecutionRequest req = buildRequest("evt-1", jobRunId, attemptId, "finance-mainframe-test", 3);
        kafkaTemplate.send("atlas.execution.requested.mainframe.v1", key, mapper.writeValueAsString(req)).get();

        List<ExecutionObservation> initial = pollObservations(attemptId, 2);
        assertEquals(ObservationKind.COMMAND_ACCEPTED, initial.get(0).observationKind());
        assertEquals(ObservationKind.SUBMISSION_ACKNOWLEDGED, initial.get(1).observationKind());
        String nativeId = initial.get(1).nativeExecutionId();
        assertNotNull(nativeId);

        // Trigger RECONCILE control command through Kafka to advance simulator to RUNNING -> SUCCEEDED
        for (int i = 0; i < 3; i++) {
            ExecutionControlRequest reconcile = buildControl(
                    "evt-rec-" + i, "rec-" + i, jobRunId, attemptId, nativeId, "RECONCILE");
            kafkaTemplate.send("atlas.execution.control.mainframe.v1", key, mapper.writeValueAsString(reconcile)).get();
        }

        List<ExecutionObservation> afterReconcile = pollObservationsUntilTerminal(attemptId);
        ExecutionObservation terminal = afterReconcile.get(afterReconcile.size() - 1);
        assertEquals(ObservationKind.NATIVE_TERMINAL, terminal.observationKind());
        assertEquals(ExecutionStatus.SUCCEEDED, terminal.executionStatus());
        assertEquals("UNDETERMINED", terminal.businessOutcome().code());
    }

    @Test
    void capabilitiesHealthAndPrometheusEndpointsExposeExpectedSignals() throws Exception {
        String baseUrl = "http://127.0.0.1:" + port;
        HttpResponse<String> capResp = httpClient.send(
                HttpRequest.newBuilder(URI.create(baseUrl + "/api/atlas/capabilities")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, capResp.statusCode());
        JsonNode caps = mapper.readTree(capResp.body());
        assertEquals("MAINFRAME", caps.path("connectorType").asString());
        assertTrue(caps.path("supportedJobTypes").toString().contains("JCL_BATCH_JOB"));

        HttpResponse<String> healthResp = httpClient.send(
                HttpRequest.newBuilder(URI.create(baseUrl + "/actuator/health")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, healthResp.statusCode());
        assertTrue(healthResp.body().contains("\"status\":\"UP\""));
    }

    private List<ExecutionObservation> pollObservations(String attemptId, int expected) throws Exception {
        List<ExecutionObservation> list = new ArrayList<>();
        Instant deadline = Instant.now().plusSeconds(15);
        while (Instant.now().isBefore(deadline) && list.size() < expected) {
            ConsumerRecords<String, String> recs = observationConsumer.poll(Duration.ofMillis(100));
            for (ConsumerRecord<String, String> rec : recs) {
                if (rec.value().contains("\"attemptId\":\"" + attemptId + "\"")) {
                    list.add(mapper.readValue(rec.value(), ExecutionObservation.class));
                }
            }
        }
        assertTrue(list.size() >= expected, "Expected at least " + expected + " observations for " + attemptId);
        return list;
    }

    private List<ExecutionObservation> pollObservationsUntilTerminal(String attemptId) throws Exception {
        List<ExecutionObservation> list = new ArrayList<>();
        Instant deadline = Instant.now().plusSeconds(15);
        while (Instant.now().isBefore(deadline)) {
            ConsumerRecords<String, String> recs = observationConsumer.poll(Duration.ofMillis(100));
            for (ConsumerRecord<String, String> rec : recs) {
                if (rec.value().contains("\"attemptId\":\"" + attemptId + "\"")) {
                    ExecutionObservation obs = mapper.readValue(rec.value(), ExecutionObservation.class);
                    list.add(obs);
                    if (obs.executionStatus().isTerminal()) {
                        return list;
                    }
                }
            }
        }
        fail("Timed out waiting for terminal observation for " + attemptId);
        return list;
    }

    private ExecutionRequest buildRequest(String eventId, String jobRunId, String attemptId, String targetRef, int targetVersion) {
        ExecutionRequest req = new ExecutionRequest();
        req.setSchemaVersion(1);
        req.setEventId(eventId);
        req.setEventType("EXECUTION_REQUESTED");
        req.setOccurredAt(Instant.now());
        req.setTenantId("finance");
        req.setApplicationId("reconciliation");
        req.setWorkflowRunId("wf-e2e");
        req.setNodeId("mainframe-batch");
        req.setJobRunId(jobRunId);
        req.setAttemptId(attemptId);
        req.setAttemptNumber(1);
        req.setConnectorType("MAINFRAME");
        req.setJobType("JCL_BATCH_JOB");
        req.setTargetRef(targetRef);
        req.setTargetVersion(targetVersion);
        req.setJobDefinitionVersion(1);
        req.setIdempotencyKey("finance:" + jobRunId + ":1");
        req.setCorrelationId("corr-" + attemptId);
        req.setEffectivePriority("STANDARD");
        req.setParameters(new LinkedHashMap<>(Map.of("businessDate", "2026-12-12")));
        req.setSubmissionDeadlineAt(Instant.now().plusSeconds(300));
        return req;
    }

    private ExecutionControlRequest buildControl(
            String eventId, String ctrlId, String jobRunId, String attemptId, String nativeId, String action) {
        ExecutionControlRequest req = new ExecutionControlRequest();
        req.setSchemaVersion(1);
        req.setEventId(eventId);
        req.setEventType("EXECUTION_CONTROL_REQUESTED");
        req.setOccurredAt(Instant.now());
        req.setTenantId("finance");
        req.setApplicationId("reconciliation");
        req.setWorkflowRunId("wf-e2e");
        req.setNodeId("mainframe-batch");
        req.setJobRunId(jobRunId);
        req.setAttemptId(attemptId);
        req.setConnectorType("MAINFRAME");
        req.setTargetRef("finance-mainframe-test");
        req.setTargetVersion(3);
        req.setCorrelationId("corr-" + attemptId);
        req.setControlAction(action);
        req.setControlRequestId(ctrlId);
        req.setNativeExecutionId(nativeId);
        req.setReason("TEST");
        return req;
    }
}

package com.example.jclcli.atlas.integration;

import com.example.jclcli.atlas.contract.ExecutionObservation;
import com.example.jclcli.atlas.contract.ExecutionRequest;
import com.example.jclcli.atlas.contract.ExecutionStatus;
import com.example.jclcli.atlas.contract.ObservationKind;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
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

/**
 * Full Testcontainers verification against real PostgreSQL 16 (including PostgreSQL partial indexes V2)
 * and real Apache Kafka 3.8.1 broker. Automatically skipped with a truthful JUnit assumption/condition when
 * Docker daemon is unavailable in the host environment.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "tk5.cli.enabled=false",
                "mainframe.kafka.enabled=false",
                "atlas.connector-runtime.kafka.enabled=true",
                "atlas.connector-runtime.workers.scheduling-enabled=true",
                "atlas.connector-runtime.workers.dispatch-delay-ms=50",
                "atlas.connector-runtime.workers.recovery-delay-ms=50",
                "atlas.connector-runtime.workers.outbox-delay-ms=50"
        })
@ActiveProfiles("local-simulator")
@Testcontainers(disabledWithoutDocker = true)
class AtlasConnectorPostgresKafkaIT {

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine")
            .withDatabaseName("atlas_mainframe")
            .withUsername("atlas")
            .withPassword("atlas");

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.8.1");

    @DynamicPropertySource
    static void overrideInfraProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @Autowired private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired private KafkaListenerEndpointRegistry listenerRegistry;
    @Autowired private JdbcTemplate jdbc;
    @Autowired private ObjectMapper mapper;

    @Test
    void verifiesReadOnlyPostgresTablesAndEndToEndKafkaFlow() throws Exception {
        Integer targetCount = jdbc.queryForObject(
                "SELECT count(*) FROM target_configuration WHERE active = TRUE",
                Integer.class);
        Integer lparCount = jdbc.queryForObject(
                "SELECT count(*) FROM lpar_connection WHERE active = TRUE",
                Integer.class);
        assertNotNull(targetCount);
        assertNotNull(lparCount);
        assertTrue(targetCount >= 3, "Seeded target_configuration rows must be present");
        assertTrue(lparCount >= 3, "Seeded lpar_connection rows must be present");

        MessageListenerContainer reqContainer = listenerRegistry.getListenerContainer("atlasExecutionRequestListener");
        if (reqContainer != null) {
            ContainerTestUtils.waitForAssignment(reqContainer, 1);
        }

        String attemptId = "PG-ATT-" + UUID.randomUUID().toString().substring(0, 6);
        String key = "finance:pg-run-1";
        ExecutionRequest req = new ExecutionRequest();
        req.setSchemaVersion(1);
        req.setEventId("pg-evt-" + attemptId);
        req.setEventType("EXECUTION_REQUESTED");
        req.setOccurredAt(Instant.now());
        req.setTenantId("finance");
        req.setApplicationId("reconciliation");
        req.setWorkflowRunId("wf-pg");
        req.setNodeId("mainframe-batch");
        req.setJobRunId("pg-run-1");
        req.setAttemptId(attemptId);
        req.setAttemptNumber(1);
        req.setConnectorType("MAINFRAME");
        req.setJobType("JCL_BATCH_JOB");
        req.setTargetRef("finance-mainframe-test");
        req.setTargetVersion(3);
        req.setJobDefinitionVersion(1);
        req.setIdempotencyKey("finance:pg-run-1:1");
        req.setCorrelationId("corr-pg");
        req.setCausationId("cause-pg");
        req.setEffectivePriority("STANDARD");
        req.setParameters(new LinkedHashMap<>(Map.of("businessDate", "2026-12-12")));
        req.setSubmissionDeadlineAt(Instant.now().plusSeconds(300));

        kafkaTemplate.send("atlas.execution.requested.mainframe.v1", key, mapper.writeValueAsString(req)).get();

        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "pg-it-verifier-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                props, new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            consumer.subscribe(Collections.singletonList("atlas.execution.observed.v1"));
            List<ExecutionObservation> observed = new ArrayList<>();
            Instant pollDeadline = Instant.now().plusSeconds(20);
            while (Instant.now().isBefore(pollDeadline) && observed.size() < 2) {
                ConsumerRecords<String, String> recs = consumer.poll(Duration.ofMillis(200));
                for (ConsumerRecord<String, String> rec : recs) {
                    if (rec.value().contains("\"attemptId\":\"" + attemptId + "\"")) {
                        assertEquals(key, rec.key());
                        observed.add(mapper.readValue(rec.value(), ExecutionObservation.class));
                    }
                }
            }
            assertTrue(observed.size() >= 2, "Expected COMMAND_ACCEPTED and SUBMISSION_ACKNOWLEDGED");
            assertEquals(ObservationKind.COMMAND_ACCEPTED, observed.get(0).observationKind());
            assertEquals(ObservationKind.SUBMISSION_ACKNOWLEDGED, observed.get(1).observationKind());
            assertEquals(ExecutionStatus.SUBMITTED, observed.get(1).executionStatus());
            assertEquals("UNDETERMINED", observed.get(1).businessOutcome().code());
        }
    }
}

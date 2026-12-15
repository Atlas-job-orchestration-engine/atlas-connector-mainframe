package com.example.jclcli.atlas.local;

import com.example.jclcli.atlas.configuration.AtlasConnectorProperties;
import com.example.jclcli.atlas.contract.ExecutionObservation;
import com.example.jclcli.atlas.contract.ExecutionRequest;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Local end-to-end Mock Atlas harness for driving sample Kafka execution requests
 * and inspecting normalized EXECUTION_OBSERVED events when running under profile "mock-atlas".
 */
@Component
@Profile("mock-atlas")
public class MockAtlasRunner implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(MockAtlasRunner.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final AtlasConnectorProperties properties;
    private final ObjectMapper mapper;
    private final String bootstrapServers;

    public MockAtlasRunner(
            KafkaTemplate<String, String> kafkaTemplate,
            AtlasConnectorProperties properties,
            ObjectMapper mapper,
            @Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers) {
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
        this.mapper = mapper;
        this.bootstrapServers = bootstrapServers;
    }

    @Override
    public void run(String... args) throws Exception {
        String jobRunId = "mock-run-" + UUID.randomUUID().toString().substring(0, 8);
        String attemptId = "mock-att-" + UUID.randomUUID().toString().substring(0, 8);
        String key = "finance:" + jobRunId;

        ExecutionRequest req = new ExecutionRequest();
        req.setSchemaVersion(properties.getConnector().getSchemaVersion());
        req.setEventId(UUID.randomUUID().toString());
        req.setEventType("EXECUTION_REQUESTED");
        req.setOccurredAt(Instant.now());
        req.setTenantId("finance");
        req.setApplicationId("reconciliation");
        req.setWorkflowRunId("mock-wf-" + UUID.randomUUID().toString().substring(0, 6));
        req.setNodeId("mainframe-batch");
        req.setJobRunId(jobRunId);
        req.setAttemptId(attemptId);
        req.setAttemptNumber(1);
        req.setConnectorType(properties.getConnector().getType());
        req.setJobType(properties.getConnector().getJobType());
        req.setTargetRef("finance-mainframe-test");
        req.setTargetVersion(3);
        req.setJobDefinitionVersion(1);
        req.setIdempotencyKey("finance:" + jobRunId + ":1");
        req.setCorrelationId("mock-corr-" + attemptId);
        req.setCausationId("mock-cause-" + attemptId);
        req.setEffectivePriority("STANDARD");
        req.setParameters(new LinkedHashMap<>(Map.of("businessDate", "2026-12-12", "MESSAGE", "MOCK ATLAS HARNESS")));
        req.setSubmissionDeadlineAt(Instant.now().plusSeconds(300));

        String reqTopic = properties.getKafka().getTopics().getExecutionRequested();
        String obsTopic = properties.getKafka().getTopics().getExecutionObserved();

        log.info("MockAtlasRunner publishing sample EXECUTION_REQUESTED key={} attemptId={} -> {}",
                key, attemptId, reqTopic);
        kafkaTemplate.send(reqTopic, key, mapper.writeValueAsString(req)).get();

        Map<String, Object> consumerProps = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG, "mock-atlas-observer-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                consumerProps, new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            consumer.subscribe(Collections.singletonList(obsTopic));
            Instant deadline = Instant.now().plusSeconds(30);
            while (Instant.now().isBefore(deadline)) {
                ConsumerRecords<String, String> recs = consumer.poll(Duration.ofMillis(250));
                for (ConsumerRecord<String, String> rec : recs) {
                    if (rec.value().contains("\"attemptId\":\"" + attemptId + "\"")) {
                        ExecutionObservation obs = mapper.readValue(rec.value(), ExecutionObservation.class);
                        log.info("MockAtlasRunner observed seq={} kind={} status={} nativeId={}",
                                obs.observationSequence(), obs.observationKind(),
                                obs.executionStatus(), obs.nativeExecutionId());
                        if (obs.executionStatus().isTerminal()) {
                            return;
                        }
                    }
                }
            }
        }
    }
}

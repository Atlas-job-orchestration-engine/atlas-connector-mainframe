package com.example.jclcli.atlas.kafka;

import com.example.jclcli.atlas.service.ExecutionCommandService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

/**
 * Consumes authorized Atlas EXECUTION_REQUESTED events and commits durable inbox+intent BEFORE offset ack.
 * Never performs remote native calls on the Kafka listener thread.
 */
@Component
public class ExecutionRequestConsumer {

    private static final Logger log = LoggerFactory.getLogger(ExecutionRequestConsumer.class);

    private final ExecutionCommandService commandService;

    public ExecutionRequestConsumer(ExecutionCommandService commandService) {
        this.commandService = commandService;
    }

    @KafkaListener(
            id = "atlasExecutionRequestListener",
            topics = "${atlas.connector-runtime.kafka.topics.execution-requested:atlas.execution.requested.mainframe.v1}",
            groupId = "${atlas.connector-runtime.kafka.consumer-group:atlas-connector-mainframe-v1}",
            containerFactory = "atlasKafkaListenerContainerFactory",
            autoStartup = "${atlas.connector-runtime.kafka.enabled:false}")
    public void onExecutionRequested(
            String payload,
            @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) String key,
            @Header(name = KafkaHeaders.RECEIVED_TOPIC, required = false) String topic,
            @Header(name = KafkaHeaders.RECEIVED_PARTITION, defaultValue = "0") int partition,
            @Header(name = KafkaHeaders.OFFSET, defaultValue = "0") long offset,
            Acknowledgment ack) {
        String resolvedTopic = topic != null ? topic : "atlas.execution.requested.mainframe.v1";
        commandService.processRawExecutionRequest(payload, key, resolvedTopic, partition, offset);
        // Acknowledgment executes strictly AFTER durable transactional commit returns
        ack.acknowledge();
        log.debug("Acknowledged EXECUTION_REQUESTED offset {}:{}@{}", resolvedTopic, partition, offset);
    }
}

package com.example.jclcli.kafka;

import com.example.jclcli.service.JobDispatchService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class ExecutionRequestConsumer {

    private static final Logger log = LoggerFactory.getLogger(ExecutionRequestConsumer.class);

    private final JobDispatchService dispatchService;

    public ExecutionRequestConsumer(JobDispatchService dispatchService) {
        this.dispatchService = dispatchService;
    }

    @KafkaListener(
            id = "executionRequestListener",
            topics = "${connector.kafka.execution-topic}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory",
            autoStartup = "${connector.kafka.enabled:false}")
    public void onExecutionRequested(
            String payload,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment ack) {
        dispatchService.processMessage(payload, topic, partition, offset);
        ack.acknowledge();
        log.debug("Acknowledged execution request {}:{}@{}", topic, partition, offset);
    }
}

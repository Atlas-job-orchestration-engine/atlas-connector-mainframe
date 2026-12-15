package com.example.jclcli.atlas.kafka;

import com.example.jclcli.atlas.service.ControlCommandService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

/**
 * Consumes Atlas CANCEL / RECONCILE control commands from atlas.execution.control.mainframe.v1.
 */
@Component
public class ExecutionControlConsumer {

    private static final Logger log = LoggerFactory.getLogger(ExecutionControlConsumer.class);

    private final ControlCommandService controlService;

    public ExecutionControlConsumer(ControlCommandService controlService) {
        this.controlService = controlService;
    }

    @KafkaListener(
            id = "atlasExecutionControlListener",
            topics = "${atlas.connector-runtime.kafka.topics.execution-control:atlas.execution.control.mainframe.v1}",
            groupId = "${atlas.connector-runtime.kafka.consumer-group:atlas-connector-mainframe-v1}",
            containerFactory = "atlasKafkaListenerContainerFactory",
            autoStartup = "${atlas.connector-runtime.kafka.enabled:false}")
    public void onControlRequested(
            String payload,
            @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) String key,
            @Header(name = KafkaHeaders.RECEIVED_TOPIC, required = false) String topic,
            @Header(name = KafkaHeaders.RECEIVED_PARTITION, defaultValue = "0") int partition,
            @Header(name = KafkaHeaders.OFFSET, defaultValue = "0") long offset,
            Acknowledgment ack) {
        String resolvedTopic = topic != null ? topic : "atlas.execution.control.mainframe.v1";
        controlService.processRawControlRequest(payload, key, resolvedTopic, partition, offset);
        ack.acknowledge();
        log.debug("Acknowledged EXECUTION_CONTROL_REQUESTED offset {}:{}@{}", resolvedTopic, partition, offset);
    }
}

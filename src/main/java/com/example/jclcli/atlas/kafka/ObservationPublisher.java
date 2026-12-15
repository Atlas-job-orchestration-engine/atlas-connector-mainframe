package com.example.jclcli.atlas.kafka;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

/**
 * Publishes durable outbox JSON records to Kafka and awaits broker acknowledgment.
 * Invoked solely by OutboxRelay.
 */
@Component
public class ObservationPublisher {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public ObservationPublisher(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publishBlocking(String topic, String key, String payload) throws Exception {
        kafkaTemplate.send(topic, key, payload).get(10, TimeUnit.SECONDS);
    }
}

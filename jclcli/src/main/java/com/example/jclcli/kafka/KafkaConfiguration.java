package com.example.jclcli.kafka;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConfiguration {

    @Bean
    ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory,
            org.springframework.kafka.core.KafkaTemplate<String, String> template,
            tools.jackson.databind.ObjectMapper mapper,
            @Value("${connector.kafka.observation-topic:atlas.execution.observed.mainframe.v1}") String observations,
            @Value("${spring.kafka.listener.concurrency:1}") int concurrency) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setConcurrency(Math.max(1, concurrency));
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        var recovery = new org.springframework.kafka.listener.DeadLetterPublishingRecoverer(
                template, (record, failure) -> new org.apache.kafka.common.TopicPartition(record.topic() + ".DLT", -1));
        recovery.setFailIfSendResultIsError(true);
        var reporter = new DispatchFailureReporter(mapper);
        var errors = new DefaultErrorHandler((record, failure) -> {
            reporter.report(record, failure, (key, value) ->
                    template.send(observations, key, value).join());
            recovery.accept(record, failure);
        }, new FixedBackOff(0L, 0L));
        errors.addNotRetryableExceptions(IllegalArgumentException.class);
        errors.setCommitRecovered(true);
        factory.setCommonErrorHandler(errors);
        return factory;
    }
}

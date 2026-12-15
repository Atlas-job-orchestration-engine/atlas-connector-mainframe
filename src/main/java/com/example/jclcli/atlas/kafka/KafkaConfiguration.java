package com.example.jclcli.atlas.kafka;

import com.example.jclcli.atlas.configuration.AtlasConnectorProperties;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.util.backoff.FixedBackOff;

import java.time.Clock;

@Configuration
@EnableScheduling
@EnableConfigurationProperties(AtlasConnectorProperties.class)
public class KafkaConfiguration {

    @Bean
    @ConditionalOnMissingBean
    Clock atlasClock() {
        return Clock.systemUTC();
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<String, String> atlasKafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory,
            AtlasConnectorProperties properties) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setConcurrency(Math.max(1, properties.getKafka().getConcurrency()));
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        // Bounded retry for transient DB/registry errors without endless unacked spin on permanent malformed errors
        factory.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(500L, 3L)));
        return factory;
    }
}

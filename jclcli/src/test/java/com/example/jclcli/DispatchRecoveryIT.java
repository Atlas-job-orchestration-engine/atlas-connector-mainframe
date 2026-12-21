package com.example.jclcli;

import com.example.jclcli.service.JobDispatchService;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@ActiveProfiles("test")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
        "connector.vault.addr=https://localhost", "connector.vault.token=test", "spring.flyway.enabled=false",
        "connector.kafka.enabled=true", "connector.kafka.observation-topic=test.observed"})
@EmbeddedKafka(partitions = 1, topics = {"test.execution.requested","test.execution.requested.DLT","test.observed"})
class DispatchRecoveryIT {
    @MockitoBean JobDispatchService dispatch;
    @Autowired KafkaTemplate<String,String> template;
    @Autowired EmbeddedKafkaBroker broker;
    @Autowired ObjectMapper mapper;

    @Test void lostReceiptReportsUnknownAndDeadLettersWithoutAnotherDispatch() throws Exception {
        String request = JobDispatchServiceTest.request;
        doThrow(new UncheckedIOException(new IOException("lost receipt"))).when(dispatch)
                .processMessage(eq(request), anyString(), anyInt(), anyLong());
        var topics = new HashSet<>(List.of("test.observed", "test.execution.requested.DLT"));
        Map<String,Object> config = Map.of("bootstrap.servers", broker.getBrokersAsString(),
                "group.id","recovery-verifier","auto.offset.reset","earliest");
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.copyOf(topics));
            template.send("test.execution.requested", "finance:jr", request).get();
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (!topics.isEmpty() && System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(500))) {
                    assertTrue(topics.remove(record.topic()));
                    if (record.topic().equals("test.observed")) {
                        var event = mapper.readTree(record.value());
                        assertEquals("UNKNOWN", event.get("executionStatus").asString());
                        assertEquals("DISPATCH_UNCONFIRMED", event.get("observationKind").asString());
                        assertEquals("finance:jr", record.key());
                    } else assertEquals(request, record.value());
                }
            }
            assertTrue(topics.isEmpty(), "Missing " + topics);
            verify(dispatch, times(1)).processMessage(eq(request), anyString(), anyInt(), anyLong());
        }
    }
}

package com.example.jclcli;

import com.example.jclcli.client.AgentClient;
import com.example.jclcli.kafka.ExecutionRequestConsumer;
import com.example.jclcli.model.*;
import com.example.jclcli.repository.*;
import com.example.jclcli.service.JobDispatchService;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import tools.jackson.databind.ObjectMapper;
import java.io.*;
import java.nio.file.*;
import java.util.concurrent.atomic.AtomicBoolean;
import static org.junit.jupiter.api.Assertions.*;

class JobDispatchServiceTest {
    final JdbcTemplate db = new JdbcTemplate(new DriverManagerDataSource(
            "jdbc:h2:mem:"+java.util.UUID.randomUUID()+";MODE=PostgreSQL;DB_CLOSE_DELAY=-1"));
    final AtomicBoolean ack = new AtomicBoolean();
    boolean fail;
    String dispatched;
    static final String request = """
        {"schemaVersion":1,"eventType":"EXECUTION_REQUESTED","eventId":"e","connectorType":"MAINFRAME","jobType":"JCL_BATCH_JOB","tenantId":"finance",
        "applicationId":"reconciliation","workflowRunId":"wf","nodeId":"n","jobRunId":"jr",
        "attemptId":"a","targetRef":"t001-prdtest1","targetVersion":1,"jobDefinitionVersion":1,
        "correlationId":"c","submissionDeadlineAt":"2099-01-01T00:00:00Z"}
        """;

    JobDispatchServiceTest() throws Exception {
        db.execute(Files.readString(Path.of("db/init/01_schema.sql")).split("CREATE ROLE")[0]);
        db.execute(Files.readString(Path.of("db/init/02_seed.sql")));
    }

    void consume(String json) {
        AgentClient client = new AgentClient(null,null) {
            @Override public void submitJob(LparConnection l, JobTarget t, ExecutionRequest r) throws IOException {
                if (fail) throw new IOException();
                dispatched = l.lparId()+":"+t.jclDsn();
            }
        };
        var service = new JobDispatchService(new TargetConfigurationRepository(db),
                client,new ObjectMapper());
        new ExecutionRequestConsumer(service).onExecutionRequested(json,"requests",0,0,()->ack.set(true));
    }

    @Test void usesConfiguredRoute() {
        consume(request);
        assertEquals("t001:HERC01.TEST.CNTL(PRDTEST1)", dispatched);
        assertTrue(ack.get());
    }

    @Test void failedDispatchIsNotAcknowledged() {
        fail=true;
        assertThrows(UncheckedIOException.class,()->consume(request));
        assertFalse(ack.get());
    }

    @Test void rejectsInvalidRequests() {
        for (String invalid : new String[]{"{", "null", request.replace("2099","2000"), request.replace("MAINFRAME","OTHER"),
                request.replace("reconciliation","other"),request.replace("EXECUTION_REQUESTED","OTHER"),
                request.replace("jobDefinitionVersion\":1","jobDefinitionVersion\":2")})
            assertThrows(IllegalArgumentException.class,()->consume(invalid));
        assertNull(dispatched);
        assertFalse(ack.get());
    }

    @Test void missingRouteIsNotAcknowledged() {
        db.update("update lpar_connection set active=false");
        assertThrows(IllegalStateException.class,()->consume(request));
        assertFalse(ack.get());
    }

    @Test void dispatchFailureIsStableAndNeverClaimsNativeFailure() {
        var mapper = new ObjectMapper();
        var reporter = new com.example.jclcli.kafka.DispatchFailureReporter(mapper);
        var record = new org.apache.kafka.clients.consumer.ConsumerRecord<>("requests",0,42L,"key",request);
        var ids = new java.util.HashSet<String>();
        for (int status : new int[]{409,503}) {
            reporter.report(record, new UncheckedIOException(new AgentClient.AgentResponseException(status)), (key,json) -> {
                var event = mapper.readTree(json);
                assertEquals("finance:jr", key);
                assertEquals("UNKNOWN", event.get("executionStatus").asString());
                assertEquals(0, event.get("observationSequence").asInt());
                assertEquals(status == 409 ? "ATTEMPT_CONFLICT_OR_UNCERTAIN" : "AGENT_UNAVAILABLE",
                        event.get("error").get("code").asString());
                ids.add(event.get("eventId").asString());
            });
        }
        assertEquals(1, ids.size());
        assertThrows(IllegalStateException.class, () -> reporter.report(record, new IOException(),
                (key,json) -> {throw new IllegalStateException("broker offline");}));
        reporter.report(new org.apache.kafka.clients.consumer.ConsumerRecord<>("requests",0,1L,"key","{"),
                new IOException(), (key,json) -> fail("Malformed input must stay on DLT"));
    }
}

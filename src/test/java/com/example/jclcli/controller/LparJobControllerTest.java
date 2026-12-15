package com.example.jclcli.controller;

import com.example.jclcli.model.ConsoleCommandResult;
import com.example.jclcli.model.JobLifecycleState;
import com.example.jclcli.model.JobStatusResult;
import com.example.jclcli.model.LparAgentEvent;
import com.example.jclcli.model.LparBackendMode;
import com.example.jclcli.model.LparHealthStatus;
import com.example.jclcli.service.LparOrchestratorService;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.when;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "tk5.cli.enabled=false",
                "mainframe.kafka.enabled=false"
        })
@ActiveProfiles("test")
class LparJobControllerTest {

    @LocalServerPort
    private int port;

    @MockitoBean
    private LparOrchestratorService orchestrator;

    private final HttpClient client = HttpClient.newHttpClient();

    @Test
    void exposesMultiLparRestControlPlaneEndpoints() throws Exception {
        when(orchestrator.listLparHealth()).thenReturn(List.of(
                new LparHealthStatus("prod", "PROD", "PRD1", "Production", LparBackendMode.AUTO,
                        "MVSMF", true, true, true, "OK")));

        when(orchestrator.submitJob(eq("prod"), any())).thenReturn(
                new JobStatusResult("prod", "MVSMF", "prod-JOB1-1234", "JOB1", "JOB00010",
                        JobLifecycleState.INPUT, null, false, null,
                        Instant.now(), Instant.now(), "Submitted", null));

        when(orchestrator.getJobStatus("prod", "prod-JOB1-1234", false)).thenReturn(
                new JobStatusResult("prod", "MVSMF", "prod-JOB1-1234", "JOB1", "JOB00010",
                        JobLifecycleState.SUCCEEDED, "CC 0000", true, null,
                        Instant.now(), Instant.now(), "Completed", null));

        when(orchestrator.executeConsoleCommand("prod", "$DA")).thenReturn(
                new ConsoleCommandResult("prod", "MVSMF", "$DA", "$HASP000 OK"));

        String base = "http://127.0.0.1:" + port;

        HttpResponse<String> lparsResp = client.send(
                HttpRequest.newBuilder(URI.create(base + "/api/lpars")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, lparsResp.statusCode());
        assertTrue(lparsResp.body().contains("\"lparId\":\"prod\""));

        HttpResponse<String> submitResp = client.send(
                HttpRequest.newBuilder(URI.create(base + "/api/lpars/prod/jobs"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"jobName\":\"JOB1\",\"message\":\"HI\"}"))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(202, submitResp.statusCode());
        assertTrue(submitResp.body().contains("prod-JOB1-1234"));

        HttpResponse<String> statusResp = client.send(
                HttpRequest.newBuilder(URI.create(base + "/api/lpars/prod/jobs/prod-JOB1-1234"))
                        .GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, statusResp.statusCode());
        assertTrue(statusResp.body().contains("\"state\":\"SUCCEEDED\""));

        HttpResponse<String> consoleResp = client.send(
                HttpRequest.newBuilder(URI.create(base + "/api/lpars/prod/console"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"command\":\"$DA\"}"))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, consoleResp.statusCode());
        assertTrue(consoleResp.body().contains("$HASP000 OK"));

        HttpResponse<String> emptySubmitResp = client.send(
                HttpRequest.newBuilder(URI.create(base + "/api/lpars/prod/jobs"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{}"))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(400, emptySubmitResp.statusCode());
        assertTrue(emptySubmitResp.body().contains("error"));

        when(orchestrator.handleAgentEvent(eq("prod"), any(LparAgentEvent.class))).thenReturn(true);
        HttpResponse<String> callbackResp = client.send(
                HttpRequest.newBuilder(URI.create(base + "/internal/lpars/prod/events"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(
                                "{\"eventType\":\"JOB_TERMINATED\",\"lparId\":\"prod\",\"sid\":\"PRD1\",\"jobName\":\"JOB1\",\"jobId\":\"JOB00010\",\"status\":\"ENDED\",\"retcode\":\"CC 0000\"}"))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, callbackResp.statusCode());
        assertTrue(callbackResp.body().contains("\"matchedJob\":true"));
    }
}

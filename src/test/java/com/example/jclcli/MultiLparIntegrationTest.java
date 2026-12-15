package com.example.jclcli;

import com.example.jclcli.client.HerculesSocketLparDriver;
import com.example.jclcli.client.MvsmfLparDriver;
import com.example.jclcli.config.MainframeProperties;
import com.example.jclcli.config.MainframeProperties.LparConfig;
import com.example.jclcli.model.ConsoleCommandResult;
import com.example.jclcli.model.JobLifecycleState;
import com.example.jclcli.model.JobStatusResult;
import com.example.jclcli.model.JobSubmissionRequest;
import com.example.jclcli.model.LparAgentEvent;
import com.example.jclcli.model.LparBackendMode;
import com.example.jclcli.model.LparHealthStatus;
import com.example.jclcli.model.LparWaitMode;
import com.example.jclcli.service.LparOrchestratorService;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class MultiLparIntegrationTest {

    @TempDir
    Path tempDir;

    private HttpServer mvsmfServer;
    private HttpServer herculesHttpServer;
    private ServerSocket readerSocket;

    @AfterEach
    void cleanup() throws IOException {
        if (mvsmfServer != null) {
            mvsmfServer.stop(0);
        }
        if (herculesHttpServer != null) {
            herculesHttpServer.stop(0);
        }
        if (readerSocket != null && !readerSocket.isClosed()) {
            readerSocket.close();
        }
    }

    @Test
    void routesJobsAndStatusAcrossMvsmfAndHerculesSocketLpars() throws Exception {
        AtomicInteger pollCount = new AtomicInteger(0);
        AtomicReference<String> lastSubmittedJcl = new AtomicReference<>("");
        mvsmfServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mvsmfServer.createContext("/zosmf/info", ex -> writeJson(ex, 200, "{\"zosmf_version\":\"1.0\"}"));
        mvsmfServer.createContext("/zosmf/restjobs/jobs", ex -> {
            String method = ex.getRequestMethod();
            String path = ex.getRequestURI().getPath();
            if ("PUT".equals(method) && "/zosmf/restjobs/jobs".equals(path)) {
                lastSubmittedJcl.set(readBody(ex));
                writeJson(ex, 201, "{\"jobname\":\"PRDJOB1\",\"jobid\":\"JOB00401\",\"status\":\"INPUT\"}");
            } else if ("GET".equals(method) && path.endsWith("/files/1/records")) {
                writeText(ex, 200, "1 //PRDJOB1 JOB\n  HELLO FROM PROD LPAR\n");
            } else if ("GET".equals(method) && path.endsWith("/files")) {
                writeJson(ex, 200, "[{\"id\":1,\"ddname\":\"SYSUT2\",\"stepname\":\"STEP1\"}]");
            } else if ("GET".equals(method) && path.equals("/zosmf/restjobs/jobs/PRDJOB1/JOB00401")) {
                int c = pollCount.incrementAndGet();
                String json = c == 1
                        ? "{\"jobname\":\"PRDJOB1\",\"jobid\":\"JOB00401\",\"status\":\"ACTIVE\"}"
                        : "{\"jobname\":\"PRDJOB1\",\"jobid\":\"JOB00401\",\"status\":\"OUTPUT\",\"retcode\":\"CC 0000\"}";
                writeJson(ex, 200, json);
            } else {
                writeJson(ex, 200, "[{\"jobname\":\"PRDJOB1\",\"jobid\":\"JOB00401\",\"status\":\"OUTPUT\",\"retcode\":\"CC 0000\"}]");
            }
        });
        mvsmfServer.createContext("/zosmf/restconsoles/consoles/defcn", ex ->
                writeJson(ex, 200, "{\"cmd-response\":\"$HASP000 OK PROD LPAR\"}"));
        mvsmfServer.start();

        Path uatPrt = tempDir.resolve("uat-prt00e.txt");
        Path uatJclDir = tempDir.resolve("uat-jcl");
        readerSocket = new ServerSocket(0, 5, java.net.InetAddress.getByName("127.0.0.1"));
        Thread readerThread = new Thread(() -> {
            while (!readerSocket.isClosed()) {
                try (Socket s = readerSocket.accept();
                     InputStream in = s.getInputStream()) {
                    byte[] buf = in.readAllBytes();
                    if (buf.length == 0) {
                        continue;
                    }
                    String received = new String(buf, StandardCharsets.US_ASCII);
                    if (received.contains("//UATJOB1")) {
                        Thread.sleep(150);
                        Files.writeString(uatPrt,
                                "****A START JOB  215 UATJOB1  HERC01   PRINTER1\n"
                                        + "IEF142I UATJOB1 STEP1 - STEP WAS EXECUTED - COND CODE 0000\n"
                                        + "HELLO FROM UAT LPAR\n"
                                        + "****A END   JOB  215 UATJOB1  PRINTER1\n",
                                StandardCharsets.ISO_8859_1);
                    }
                } catch (Exception ignored) {
                    if (readerSocket.isClosed()) {
                        break;
                    }
                }
            }
        });
        readerThread.setDaemon(true);
        readerThread.start();

        java.util.List<String> mockSyslog = java.util.Collections.synchronizedList(
                new java.util.ArrayList<>(List.of("OLD IPL BOOT LINE")));
        AtomicReference<String> lastHercCmd = new AtomicReference<>("");
        herculesHttpServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        herculesHttpServer.createContext("/cgi-bin/tasks/cmd", ex -> {
            String q = ex.getRequestURI().getQuery();
            lastHercCmd.set(q);
            mockSyslog.add("CMD_ECHO " + q);
            mockSyslog.add("JOB 215 UATJOB1 EXECUTING");
            writeText(ex, 200, "<pre>Command accepted</pre>");
        });
        herculesHttpServer.createContext("/cgi-bin/tasks/syslog", ex -> {
            String joined;
            synchronized (mockSyslog) {
                joined = String.join("\n", mockSyslog);
            }
            writeText(ex, 200, "<pre>" + joined + "</pre>");
        });
        herculesHttpServer.start();

        Path templatesDir = tempDir.resolve("templates");
        Files.createDirectories(templatesDir);
        Files.writeString(templatesDir.resolve("sample.jcl"),
                "//${JOBNAME} JOB (001),'TPL',CLASS=A\n//SYSUT1 DD *\n${MESSAGE}\n/*\n");

        MainframeProperties props = new MainframeProperties();
        props.setDefaultLpar("prod");
        props.setJclTemplatesDir(templatesDir);
        props.setDefaultPollTimeoutMs(5000);
        props.setDefaultPollIntervalMs(50);

        LparConfig prod = new LparConfig();
        prod.setId("prod");
        prod.setLparName("PROD");
        prod.setSid("PRD1");
        prod.setMode(LparBackendMode.AUTO);
        prod.setMvsmfUrl("http://127.0.0.1:" + mvsmfServer.getAddress().getPort());
        prod.setReaderHost("127.0.0.1");
        prod.setReaderPort(65432);

        LparConfig uat = new LparConfig();
        uat.setId("uat");
        uat.setLparName("UAT");
        uat.setSid("UAT1");
        uat.setMode(LparBackendMode.AUTO);
        uat.setReaderHost("127.0.0.1");
        uat.setReaderPort(readerSocket.getLocalPort());
        uat.setHerculesHttpUrl("http://127.0.0.1:" + herculesHttpServer.getAddress().getPort());
        uat.setJclDir(uatJclDir);
        uat.setPrtFile(uatPrt);

        props.setLpars(Map.of("prod", prod, "uat", uat));
        props.normalize();

        ObjectMapper mapper = new ObjectMapper();
        MvsmfLparDriver mvsmfDriver = new MvsmfLparDriver(mapper);
        HerculesSocketLparDriver herculesDriver = new HerculesSocketLparDriver();
        LparOrchestratorService service = new LparOrchestratorService(props, mvsmfDriver, herculesDriver);

        List<LparHealthStatus> health = service.listLparHealth();
        assertEquals(2, health.size());
        LparHealthStatus prodHealth = health.stream().filter(h -> h.lparId().equals("prod")).findFirst().orElseThrow();
        LparHealthStatus uatHealth = health.stream().filter(h -> h.lparId().equals("uat")).findFirst().orElseThrow();
        assertEquals("MVSMF", prodHealth.activeBackend());
        assertTrue(prodHealth.mvsmfReachable());
        assertEquals("HERCULES_SOCKET", uatHealth.activeBackend());
        assertTrue(uatHealth.readerReachable());

        // Submit and wait on LPAR "prod" via mvsMF
        JobStatusResult prodDone = service.submitJob("prod",
                new JobSubmissionRequest("PRDJOB1", null, null, null, "RUN ON PROD", true, 5000L, 0));
        assertTrue(prodDone.success());
        assertEquals(JobLifecycleState.SUCCEEDED, prodDone.state());
        assertEquals("JOB00401", prodDone.jobId());
        assertEquals("CC 0000", prodDone.retcode());
        assertTrue(prodDone.output().contains("HELLO FROM PROD LPAR"));
        assertTrue(lastSubmittedJcl.get().contains("//PRDJOB1"));

        // Direct mvsMF lookup by jobId ONLY (e.g. after restart when jobName isn't in local tracker)
        JobStatusResult directByJobId = mvsmfDriver.getJobStatus(prod, "", "JOB00401", 0, 0);
        assertEquals("PRDJOB1", directByJobId.jobName());
        assertEquals("JOB00401", directByJobId.jobId());
        assertTrue(directByJobId.success());
        String directOutputByJobId = mvsmfDriver.fetchJobOutput(prod, "", "JOB00401", 0);
        assertTrue(directOutputByJobId.contains("HELLO FROM PROD LPAR"));

        // Template submission sanitizes JOBNAME & MESSAGE against JCL injection
        service.submitJob("prod", new JobSubmissionRequest(
                null, null, "sample",
                Map.of("JOBNAME", "bad-name-123!", "MESSAGE", "hello\n//EVIL EXEC PGM=BAD"),
                null, false, null, null));
        assertTrue(lastSubmittedJcl.get().startsWith("//BADNAME1 JOB "));
        assertFalse(lastSubmittedJcl.get().contains("\n//EVIL"));

        // Submit and wait on LPAR "uat" via Hercules 3505 socket + prt00e.txt
        JobStatusResult uatDone = service.submitJob("uat",
                new JobSubmissionRequest("UATJOB1", null, null, null, "RUN ON UAT", true, 5000L, 0));
        assertTrue(uatDone.success());
        assertEquals("HERCULES_SOCKET", uatDone.backendUsed());
        assertEquals("JOB00215", uatDone.jobId());
        assertEquals("CC 0000", uatDone.retcode());
        assertTrue(uatDone.output().contains("HELLO FROM UAT LPAR"));

        // Console command returns ONLY newly appended syslog lines (delta) and normalizes leading '/'
        ConsoleCommandResult prodCmd = service.executeConsoleCommand("prod", "/$DA");
        assertEquals("$DA", prodCmd.command());
        assertTrue(prodCmd.output().contains("PROD LPAR"));
        ConsoleCommandResult uatCmd = service.executeConsoleCommand("uat", "/$DA");
        assertTrue(uatCmd.output().contains("UATJOB1"));
        assertFalse(uatCmd.output().contains("OLD IPL BOOT LINE"));

        // Cancel command formats MVS 3.8j JES2 $CJ215
        service.cancelJob("uat", "UATJOB1", "JOB00215");
        assertTrue(lastHercCmd.get().contains("CJ215"));

        // Verify assignedLpar isolation blocks cross-LPAR calls
        props.setAssignedLpar("prod");
        assertFalse(service.isAssignedTo("uat"));
        assertThrows(IllegalArgumentException.class, () -> service.checkLparHealth("uat"));
        props.setAssignedLpar("");

        // Verify MVSMF 404 (auto-purged MSGCLASS=A job) falls back seamlessly to prt00e.txt
        Path prodPrt = tempDir.resolve("prod-prt00e.txt");
        prod.setPrtFile(prodPrt);
        mvsmfServer.removeContext("/zosmf/restjobs/jobs");
        mvsmfServer.createContext("/zosmf/restjobs/jobs", ex -> {
            String method = ex.getRequestMethod();
            String path = ex.getRequestURI().getPath();
            if ("PUT".equals(method) && "/zosmf/restjobs/jobs".equals(path)) {
                Files.writeString(prodPrt,
                        "****A START JOB  499 PURGEDJ  HERC01   PRINTER1\n"
                                + "IEF142I PURGEDJ STEP1 - STEP WAS EXECUTED - COND CODE 0000\n"
                                + "PURGED OUTPUT LINE\n"
                                + "****A END   JOB  499 PURGEDJ  PRINTER1\n",
                        StandardCharsets.ISO_8859_1);
                writeJson(ex, 201, "{\"jobname\":\"PURGEDJ\",\"jobid\":\"JOB00499\",\"status\":\"ACTIVE\"}");
            } else {
                writeJson(ex, 404, "{\"message\":\"Job 'PURGEDJ(JOB00499)' not found\"}");
            }
        });
        JobStatusResult purgedDone = service.submitJob("prod",
                new JobSubmissionRequest("PURGEDJ", "//PURGEDJ JOB CLASS=A,MSGCLASS=A\n//S1 EXEC PGM=IEFBR14\n",
                        null, null, null, true, 5000L, 0));
        assertTrue(purgedDone.success());
        assertEquals("CC 0000", purgedDone.retcode());
        assertTrue(purgedDone.output().contains("PURGED OUTPUT LINE"));

        // Verify PUSH wait-mode performs ZERO status polling and fires webhook callback upon LPARAGNT push
        prod.setWaitMode(LparWaitMode.PUSH);
        AtomicInteger pollCountAfterPushMode = new AtomicInteger();
        java.util.concurrent.CountDownLatch webhookLatch = new java.util.concurrent.CountDownLatch(1);
        AtomicReference<String> webhookBody = new AtomicReference<>();
        HttpServer webhookServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        webhookServer.createContext("/done", ex -> {
            webhookBody.set(readBody(ex));
            writeText(ex, 200, "OK");
            webhookLatch.countDown();
        });
        webhookServer.start();

        mvsmfServer.removeContext("/zosmf/restjobs/jobs");
        mvsmfServer.createContext("/zosmf/restjobs/jobs", ex -> {
            String method = ex.getRequestMethod();
            String path = ex.getRequestURI().getPath();
            if ("PUT".equals(method) && "/zosmf/restjobs/jobs".equals(path)) {
                writeJson(ex, 201, "{\"jobname\":\"PUSHJ1\",\"jobid\":\"JOB00501\",\"status\":\"ACTIVE\"}");
            } else if ("GET".equals(method) && path.endsWith("/files")) {
                writeJson(ex, 200, "[{\"id\":1,\"ddname\":\"JESMSGLG\",\"stepname\":\"JES2\"}]");
            } else if ("GET".equals(method) && path.contains("/records")) {
                writeText(ex, 200, "PUSH JOB SYSOUT");
            } else {
                pollCountAfterPushMode.incrementAndGet();
                writeJson(ex, 200, "{\"jobname\":\"PUSHJ1\",\"jobid\":\"JOB00501\",\"status\":\"ACTIVE\"}");
            }
        });

        try {
            service.handleAgentEvent("prod", new LparAgentEvent(
                    "AGENT_READY", "prod", "PRD1", "", "", "ACTIVE", "", "", "Booted"));
            assertTrue(service.checkLparHealth("prod").pushAgentActive());

            String cbUrl = "http://127.0.0.1:" + webhookServer.getAddress().getPort() + "/done";
            JobStatusResult submittedPush = service.submitJob("prod", new JobSubmissionRequest(
                    "PUSHJ1", "//PUSHJ1 JOB CLASS=A,MSGCLASS=X\n//S1 EXEC PGM=IEFBR14\n",
                    null, null, null, false, 5000L, 0, cbUrl));
            assertEquals("JOB00501", submittedPush.jobId());
            Thread.sleep(200);
            assertEquals(0, pollCountAfterPushMode.get(), "PUSH mode must never poll mvsMF");

            assertTrue(service.handleAgentEvent("prod", new LparAgentEvent(
                    "JOB_TERMINATED", "prod", "PRD1", "PUSHJ1", "JOB00501", "ENDED", "CC 0000", "", "ENDED")));

            assertTrue(webhookLatch.await(5, java.util.concurrent.TimeUnit.SECONDS));
            assertEquals(0, pollCountAfterPushMode.get(), "PUSH mode must not poll job status");
            assertTrue(webhookBody.get().contains("\"state\":\"SUCCEEDED\""));
            assertTrue(webhookBody.get().contains("\"retcode\":\"CC 0000\""));
            assertTrue(webhookBody.get().contains("PUSH JOB SYSOUT"));
        } finally {
            webhookServer.stop(0);
        }
    }

    private static String readBody(HttpExchange ex) throws IOException {
        try (InputStream in = ex.getRequestBody()) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static void writeJson(HttpExchange ex, int status, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(bytes);
        }
    }

    private static void writeText(HttpExchange ex, int status, String text) throws IOException {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "text/plain");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(bytes);
        }
    }
}

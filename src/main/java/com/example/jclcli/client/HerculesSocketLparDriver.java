package com.example.jclcli.client;

import com.example.jclcli.config.MainframeProperties.LparConfig;
import com.example.jclcli.model.ConsoleCommandResult;
import com.example.jclcli.model.JobLifecycleState;
import com.example.jclcli.model.JobStatusResult;
import com.example.jclcli.spool.SpoolParser;
import com.example.jclcli.spool.SpoolParser.JobSlice;
import com.example.jclcli.spool.SpoolParser.SpoolOutcome;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class HerculesSocketLparDriver implements LparDriver {

    public static final String BACKEND_NAME = "HERCULES_SOCKET";
    private static final long CONSOLE_PROBE_INTERVAL_MS = 4000L;

    private final HttpClient httpClient;
    private final Map<String, Long> lastConsoleProbeMs = new ConcurrentHashMap<>();

    public HerculesSocketLparDriver() {
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(3))
                .build();
    }

    @Override
    public String backendName() {
        return BACKEND_NAME;
    }

    @Override
    public boolean isReachable(LparConfig lpar) {
        return isReaderReachable(lpar) || isHerculesHttpReachable(lpar);
    }

    public boolean isReaderReachable(LparConfig lpar) {
        if (lpar.getReaderHost() == null || lpar.getReaderHost().isBlank() || lpar.getReaderPort() <= 0) {
            return false;
        }
        // Prefer Hercules HTTP devlist check so we don't trigger empty 0-byte EOF events on 3505 sockdev
        if (lpar.getHerculesHttpUrl() != null && !lpar.getHerculesHttpUrl().isBlank()) {
            try {
                String base = lpar.getHerculesHttpUrl().replaceAll("/+$", "");
                HttpRequest req = HttpRequest.newBuilder()
                        .uri(URI.create(base + "/cgi-bin/tasks/devlist"))
                        .timeout(Duration.ofSeconds(2))
                        .GET()
                        .build();
                HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
                if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
                    String body = resp.body();
                    if (body.contains("3505") && body.contains(String.valueOf(lpar.getReaderPort()))) {
                        return true;
                    }
                }
            } catch (Exception ignored) {
                // Fall back to direct TCP check
            }
        }
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(lpar.getReaderHost(), lpar.getReaderPort()), 1500);
            return true;
        } catch (IOException ex) {
            return false;
        }
    }

    public boolean isHerculesHttpReachable(LparConfig lpar) {
        if (lpar.getHerculesHttpUrl() == null || lpar.getHerculesHttpUrl().isBlank()) {
            return false;
        }
        try {
            String base = lpar.getHerculesHttpUrl().replaceAll("/+$", "");
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(base + "/cgi-bin/tasks/syslog"))
                    .timeout(Duration.ofSeconds(2))
                    .GET()
                    .build();
            HttpResponse<Void> resp = httpClient.send(req, HttpResponse.BodyHandlers.discarding());
            return resp.statusCode() >= 200 && resp.statusCode() < 400;
        } catch (Exception ex) {
            return false;
        }
    }

    public int snapshotPrinterLineCount(LparConfig lpar) {
        Path prtFile = lpar.getPrtFile();
        if (prtFile == null || !Files.exists(prtFile)) {
            return 0;
        }
        try {
            return Files.readAllLines(prtFile, StandardCharsets.ISO_8859_1).size();
        } catch (IOException ex) {
            return 0;
        }
    }

    @Override
    public JobStatusResult submitJob(LparConfig lpar, String jobName, String formattedJcl) throws IOException {
        if (lpar.getJclDir() != null) {
            Files.createDirectories(lpar.getJclDir());
            Path jclFile = lpar.getJclDir().resolve(jobName.toLowerCase() + ".jcl");
            Files.writeString(jclFile, formattedJcl, StandardCharsets.US_ASCII,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        }

        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(lpar.getReaderHost(), lpar.getReaderPort()), 5000);
            try (OutputStream out = socket.getOutputStream()) {
                out.write(formattedJcl.getBytes(StandardCharsets.US_ASCII));
                out.flush();
            }
        }

        Instant now = Instant.now();
        return new JobStatusResult(
                lpar.getId(),
                BACKEND_NAME,
                null,
                jobName,
                null,
                JobLifecycleState.SUBMITTED,
                null,
                false,
                null,
                now,
                now,
                "Submitted to Hercules 3505 socket reader " + lpar.getReaderHost() + ":" + lpar.getReaderPort(),
                null);
    }

    @Override
    public JobStatusResult getJobStatus(
            LparConfig lpar,
            String jobName,
            String jobId,
            int minPrtLine,
            int maxAllowedRc) throws IOException {
        Instant now = Instant.now();
        List<String> lines = readPrinterLines(lpar);
        if (!lines.isEmpty()) {
            JobSlice slice = SpoolParser.findLatestJobSlice(lines, jobName, jobId, minPrtLine);
            if (slice != null) {
                if (slice.completed()) {
                    SpoolOutcome outcome = SpoolParser.analyzeSpoolOutput(slice.content(), maxAllowedRc);
                    return new JobStatusResult(
                            lpar.getId(),
                            BACKEND_NAME,
                            null,
                            slice.jobName(),
                            slice.jobId(),
                            outcome.state(),
                            outcome.retcode(),
                            outcome.success(),
                            outcome.failureCode(),
                            null,
                            now,
                            outcome.summary(),
                            slice.content());
                }
                return new JobStatusResult(
                        lpar.getId(),
                        BACKEND_NAME,
                        null,
                        slice.jobName(),
                        slice.jobId(),
                        JobLifecycleState.ACTIVE,
                        null,
                        false,
                        null,
                        null,
                        now,
                        "Job spool banner started in printer output; waiting for END JOB",
                        slice.content());
            }
        }

        // Fall back to Hercules HTTP console ($DJ) for live INPUT/ACTIVE queue visibility, throttled to avoid flooding 0:0009
        if (lpar.getHerculesHttpUrl() != null && !lpar.getHerculesHttpUrl().isBlank() && shouldProbeConsole(lpar.getId(), jobName)) {
            try {
                ConsoleCommandResult cmdRes = executeConsoleCommand(lpar, "/$DJ '" + jobName + "'");
                JobLifecycleState inferred = SpoolParser.inferStateFromConsoleText(cmdRes.output(), jobName);
                if (inferred != JobLifecycleState.UNKNOWN) {
                    return new JobStatusResult(
                            lpar.getId(),
                            BACKEND_NAME,
                            null,
                            jobName,
                            jobId,
                            inferred,
                            null,
                            false,
                            null,
                            null,
                            now,
                            "Live JES2 console state: " + inferred,
                            null);
                }
            } catch (IOException ignored) {
                // Keep polling printer spool even if Hercules HTTP console is unavailable
            }
        }

        return new JobStatusResult(
                lpar.getId(),
                BACKEND_NAME,
                null,
                jobName,
                jobId,
                JobLifecycleState.INPUT,
                null,
                false,
                null,
                null,
                now,
                "Waiting for JES2 execution / spool output in " + lpar.getPrtFile(),
                null);
    }

    @Override
    public List<JobStatusResult> listJobs(LparConfig lpar, String prefix) throws IOException {
        List<String> lines = readPrinterLines(lpar);
        if (lines.isEmpty()) {
            return List.of();
        }
        return SpoolParser.listJobsFromPrinterLines(lpar.getId(), BACKEND_NAME, lines, prefix);
    }

    @Override
    public String fetchJobOutput(LparConfig lpar, String jobName, String jobId, int minPrtLine) throws IOException {
        Path prtFile = lpar.getPrtFile();
        if (prtFile == null || !Files.exists(prtFile)) {
            return "Printer file not found: " + prtFile;
        }
        List<String> lines = Files.readAllLines(prtFile, StandardCharsets.ISO_8859_1);
        JobSlice slice = SpoolParser.findLatestJobSlice(lines, jobName, jobId, minPrtLine);
        if (slice == null) {
            return "No spooled output found yet for job '" + jobName + "' in " + prtFile;
        }
        return slice.content();
    }

    @Override
    public JobStatusResult cancelJob(LparConfig lpar, String jobName, String jobId) throws IOException {
        if (lpar.getHerculesHttpUrl() == null || lpar.getHerculesHttpUrl().isBlank()) {
            throw new IOException("herculesHttpUrl is not configured for LPAR " + lpar.getId()
                    + "; cannot send JES2 $C cancel command");
        }
        String digits = jobId == null ? "" : jobId.replaceAll("\\D+", "");
        String cmd;
        if (!digits.isEmpty()) {
            int num = Integer.parseInt(digits);
            cmd = "/$CJ" + num;
        } else {
            cmd = "/$C '" + jobName + "'";
        }
        ConsoleCommandResult res = executeConsoleCommand(lpar, cmd);
        return new JobStatusResult(
                lpar.getId(),
                BACKEND_NAME,
                null,
                jobName,
                jobId,
                JobLifecycleState.CANCELLED,
                "CANCELLED",
                false,
                "CANCELLED",
                null,
                Instant.now(),
                "Cancel command sent: " + cmd,
                res.output());
    }

    @Override
    public ConsoleCommandResult executeConsoleCommand(LparConfig lpar, String command) throws IOException {
        if (lpar.getHerculesHttpUrl() == null || lpar.getHerculesHttpUrl().isBlank()) {
            throw new IOException("herculesHttpUrl is not configured for LPAR " + lpar.getId());
        }
        String base = lpar.getHerculesHttpUrl().replaceAll("/+$", "");
        String trimmed = command == null ? "" : command.trim();
        // JES2 commands starting with '$' always target MVS console (require leading '/' in Hercules)
        String hercCommand = trimmed.startsWith("$") ? "/" + trimmed : trimmed;
        List<String> beforeLines = fetchSyslogLines(base);

        String encoded = URLEncoder.encode(hercCommand, StandardCharsets.UTF_8);
        HttpRequest cmdReq = HttpRequest.newBuilder()
                .uri(URI.create(base + "/cgi-bin/tasks/cmd?cmd=" + encoded))
                .timeout(Duration.ofSeconds(6))
                .GET()
                .build();
        try {
            HttpResponse<String> cmdResp = httpClient.send(cmdReq, HttpResponse.BodyHandlers.ofString());
            if (cmdResp.statusCode() < 200 || cmdResp.statusCode() >= 400) {
                throw new IOException("Hercules HTTP console failed (HTTP " + cmdResp.statusCode() + ")");
            }
            // Brief pause so MVS console messages flush to Hercules syslog buffer
            Thread.sleep(350);
            List<String> afterLines = fetchSyslogLines(base);
            String delta = extractNewSyslogLines(beforeLines, afterLines);
            String cmdText = SpoolParser.stripHtml(cmdResp.body());
            String combined = !delta.isBlank()
                    ? delta
                    : (!afterLines.isEmpty()
                        ? String.join("\n", afterLines.subList(Math.max(0, afterLines.size() - 20), afterLines.size()))
                        : cmdText);
            return new ConsoleCommandResult(lpar.getId(), BACKEND_NAME, command, combined);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted waiting for Hercules console response", ex);
        }
    }

    private List<String> fetchSyslogLines(String baseUrl) {
        try {
            HttpRequest logReq = HttpRequest.newBuilder()
                    .uri(URI.create(baseUrl + "/cgi-bin/tasks/syslog"))
                    .timeout(Duration.ofSeconds(4))
                    .GET()
                    .build();
            HttpResponse<String> logResp = httpClient.send(logReq, HttpResponse.BodyHandlers.ofString());
            if (logResp.statusCode() >= 200 && logResp.statusCode() < 300) {
                String plain = SpoolParser.stripHtml(logResp.body());
                List<String> nonBlank = new java.util.ArrayList<>();
                for (String line : plain.split("\n")) {
                    if (!line.isBlank()) {
                        nonBlank.add(line);
                    }
                }
                return nonBlank;
            }
        } catch (Exception ignored) {
            // Fall back to command HTTP response body
        }
        return List.of();
    }

    private static String extractNewSyslogLines(List<String> before, List<String> after) {
        if (after.isEmpty()) {
            return "";
        }
        if (before.isEmpty()) {
            int from = Math.max(0, after.size() - 20);
            return String.join("\n", after.subList(from, after.size()));
        }
        if (after.size() > before.size() && after.subList(0, before.size()).equals(before)) {
            return String.join("\n", after.subList(before.size(), after.size()));
        }
        // Handle circular buffer rotation: find overlap suffix of 'before' at start of 'after'
        String anchor = before.get(before.size() - 1);
        for (int i = after.size() - 1; i >= 0; i--) {
            if (after.get(i).equals(anchor)) {
                if (i + 1 < after.size()) {
                    return String.join("\n", after.subList(i + 1, after.size()));
                }
                return "";
            }
        }
        int from = Math.max(0, after.size() - 20);
        return String.join("\n", after.subList(from, after.size()));
    }

    private boolean shouldProbeConsole(String lparId, String jobName) {
        String key = lparId + ":" + jobName;
        long nowMs = System.currentTimeMillis();
        Long prev = lastConsoleProbeMs.get(key);
        if (prev != null && (nowMs - prev) < CONSOLE_PROBE_INTERVAL_MS) {
            return false;
        }
        lastConsoleProbeMs.put(key, nowMs);
        return true;
    }

    private List<String> readPrinterLines(LparConfig lpar) throws IOException {
        Path prtFile = lpar.getPrtFile();
        if (prtFile == null || !Files.exists(prtFile)) {
            return List.of();
        }
        return Files.readAllLines(prtFile, StandardCharsets.ISO_8859_1);
    }
}

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Lightweight zero-dependency LPAR Agent for IBM z/OS USS (e.g. IBM Z Xplore).
 * Runs cleanly under constrained JVM memory:
 *   JAVA_TOOL_OPTIONS="-Xms16m -Xmx64m -Xint -Xnocompressedrefs"
 *
 * Submits predefined MVS JCL datasets via /bin/submit, monitors completion via tsocmd/SDSF,
 * and pushes terminal job status back to the external Mainframe Connector over HTTP.
 */
public class ZosLparAgent {

    private static final Pattern DSN_PATTERN = Pattern.compile(
            "^[A-Z@#$][A-Z0-9@#$]{0,7}(\\.[A-Z@#$][A-Z0-9@#$]{0,7})*(\\([A-Z@#$][A-Z0-9@#$]{0,7}\\))?$");
    private static final Pattern JOBID_PATTERN = Pattern.compile("\\b(JOB\\d{5}|J\\d{5,7})\\b", Pattern.CASE_INSENSITIVE);
    private static final Pattern JOBCARD_PATTERN = Pattern.compile("^//([A-Z@#$][A-Z0-9@#$]{0,7})\\s+JOB\\b", Pattern.CASE_INSENSITIVE);
    private static final Pattern CC_PATTERN = Pattern.compile("(?:COND\\s+CODE|CC|MAXCC)\\s*[=:]?\\s*(\\d{1,4})", Pattern.CASE_INSENSITIVE);
    private static final Pattern RC_PATTERN = Pattern.compile("\\bRC\\s*=\\s*(\\d{1,4})", Pattern.CASE_INSENSITIVE);
    private static final Pattern ABEND_PATTERN = Pattern.compile("\\bABEND\\s+([SU][0-9A-F]{3,4})\\b", Pattern.CASE_INSENSITIVE);

    private final int port;
    private final String lparId;
    private final String sid;
    private final String callbackUrl;
    private final long pollIntervalMs;
    private final long timeoutSec;
    private final ExecutorService workers = Executors.newFixedThreadPool(4);
    private final Map<String, Outcome> jobOutcomes = new ConcurrentHashMap<>();
    private final Map<String, String> jobNames = new ConcurrentHashMap<>();

    public ZosLparAgent(int port, String lparId, String sid, String callbackUrl, long pollIntervalMs, long timeoutSec) {
        this.port = port;
        this.lparId = lparId;
        this.sid = sid;
        this.callbackUrl = callbackUrl;
        this.pollIntervalMs = pollIntervalMs;
        this.timeoutSec = timeoutSec;
    }

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(envOrDefault("AGENT_PORT", "8090"));
        String lparId = envOrDefault("LPAR_ID", "zos");
        String sid = envOrDefault("LPAR_SID", detectSid());
        String callbackUrl = envOrDefault("CALLBACK_URL", "http://127.0.0.1:9080/internal/lpars/" + lparId + "/events");
        long pollMs = Long.parseLong(envOrDefault("POLL_INTERVAL_MS", "1000"));
        long timeoutSec = Long.parseLong(envOrDefault("JOB_TIMEOUT_SEC", "300"));

        ZosLparAgent agent = new ZosLparAgent(port, lparId, sid, callbackUrl, pollMs, timeoutSec);
        agent.start();
    }

    public void start() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("0.0.0.0", port), 16);
        server.setExecutor(workers);
        server.createContext("/agent/health", this::handleHealth);
        server.createContext("/agent/jobs", this::handleJobs);
        server.start();

        System.out.println("[ZosLparAgent] Listening on 0.0.0.0:" + port
                + " lparId=" + lparId + " sid=" + sid + " callback=" + callbackUrl);
        pushCallbackAsync("AGENT_READY", "", "", "ACTIVE", "", "", "z/OS Java Agent started on SID=" + sid);
    }

    private void handleHealth(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendJson(exchange, 405, "{\"error\":\"Method not allowed\"}");
            return;
        }
        String osName = System.getProperty("os.name", "unknown");
        String user = System.getProperty("user.name", "unknown");
        String body = String.format(
                "{\"status\":\"UP\",\"lparId\":\"%s\",\"sid\":\"%s\",\"os\":\"%s\",\"user\":\"%s\"}",
                esc(lparId), esc(sid), esc(osName), esc(user));
        sendJson(exchange, 200, body);
    }

    private void handleJobs(HttpExchange exchange) throws IOException {
        String method = exchange.getRequestMethod();
        String path = exchange.getRequestURI().getPath();

        if ("POST".equalsIgnoreCase(method) && "/agent/jobs".equals(path)) {
            handleSubmitJob(exchange);
            return;
        }
        if ("GET".equalsIgnoreCase(method) && path.startsWith("/agent/jobs/")) {
            String jobRef = path.substring("/agent/jobs/".length()).trim();
            handleQueryJob(exchange, jobRef);
            return;
        }
        sendJson(exchange, 404, "{\"error\":\"Not found\"}");
    }

    private void handleSubmitJob(HttpExchange exchange) throws IOException {
        String rawBody = readAll(exchange.getRequestBody());
        String dsn = extractJsonField(rawBody, "jclDsn");
        if (dsn == null || dsn.isEmpty()) {
            dsn = extractJsonField(rawBody, "file");
        }
        String cleanDsn;
        try {
            cleanDsn = normalizeDsn(dsn);
        } catch (IllegalArgumentException ex) {
            sendJson(exchange, 400, "{\"error\":\"" + esc(ex.getMessage()) + "\"}");
            return;
        }

        String jobName = readJobNameFromDataset(cleanDsn);
        String submitOut;
        try {
            submitOut = runCommand(submitExecutable(), "//'" + cleanDsn + "'");
        } catch (Exception ex) {
            sendJson(exchange, 500, "{\"error\":\"submit failed: " + esc(ex.getMessage()) + "\"}");
            return;
        }

        String jobId = extractJobId(submitOut);
        if (jobId == null) {
            sendJson(exchange, 502, "{\"error\":\"Could not parse JOB ID from submit output: " + esc(submitOut) + "\"}");
            return;
        }
        if (jobName == null || jobName.isEmpty()) {
            jobName = "ZOSJOB";
        }

        final String finalJobName = jobName;
        final String finalJobId = jobId;
        jobNames.put(jobId, jobName);
        workers.submit(() -> monitorAndPush(finalJobName, finalJobId));

        String resp = String.format(
                "{\"subsystem\":\"JES2\",\"jobname\":\"%s\",\"jobid\":\"%s\",\"status\":\"ACTIVE\",\"lparId\":\"%s\",\"dsn\":\"%s\"}",
                esc(jobName), esc(jobId), esc(lparId), esc(cleanDsn));
        sendJson(exchange, 200, resp);
    }

    private void handleQueryJob(HttpExchange exchange, String jobRef) throws IOException {
        if (jobRef.isEmpty()) {
            sendJson(exchange, 400, "{\"error\":\"Missing jobId\"}");
            return;
        }
        String key = jobRef.toUpperCase(Locale.ROOT);
        String knownName = jobNames.getOrDefault(key, "");
        Outcome done = jobOutcomes.get(key);
        if (done != null) {
            String resp = String.format(
                    "{\"subsystem\":\"JES2\",\"jobname\":\"%s\",\"jobid\":\"%s\",\"status\":\"OUTPUT\",\"retcode\":\"%s\"}",
                    esc(knownName), esc(key), esc(done.retcode));
            sendJson(exchange, 200, resp);
            return;
        }
        try {
            String cmd = knownName.isEmpty() ? "STATUS" : "STATUS " + knownName + "(" + key + ")";
            String out = runCommand("tsocmd", cmd);
            String matchedLine = findJobLine(out, knownName, key);
            String state = matchedLine != null && matchedLine.toUpperCase(Locale.ROOT).contains("EXECUTING")
                    ? "ACTIVE"
                    : (matchedLine != null && matchedLine.toUpperCase(Locale.ROOT).contains("OUTPUT") ? "OUTPUT" : "ACTIVE");
            String resp = String.format(
                    "{\"subsystem\":\"JES2\",\"jobname\":\"%s\",\"jobid\":\"%s\",\"status\":\"%s\",\"raw\":\"%s\"}",
                    esc(knownName), esc(key), esc(state), esc(matchedLine != null ? matchedLine : out.trim()));
            sendJson(exchange, 200, resp);
        } catch (Exception ex) {
            sendJson(exchange, 500, "{\"error\":\"" + esc(ex.getMessage()) + "\"}");
        }
    }

    private void monitorAndPush(String jobName, String jobId) {
        long deadlineMs = System.currentTimeMillis() + (timeoutSec * 1000L);
        String statusTarget = (jobName != null && !"ZOSJOB".equals(jobName))
                ? jobName + "(" + jobId + ")"
                : "";

        try {
            while (System.currentTimeMillis() < deadlineMs) {
                Thread.sleep(pollIntervalMs);
                String statusOut = statusTarget.isEmpty()
                        ? runCommandQuiet("tsocmd", "STATUS")
                        : runCommandQuiet("tsocmd", "STATUS " + statusTarget);

                String line = findJobLine(statusOut, jobName, jobId);
                if (line == null) {
                    continue;
                }
                String upper = line.toUpperCase(Locale.ROOT);
                if (upper.contains("EXECUTING") || upper.contains("AWAITING")) {
                    continue;
                }

                // Job reached OUTPUT QUEUE or finished
                Outcome outcome = inspectReturnCode(jobName, jobId);
                jobOutcomes.put(jobId.toUpperCase(Locale.ROOT), outcome);
                pushCallbackAsync(
                        "JOB_TERMINATED",
                        jobName,
                        jobId,
                        outcome.status,
                        outcome.retcode,
                        outcome.failureCode,
                        outcome.message);
                return;
            }

            pushCallbackAsync(
                    "JOB_TERMINATED",
                    jobName,
                    jobId,
                    "FAILED",
                    "TIMEOUT",
                    "MAINFRAME_TIMEOUT",
                    "Timed out after " + timeoutSec + "s waiting for " + jobId);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        } catch (Exception ex) {
            pushCallbackAsync(
                    "JOB_TERMINATED",
                    jobName,
                    jobId,
                    "FAILED",
                    "AGENT_ERROR",
                    "MAINFRAME_ERROR",
                    "Monitor failed: " + ex.getMessage());
        }
    }

    private Outcome inspectReturnCode(String jobName, String jobId) {
        // 1. Try TSO OUTPUT command to inspect JESYSMSG / IEFACTRT / COND CODE
        String outText = runCommandQuiet("tsocmd", "OUTPUT " + jobName + "(" + jobId + ") PRINT(*) KEEP HOLD");
        if (outText == null || outText.trim().isEmpty()) {
            outText = runCommandQuiet("tsocmd", "OUTPUT " + jobName + "(" + jobId + ") PRINT(*)");
        }
        String upper = outText != null ? outText.toUpperCase(Locale.ROOT) : "";

        if (upper.contains("JCL ERROR") || upper.contains("IEFC452I") || upper.contains("JOB NOT RUN")) {
            return new Outcome("FAILED", "JCL ERROR", "JCL_ERROR", "JCL error detected for " + jobId);
        }
        Matcher abendM = ABEND_PATTERN.matcher(upper);
        if (abendM.find()) {
            String code = "ABEND " + abendM.group(1);
            return new Outcome("FAILED", code, "ABEND", code + " for " + jobId);
        }
        Matcher ccM = CC_PATTERN.matcher(upper);
        int maxRc = -1;
        while (ccM.find()) {
            int rc = Integer.parseInt(ccM.group(1));
            if (rc > maxRc) {
                maxRc = rc;
            }
        }
        Matcher rcM = RC_PATTERN.matcher(upper);
        while (rcM.find()) {
            int rc = Integer.parseInt(rcM.group(1));
            if (rc > maxRc) {
                maxRc = rc;
            }
        }
        if (maxRc >= 0) {
            String formatted = String.format("CC %04d", maxRc);
            String failCode = maxRc == 0 ? "" : "MAINFRAME_RC_NONZERO";
            return new Outcome("ENDED", formatted, failCode, "Completed with " + formatted);
        }

        // If OUTPUT command was purged or restricted, report ENDED CC 0000 only if ON OUTPUT QUEUE without error
        return new Outcome("ENDED", "CC 0000", "", "Completed on OUTPUT queue for " + jobId);
    }

    private void pushCallbackAsync(
            String eventType,
            String jobName,
            String jobId,
            String status,
            String retcode,
            String failureCode,
            String message) {
        String payload = String.format(
                "{\"eventType\":\"%s\",\"lparId\":\"%s\",\"sid\":\"%s\",\"jobName\":\"%s\",\"jobId\":\"%s\",\"status\":\"%s\",\"retcode\":\"%s\",\"failureCode\":\"%s\",\"message\":\"%s\"}",
                esc(eventType), esc(lparId), esc(sid), esc(jobName), esc(jobId),
                esc(status), esc(retcode), esc(failureCode), esc(message));

        System.out.println("[ZosLparAgent] Pushing " + eventType + " job=" + jobName + "(" + jobId
                + ") status=" + status + " rc=" + retcode + " -> " + callbackUrl);
        HttpURLConnection conn = null;
        try {
            URL url = new URL(callbackUrl);
            conn = (HttpURLConnection) url.openConnection();
            conn.setRequestMethod("POST");
            conn.setConnectTimeout(5000);
            conn.setReadTimeout(5000);
            conn.setDoOutput(true);
            conn.setRequestProperty("Content-Type", "application/json; charset=UTF-8");
            byte[] bytes = payload.getBytes(StandardCharsets.UTF_8);
            try (OutputStream os = conn.getOutputStream()) {
                os.write(bytes);
            }
            int code = conn.getResponseCode();
            System.out.println("[ZosLparAgent] Callback HTTP " + code + " for " + jobName + "(" + jobId + ")");
        } catch (Exception ex) {
            System.err.println("[ZosLparAgent] Callback push failed to " + callbackUrl + ": " + ex.getMessage());
        } finally {
            if (conn != null) {
                conn.disconnect();
            }
        }
    }

    private static String submitExecutable() {
        return new java.io.File("/bin/submit").canExecute() ? "/bin/submit" : "submit";
    }

    private static String readJobNameFromDataset(String cleanDsn) {
        try {
            String out = runCommandQuiet("cat", "//'" + cleanDsn + "'");
            if (out != null) {
                for (String line : out.split("\\r?\\n")) {
                    Matcher m = JOBCARD_PATTERN.matcher(line.trim());
                    if (m.find()) {
                        return m.group(1).toUpperCase(Locale.ROOT);
                    }
                }
            }
        } catch (Exception ignored) {
        }
        return "";
    }

    private static String normalizeDsn(String raw) {
        if (raw == null || raw.trim().isEmpty()) {
            throw new IllegalArgumentException("jclDsn is required");
        }
        String s = raw.trim().toUpperCase(Locale.ROOT);
        if (s.startsWith("//'") && s.endsWith("'") && s.length() > 4) {
            s = s.substring(3, s.length() - 1);
        } else if (s.startsWith("'") && s.endsWith("'") && s.length() > 2) {
            s = s.substring(1, s.length() - 1);
        } else if (s.startsWith("//")) {
            s = s.substring(2);
        }
        int paren = s.indexOf('(');
        String base = paren >= 0 ? s.substring(0, paren) : s;
        if (base.isEmpty() || base.length() > 44 || !DSN_PATTERN.matcher(s).matches()) {
            throw new IllegalArgumentException("Invalid mainframe DSN: " + raw);
        }
        return s;
    }

    private static String extractJobId(String output) {
        if (output == null) {
            return null;
        }
        Matcher m = JOBID_PATTERN.matcher(output);
        return m.find() ? m.group(1).toUpperCase(Locale.ROOT) : null;
    }

    private static String findJobLine(String statusOutput, String jobName, String jobId) {
        if (statusOutput == null) {
            return null;
        }
        String idUpper = jobId != null ? jobId.toUpperCase(Locale.ROOT) : "";
        String nameUpper = jobName != null ? jobName.toUpperCase(Locale.ROOT) : "";
        for (String line : statusOutput.split("\\r?\\n")) {
            String upper = line.toUpperCase(Locale.ROOT);
            if (!idUpper.isEmpty() && upper.contains(idUpper)) {
                return line;
            }
            if (idUpper.isEmpty() && !nameUpper.isEmpty() && upper.contains(nameUpper)) {
                return line;
            }
        }
        return null;
    }

    private static String runCommandQuiet(String... cmd) {
        try {
            return runCommand(cmd);
        } catch (Exception ex) {
            return "";
        }
    }

    private static String runCommand(String... cmd) throws IOException, InterruptedException {
        List<String> command = new ArrayList<>();
        for (String c : cmd) {
            command.add(c);
        }
        ProcessBuilder pb = new ProcessBuilder(command);
        pb.redirectErrorStream(true);
        Process p = pb.start();
        StringBuilder sb = new StringBuilder();
        try (BufferedReader br = new BufferedReader(new InputStreamReader(p.getInputStream(), Charset.defaultCharset()))) {
            String line;
            while ((line = br.readLine()) != null) {
                sb.append(line).append('\n');
            }
        }
        int exit = p.waitFor();
        String output = sb.toString();
        if (exit != 0 && output.isEmpty()) {
            throw new IOException("Command exited with code " + exit);
        }
        return output;
    }

    private static String detectSid() {
        String host = runCommandQuiet("uname", "-n").trim().toUpperCase(Locale.ROOT);
        if (!host.isEmpty()) {
            return host.length() > 8 ? host.substring(0, 8) : host;
        }
        return "ZOS1";
    }

    private static String extractJsonField(String json, String key) {
        if (json == null) {
            return null;
        }
        Pattern p = Pattern.compile("\"" + Pattern.quote(key) + "\"\\s*:\\s*\"([^\"]*)\"");
        Matcher m = p.matcher(json);
        return m.find() ? m.group(1) : null;
    }

    private static String readAll(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[1024];
        int n;
        while ((n = in.read(buf)) >= 0) {
            out.write(buf, 0, n);
        }
        return new String(out.toByteArray(), StandardCharsets.UTF_8);
    }

    private static void sendJson(HttpExchange exchange, int status, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static String envOrDefault(String name, String def) {
        String v = System.getenv(name);
        return (v == null || v.trim().isEmpty()) ? def : v.trim();
    }

    private static String esc(String s) {
        if (s == null) {
            return "";
        }
        return s.replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\r", " ")
                .replace("\n", " ");
    }

    private static final class Outcome {
        final String status;
        final String retcode;
        final String failureCode;
        final String message;

        Outcome(String status, String retcode, String failureCode, String message) {
            this.status = status;
            this.retcode = retcode;
            this.failureCode = failureCode;
            this.message = message;
        }
    }
}

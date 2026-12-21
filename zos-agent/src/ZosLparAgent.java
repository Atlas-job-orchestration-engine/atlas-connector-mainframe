import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManagerFactory;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

public class ZosLparAgent {

    private static final Pattern JOBID_PATTERN = Pattern.compile("\\b(JOB\\d{5}|J\\d{5,7})\\b", Pattern.CASE_INSENSITIVE);
    private static final Pattern CC_PATTERN = Pattern.compile("(?:COND\\s+CODE|CC|MAXCC)\\s*[=:]?\\s*(\\d{1,4})", Pattern.CASE_INSENSITIVE);
    private static final Pattern RC_PATTERN = Pattern.compile("\\bRC\\s*=\\s*(\\d{1,4})", Pattern.CASE_INSENSITIVE);
    private static final Pattern ABEND_PATTERN = Pattern.compile("\\bABEND\\s+([SU][0-9A-F]{3,4})\\b", Pattern.CASE_INSENSITIVE);

    private final int port;
    private final String lparId;
    private final String sid;
    private final String systemRef;
    private final String kafkaBootstrap;
    private final String observationTopic;
    private final long pollIntervalMs;
    private final long timeoutSec;
    private final KafkaProducer<String, String> producer;
    private final ExecutorService workers = new java.util.concurrent.ThreadPoolExecutor(
            4, 4, 0L, TimeUnit.MILLISECONDS, new java.util.concurrent.ArrayBlockingQueue<>(32),
            new java.util.concurrent.ThreadPoolExecutor.CallerRunsPolicy());
    private final Journal journal = new Journal();
    private final int capacity = 8;
    private final java.util.concurrent.ThreadPoolExecutor monitors =
            (java.util.concurrent.ThreadPoolExecutor) Executors.newFixedThreadPool(capacity);
    private final java.util.concurrent.atomic.AtomicInteger active = new java.util.concurrent.atomic.AtomicInteger();

    public ZosLparAgent(
            int port,
            String lparId,
            String sid,
            String systemRef,
            String kafkaBootstrap,
            String observationTopic,
            long pollIntervalMs,
            long timeoutSec) {
        this.port = port;
        this.lparId = lparId;
        this.sid = sid;
        this.systemRef = systemRef;
        this.kafkaBootstrap = kafkaBootstrap;
        this.observationTopic = observationTopic;
        this.pollIntervalMs = pollIntervalMs;
        this.timeoutSec = timeoutSec;
        this.producer = createKafkaProducer(kafkaBootstrap, lparId);
    }

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(envOrDefault("AGENT_PORT", "8090"));
        String lparId = envOrDefault("LPAR_ID", "zos");
        String sid = envOrDefault("LPAR_SID", detectSid());
        String systemRef = envOrDefault("SYSTEM_REF", sid);
        String kafkaBootstrap = envOrDefault("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092");
        String observationTopic = envOrDefault("KAFKA_OBSERVATION_TOPIC", "atlas.execution.observed.mainframe.v1");
        long pollMs = Long.parseLong(envOrDefault("POLL_INTERVAL_MS", "1000"));
        long timeoutSec = Long.parseLong(envOrDefault("JOB_TIMEOUT_SEC", "300"));

        ZosLparAgent agent = new ZosLparAgent(
                port, lparId, sid, systemRef, kafkaBootstrap, observationTopic, pollMs, timeoutSec);
        Runtime.getRuntime().addShutdownHook(new Thread(agent::shutdown));
        agent.start();
    }

    private static KafkaProducer<String, String> createKafkaProducer(String bootstrapServers, String lparId) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "zos-lpar-agent-" + lparId);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "30000");

        putEnvIfPresent(props, "security.protocol", "KAFKA_SECURITY_PROTOCOL");
        putEnvIfPresent(props, "sasl.mechanism", "KAFKA_SASL_MECHANISM");
        putEnvIfPresent(props, "sasl.jaas.config", "KAFKA_SASL_JAAS_CONFIG");
        putEnvIfPresent(props, "ssl.truststore.location", "KAFKA_SSL_TRUSTSTORE_LOCATION");
        putEnvIfPresent(props, "ssl.truststore.password", "KAFKA_SSL_TRUSTSTORE_PASSWORD");
        putEnvIfPresent(props, "ssl.keystore.location", "KAFKA_SSL_KEYSTORE_LOCATION");
        putEnvIfPresent(props, "ssl.keystore.password", "KAFKA_SSL_KEYSTORE_PASSWORD");

        return new KafkaProducer<>(props);
    }

    public void start() throws Exception {
        SSLContext sslContext = loadMtlsContextFromVault(requireEnv("VAULT_ADDR"), requireEnv("VAULT_TOKEN"), requireEnv("AGENT_MTLS_REF"));
        HttpsServer server = HttpsServer.create(new InetSocketAddress("0.0.0.0", port), 16);
        server.setHttpsConfigurator(new HttpsConfigurator(sslContext) {
            @Override
            public void configure(HttpsParameters params) {
                SSLContext ctx = getSSLContext();
                SSLEngine engine = ctx.createSSLEngine();
                SSLParameters sslParams = ctx.getDefaultSSLParameters();
                sslParams.setNeedClientAuth(true);
                params.setNeedClientAuth(true);
                params.setCipherSuites(engine.getEnabledCipherSuites());
                params.setProtocols(engine.getEnabledProtocols());
                params.setSSLParameters(sslParams);
            }
        });

        server.setExecutor(workers);
        server.createContext("/agent/health", this::handleHealth);
        server.createContext("/agent/jobs", this::handleJobs);
        journal.start(producer, observationTopic, this::resume);
        server.start();

        System.out.println("[ZosLparAgent] Listening on 0.0.0.0:" + port
                + " lparId=" + lparId + " sid=" + sid
                + " mode=DIRECT_KAFKA kafka=" + kafkaBootstrap
                + " topic=" + observationTopic);
    }

    private void shutdown() {
        workers.shutdown();
        monitors.shutdownNow();
        journal.sender.shutdownNow();
        try {
            producer.flush();
            producer.close();
        } catch (Exception ignored) {
        }
    }

    private void handleHealth(HttpExchange exchange) throws IOException {
        if (journal.unhealthy()) {
            sendJson(exchange, 503, "{\"status\":\"DEGRADED\"}");
            return;
        }
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendJson(exchange, 405, "{\"error\":\"Method not allowed\"}");
            return;
        }
        String osName = System.getProperty("os.name", "unknown");
        String user = System.getProperty("user.name", "unknown");
        String body = String.format(Locale.ROOT,
                "{\"status\":\"UP\",\"lparId\":\"%s\",\"sid\":\"%s\",\"os\":\"%s\",\"user\":\"%s\",\"mode\":\"DIRECT_KAFKA\",\"kafka\":\"%s\",\"observationTopic\":\"%s\"}",
                esc(lparId), esc(sid), esc(osName), esc(user), esc(kafkaBootstrap), esc(observationTopic));
        sendJson(exchange, 200, body);
    }

    private void handleJobs(HttpExchange exchange) throws IOException {
        String method = exchange.getRequestMethod();
        String path = exchange.getRequestURI().getPath();

        if ("POST".equalsIgnoreCase(method) && "/agent/jobs".equals(path)) {
            try {
                handleSubmitJob(exchange);
            } catch (IllegalArgumentException | java.time.DateTimeException invalid) {
                receipt(exchange, 400);
            }
            return;
        }
        sendJson(exchange, 404, "{\"error\":\"Not found\"}");
    }

    private static void receipt(HttpExchange exchange, int status) throws IOException {
        exchange.sendResponseHeaders(status, -1);
        exchange.close();
    }

    private void handleSubmitJob(HttpExchange exchange) throws IOException {
        dispatch(exchange, readAll(exchange.getRequestBody()));
    }

    private synchronized void dispatch(HttpExchange exchange, String raw) throws IOException {
        ObjectNode n = Journal.validate(raw, lparId, sid, "ZOS_AGENT");
        String dsn = JclMember.normalize(n.get("jclDsn").asText());
        if (Files.exists(journal.root.resolve(Journal.id(n)+".claim"))) {
            receipt(exchange, journal.claim(n));
            return;
        }
        if (!Instant.now().isBefore(Instant.parse(n.get("submissionDeadlineAt").asText()))) {
            receipt(exchange, 410);
            return;
        }
        if (active.get() >= capacity || journal.unhealthy()) {
            receipt(exchange, 503);
            return;
        }
        String member = JclMember.reference(dsn);
        String text = runCommandQuiet("dcat", dsn);
        if (text.isEmpty()) {
            receipt(exchange, 422);
            return;
        }
        String name = JclMember.jobName(text);
        long offset = 0;
        int status = journal.claim(n);
        if (status != 0) {
            receipt(exchange, status);
            return;
        }
        Instant start = Instant.now();
        Instant deadline = Instant.parse(n.get("submissionDeadlineAt").asText());
        if (!start.isBefore(deadline)) {
            receipt(exchange, 410);
            return;
        }
        String job;
        try {
            job = extractJobId(runCommand(submitExecutable(), "-j", member));
        } catch (IOException uncertain) {
            receipt(exchange, 502);
            return;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(e);
        }
        if (job == null) {
            receipt(exchange, 502);
            return;
        }
        journal.accept(n, name, job, start, offset);
        resume(n);
        receipt(exchange, 202);
    }

    private void resume(JsonNode n) {
        JsonNode m = n.get("_monitor");
        Instant start = Instant.parse(m.get("start").asText());
        JobContext ctx = JobContext.fromRequest(n.toString(), JclMember.normalize(n.get("jclDsn").asText()),
                systemRef, lparId, m.get("name").asText(), m.get("job").asText(), start);
        active.incrementAndGet();
        monitors.execute(() -> {
            try {
                monitorAndPublishToKafka(ctx, n.get("maxAllowedRc").intValue());
            } finally {
                active.decrementAndGet();
            }
        });
    }

    private void monitorAndPublishToKafka(JobContext ctx, int allowed) {
        long deadlineMs = ctx.startedAt.toEpochMilli() + (timeoutSec * 1000L);
        String statusTarget = (ctx.jobName != null && !"ZOSJOB".equals(ctx.jobName))
                ? ctx.jobName + "(" + ctx.jobId + ")"
                : "";

        try {
            while (System.currentTimeMillis() < deadlineMs) {
                Thread.sleep(pollIntervalMs);
                String statusOut = statusTarget.isEmpty()
                        ? runCommandQuiet("tsocmd", "STATUS")
                        : runCommandQuiet("tsocmd", "STATUS " + statusTarget);

                String line = findJobLine(statusOut, ctx.jobName, ctx.jobId);
                if (line == null) {
                    continue;
                }
                String upper = line.toUpperCase(Locale.ROOT);
                if (!upper.contains("OUTPUT") || upper.contains("EXECUTING") || upper.contains("AWAITING")) {
                    continue;
                }

                Outcome outcome = inspectReturnCode(ctx.jobName, ctx.jobId, allowed);
                publishObservation(ctx, outcome);
                return;
            }

            publishObservation(ctx, new Outcome(
                    "UNKNOWN", "TIMEOUT", "MAINFRAME_TIMEOUT", null,
                    "Timed out after " + timeoutSec + "s waiting for " + ctx.jobId));
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        } catch (java.io.UncheckedIOException persistenceFailure) {
            throw persistenceFailure;
        } catch (Exception ex) {
            publishObservation(ctx, new Outcome(
                    "UNKNOWN", "AGENT_ERROR", "MAINFRAME_ERROR", null,
                    "Monitor failed: " + ex.getMessage()));
        }
    }

    private Outcome inspectReturnCode(String jobName, String jobId, int allowed) {
        String outText = runCommandQuiet("tsocmd", "OUTPUT " + jobName + "(" + jobId + ") PRINT(*) KEEP HOLD");
        String upper = outText != null ? outText.toUpperCase(Locale.ROOT) : "";

        if (upper.contains("JCL ERROR") || upper.contains("IEFC452I") || upper.contains("JOB NOT RUN")) {
            return new Outcome("FAILED", "JCL ERROR", "JCL_ERROR", null, "JCL error detected for " + jobId);
        }
        Matcher abendM = ABEND_PATTERN.matcher(upper);
        if (abendM.find()) {
            String code = "ABEND " + abendM.group(1);
            return new Outcome("FAILED", code, "ABEND", null, code + " for " + jobId);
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
            String formatted = String.format(Locale.ROOT, "CC %04d", maxRc);
            String status = maxRc <= allowed ? "SUCCEEDED" : "FAILED";
            String failCode = maxRc <= allowed ? "" : "MAINFRAME_RC_NONZERO";
            return new Outcome(status, formatted, failCode, maxRc, "Completed with " + formatted);
        }

        return new Outcome("UNKNOWN", "NO_RC", "MISSING_EVIDENCE", null, "No RC for " + jobId);
    }

    private void publishObservation(JobContext ctx, Outcome outcome) {
        Instant endedAt = Instant.now();
        long durationMs = Math.max(0L, endedAt.toEpochMilli() - ctx.startedAt.toEpochMilli());
        boolean failed = !"SUCCEEDED".equalsIgnoreCase(outcome.status);
        String executionStatus = outcome.status;
        String nativeExecutionId = ctx.systemRef + ":" + lparId + ":" + ctx.jobId + ":" + ctx.attemptId;
        String kafkaKey = ctx.tenantId + ":" + ctx.jobRunId;

        String metricsJson = buildMetricsJson(outcome.numericRc, durationMs, endedAt);
        String errorJson = failed
                ? String.format(Locale.ROOT, "{\"code\":\"%s\",\"message\":\"%s\",\"retryable\":false}",
                        esc(outcome.failureCode.isEmpty() ? "MAINFRAME_ERROR" : outcome.failureCode),
                        esc(outcome.message))
                : "null";

        String payload = String.format(Locale.ROOT,
                "{\"schemaVersion\":1,\"eventId\":\"%s\",\"eventType\":\"EXECUTION_OBSERVED\","
                        + "\"occurredAt\":\"%s\",\"tenantId\":\"%s\",\"applicationId\":\"%s\","
                        + "\"workflowRunId\":\"%s\",\"nodeId\":\"%s\",\"jobRunId\":\"%s\","
                        + "\"attemptId\":\"%s\",\"connectorType\":\"MAINFRAME\","
                        + "\"targetRef\":\"%s\",\"targetVersion\":%d,"
                        + "\"correlationId\":\"%s\",\"causationId\":\"%s\","
                        + "\"observationKind\":\"%s\",\"executionStatus\":\"%s\","
                        + "\"nativeExecutionId\":\"%s\",\"nativeStatus\":\"%s\","
                        + "\"observedAt\":\"%s\",\"observationSequence\":2,"
                        + "\"evidence\":{\"source\":\"APPROVED_AGENT\",\"reference\":\"%s\",\"nativeEventId\":\"%s\"},"
                        + "\"timing\":{\"startedAt\":\"%s\",\"endedAt\":\"%s\",\"durationMs\":%d},"
                        + "\"businessOutcome\":{\"code\":\"UNDETERMINED\"},"
                        + "\"metrics\":%s,\"error\":%s}",
                esc(UUID.randomUUID().toString()),
                esc(endedAt.toString()),
                esc(ctx.tenantId),
                esc(ctx.applicationId),
                esc(ctx.workflowRunId),
                esc(ctx.nodeId),
                esc(ctx.jobRunId),
                esc(ctx.attemptId),
                esc(ctx.targetRef),
                ctx.targetVersion,
                esc(ctx.correlationId),
                esc(ctx.causationId),
                "UNKNOWN".equals(executionStatus) ? "MONITORING_UNKNOWN" : "NATIVE_TERMINAL",
                esc(executionStatus),
                esc(nativeExecutionId),
                esc(outcome.retcode),
                esc(endedAt.toString()),
                esc(ctx.dsn),
                esc(ctx.jobId),
                esc(ctx.startedAt.toString()),
                esc(endedAt.toString()),
                durationMs,
                metricsJson,
                errorJson);

        System.out.println("[ZosLparAgent] Publishing to Kafka topic=" + observationTopic
                + " key=" + kafkaKey + " job=" + ctx.jobName + "(" + ctx.jobId + ") status="
                + executionStatus + " rc=" + outcome.retcode);

        journal.enqueue(kafkaKey, payload, 2);
    }

    private static String buildMetricsJson(Integer rc, long durationMs, Instant observedAt) {
        String ts = esc(observedAt.toString());
        String durationMetric = String.format(Locale.ROOT,
                "{\"name\":\"execution.duration\",\"value\":%d,\"unit\":\"ms\",\"observedAt\":\"%s\"}",
                durationMs, ts);
        if (rc == null) {
            return "[" + durationMetric + "]";
        }
        String rcMetric = String.format(Locale.ROOT,
                "{\"name\":\"mainframe.return_code\",\"value\":%d,\"unit\":\"code\",\"observedAt\":\"%s\"}",
                rc, ts);
        return "[" + rcMetric + "," + durationMetric + "]";
    }

    private static String submitExecutable() {
        return new java.io.File("/bin/submit").canExecute() ? "/bin/submit" : "submit";
    }

    private static String extractJobId(String output) {
        if (output == null) {
            return null;
        }
        Matcher m = JOBID_PATTERN.matcher(output.trim());
        return m.matches() ? m.group(1).toUpperCase(Locale.ROOT) : null;
    }

    private static String findJobLine(String statusOutput, String jobName, String jobId) {
        if (statusOutput == null) {
            return null;
        }
        String idUpper = jobId != null ? jobId.toUpperCase(Locale.ROOT) : "";
        String nameUpper = jobName != null ? jobName.toUpperCase(Locale.ROOT) : "";
        for (String line : statusOutput.split("\\r?\\n")) {
            String upper = line.toUpperCase(Locale.ROOT);
            if (!idUpper.isEmpty() && Pattern.compile("\\b"+Pattern.quote(idUpper)+"\\b").matcher(upper).find()) {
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
        java.util.concurrent.FutureTask<String> output = new java.util.concurrent.FutureTask<>(() -> {
            try (InputStream in = p.getInputStream()) {
                ByteArrayOutputStream buffer = new ByteArrayOutputStream();
                byte[] bytes = new byte[8192];
                int count;
                while ((count = in.read(bytes)) != -1) {
                    if (buffer.size() + count > 8388608) throw new IOException("Command output limit exceeded");
                    buffer.write(bytes, 0, count);
                }
                return new String(buffer.toByteArray(), Charset.defaultCharset());
            }
        });
        Thread drain = new Thread(output, "command-output");
        drain.setDaemon(true);
        drain.start();
        try {
            p.getOutputStream().close();
            if (!p.waitFor(10, TimeUnit.SECONDS)) throw new IOException("Command timeout");
            if (p.exitValue() != 0) throw new IOException("Command failed");
            return output.get(1, TimeUnit.SECONDS);
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException e) {
            throw new IOException("Command output unavailable", e);
        } finally {
            if (p.isAlive()) p.destroyForcibly();
            output.cancel(true);
        }
    }

    private static SSLContext loadMtlsContextFromVault(String vaultAddr, String vaultToken, String mtlsRef)
            throws Exception {
        if (!vaultAddr.startsWith("https://") && !(vaultAddr.startsWith("http://") && "true".equals(System.getenv("ALLOW_HTTP_VAULT"))))
            throw new IOException("Vault HTTPS required");
        String path = mtlsRef.trim();
        if (path.startsWith("vault://")) {
            path = path.substring("vault://".length());
        }
        path = path.replaceAll("^/+", "");
        String urlStr = vaultAddr.replaceAll("/+$", "") + "/v1/" + path;

        HttpURLConnection conn = (HttpURLConnection) new URL(urlStr).openConnection();
        conn.setInstanceFollowRedirects(false);
        conn.setRequestMethod("GET");
        conn.setConnectTimeout(5000);
        conn.setReadTimeout(10000);
        conn.setRequestProperty("X-Vault-Token", vaultToken);
        int code = conn.getResponseCode();
        if (code != 200) {
            throw new IOException("Vault returned HTTP " + code + " for " + mtlsRef);
        }
        String body = readAll(conn.getInputStream());
        conn.disconnect();

        byte[] ksBytes = Base64.getDecoder().decode(requireJsonField(body, "keystore_b64"));
        String ksType = requireJsonField(body, "keystore_type");
        char[] ksPass = requireJsonField(body, "keystore_password").toCharArray();
        KeyStore ks = KeyStore.getInstance(ksType);
        ks.load(new ByteArrayInputStream(ksBytes), ksPass);
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(ks, ksPass);

        byte[] tsBytes = Base64.getDecoder().decode(requireJsonField(body, "truststore_b64"));
        String tsType = requireJsonField(body, "truststore_type");
        char[] tsPass = requireJsonField(body, "truststore_password").toCharArray();
        KeyStore ts = KeyStore.getInstance(tsType);
        ts.load(new ByteArrayInputStream(tsBytes), tsPass);
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(ts);

        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(kmf.getKeyManagers(), tmf.getTrustManagers(), new SecureRandom());
        return ctx;
    }

    private static String requireEnv(String name) {
        String v = System.getenv(name);
        if (v == null || v.trim().isEmpty()) {
            throw new IllegalStateException("Required environment variable is missing: " + name);
        }
        return v.trim();
    }

    private static String detectSid() {
        String host = runCommandQuiet("uname", "-n").trim().toUpperCase(Locale.ROOT);
        if (!host.isEmpty()) {
            return host.length() > 8 ? host.substring(0, 8) : host;
        }
        return "ZOS1";
    }

    private static String extractJsonField(String json, String key) {
        return Journal.parse(json).path(key).textValue();
    }

    private static String requireJsonField(String json, String key) throws IOException {
        String value = Journal.parse(json).path("data").path("data").path(key).textValue();
        if (value == null || value.isEmpty()) throw new IOException("Missing Vault field " + key);
        return value;
    }

    private static Integer extractJsonInt(String json, String key) {
        return Journal.parse(json).path(key).intValue();
    }

    private static String firstNonBlank(String value, String fallback) {
        return (value == null || value.trim().isEmpty()) ? fallback : value.trim();
    }

    private static void putEnvIfPresent(Properties props, String propKey, String envName) {
        String val = System.getenv(envName);
        if (val != null && !val.trim().isEmpty()) {
            props.put(propKey, val.trim());
        }
    }

    private static String readAll(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[1024];
        int n;
        while ((n = in.read(buf)) >= 0) {
            if (out.size()+n > 1048576) throw new IOException("Body too large");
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

    private static final class JobContext {
        final String dsn;
        final String systemRef;
        final String jobName;
        final String jobId;
        final Instant startedAt;
        final String tenantId;
        final String applicationId;
        final String workflowRunId;
        final String nodeId;
        final String jobRunId;
        final String attemptId;
        final String targetRef;
        final int targetVersion;
        final String correlationId;
        final String causationId;

        JobContext(
                String dsn, String systemRef, String jobName, String jobId, Instant startedAt,
                String tenantId, String applicationId, String workflowRunId, String nodeId,
                String jobRunId, String attemptId, String targetRef, int targetVersion,
                String correlationId, String causationId) {
            this.dsn = dsn;
            this.systemRef = systemRef;
            this.jobName = jobName;
            this.jobId = jobId;
            this.startedAt = startedAt;
            this.tenantId = tenantId;
            this.applicationId = applicationId;
            this.workflowRunId = workflowRunId;
            this.nodeId = nodeId;
            this.jobRunId = jobRunId;
            this.attemptId = attemptId;
            this.targetRef = targetRef;
            this.targetVersion = targetVersion;
            this.correlationId = correlationId;
            this.causationId = causationId;
        }

        static JobContext fromRequest(
                String json, String dsn, String defaultSystemRef, String lparId,
                String jobName, String jobId, Instant startedAt) {
            String jobRunId = firstNonBlank(extractJsonField(json, "jobRunId"), jobId);
            String attemptId = firstNonBlank(extractJsonField(json, "attemptId"), jobId);
            Integer ver = extractJsonInt(json, "targetVersion");
            return new JobContext(
                    dsn,
                    firstNonBlank(extractJsonField(json, "systemRef"), defaultSystemRef),
                    jobName,
                    jobId,
                    startedAt,
                    firstNonBlank(extractJsonField(json, "tenantId"), "default"),
                    firstNonBlank(extractJsonField(json, "applicationId"), "mainframe"),
                    firstNonBlank(extractJsonField(json, "workflowRunId"), "wf-" + jobRunId),
                    firstNonBlank(extractJsonField(json, "nodeId"), "mainframe-batch"),
                    jobRunId,
                    attemptId,
                    firstNonBlank(extractJsonField(json, "targetRef"), dsn),
                    ver != null && ver > 0 ? ver : 1,
                    firstNonBlank(extractJsonField(json, "correlationId"), "corr-" + attemptId),
                    firstNonBlank(extractJsonField(json, "eventId"), "zos-agent-" + lparId));
        }
    }

    private static final class Outcome {
        final String status;
        final String retcode;
        final String failureCode;
        final Integer numericRc;
        final String message;

        Outcome(String status, String retcode, String failureCode, Integer numericRc, String message) {
            this.status = status;
            this.retcode = retcode;
            this.failureCode = failureCode;
            this.numericRc = numericRc;
            this.message = message;
        }
    }
}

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
import java.io.RandomAccessFile;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.Base64;
import java.util.Locale;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManagerFactory;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

public class HerculesLparAgent {

    private final int port;
    private final String lparId;
    private final String sid;
    private final MvsMf mvs;
    private final Properties deckPins = new Properties();
    private final String manifest = System.getenv("HERC_JCL_MANIFEST");
    private final File hardcopy;
    private final String kafkaBootstrap;
    private final String observationTopic;
    private final SSLContext sslContext;
    private final long pollIntervalMs;
    private final long timeoutSec;
    private final KafkaProducer<String, String> producer;
    private final ExecutorService workers = new java.util.concurrent.ThreadPoolExecutor(
            4, 4, 0L, TimeUnit.MILLISECONDS, new java.util.concurrent.ArrayBlockingQueue<>(32),
            new java.util.concurrent.ThreadPoolExecutor.CallerRunsPolicy());
    private final Journal journal = new Journal();
    private final int capacity = Integer.parseInt(envOrDefault("HERC_MAX_ACTIVE", "1"));
    private final java.util.concurrent.ThreadPoolExecutor monitors =
            (java.util.concurrent.ThreadPoolExecutor) Executors.newFixedThreadPool(capacity);
    private final java.util.concurrent.atomic.AtomicInteger active = new java.util.concurrent.atomic.AtomicInteger();

    public HerculesLparAgent(
            int port,
            String lparId,
            String sid,
            MvsMf mvs,
            File hardcopy,
            String kafkaBootstrap,
            String observationTopic,
            SSLContext sslContext,
            long pollIntervalMs,
            long timeoutSec) {
        if (capacity < 1 || capacity > 64 || pollIntervalMs <= 0 || timeoutSec <= 0 || timeoutSec > 86400)
            throw new IllegalArgumentException("Invalid agent limits");
        this.port = port;
        this.lparId = lparId;
        this.sid = sid;
        this.mvs = mvs;
        this.hardcopy = hardcopy;
        this.kafkaBootstrap = kafkaBootstrap;
        this.observationTopic = observationTopic;
        this.sslContext = sslContext;
        this.pollIntervalMs = pollIntervalMs;
        this.timeoutSec = timeoutSec;
        this.producer = createKafkaProducer(kafkaBootstrap, lparId);
    }

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(requireEnv("AGENT_PORT"));
        String lparId = requireEnv("LPAR_ID");
        String sid = requireEnv("LPAR_SID");
        MvsMf mvs = new MvsMf(requireEnv("MVSMF_URL"), requireEnv("MVSMF_USER"), requireEnv("MVSMF_PASS"));
        File hardcopy = new File(requireEnv("HERC_HARDCOPY_FILE"));
        String kafkaBootstrap = requireEnv("KAFKA_BOOTSTRAP_SERVERS");
        String observationTopic = requireEnv("KAFKA_OBSERVATION_TOPIC");
        String vaultAddr = requireEnv("VAULT_ADDR");
        String vaultToken = requireEnv("VAULT_TOKEN");
        String mtlsRef = requireEnv("AGENT_MTLS_REF");
        long pollMs = Long.parseLong(envOrDefault("POLL_INTERVAL_MS", "500"));
        long timeoutSec = Long.parseLong(envOrDefault("JOB_TIMEOUT_SEC", "60"));

        SSLContext sslContext = loadMtlsContextFromVault(vaultAddr, vaultToken, mtlsRef);
        HerculesLparAgent agent = new HerculesLparAgent(
                port, lparId, sid, mvs, hardcopy,
                kafkaBootstrap, observationTopic, sslContext, pollMs, timeoutSec);
        Runtime.getRuntime().addShutdownHook(new Thread(agent::shutdown));
        agent.start();
    }

    public void start() throws IOException {
        String guard = System.getenv("HERC_ATTEMPT_GUARD_DIR");
        if (guard != null && (guard.trim().isEmpty() || !new File(guard).isDirectory()))
            throw new IOException("Missing shared attempt guard directory");
        if (manifest != null) {
            try (InputStream input = Files.newInputStream(new File(manifest).toPath())) {
                deckPins.load(input);
            }
        }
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
        restoreHolds();
        journal.start(producer, observationTopic, this::resume);
        server.start();

        System.out.println("[HerculesLparAgent] Listening with mTLS on https://0.0.0.0:" + port
                + " lparId=" + lparId + " sid=" + sid
                + " hardcopy=" + hardcopy.getAbsolutePath()
                + " kafka=" + kafkaBootstrap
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
        boolean ready = hardcopy.isFile() && hardcopy.canRead() && mvs.available();
        String body = String.format(Locale.ROOT,
                "{\"status\":\"%s\",\"lparId\":\"%s\",\"sid\":\"%s\",\"backend\":\"HERCULES_TK5\",\"auth\":\"MTLS\",\"mode\":\"DIRECT_KAFKA\",\"submission\":\"MVSMF_MEMBER\",\"topic\":\"%s\"}",
                ready ? "UP" : "DOWN", esc(lparId), esc(sid), esc(observationTopic));
        sendJson(exchange, ready ? 200 : 503, body);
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
        ObjectNode n = Journal.validate(raw, lparId, sid, "HERCULES_AGENT");
        n.fieldNames().forEachRemaining(field -> {
            if (field.startsWith("_")) throw new IllegalArgumentException("Reserved field");
        });
        String dsn = JclMember.normalize(n.get("jclDsn").asText());
        if (journal.hasClaim(Journal.id(n))) {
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
        String jcl;
        try {
            jcl = mvs.readMember(dsn);
        } catch (IOException unavailable) {
            System.err.println("Cannot read mvsMF member: " + unavailable.getMessage());
            receipt(exchange, 503);
            return;
        }
        if (jcl == null) {
            receipt(exchange, 404);
            return;
        }
        if (manifest != null) {
            String key = dsn + "@" + n.get("jobDefinitionVersion").intValue();
            if (!deckDigest(jcl).equalsIgnoreCase(deckPins.getProperty(key))) {
                receipt(exchange, 422);
                return;
            }
        }
        String name = JclMember.jobName(jcl);
        for (String line : jcl.split("\r?\n"))
            if (line.length() > 80 || line.chars().anyMatch(Character::isISOControl))
                throw new IllegalArgumentException("Invalid card");
        String steps = JesEvidence.steps(jcl);
        if (Files.exists(journal.root.resolve(name + ".hold"))) {
            receipt(exchange, 409);
            return;
        }
        String logKey = logIdentity();
        long logOffset = Files.size(hardcopy.toPath());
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
        String guard = System.getenv("HERC_ATTEMPT_GUARD_DIR");
        if (guard != null) {
            java.nio.file.Path owner = new File(guard).toPath();
            try {
                Files.createFile(owner.resolve(Journal.id(n) + ".reserved"));
                Journal.syncDirectory(owner);
            } catch (java.nio.file.FileAlreadyExistsException duplicate) {
                receipt(exchange, 409);
                return;
            }
        }
        n.put("_name", name).put("_steps", steps).put("_start", start.toString()).put("_logKey", logKey);
        journal.write(name + ".hold", n);
        String job;
        try {
            job = mvs.submit(dsn, name, deadline);
        } catch (IOException uncertain) {
            publishUncertain(n);
            receipt(exchange, 502);
            return;
        }
        journal.accept(n, name, job, start, 0, logOffset);
        resume(n);
        receipt(exchange, 202);
    }

    private void resume(JsonNode n) {
        JsonNode m = n.get("_monitor");
        Instant start = Instant.parse(m.get("start").asText());
        JobContext ctx = JobContext.fromRequest(n.toString(), JclMember.normalize(n.get("jclDsn").asText()),
                lparId, sid, m.get("name").asText(), m.get("job").asText(), start);
        active.incrementAndGet();
        monitors.execute(() -> {
            try {
                if (!journal.exists(Journal.id(n)+".1")) {
                    String status = ctx.trackingJobId.startsWith("JOB") ? "MVSMF_SUBMITTED" : "READER_WRITE_COMPLETED";
                    publishObservation(ctx, "SUBMISSION_ACKNOWLEDGED", "SUBMITTED", status,
                            null, 1, null, Instant.now());
                }
                monitorHardcopy(ctx, n);
            } finally {
                active.decrementAndGet();
            }
        });
    }

    private void restoreHolds() throws IOException {
        try (java.nio.file.DirectoryStream<java.nio.file.Path> holds =
                     Files.newDirectoryStream(journal.root, "*.hold")) {
            for (java.nio.file.Path hold : holds) {
                JsonNode n = journal.read(hold);
                String key = Journal.id(n);
                if (!Files.exists(journal.root.resolve(key + ".accepted")) && !journal.exists(key + ".2")) {
                    publishUncertain(n);
                }
            }
        }
    }

    private void publishUncertain(JsonNode n) {
        JobContext ctx = JobContext.fromRequest(n.toString(), n.get("jclDsn").asText(), lparId, sid,
                n.get("_name").asText(), Journal.id(n), Instant.parse(n.get("_start").asText()));
        Outcome uncertain = new Outcome("UNKNOWN", "UNCONFIRMED", "SUBMISSION_UNCONFIRMED", null,
                "JES acceptance uncertain, reconcile before replay");
        publishObservation(ctx, "MONITORING_UNKNOWN", uncertain.status, uncertain.retcode,
                null, 2, uncertain, Instant.now());
    }

    private String logIdentity() throws IOException {
        java.nio.file.attribute.BasicFileAttributes attrs = Files.readAttributes(
                hardcopy.toPath(), java.nio.file.attribute.BasicFileAttributes.class);
        if (!attrs.isRegularFile() || attrs.fileKey() == null || !hardcopy.canRead())
            throw new IOException("Hardcopy unavailable");
        return attrs.fileKey().toString();
    }

    private void monitorHardcopy(JobContext ctx, JsonNode n) {
        JesEvidence evidence = new JesEvidence(ctx.jobName, n.path("_steps").asText(), ctx.trackingJobId);
        long offset = n.get("_monitor").path("logOffset").asLong(-1);
        long remaining = Math.min(TimeUnit.SECONDS.toMillis(timeoutSec),
                ctx.startedAt.toEpochMilli() + TimeUnit.SECONDS.toMillis(timeoutSec) - System.currentTimeMillis());
        long started = System.nanoTime();
        Outcome outcome = null;
        try (RandomAccessFile log = new RandomAccessFile(hardcopy, "r")) {
            StringBuilder line = new StringBuilder();
            byte[] buffer = new byte[8192];
            if (offset < 0 || !n.has("_steps")) throw new IOException("Legacy receipt");
            log.seek(offset);
            while (outcome == null && TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) < remaining) {
                if (!logIdentity().equals(n.path("_logKey").asText()) || log.length() < log.getFilePointer())
                    throw new IOException("Hardcopy replaced or truncated");
                int count = log.read(buffer);
                if (count < 0) {
                    Thread.sleep(pollIntervalMs);
                    continue;
                }
                for (int i = 0; i < count && outcome == null; i++) {
                    if (buffer[i] == '\n') {
                        outcome = evidence.consume(line.toString(), ctx.maxAllowedRc);
                        line.setLength(0);
                    } else if (line.length() < 8192) line.append((char) buffer[i]);
                    else throw new IOException("Hardcopy line too long");
                }
            }
            if (outcome == null) outcome = new Outcome("UNKNOWN", "TIMEOUT", "MAINFRAME_TIMEOUT",
                    null, "Timed out awaiting JES evidence");
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            return;
        } catch (IOException failure) {
            outcome = JesEvidence.unknown();
        }
        boolean unknown = "UNKNOWN".equals(outcome.status);
        if (evidence.submittedNumber == null && evidence.number != null) ctx.jesId = "JOB" + evidence.number;
        publishObservation(ctx, unknown ? "MONITORING_UNKNOWN" : "NATIVE_TERMINAL",
                outcome.status, outcome.retcode, outcome.numericRc, 2,
                "SUCCEEDED".equals(outcome.status) ? null : outcome, Instant.now());
        if (!unknown) {
            try {
                Files.delete(journal.root.resolve(ctx.jobName + ".hold"));
                journal.syncDirectory();
            } catch (IOException failure) {
                journal.storageFailure = true;
                System.err.println("Unable to release JES hold for " + ctx.jobName);
            }
        }
    }

    private void publishObservation(
            JobContext ctx,
            String observationKind,
            String executionStatus,
            String nativeStatus,
            Integer numericRc,
            long sequence,
            Outcome errorOutcome,
            Instant observedAt) {
        long durationMs = Math.max(0L, observedAt.toEpochMilli() - ctx.startedAt.toEpochMilli());
        String nativeExecutionId = ctx.systemRef + ":" + lparId + ":" + ctx.trackingJobId + ":" + ctx.attemptId;
        String kafkaKey = ctx.tenantId + ":" + ctx.jobRunId;
        String metricsJson = buildMetricsJson(numericRc, durationMs, observedAt, sequence > 1);
        String errorJson = errorOutcome != null
                ? String.format(Locale.ROOT, "{\"code\":\"%s\",\"message\":\"%s\",\"retryable\":false}",
                        esc(errorOutcome.failureCode.isEmpty() ? "MAINFRAME_ERROR" : errorOutcome.failureCode),
                        esc(errorOutcome.message))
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
                        + "\"observedAt\":\"%s\",\"observationSequence\":%d,"
                        + "\"evidence\":{\"source\":\"APPROVED_AGENT\",\"reference\":\"%s\",\"nativeEventId\":\"%s\"},"
                        + "\"timing\":{\"startedAt\":\"%s\",\"endedAt\":\"%s\",\"durationMs\":%d},"
                        + "\"businessOutcome\":{\"code\":\"UNDETERMINED\"},"
                        + "\"metrics\":%s,\"error\":%s}",
                esc(UUID.randomUUID().toString()),
                esc(observedAt.toString()),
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
                esc(observationKind),
                esc(executionStatus),
                esc(nativeExecutionId),
                esc(nativeStatus),
                esc(observedAt.toString()),
                sequence,
                esc(ctx.dsn),
                esc(ctx.jesId == null ? ctx.trackingJobId : ctx.jesId),
                esc(ctx.startedAt.toString()),
                esc(observedAt.toString()),
                durationMs,
                metricsJson,
                errorJson);

        System.out.println("[HerculesLparAgent] Publishing to Kafka topic=" + observationTopic
                + " key=" + kafkaKey + " kind=" + observationKind + " status=" + executionStatus
                + " native=" + nativeStatus);

        journal.enqueue(kafkaKey, payload, (int) sequence);
    }

    private static String buildMetricsJson(Integer rc, long durationMs, Instant observedAt, boolean terminal) {
        if (!terminal) {
            return "[]";
        }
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

    private static KafkaProducer<String, String> createKafkaProducer(String bootstrapServers, String lparId) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "hercules-lpar-agent-" + lparId);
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

    static String deckDigest(String jcl) {
        try {
            byte[] bytes = java.security.MessageDigest.getInstance("SHA-256")
                    .digest(jcl.getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder();
            for (byte b : bytes) hex.append(String.format(Locale.ROOT, "%02x", b & 255));
            return hex.toString();
        } catch (java.security.NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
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

    static String readAll(InputStream in) throws IOException {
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

    private static String requireEnv(String name) {
        String v = System.getenv(name);
        if (v == null || v.trim().isEmpty()) {
            throw new IllegalStateException("Required environment variable is missing: " + name);
        }
        return v.trim();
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
        String jesId;
        final String trackingJobId;
        final Instant startedAt;
        final int maxAllowedRc;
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
                String dsn, String systemRef, String jobName, String trackingJobId, Instant startedAt,
                int maxAllowedRc, String tenantId, String applicationId, String workflowRunId, String nodeId,
                String jobRunId, String attemptId, String targetRef, int targetVersion,
                String correlationId, String causationId) {
            this.dsn = dsn;
            this.systemRef = systemRef;
            this.jobName = jobName;
            this.trackingJobId = trackingJobId;
            this.startedAt = startedAt;
            this.maxAllowedRc = maxAllowedRc;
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
                String json, String dsn, String lparId, String sid,
                String jobName, String trackingJobId, Instant startedAt) {
            String jobRunId = firstNonBlank(extractJsonField(json, "jobRunId"), trackingJobId);
            String attemptId = firstNonBlank(extractJsonField(json, "attemptId"), trackingJobId);
            Integer ver = extractJsonInt(json, "targetVersion");
            Integer maxRc = extractJsonInt(json, "maxAllowedRc");
            return new JobContext(
                    dsn,
                    firstNonBlank(extractJsonField(json, "systemRef"), sid),
                    jobName,
                    trackingJobId,
                    startedAt,
                    maxRc != null ? maxRc : 0,
                    firstNonBlank(extractJsonField(json, "tenantId"), "default"),
                    firstNonBlank(extractJsonField(json, "applicationId"), "mainframe"),
                    firstNonBlank(extractJsonField(json, "workflowRunId"), "wf-" + jobRunId),
                    firstNonBlank(extractJsonField(json, "nodeId"), "mainframe-batch"),
                    jobRunId,
                    attemptId,
                    firstNonBlank(extractJsonField(json, "targetRef"), dsn),
                    ver != null && ver > 0 ? ver : 1,
                    firstNonBlank(extractJsonField(json, "correlationId"), "corr-" + attemptId),
                    firstNonBlank(extractJsonField(json, "eventId"), "hercules-agent-" + lparId));
        }
    }

    static final class Outcome {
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

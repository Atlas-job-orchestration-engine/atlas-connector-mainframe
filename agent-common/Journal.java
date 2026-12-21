import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.core.JsonParser;
import org.apache.kafka.clients.producer.*;
import java.io.*;
import java.nio.channels.*;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;
import static java.nio.charset.StandardCharsets.UTF_8;

// One persistent directory per agent. Never replay a native submit from a claim alone.
final class Journal {
    static final ObjectMapper JSON = new ObjectMapper()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    final Path root;
    final FileLock lock;
    final ScheduledExecutorService sender = Executors.newSingleThreadScheduledExecutor();
    volatile boolean degraded;
    volatile boolean storageFailure;

    boolean unhealthy() {
        // Reserve room for monitor writes when new work must stop.
        return degraded || storageFailure || root.toFile().getUsableSpace() < 64L * 1024 * 1024;
    }

    Journal() {
        try {
            root = Files.createDirectories(Paths.get(Objects.requireNonNull(System.getenv("AGENT_STATE_DIR"))));
            lock = FileChannel.open(root.resolve("lock"), StandardOpenOption.CREATE, StandardOpenOption.WRITE).tryLock();
            if (lock == null) throw new IOException("Agent state in use");
        } catch (IOException e) { throw new UncheckedIOException(e); }
    }

    static JsonNode parse(String raw) {
        try { return JSON.readTree(raw); }
        catch (IOException e) { throw new IllegalArgumentException("Invalid JSON"); }
    }

    static ObjectNode validate(String raw, String lpar, String sid, String type) {
        JsonNode n = parse(raw);
        for (String k : "eventId tenantId applicationId workflowRunId nodeId jobRunId attemptId targetRef correlationId jclDsn systemRef submissionDeadlineAt".split(" ")) {
            String v = n.path(k).textValue();
            if (v == null || v.trim().isEmpty() || !v.equals(v.trim()) || v.length()>512 || v.chars().anyMatch(Character::isISOControl))
                throw new IllegalArgumentException(k);
        }
        for (String k : new String[]{"targetVersion","jobDefinitionVersion","maxAllowedRc"})
            if (!n.path(k).isInt() || n.get(k).intValue() < (k.equals("maxAllowedRc") ? 0 : 1))
                throw new IllegalArgumentException(k);
        if (!lpar.equals(n.path("lparId").textValue()) || !sid.equals(n.path("sid").textValue())
                || !type.equals(n.path("agentType").textValue()) || n.has("_monitor"))
            throw new IllegalArgumentException("Wrong agent");
        Instant.parse(n.get("submissionDeadlineAt").asText());
        return (ObjectNode)n;
    }

    static String id(JsonNode n) {
        String key = n.get("tenantId").asText() + "\0" + n.get("attemptId").asText();
        return UUID.nameUUIDFromBytes(key.getBytes(UTF_8)).toString();
    }

    void syncDirectory() throws IOException { syncDirectory(root); }

    static void syncDirectory(Path dir) throws IOException {
        if ("Linux".equals(System.getProperty("os.name"))) {
            try (FileChannel directory = FileChannel.open(dir, StandardOpenOption.READ)) {
                directory.force(true);
            }
        }
    }

    void write(String name, JsonNode n) {
        try {
            Path tmp = Files.createTempFile(root, "stage", ".tmp");
            try (FileOutputStream out = new FileOutputStream(tmp.toFile())) {
                out.write(JSON.writeValueAsBytes(n));
                out.getFD().sync();
            }
            Files.move(tmp, root.resolve(name), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            syncDirectory();
        } catch (IOException e) { storageFailure = true; throw new UncheckedIOException(e); }
    }

    JsonNode read(Path p) throws IOException { return JSON.readTree(Files.readAllBytes(p)); }

    Path history(String key) {
        return root.resolve("history").resolve(key.substring(0, 2));
    }

    boolean hasClaim(String key) {
        return !Files.notExists(root.resolve(key+".claim"))
                || !Files.notExists(history(key).resolve(key+".claim"));
    }

    synchronized int claim(ObjectNode n) throws IOException {
        String key = id(n);
        Path claim = root.resolve(key+".claim");
        if (hasClaim(key)) {
            if (Files.notExists(claim)) claim = history(key).resolve(key+".claim");
            if (!read(claim).equals(n)) return 409;
            return Files.exists(root.resolve(key+".accepted"))
                    || Files.exists(history(key).resolve(key+".accepted")) ? 202 : 409;
        }
        if (!Instant.now().isBefore(Instant.parse(n.get("submissionDeadlineAt").asText()))) return 410;
        write(key+".claim", n);
        return 0;
    }

    void accept(ObjectNode n, String name, String job, Instant start, long offset) {
        accept(n, name, job, start, offset, -1);
    }

    void accept(ObjectNode n, String name, String job, Instant start, long offset, long logOffset) {
        n.putObject("_monitor").put("logOffset", logOffset).put("name",name).put("job",job).put("start",start.toString()).put("offset",offset);
        write(id(n)+".accepted", n);
    }

    void enqueue(String key, String payload, int seq) {
        JsonNode event = parse(payload);
        String prefix = id(event)+"."+seq;
        ObjectNode message = JSON.createObjectNode().put("key",key).put("payload",payload);
        write(prefix+".pending", message);
    }

    boolean exists(String prefix) {
        return Files.exists(root.resolve(prefix+".pending")) || Files.exists(root.resolve(prefix+".sent"));
    }

    private boolean finishBatch(Map<Path,Future<RecordMetadata>> batch) throws IOException, InterruptedException {
        boolean success = true;
        for (Map.Entry<Path,Future<RecordMetadata>> entry : batch.entrySet()) {
            Path pending = entry.getKey();
            try {
                entry.getValue().get();
            } catch (ExecutionException failure) {
                success = false;
                System.err.println("Delivery pending for " + pending.getFileName() + ": " + failure.getCause());
                continue;
            }
            String name = pending.getFileName().toString();
            Files.move(pending, root.resolve(name.replace(".pending",".sent")), StandardCopyOption.ATOMIC_MOVE);
        }
        if (!batch.isEmpty()) syncDirectory();
        batch.clear();
        return success;
    }

    boolean deliver(Producer<String,String> producer, String topic) throws IOException, InterruptedException {
        Map<Path,Future<RecordMetadata>> batch = new LinkedHashMap<>();
        boolean success = true;
        try (DirectoryStream<Path> files = Files.newDirectoryStream(root,"*.pending")) {
            for (Path p : files) {
                String name = p.getFileName().toString();
                if (name.endsWith(".2.pending") && Files.exists(root.resolve(name.replace(".2.",".1.")))) continue;
                try {
                    JsonNode msg = read(p);
                    if (!msg.path("key").isTextual() || !msg.path("payload").isTextual())
                        throw new IOException("Invalid pending message");
                    String payload = msg.get("payload").asText();
                    JsonNode event = parse(payload);
                    if (!event.path("tenantId").isTextual() || !event.path("attemptId").isTextual()
                            || !name.equals(id(event)+"."+event.path("observationSequence").asInt()+".pending"))
                        throw new IOException("Pending identity mismatch");
                    batch.put(p, producer.send(new ProducerRecord<>(topic,msg.get("key").asText(),payload)));
                } catch (IOException | IllegalArgumentException | org.apache.kafka.common.KafkaException failure) {
                    success = false;
                    System.err.println("Observation retained for repair: " + name + " " + failure.getClass().getSimpleName());
                    continue;
                }
                if (batch.size() == 16) success &= finishBatch(batch);
            }
        }
        return finishBatch(batch) && success;
    }

    void start(KafkaProducer<String,String> producer, String topic, Consumer<JsonNode> resume) throws IOException {
        try (DirectoryStream<Path> files = Files.newDirectoryStream(root,"*.accepted")) {
            for (Path p : files) {
                String key = p.getFileName().toString().replace(".accepted", "");
                if (!exists(key+".2")) resume.accept(read(p));
            }
        }
        sender.scheduleWithFixedDelay(() -> {
            try {
                degraded = !deliver(producer, topic);
            } catch (Exception e) {
                degraded = true;
                System.err.println("Observation delivery pending: "+e);
            }
        },0,1,TimeUnit.SECONDS);
    }
}

package com.example.jclcli.client;

import com.example.jclcli.config.MainframeProperties.LparConfig;
import com.example.jclcli.model.JobLifecycleState;
import com.example.jclcli.model.JobStatusResult;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

@Component
public class MvsmfLparDriver implements LparDriver {

    public static final String BACKEND_NAME = "MVSMF";
    private static final Pattern CC_PATTERN = Pattern.compile("CC\\s+(\\d{4})", Pattern.CASE_INSENSITIVE);

    private final ObjectMapper mapper;
    private final HttpClient httpClient;
    private final ConcurrentHashMap<String, HttpClient> tlsClients = new ConcurrentHashMap<>();

    public MvsmfLparDriver(ObjectMapper mapper) {
        this.mapper = mapper;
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
        if (lpar.getMvsmfUrl() == null || lpar.getMvsmfUrl().isBlank()) {
            return false;
        }
        try {
            if (isZosAgent(lpar)) {
                HttpRequest req = requestBuilder(lpar, "/agent/health")
                        .timeout(Duration.ofSeconds(3))
                        .GET()
                        .build();
                HttpResponse<String> resp = clientFor(lpar).send(req, HttpResponse.BodyHandlers.ofString());
                return resp.statusCode() >= 200 && resp.statusCode() < 300;
            }
            HttpRequest req = requestBuilder(lpar, "/zosmf/info")
                    .timeout(Duration.ofSeconds(2))
                    .GET()
                    .build();
            HttpClient client = clientFor(lpar);
            HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
                return true;
            }
            // Fallback check in case /zosmf/info isn't enabled in an older mvsMF build
            HttpRequest jobsReq = requestBuilder(lpar, "/zosmf/restjobs/jobs?owner=*&prefix=MVSMFCHK")
                    .timeout(Duration.ofSeconds(2))
                    .GET()
                    .build();
            HttpResponse<String> jobsResp = client.send(jobsReq, HttpResponse.BodyHandlers.ofString());
            return jobsResp.statusCode() >= 200 && jobsResp.statusCode() < 300;
        } catch (Exception ex) {
            return false;
        }
    }

    @Override
    public JobStatusResult submitJob(LparConfig lpar, String jobName, String formattedJcl) throws IOException {
        ensureConfigured(lpar);
        HttpRequest req = requestBuilder(lpar, "/zosmf/restjobs/jobs")
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "text/plain")
                .PUT(HttpRequest.BodyPublishers.ofString(formattedJcl, StandardCharsets.UTF_8))
                .build();

        HttpResponse<String> resp = send(lpar, req, "submit JCL to mvsMF");
        JsonNode node = parseJson(resp.body(), "submit JCL response");
        return mapJobNode(lpar.getId(), node, 0, Instant.now());
    }

    @Override
    public JobStatusResult submitDataset(LparConfig lpar, String jclDsn) throws IOException {
        ensureConfigured(lpar);
        if (isZosAgent(lpar)) {
            String payload = mapper.writeValueAsString(Map.of("jclDsn", jclDsn.trim()));
            HttpRequest req = requestBuilder(lpar, "/agent/jobs")
                    .timeout(Duration.ofSeconds(15))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(payload, StandardCharsets.UTF_8))
                    .build();
            HttpResponse<String> resp = send(lpar, req, "submit JCL dataset " + jclDsn + " to z/OS agent");
            JsonNode node = parseJson(resp.body(), "submit JCL dataset response");
            return mapJobNode(lpar.getId(), node, 0, Instant.now());
        }
        String fileRef = formatDatasetFileRef(jclDsn);
        String payload = mapper.writeValueAsString(Map.of("file", fileRef));
        HttpRequest req = requestBuilder(lpar, "/zosmf/restjobs/jobs")
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(payload, StandardCharsets.UTF_8))
                .build();

        HttpResponse<String> resp = send(lpar, req, "submit JCL dataset " + fileRef + " to mvsMF");
        JsonNode node = parseJson(resp.body(), "submit JCL dataset response");
        return mapJobNode(lpar.getId(), node, 0, Instant.now());
    }

    private static String formatDatasetFileRef(String jclDsn) {
        if (jclDsn == null || jclDsn.isBlank()) {
            throw new IllegalArgumentException("jclDsn must not be blank");
        }
        String trimmed = jclDsn.trim().toUpperCase(Locale.ROOT);
        if (trimmed.startsWith("//'")) {
            return trimmed;
        }
        if (trimmed.startsWith("'") && trimmed.endsWith("'") && trimmed.length() >= 2) {
            return "//" + trimmed;
        }
        if (trimmed.startsWith("//")) {
            trimmed = trimmed.substring(2);
        }
        return "//'" + trimmed + "'";
    }

    @Override
    public JobStatusResult getJobStatus(
            LparConfig lpar,
            String jobName,
            String jobId,
            int minPrtLine,
            int maxAllowedRc) throws IOException {
        ensureConfigured(lpar);
        boolean hasJobName = jobName != null && !jobName.isBlank();
        boolean hasJobId = jobId != null && !jobId.isBlank();

        if (isZosAgent(lpar) && hasJobId) {
            HttpRequest req = requestBuilder(lpar, "/agent/jobs/" + encode(jobId))
                    .timeout(Duration.ofSeconds(8))
                    .GET()
                    .build();
            HttpResponse<String> resp = send(lpar, req, "query job status from z/OS agent");
            JsonNode node = parseJson(resp.body(), "z/OS agent job status response");
            return mapJobNode(lpar.getId(), node, maxAllowedRc, null);
        }

        if (hasJobName && hasJobId) {
            String path = "/zosmf/restjobs/jobs/" + encode(jobName) + "/" + encode(jobId);
            HttpRequest req = requestBuilder(lpar, path)
                    .timeout(Duration.ofSeconds(8))
                    .GET()
                    .build();
            HttpResponse<String> resp = send(lpar, req, "query job status from mvsMF");
            JsonNode node = parseJson(resp.body(), "job status response");
            return mapJobNode(lpar.getId(), node, maxAllowedRc, null);
        }

        if (hasJobId) {
            List<JobStatusResult> all = listJobsInternal(lpar, "*", maxAllowedRc);
            for (JobStatusResult candidate : all) {
                if (jobId.equalsIgnoreCase(candidate.jobId())) {
                    return candidate;
                }
            }
            return new JobStatusResult(
                    lpar.getId(), BACKEND_NAME, null, "", jobId,
                    JobLifecycleState.UNKNOWN, null, false, null,
                    null, Instant.now(), "Job " + jobId + " not found in mvsMF spool", null);
        }

        List<JobStatusResult> matches = listJobsInternal(lpar, jobName, maxAllowedRc);
        if (matches.isEmpty()) {
            return new JobStatusResult(
                    lpar.getId(), BACKEND_NAME, null, jobName, null,
                    JobLifecycleState.UNKNOWN, null, false, null,
                    null, Instant.now(), "Job not found in mvsMF spool", null);
        }
        return matches.get(matches.size() - 1);
    }

    @Override
    public List<JobStatusResult> listJobs(LparConfig lpar, String prefix) throws IOException {
        ensureConfigured(lpar);
        return listJobsInternal(lpar, prefix, 0);
    }

    private List<JobStatusResult> listJobsInternal(LparConfig lpar, String prefix, int maxAllowedRc) throws IOException {
        String filter = (prefix == null || prefix.isBlank()) ? "*" : prefix.trim().toUpperCase(Locale.ROOT);
        String path = "/zosmf/restjobs/jobs?owner=*&prefix=" + encode(filter);
        HttpRequest req = requestBuilder(lpar, path)
                .timeout(Duration.ofSeconds(10))
                .GET()
                .build();
        HttpResponse<String> resp = send(lpar, req, "list jobs from mvsMF");
        JsonNode arr = parseJson(resp.body(), "job list response");
        List<JobStatusResult> jobs = new ArrayList<>();
        if (arr.isArray()) {
            for (JsonNode item : arr) {
                jobs.add(mapJobNode(lpar.getId(), item, maxAllowedRc, null));
            }
        }
        return jobs;
    }

    @Override
    public String fetchJobOutput(LparConfig lpar, String jobName, String jobId, int minPrtLine) throws IOException {
        ensureConfigured(lpar);
        if (isZosAgent(lpar)) {
            return "";
        }
        String resolvedJobName = jobName;
        String resolvedJobId = jobId;
        if (resolvedJobId == null || resolvedJobId.isBlank() || resolvedJobName == null || resolvedJobName.isBlank()) {
            JobStatusResult latest = getJobStatus(lpar, jobName, jobId, minPrtLine, 0);
            resolvedJobName = latest.jobName();
            resolvedJobId = latest.jobId();
        }
        if (resolvedJobId == null || resolvedJobId.isBlank() || resolvedJobName == null || resolvedJobName.isBlank()) {
            return "No jobId found for " + (jobName != null && !jobName.isBlank() ? jobName : jobId)
                    + " on LPAR " + lpar.getId();
        }

        String filesPath = "/zosmf/restjobs/jobs/" + encode(resolvedJobName) + "/" + encode(resolvedJobId) + "/files";
        HttpRequest filesReq = requestBuilder(lpar, filesPath)
                .timeout(Duration.ofSeconds(10))
                .GET()
                .build();
        HttpResponse<String> filesResp = send(lpar, filesReq, "list spool files from mvsMF");
        JsonNode filesNode = parseJson(filesResp.body(), "spool files response");

        if (!filesNode.isArray() || filesNode.isEmpty()) {
            return "No spool files returned for " + jobName + "(" + resolvedJobId + ")";
        }

        StringBuilder combined = new StringBuilder();
        for (JsonNode file : filesNode) {
            String ddName = text(file, "ddname", "SPOOL");
            String stepName = text(file, "stepname", "");
            String fileId = file.path("id").asString("");
            if (fileId.isBlank()) {
                continue;
            }
            String recPath = filesPath + "/" + encode(fileId) + "/records";
            HttpRequest recReq = requestBuilder(lpar, recPath)
                    .timeout(Duration.ofSeconds(10))
                    .GET()
                    .build();
            HttpResponse<String> recResp = send(lpar, recReq, "read spool records from mvsMF");
            combined.append("=== DD: ").append(ddName);
            if (!stepName.isBlank()) {
                combined.append(" (STEP: ").append(stepName).append(")");
            }
            combined.append(" ===\n");
            combined.append(extractRecordsText(recResp.body())).append("\n");
        }
        return combined.toString().trim();
    }

    @Override
    public JobStatusResult cancelJob(LparConfig lpar, String jobName, String jobId) throws IOException {
        ensureConfigured(lpar);
        if (jobId == null || jobId.isBlank()) {
            throw new IllegalArgumentException("jobId is required to cancel a job via mvsMF");
        }
        String path = "/zosmf/restjobs/jobs/" + encode(jobName) + "/" + encode(jobId);
        String body = mapper.writeValueAsString(Map.of("request", "cancel", "version", "2.0"));
        HttpRequest req = requestBuilder(lpar, path)
                .timeout(Duration.ofSeconds(8))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                .build();
        send(lpar, req, "cancel job in mvsMF");
        return new JobStatusResult(
                lpar.getId(), BACKEND_NAME, null, jobName, jobId,
                JobLifecycleState.CANCELLED, "CANCELLED", false, "CANCELLED",
                null, Instant.now(), "Cancel requested via mvsMF", null);
    }

    private JobStatusResult mapJobNode(String lparId, JsonNode node, int maxAllowedRc, Instant submittedAt) {
        String jobName = text(node, "jobname", "");
        String jobId = text(node, "jobid", "");
        String rawStatus = text(node, "status", "UNKNOWN").toUpperCase(Locale.ROOT);
        String retcode = text(node, "retcode", null);

        JobLifecycleState state = JobLifecycleState.UNKNOWN;
        boolean success = false;
        String failureCode = null;
        String summary = "Status=" + rawStatus + (retcode != null ? ", retcode=" + retcode : "");

        switch (rawStatus) {
            case "INPUT" -> state = JobLifecycleState.INPUT;
            case "ACTIVE" -> state = JobLifecycleState.ACTIVE;
            case "OUTPUT" -> {
                if (retcode == null || retcode.isBlank()) {
                    state = JobLifecycleState.SUCCEEDED;
                    success = true;
                } else {
                    String rcUpper = retcode.toUpperCase(Locale.ROOT).trim();
                    if (rcUpper.contains("JCL ERROR")) {
                        state = JobLifecycleState.FAILED;
                        failureCode = "JCL_ERROR";
                    } else if (rcUpper.contains("ABEND")) {
                        state = JobLifecycleState.FAILED;
                        failureCode = "ABEND";
                    } else if (rcUpper.contains("CANCEL")) {
                        state = JobLifecycleState.CANCELLED;
                        failureCode = "CANCELLED";
                    } else {
                        Matcher m = CC_PATTERN.matcher(rcUpper);
                        if (m.find()) {
                            int rc = Integer.parseInt(m.group(1));
                            if (rc > maxAllowedRc) {
                                state = JobLifecycleState.FAILED;
                                failureCode = "MAINFRAME_RC_NONZERO";
                            } else {
                                state = JobLifecycleState.SUCCEEDED;
                                success = true;
                            }
                        } else if ("0".equals(rcUpper) || "0000".equals(rcUpper)) {
                            state = JobLifecycleState.SUCCEEDED;
                            success = true;
                        } else {
                            state = JobLifecycleState.FAILED;
                            failureCode = "MAINFRAME_ERROR";
                        }
                    }
                }
            }
            default -> {
                if (jobId != null && !jobId.isBlank()) {
                    state = JobLifecycleState.SUBMITTED;
                }
            }
        }

        return new JobStatusResult(
                lparId,
                BACKEND_NAME,
                null,
                jobName,
                jobId,
                state,
                retcode,
                success,
                failureCode,
                submittedAt,
                Instant.now(),
                summary,
                null);
    }

    private String extractRecordsText(String body) {
        if (body == null) {
            return "";
        }
        String trimmed = body.trim();
        if (trimmed.startsWith("{") || trimmed.startsWith("[")) {
            try {
                JsonNode root = mapper.readTree(trimmed);
                JsonNode items = root.isArray() ? root : root.path("items");
                if (items.isArray()) {
                    StringBuilder sb = new StringBuilder();
                    for (JsonNode item : items) {
                        if (item.isString()) {
                            sb.append(item.asString()).append("\n");
                        } else {
                            sb.append(item.path("record").asString(item.toString())).append("\n");
                        }
                    }
                    return sb.toString();
                }
            } catch (Exception ignored) {
                // Fall back to raw text
            }
        }
        return body;
    }

    private HttpRequest.Builder requestBuilder(LparConfig lpar, String path) {
        String base = lpar.getMvsmfUrl().replaceAll("/+$", "");
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create(base + path))
                .header("X-CSRF-ZOSMF-HEADER", "true");
        if (!"MTLS".equalsIgnoreCase(lpar.getMvsmfAuthMode())
                && lpar.getMvsmfUser() != null && !lpar.getMvsmfUser().isBlank()) {
            String creds = lpar.getMvsmfUser() + ":" + (lpar.getMvsmfPassword() != null ? lpar.getMvsmfPassword() : "");
            String auth = "Basic " + Base64.getEncoder().encodeToString(creds.getBytes(StandardCharsets.UTF_8));
            builder.header("Authorization", auth);
        }
        return builder;
    }

    private HttpResponse<String> send(HttpRequest req, String action) throws IOException {
        return send(null, req, action);
    }

    private HttpResponse<String> send(LparConfig lpar, HttpRequest req, String action) throws IOException {
        try {
            HttpClient client = clientFor(lpar);
            HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
                throw new IOException("Failed to " + action + " (HTTP " + resp.statusCode() + "): " + resp.body());
            }
            return resp;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while trying to " + action, ex);
        }
    }

    private JsonNode parseJson(String body, String label) throws IOException {
        try {
            return mapper.readTree(body);
        } catch (Exception ex) {
            throw new IOException("Invalid JSON in " + label + ": " + ex.getMessage(), ex);
        }
    }

    private static void ensureConfigured(LparConfig lpar) throws IOException {
        if (lpar.getMvsmfUrl() == null || lpar.getMvsmfUrl().isBlank()) {
            throw new IOException("mvsmfUrl is not configured for LPAR " + lpar.getId());
        }
    }

    private static String text(JsonNode node, String field, String fallback) {
        JsonNode child = node.path(field);
        return child.isMissingNode() || child.isNull() ? fallback : child.asString(fallback);
    }

    private HttpClient clientFor(LparConfig lpar) throws IOException {
        if (lpar == null || (isBlank(lpar.getMvsmfKeystorePath()) && isBlank(lpar.getMvsmfTruststorePath()))) {
            return httpClient;
        }
        String cacheKey = String.join("|",
                String.valueOf(lpar.getId()),
                String.valueOf(lpar.getMvsmfKeystorePath()),
                String.valueOf(lpar.getMvsmfKeystoreType()),
                String.valueOf(lpar.getMvsmfTruststorePath()),
                String.valueOf(lpar.getMvsmfTruststoreType()));
        HttpClient cached = tlsClients.get(cacheKey);
        if (cached != null) {
            return cached;
        }
        SSLContext sslContext = buildSslContext(lpar);
        HttpClient created = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(3))
                .sslContext(sslContext)
                .build();
        HttpClient existing = tlsClients.putIfAbsent(cacheKey, created);
        return existing != null ? existing : created;
    }

    private static SSLContext buildSslContext(LparConfig lpar) throws IOException {
        try {
            KeyManager[] keyManagers = null;
            if (!isBlank(lpar.getMvsmfKeystorePath())) {
                String ksType = isBlank(lpar.getMvsmfKeystoreType()) ? "PKCS12" : lpar.getMvsmfKeystoreType();
                char[] ksPass = lpar.getMvsmfKeystorePassword() != null
                        ? lpar.getMvsmfKeystorePassword().toCharArray()
                        : new char[0];
                KeyStore ks = KeyStore.getInstance(ksType);
                try (InputStream in = Files.newInputStream(Path.of(lpar.getMvsmfKeystorePath()))) {
                    ks.load(in, ksPass);
                }
                KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
                kmf.init(ks, ksPass);
                keyManagers = kmf.getKeyManagers();
            }

            TrustManager[] trustManagers = null;
            if (!isBlank(lpar.getMvsmfTruststorePath())) {
                String tsType = isBlank(lpar.getMvsmfTruststoreType()) ? "PKCS12" : lpar.getMvsmfTruststoreType();
                char[] tsPass = lpar.getMvsmfTruststorePassword() != null
                        ? lpar.getMvsmfTruststorePassword().toCharArray()
                        : new char[0];
                KeyStore ts = KeyStore.getInstance(tsType);
                try (InputStream in = Files.newInputStream(Path.of(lpar.getMvsmfTruststorePath()))) {
                    ts.load(in, tsPass);
                }
                TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                tmf.init(ts);
                trustManagers = tmf.getTrustManagers();
            }

            SSLContext ctx = SSLContext.getInstance("TLS");
            ctx.init(keyManagers, trustManagers, new SecureRandom());
            return ctx;
        } catch (Exception ex) {
            throw new IOException("Failed to initialize mTLS SSLContext for LPAR " + lpar.getId() + ": " + ex.getMessage(), ex);
        }
    }

    private static boolean isZosAgent(LparConfig lpar) {
        return lpar != null && "ZOS_AGENT".equalsIgnoreCase(lpar.getMvsmfAuthMode());
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }

    private static String encode(String val) {
        return URLEncoder.encode(val == null ? "" : val, StandardCharsets.UTF_8);
    }
}

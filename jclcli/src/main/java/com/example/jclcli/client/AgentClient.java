package com.example.jclcli.client;

import com.example.jclcli.model.ExecutionRequest;
import com.example.jclcli.model.JobTarget;
import com.example.jclcli.model.LparConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import javax.net.ssl.SSLContext;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class AgentClient {

    private static final Logger log = LoggerFactory.getLogger(AgentClient.class);

    private final ObjectMapper mapper;
    private final VaultCertificateClient vaultClient;
    private record CachedClient(HttpClient client, long expires) {}
    private final ConcurrentHashMap<String, CachedClient> clientCache = new ConcurrentHashMap<>();

    public AgentClient(ObjectMapper mapper, VaultCertificateClient vaultClient) {
        this.mapper = mapper;
        this.vaultClient = vaultClient;
    }

    public static final class AgentResponseException extends IOException {
        public final int status;
        public AgentResponseException(int status) {
            super("Agent returned HTTP " + status);
            this.status = status;
        }
    }

    public void submitJob(LparConnection lpar, JobTarget target, ExecutionRequest request) throws IOException {
        if (isBlank(lpar.agentUrl())) {
            throw new IOException("agent_url is missing in PostgreSQL lpar_connection for LPAR " + lpar.lparId());
        }
        if (isBlank(target.jclDsn())) {
            throw new IOException("jcl_dsn is missing in PostgreSQL target_configuration for target " + target.targetRef());
        }
        if (!"MTLS".equalsIgnoreCase(lpar.authMode())) {
            throw new IOException("Unsupported auth_mode=" + lpar.authMode() + " for LPAR " + lpar.lparId() + "; expected MTLS");
        }

        String baseUrl = lpar.agentUrl().replaceAll("/+$", "");
        String agentType = lpar.agentType() != null ? lpar.agentType().trim().toUpperCase(Locale.ROOT) : "";

        URI endpoint = URI.create(baseUrl);
        if (!"https".equalsIgnoreCase(endpoint.getScheme()) || endpoint.getHost() == null
                || endpoint.getUserInfo() != null || endpoint.getQuery() != null || endpoint.getFragment() != null
                || !endpoint.getPath().isEmpty()
                || !java.util.Set.of("HERCULES_AGENT", "ZOS_AGENT").contains(agentType)) {
            throw new IOException("Invalid agent endpoint or type");
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("jclDsn", target.jclDsn().trim());
        body.put("lparId", lpar.lparId());
        body.put("sid", lpar.sid());
        body.put("agentType", agentType);
        body.put("submissionDeadlineAt", request.submissionDeadlineAt().toString());
        body.put("jobDefinitionVersion", target.jobDefinitionVersion());
        body.put("systemRef", target.systemRef());
        body.put("maxAllowedRc", target.maxAllowedRc());
        body.put("eventId", request.eventId());
        body.put("tenantId", request.tenantId());
        body.put("applicationId", request.applicationId());
        body.put("workflowRunId", request.workflowRunId());
        body.put("nodeId", request.nodeId());
        body.put("jobRunId", request.jobRunId());
        body.put("attemptId", request.attemptId());
        body.put("targetRef", target.targetRef());
        body.put("targetVersion", target.targetVersion());
        body.put("correlationId", request.correlationId());
        if (request.parameters() != null) {
            body.put("parameters", request.parameters());
        }
        String json = mapper.writeValueAsString(body);
        HttpRequest httpRequest = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + "/agent/jobs"))
                .timeout(Duration.ofMillis(Math.max(1000, lpar.requestTimeoutMs())))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8))
                .build();

        try {
            HttpClient client = clientFor(lpar);
            if (!java.time.Instant.now().isBefore(request.submissionDeadlineAt())) {
                throw new IllegalArgumentException("Expired during credential lookup");
            }
            HttpResponse<Void> response = client.send(httpRequest, HttpResponse.BodyHandlers.discarding());
            if (response.statusCode() != 202) {
                throw new AgentResponseException(response.statusCode());
            }
            log.info("Submitted job over mTLS attemptId={} target={}:v{} dsn={} to LPAR {} (HTTP {})",
                    request.attemptId(), target.targetRef(), target.targetVersion(),
                    target.jclDsn(), lpar.lparId(), response.statusCode());
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while submitting job attemptId=" + request.attemptId(), ex);
        }
    }

    private HttpClient clientFor(LparConnection lpar) throws IOException {
        int connectMs = Math.max(1000, lpar.connectTimeoutMs());
        String key = String.join("|",
                lpar.lparId(),
                String.valueOf(connectMs),
                String.valueOf(lpar.clientCertRef()),
                String.valueOf(lpar.caTrustRef()));
        try {
            return clientCache.compute(key, (ignored, cached) -> {
                if (cached != null && System.nanoTime() - cached.expires() < 0) return cached;
                try {
                    SSLContext context = vaultClient.buildMtlsContext(lpar.clientCertRef(), lpar.caTrustRef());
                    HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(connectMs))
                            .sslContext(context).build();
                    return new CachedClient(client, System.nanoTime() + Duration.ofMinutes(5).toNanos());
                } catch (IOException ex) {
                    throw new java.io.UncheckedIOException(ex);
                }
            }).client();
        } catch (java.io.UncheckedIOException ex) {
            throw ex.getCause();
        }
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}

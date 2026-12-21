package com.example.jclcli.client;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.Base64;

@Component
public class VaultCertificateClient {

    private final String vaultAddr;
    private final String vaultToken;
    private final ObjectMapper mapper;
    private final HttpClient vaultHttp = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    public VaultCertificateClient(
            @Value("${connector.vault.addr}") String vaultAddr,
            @Value("${connector.vault.token}") String vaultToken,
            ObjectMapper mapper) {
        this.vaultAddr = vaultAddr != null ? vaultAddr.replaceAll("/+$", "") : "";
        this.vaultToken = vaultToken != null ? vaultToken : "";
        this.mapper = mapper;
    }

    public SSLContext buildMtlsContext(String clientCertRef, String caTrustRef) throws IOException {
        JsonNode clientSecret = fetchSecret(clientCertRef);
        JsonNode trustSecret = caTrustRef.equals(clientCertRef) ? clientSecret : fetchSecret(caTrustRef);

        try {
            KeyManager[] keyManagers = loadKeyManagers(clientSecret);
            TrustManager[] trustManagers = loadTrustManagers(trustSecret);
            SSLContext ctx = SSLContext.getInstance("TLS");
            ctx.init(keyManagers, trustManagers, new SecureRandom());
            return ctx;
        } catch (Exception ex) {
            throw new IOException("Failed to build mTLS SSLContext from Vault refs: " + ex.getMessage(), ex);
        }
    }

    private JsonNode fetchSecret(String vaultRef) throws IOException {
        if (vaultAddr.isBlank() || vaultToken.isBlank()) {
            throw new IOException("VAULT_ADDR and VAULT_TOKEN must be configured for mTLS");
        }
        if (!"https".equalsIgnoreCase(URI.create(vaultAddr).getScheme())
                && !("true".equals(System.getenv("ALLOW_HTTP_VAULT")) && vaultAddr.startsWith("http://"))) {
            throw new IOException("Vault HTTPS required");
        }
        String path = normalizeVaultPath(vaultRef);
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(vaultAddr + "/v1/" + path))
                .timeout(Duration.ofSeconds(10))
                .header("X-Vault-Token", vaultToken)
                .GET()
                .build();

        try {
            HttpResponse<String> resp = vaultHttp.send(req, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() != 200) {
                throw new IOException("Vault returned HTTP " + resp.statusCode() + " for ref=" + vaultRef);
            }
            JsonNode root = mapper.readTree(resp.body());
            JsonNode data = root.path("data").path("data");
            if (data.isMissingNode() || data.isNull()) {
                throw new IOException("Vault response missing data.data for ref=" + vaultRef);
            }
            return data;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted fetching Vault secret " + vaultRef, ex);
        }
    }

    private static KeyManager[] loadKeyManagers(JsonNode secret) throws Exception {
        byte[] ksBytes = Base64.getDecoder().decode(requiredText(secret, "keystore_b64"));
        String ksType = requiredText(secret, "keystore_type");
        char[] ksPass = requiredText(secret, "keystore_password").toCharArray();
        KeyStore ks = KeyStore.getInstance(ksType);
        ks.load(new ByteArrayInputStream(ksBytes), ksPass);
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(ks, ksPass);
        return kmf.getKeyManagers();
    }

    private static TrustManager[] loadTrustManagers(JsonNode secret) throws Exception {
        byte[] tsBytes = Base64.getDecoder().decode(requiredText(secret, "truststore_b64"));
        String tsType = requiredText(secret, "truststore_type");
        char[] tsPass = requiredText(secret, "truststore_password").toCharArray();
        KeyStore ts = KeyStore.getInstance(tsType);
        ts.load(new ByteArrayInputStream(tsBytes), tsPass);
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(ts);
        return tmf.getTrustManagers();
    }

    private static String normalizeVaultPath(String ref) throws IOException {
        if (ref == null || ref.isBlank()) {
            throw new IOException("Vault certificate reference is blank");
        }
        String s = ref.trim();
        if (s.startsWith("vault://")) {
            s = s.substring("vault://".length());
        }
        return s.replaceAll("^/+", "");
    }

    private static String requiredText(JsonNode node, String field) throws IOException {
        JsonNode child = node.get(field);
        if (child == null || child.isNull() || child.asString().isBlank()) {
            throw new IOException("Vault secret missing required field: " + field);
        }
        return child.asString();
    }
}

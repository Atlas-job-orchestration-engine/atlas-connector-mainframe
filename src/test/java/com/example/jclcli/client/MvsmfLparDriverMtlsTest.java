package com.example.jclcli.client;

import com.example.jclcli.config.MainframeProperties.LparConfig;
import com.example.jclcli.model.JobStatusResult;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.ObjectMapper;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MvsmfLparDriverMtlsTest {

    @TempDir
    Path tempDir;

    @Test
    void submitDatasetUsesMtlsClientCertificateWithoutBasicAuth() throws Exception {
        Path serverKsPath = tempDir.resolve("server.p12");
        Path clientKsPath = tempDir.resolve("client.p12");
        Path trustKsPath = tempDir.resolve("trust.p12");
        char[] pass = "changeit".toCharArray();

        runKeytool("-genkeypair", "-alias", "server", "-keyalg", "RSA", "-keysize", "2048",
                "-dname", "CN=localhost", "-ext", "SAN=DNS:localhost,IP:127.0.0.1",
                "-storetype", "PKCS12", "-keystore", serverKsPath.toString(), "-storepass", "changeit");
        runKeytool("-genkeypair", "-alias", "client", "-keyalg", "RSA", "-keysize", "2048",
                "-dname", "CN=atlas-connector",
                "-storetype", "PKCS12", "-keystore", clientKsPath.toString(), "-storepass", "changeit");

        Path serverCer = tempDir.resolve("server.cer");
        Path clientCer = tempDir.resolve("client.cer");
        runKeytool("-exportcert", "-alias", "server", "-keystore", serverKsPath.toString(),
                "-storepass", "changeit", "-file", serverCer.toString());
        runKeytool("-exportcert", "-alias", "client", "-keystore", clientKsPath.toString(),
                "-storepass", "changeit", "-file", clientCer.toString());

        runKeytool("-importcert", "-noprompt", "-alias", "server", "-file", serverCer.toString(),
                "-storetype", "PKCS12", "-keystore", trustKsPath.toString(), "-storepass", "changeit");
        runKeytool("-importcert", "-noprompt", "-alias", "client", "-file", clientCer.toString(),
                "-storetype", "PKCS12", "-keystore", trustKsPath.toString(), "-storepass", "changeit");

        KeyStore serverKs = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(serverKsPath)) {
            serverKs.load(in, pass);
        }
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(serverKs, pass);

        KeyStore trustKs = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(trustKsPath)) {
            trustKs.load(in, pass);
        }
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(trustKs);

        SSLContext serverCtx = SSLContext.getInstance("TLS");
        serverCtx.init(kmf.getKeyManagers(), tmf.getTrustManagers(), null);

        AtomicReference<String> seenAuthHeader = new AtomicReference<>("UNSET");
        AtomicReference<String> seenBody = new AtomicReference<>();

        HttpsServer server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(serverCtx) {
            @Override
            public void configure(HttpsParameters params) {
                var sslParams = getSSLContext().getDefaultSSLParameters();
                sslParams.setNeedClientAuth(true);
                params.setSSLParameters(sslParams);
            }
        });
        server.createContext("/zosmf/restjobs/jobs", exchange -> {
            seenAuthHeader.set(exchange.getRequestHeaders().getFirst("Authorization"));
            seenBody.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            byte[] resp = """
                    {"subsystem":"JES2","jobname":"COBOLJOB","jobid":"JOB00099","status":"ACTIVE"}
                    """.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, resp.length);
            exchange.getResponseBody().write(resp);
            exchange.close();
        });
        server.start();

        try {
            LparConfig lpar = new LparConfig();
            lpar.setId("prod");
            lpar.setMvsmfUrl("https://127.0.0.1:" + server.getAddress().getPort());
            lpar.setMvsmfAuthMode("MTLS");
            lpar.setMvsmfUser("");
            lpar.setMvsmfPassword("");
            lpar.setMvsmfKeystorePath(clientKsPath.toString());
            lpar.setMvsmfKeystorePassword("changeit");
            lpar.setMvsmfTruststorePath(trustKsPath.toString());
            lpar.setMvsmfTruststorePassword("changeit");

            MvsmfLparDriver driver = new MvsmfLparDriver(new ObjectMapper());
            JobStatusResult result = driver.submitDataset(lpar, "HERC01.TEST.CNTL(HELLO)");

            assertNull(seenAuthHeader.get(), "mTLS mode must not send Basic Authorization header");
            assertTrue(seenBody.get().contains("//'HERC01.TEST.CNTL(HELLO)'"));
            assertEquals("COBOLJOB", result.jobName());
            assertEquals("JOB00099", result.jobId());
        } finally {
            server.stop(0);
        }
    }

    private static void runKeytool(String... args) throws Exception {
        String[] cmd = new String[args.length + 1];
        cmd[0] = Path.of(System.getProperty("java.home"), "bin", "keytool").toString();
        System.arraycopy(args, 0, cmd, 1, args.length);
        Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        int code = p.waitFor();
        if (code != 0) {
            throw new IllegalStateException("keytool failed (" + code + "): " + out);
        }
    }
}

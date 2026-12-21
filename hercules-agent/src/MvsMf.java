import com.fasterxml.jackson.databind.JsonNode;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.Collections;

/** Read-only member inspection and server-side submission by dataset reference. */
final class MvsMf {
    private final String base;
    private final String authorization;

    MvsMf(String url, String user, String password) {
        URI endpoint = URI.create(url);
        if (endpoint.getHost() == null || endpoint.getUserInfo() != null
                || endpoint.getQuery() != null || endpoint.getFragment() != null
                || !endpoint.getPath().matches("/?")
                || !("https".equals(endpoint.getScheme()) ||
                    ("http".equals(endpoint.getScheme()) && "127.0.0.1".equals(endpoint.getHost()))))
            throw new IllegalArgumentException("Use HTTPS or local http://127.0.0.1 for mvsMF");
        base = url.replaceFirst("/$", "") + "/zosmf";
        authorization = "Basic " + Base64.getEncoder().encodeToString(
                (user + ":" + password).getBytes(StandardCharsets.UTF_8));
    }

    private HttpURLConnection open(String path) throws IOException {
        HttpURLConnection c = (HttpURLConnection) new URL(base + path).openConnection(Proxy.NO_PROXY);
        c.setInstanceFollowRedirects(false);
        c.setConnectTimeout(1500);
        c.setReadTimeout(4500);
        c.setUseCaches(false);
        c.setRequestProperty("Authorization", authorization);
        c.setRequestProperty("X-CSRF-ZOSMF-HEADER", "true");
        return c;
    }

    boolean available() {
        try {
            HttpURLConnection c = open("/info");
            try { return c.getResponseCode() == 200; }
            finally { c.disconnect(); }
        } catch (IOException unavailable) { return false; }
    }

    String readMember(String dsn) throws IOException {
        HttpURLConnection c = open("/restfiles/ds/" + JclMember.normalize(dsn).replace("#", "%23"));
        try {
            c.setRequestProperty("X-IBM-Data-Type", "text");
            int status = c.getResponseCode();
            if (status == 404) return null;
            if (status != 200) throw new IOException("mvsMF member read HTTP " + status);
            return HerculesLparAgent.readAll(c.getInputStream());
        } finally { c.disconnect(); }
    }

    String submit(String dsn, String name, Instant deadline) throws IOException {
        byte[] body = Journal.JSON.writeValueAsBytes(Collections.singletonMap("file", JclMember.reference(dsn)));
        HttpURLConnection c = open("/restjobs/jobs");
        try {
            c.setRequestMethod("PUT");
            c.setRequestProperty("Content-Type", "application/json");
            c.setDoOutput(true);
            // Streaming prevents HttpURLConnection from replaying the submit on a broken connection.
            c.setFixedLengthStreamingMode(body.length);
            c.connect();
            if (!Instant.now().isBefore(deadline)) throw new IOException("Expired");
            try (OutputStream out = c.getOutputStream()) { out.write(body); }
            int status = c.getResponseCode();
            if (status != 200) throw new IOException("mvsMF submission HTTP " + status);
            JsonNode job = Journal.JSON.readTree(HerculesLparAgent.readAll(c.getInputStream()));
            String id = job.path("jobid").asText();
            if (!name.equals(job.path("jobname").asText()) || !id.matches("JOB[0-9]{1,7}"))
                throw new IOException("Invalid mvsMF receipt");
            return id;
        } finally { c.disconnect(); }
    }
}

package com.example.jclcli.config;

import com.example.jclcli.model.LparBackendMode;
import com.example.jclcli.model.LparWaitMode;
import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

@ConfigurationProperties(prefix = "mainframe")
public class MainframeProperties {

    private String defaultLpar = "prod";
    private String assignedLpar = "";
    private Path jclTemplatesDir = Path.of("mainframe/templates/jcl");
    private long defaultPollTimeoutMs = 30000L;
    private long defaultPollIntervalMs = 500L;
    private Map<String, LparConfig> lpars = new LinkedHashMap<>();

    // Legacy single-TK5 properties fallback (used only if mainframe.lpars is empty)
    @Value("${tk5.reader.host:127.0.0.1}")
    private String legacyReaderHost;

    @Value("${tk5.reader.port:3505}")
    private int legacyReaderPort;

    @Value("${tk5.jcl-dir:}")
    private String legacyJclDir;

    @Value("${tk5.prt-file:}")
    private String legacyPrtFile;

    @PostConstruct
    public void normalize() {
        if (lpars.isEmpty()) {
            LparConfig fallback = new LparConfig();
            fallback.setId(defaultLpar);
            fallback.setLparName(defaultLpar.toUpperCase());
            fallback.setSid("TK5 ");
            fallback.setMode(LparBackendMode.HERCULES_SOCKET);
            fallback.setReaderHost(legacyReaderHost);
            fallback.setReaderPort(legacyReaderPort);
            if (legacyJclDir != null && !legacyJclDir.isBlank()) {
                fallback.setJclDir(Path.of(legacyJclDir));
            }
            if (legacyPrtFile != null && !legacyPrtFile.isBlank()) {
                fallback.setPrtFile(Path.of(legacyPrtFile));
            }
            lpars.put(defaultLpar.toLowerCase(), fallback);
        } else {
            Map<String, LparConfig> normalized = new LinkedHashMap<>();
            for (Map.Entry<String, LparConfig> entry : lpars.entrySet()) {
                String key = entry.getKey().trim().toLowerCase();
                LparConfig cfg = entry.getValue();
                if (cfg.getId() == null || cfg.getId().isBlank()) {
                    cfg.setId(key);
                }
                if (cfg.getLparName() == null || cfg.getLparName().isBlank()) {
                    cfg.setLparName(key.toUpperCase());
                }
                normalized.put(key, cfg);
            }
            this.lpars = normalized;
        }
    }

    public String getDefaultLpar() {
        return defaultLpar;
    }

    public void setDefaultLpar(String defaultLpar) {
        this.defaultLpar = defaultLpar;
    }

    public String getAssignedLpar() {
        return assignedLpar;
    }

    public void setAssignedLpar(String assignedLpar) {
        this.assignedLpar = assignedLpar;
    }

    public Path getJclTemplatesDir() {
        return jclTemplatesDir;
    }

    public void setJclTemplatesDir(Path jclTemplatesDir) {
        this.jclTemplatesDir = jclTemplatesDir;
    }

    public long getDefaultPollTimeoutMs() {
        return defaultPollTimeoutMs;
    }

    public void setDefaultPollTimeoutMs(long defaultPollTimeoutMs) {
        this.defaultPollTimeoutMs = defaultPollTimeoutMs;
    }

    public long getDefaultPollIntervalMs() {
        return defaultPollIntervalMs;
    }

    public void setDefaultPollIntervalMs(long defaultPollIntervalMs) {
        this.defaultPollIntervalMs = defaultPollIntervalMs;
    }

    public Map<String, LparConfig> getLpars() {
        return lpars;
    }

    public void setLpars(Map<String, LparConfig> lpars) {
        this.lpars = lpars;
    }

    public static class LparConfig {
        private String id;
        private String lparName;
        private String sid;
        private String description = "";
        private LparBackendMode mode = LparBackendMode.AUTO;
        private LparWaitMode waitMode = LparWaitMode.POLL;
        private String readerHost = "127.0.0.1";
        private int readerPort = 3505;
        private String herculesHttpUrl;
        private String mvsmfUrl;
        private String mvsmfUser = "HERC01";
        private String mvsmfPassword = "CUL8TR";
        private Path jclDir;
        private Path prtFile;

        public String getId() {
            return id;
        }

        public void setId(String id) {
            this.id = id;
        }

        public String getLparName() {
            return lparName;
        }

        public void setLparName(String lparName) {
            this.lparName = lparName;
        }

        public String getSid() {
            return sid;
        }

        public void setSid(String sid) {
            this.sid = sid;
        }

        public String getDescription() {
            return description;
        }

        public void setDescription(String description) {
            this.description = description;
        }

        public LparBackendMode getMode() {
            return mode;
        }

        public void setMode(LparBackendMode mode) {
            this.mode = mode;
        }

        public LparWaitMode getWaitMode() {
            return waitMode;
        }

        public void setWaitMode(LparWaitMode waitMode) {
            this.waitMode = waitMode;
        }

        public String getReaderHost() {
            return readerHost;
        }

        public void setReaderHost(String readerHost) {
            this.readerHost = readerHost;
        }

        public int getReaderPort() {
            return readerPort;
        }

        public void setReaderPort(int readerPort) {
            this.readerPort = readerPort;
        }

        public String getHerculesHttpUrl() {
            return herculesHttpUrl;
        }

        public void setHerculesHttpUrl(String herculesHttpUrl) {
            this.herculesHttpUrl = herculesHttpUrl;
        }

        public String getMvsmfUrl() {
            return mvsmfUrl;
        }

        public void setMvsmfUrl(String mvsmfUrl) {
            this.mvsmfUrl = mvsmfUrl;
        }

        public String getMvsmfUser() {
            return mvsmfUser;
        }

        public void setMvsmfUser(String mvsmfUser) {
            this.mvsmfUser = mvsmfUser;
        }

        public String getMvsmfPassword() {
            return mvsmfPassword;
        }

        public void setMvsmfPassword(String mvsmfPassword) {
            this.mvsmfPassword = mvsmfPassword;
        }

        public Path getJclDir() {
            return jclDir;
        }

        public void setJclDir(Path jclDir) {
            this.jclDir = jclDir;
        }

        public Path getPrtFile() {
            return prtFile;
        }

        public void setPrtFile(Path prtFile) {
            this.prtFile = prtFile;
        }
    }
}

package com.example.jclcli.model;

import java.time.Instant;

public record LparHealthStatus(
        String lparId,
        String lparName,
        String sid,
        String description,
        LparBackendMode configuredMode,
        String activeBackend,
        boolean mvsmfReachable,
        boolean herculesHttpReachable,
        boolean readerReachable,
        String details,
        boolean pushAgentActive,
        Instant lastAgentHeartbeat
) {
    public LparHealthStatus(
            String lparId,
            String lparName,
            String sid,
            String description,
            LparBackendMode configuredMode,
            String activeBackend,
            boolean mvsmfReachable,
            boolean herculesHttpReachable,
            boolean readerReachable,
            String details) {
        this(lparId, lparName, sid, description, configuredMode, activeBackend,
                mvsmfReachable, herculesHttpReachable, readerReachable, details, false, null);
    }
}

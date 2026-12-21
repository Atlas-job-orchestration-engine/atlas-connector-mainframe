package com.example.jclcli.model;

public record LparConnection(
        String lparId,
        String lparName,
        String sid,
        String agentUrl,
        String agentType,
        String authMode,
        String clientCertRef,
        String caTrustRef,
        int connectTimeoutMs,
        int requestTimeoutMs) {
}

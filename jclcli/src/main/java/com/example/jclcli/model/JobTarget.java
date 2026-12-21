package com.example.jclcli.model;

public record JobTarget(
        String tenantId,
        String applicationId,
        String targetRef,
        int targetVersion,
        int jobDefinitionVersion,
        String lparId,
        String systemRef,
        String jclDsn,
        int maxAllowedRc) {
}

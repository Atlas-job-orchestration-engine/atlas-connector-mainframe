package com.example.jclcli.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.time.Instant;
import java.util.Map;

@JsonIgnoreProperties(ignoreUnknown = true)
public record ExecutionRequest(
        Integer schemaVersion,
        String eventId,
        String eventType,
        String connectorType,
        String jobType,
        Instant occurredAt,
        String tenantId,
        String applicationId,
        String workflowRunId,
        String nodeId,
        String jobRunId,
        String attemptId,
        Integer attemptNumber,
        String targetRef,
        Integer targetVersion,
        Integer jobDefinitionVersion,
        String correlationId,
        Map<String, Object> parameters,
        Instant submissionDeadlineAt) {
}

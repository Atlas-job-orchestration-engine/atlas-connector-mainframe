package com.example.jclcli.atlas.port;

import com.example.jclcli.atlas.contract.ExecutionStatus;

import java.time.Instant;
import java.util.UUID;

public record SubmissionIntent(
        UUID intentId,
        String tenantId,
        String applicationId,
        String workflowRunId,
        String nodeId,
        String jobRunId,
        String attemptId,
        int attemptNumber,
        String idempotencyKey,
        String targetRef,
        int targetVersion,
        String correlationId,
        String nativeExecutionId,
        ExecutionStatus executionStatus,
        String internalProcessingState,
        Instant startedAt
) {
}

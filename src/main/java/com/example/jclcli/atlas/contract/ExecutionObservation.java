package com.example.jclcli.atlas.contract;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.time.Instant;
import java.util.List;

/**
 * Outbound Atlas execution observation published on atlas.execution.observed.v1 (proposed contract v1.0).
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record ExecutionObservation(
        int schemaVersion,
        String eventId,
        String eventType,
        Instant occurredAt,
        String tenantId,
        String applicationId,
        String workflowRunId,
        String nodeId,
        String jobRunId,
        String attemptId,
        String connectorType,
        String targetRef,
        int targetVersion,
        String correlationId,
        String causationId,
        ObservationKind observationKind,
        ExecutionStatus executionStatus,
        String nativeExecutionId,
        String nativeStatus,
        Instant observedAt,
        long observationSequence,
        Evidence evidence,
        ExecutionTiming timing,
        BusinessOutcome businessOutcome,
        List<ExecutionMetric> metrics,
        ErrorDetail error
) {
}

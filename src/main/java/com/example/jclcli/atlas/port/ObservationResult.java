package com.example.jclcli.atlas.port;

import com.example.jclcli.atlas.contract.ErrorDetail;
import com.example.jclcli.atlas.contract.Evidence;
import com.example.jclcli.atlas.contract.ExecutionMetric;
import com.example.jclcli.atlas.contract.ExecutionStatus;
import com.example.jclcli.atlas.contract.ExecutionTiming;

import java.time.Instant;
import java.util.List;

public record ObservationResult(
        Outcome outcome,
        ExecutionStatus executionStatus,
        String nativeExecutionId,
        String nativeStatus,
        Instant observedAt,
        String nativeEventId,
        Long nativeSourceVersion,
        Evidence evidence,
        ExecutionTiming timing,
        List<ExecutionMetric> metrics,
        ErrorDetail error
) {
    public enum Outcome {
        OBSERVATION,
        NO_CHANGE,
        UNAVAILABLE,
        INVALID
    }
}

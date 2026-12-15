package com.example.jclcli.atlas.port;

import com.example.jclcli.atlas.contract.ErrorDetail;
import com.example.jclcli.atlas.contract.Evidence;
import com.example.jclcli.atlas.contract.ExecutionStatus;

import java.time.Instant;

public record ControlResult(
        Outcome outcome,
        ExecutionStatus observedStatus,
        String nativeExecutionId,
        String nativeStatus,
        Instant observedAt,
        Evidence evidence,
        ErrorDetail error
) {
    public enum Outcome {
        ACKNOWLEDGED,
        ALREADY_TERMINAL,
        UNSUPPORTED,
        REJECTED,
        FAILED_RETRYABLE
    }
}

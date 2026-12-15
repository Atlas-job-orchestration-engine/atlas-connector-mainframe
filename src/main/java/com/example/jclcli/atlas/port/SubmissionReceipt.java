package com.example.jclcli.atlas.port;

import com.example.jclcli.atlas.contract.ErrorDetail;
import com.example.jclcli.atlas.contract.Evidence;

import java.time.Instant;

public record SubmissionReceipt(
        Outcome outcome,
        String nativeExecutionId,
        String nativeStatus,
        Instant observedAt,
        Evidence evidence,
        ErrorDetail error
) {
    public enum Outcome {
        /** Confirmed acceptance with sufficient native execution identity. */
        ACKNOWLEDGED,
        /** Definitive pre-execution rejection (no native side effect). */
        REJECTED,
        /** Timeout, network failure, or ambiguous transport response where side effect cannot be ruled out. */
        UNCERTAIN
    }
}

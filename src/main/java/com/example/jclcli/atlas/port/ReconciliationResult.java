package com.example.jclcli.atlas.port;

import com.example.jclcli.atlas.contract.ErrorDetail;
import com.example.jclcli.atlas.contract.Evidence;
import com.example.jclcli.atlas.contract.ExecutionMetric;
import com.example.jclcli.atlas.contract.ExecutionStatus;
import com.example.jclcli.atlas.contract.ExecutionTiming;

import java.time.Instant;
import java.util.List;

public record ReconciliationResult(
        ExecutionStatus executionStatus,
        String nativeExecutionId,
        String nativeStatus,
        Instant observedAt,
        Evidence evidence,
        ExecutionTiming timing,
        List<ExecutionMetric> metrics,
        ErrorDetail error,
        boolean established
) {
}

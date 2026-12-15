package com.example.jclcli.atlas.port;

import com.example.jclcli.atlas.contract.ControlAction;

public record ControlRequest(
        String tenantId,
        String jobRunId,
        String attemptId,
        String targetRef,
        int targetVersion,
        String correlationId,
        ControlAction controlAction,
        String controlRequestId,
        String nativeExecutionId,
        String reason
) {
}

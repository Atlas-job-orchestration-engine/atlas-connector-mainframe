package com.example.jclcli.atlas.port;

import java.time.Instant;

public record NativeExecutionRef(
        String tenantId,
        String attemptId,
        String nativeExecutionId,
        Instant startedAt
) {
}

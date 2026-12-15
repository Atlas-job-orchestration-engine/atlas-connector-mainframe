package com.example.jclcli.atlas.port;

import java.time.Instant;

public record NativeEvent(
        String nativeExecutionId,
        String nativeEventId,
        Long nativeSourceVersion,
        String nativeStatus,
        Integer returnCode,
        String failureCode,
        String detail,
        Instant startedAt,
        Instant endedAt,
        Instant observedAt
) {
}

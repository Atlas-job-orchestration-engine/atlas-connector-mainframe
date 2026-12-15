package com.example.jclcli.atlas.contract;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.time.Instant;

@JsonIgnoreProperties(ignoreUnknown = true)
public record ExecutionTiming(
        Instant startedAt,
        Instant endedAt,
        Long executionDurationMs
) {
}

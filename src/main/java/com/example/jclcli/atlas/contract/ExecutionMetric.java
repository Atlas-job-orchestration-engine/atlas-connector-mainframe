package com.example.jclcli.atlas.contract;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.time.Instant;

@JsonIgnoreProperties(ignoreUnknown = true)
public record ExecutionMetric(
        String name,
        Number value,
        String unit,
        Instant observedAt,
        String source
) {
}

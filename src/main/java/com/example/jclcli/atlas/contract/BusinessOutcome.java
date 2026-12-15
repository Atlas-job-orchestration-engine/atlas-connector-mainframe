package com.example.jclcli.atlas.contract;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public record BusinessOutcome(
        String code
) {
    public static BusinessOutcome undetermined() {
        return new BusinessOutcome("UNDETERMINED");
    }
}

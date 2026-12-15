package com.example.jclcli.atlas.validation;

import com.example.jclcli.atlas.contract.TargetSnapshot;

public record RequestValidationResult(
        Status status,
        String errorCode,
        String reason,
        TargetSnapshot target
) {
    public enum Status {
        VALID,
        REJECTED,
        REGISTRY_UNAVAILABLE
    }

    public static RequestValidationResult valid(TargetSnapshot target) {
        return new RequestValidationResult(Status.VALID, null, null, target);
    }

    public static RequestValidationResult rejected(String errorCode, String reason) {
        return new RequestValidationResult(Status.REJECTED, errorCode, reason, null);
    }

    public static RequestValidationResult registryUnavailable(String reason) {
        return new RequestValidationResult(Status.REGISTRY_UNAVAILABLE, "REGISTRY_UNAVAILABLE", reason, null);
    }
}

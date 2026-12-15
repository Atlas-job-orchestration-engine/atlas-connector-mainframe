package com.example.jclcli.atlas.contract;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.List;
import java.util.Map;

/**
 * Immutable registered target version configuration supplied/governed by Atlas target registry.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record TargetSnapshot(
        int schemaVersion,
        String tenantId,
        String applicationId,
        String targetRef,
        int targetVersion,
        String connectorType,
        String jobType,
        int jobDefinitionVersion,
        String integrationStrategy,
        String credentialRef,
        Map<String, String> nativeConfig,
        String parameterSchemaRef,
        List<String> allowedParameters,
        List<String> requiredParameters,
        String observationPolicyRef,
        String exitCriteriaRef,
        boolean cancellationSupported,
        Integer maxParameterBytes
) {
}

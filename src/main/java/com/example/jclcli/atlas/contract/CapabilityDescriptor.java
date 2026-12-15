package com.example.jclcli.atlas.contract;

import java.util.List;
import java.util.Map;

/**
 * Machine-readable capability descriptor for the Atlas Mainframe Connector (Section 29).
 */
public record CapabilityDescriptor(
        String connectorType,
        String implementationVersion,
        List<Integer> supportedSchemaVersions,
        List<String> supportedJobTypes,
        List<String> supportedOperations,
        String nativeExecutionIdentityModel,
        Map<String, CapabilitySupport> capabilities,
        List<MetricDescriptor> availableMetrics,
        String parameterSchemaRef,
        String targetConfigurationSchemaRef,
        List<String> requiredEvidence,
        List<String> knownLimitations
) {
    public record MetricDescriptor(
            String name,
            String unit,
            String source,
            CapabilitySupport support,
            String description
    ) {
    }
}

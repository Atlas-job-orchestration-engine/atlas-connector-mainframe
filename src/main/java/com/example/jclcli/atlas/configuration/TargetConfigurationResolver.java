package com.example.jclcli.atlas.configuration;

import com.example.jclcli.atlas.contract.TargetSnapshot;

import java.util.Optional;

/**
 * Resolves exact immutable registered target versions supplied by Atlas target governance.
 */
public interface TargetConfigurationResolver {

    Optional<TargetSnapshot> resolve(String tenantId, String targetRef, int targetVersion)
            throws RegistryUnavailableException;

    final class RegistryUnavailableException extends RuntimeException {
        public RegistryUnavailableException(String message) {
            super(message);
        }
    }
}

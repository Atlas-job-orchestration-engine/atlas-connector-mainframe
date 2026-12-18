package com.example.jclcli.atlas.configuration;

import com.example.jclcli.atlas.contract.TargetSnapshot;
import com.example.jclcli.atlas.persistence.TargetConfigurationRepository;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Immutable version-exact target registry backed by PostgreSQL (target_configuration table).
 * Falls back to in-memory storage only when constructed without a JDBC repository in pure unit tests.
 */
@Component
public class ConfiguredTargetConfigurationResolver implements TargetConfigurationResolver {

    private final AtlasConnectorProperties properties;
    private final TargetConfigurationRepository repository;
    private final Map<String, TargetSnapshot> fallbackRegistry = new ConcurrentHashMap<>();

    @Autowired
    public ConfiguredTargetConfigurationResolver(
            AtlasConnectorProperties properties,
            TargetConfigurationRepository repository) {
        this.properties = properties;
        this.repository = repository;
        if (properties.getTargets() != null) {
            for (AtlasConnectorProperties.TargetRegistration reg : properties.getTargets()) {
                if (reg.getTenantId() != null && reg.getTargetRef() != null && reg.getTargetVersion() > 0) {
                    repository.upsert(reg.toSnapshot(), false);
                }
            }
        }
    }

    /**
     * Standalone constructor for pure unit tests without a database context.
     */
    public ConfiguredTargetConfigurationResolver(AtlasConnectorProperties properties) {
        this.properties = properties;
        this.repository = null;
        if (properties.getTargets() != null) {
            for (AtlasConnectorProperties.TargetRegistration reg : properties.getTargets()) {
                if (reg.getTenantId() != null && reg.getTargetRef() != null && reg.getTargetVersion() > 0) {
                    register(reg.toSnapshot());
                }
            }
        }
    }

    public void register(TargetSnapshot snapshot) {
        if (repository != null) {
            repository.upsert(snapshot, false);
        } else {
            fallbackRegistry.put(key(snapshot.tenantId(), snapshot.targetRef(), snapshot.targetVersion()), snapshot);
        }
    }

    public void clearDynamicAndReloadDefaults() {
        if (repository != null) {
            repository.deleteNonSeeded();
            if (properties.getTargets() != null) {
                for (AtlasConnectorProperties.TargetRegistration reg : properties.getTargets()) {
                    if (reg.getTenantId() != null && reg.getTargetRef() != null && reg.getTargetVersion() > 0) {
                        repository.upsert(reg.toSnapshot(), false);
                    }
                }
            }
        } else {
            fallbackRegistry.clear();
            if (properties.getTargets() != null) {
                for (AtlasConnectorProperties.TargetRegistration reg : properties.getTargets()) {
                    if (reg.getTenantId() != null && reg.getTargetRef() != null && reg.getTargetVersion() > 0) {
                        register(reg.toSnapshot());
                    }
                }
            }
        }
    }

    @Override
    public Optional<TargetSnapshot> resolve(String tenantId, String targetRef, int targetVersion)
            throws RegistryUnavailableException {
        if (!properties.getConnector().isRegistryAvailable()) {
            throw new RegistryUnavailableException("Atlas target configuration registry is temporarily unavailable");
        }
        if (tenantId == null || targetRef == null || targetVersion <= 0) {
            return Optional.empty();
        }
        if (repository != null) {
            return repository.findActiveSnapshot(tenantId.trim(), targetRef.trim(), targetVersion);
        }
        return Optional.ofNullable(fallbackRegistry.get(key(tenantId, targetRef, targetVersion)));
    }

    private static String key(String tenantId, String targetRef, int targetVersion) {
        return tenantId.trim() + "::" + targetRef.trim() + "::v" + targetVersion;
    }
}

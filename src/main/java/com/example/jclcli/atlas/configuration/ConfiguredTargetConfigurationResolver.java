package com.example.jclcli.atlas.configuration;

import com.example.jclcli.atlas.contract.TargetSnapshot;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Immutable version-exact target registry backed by approved connector configuration.
 * Never automatically substitutes a newer version when an older immutable version is requested.
 */
@Component
public class ConfiguredTargetConfigurationResolver implements TargetConfigurationResolver {

    private final AtlasConnectorProperties properties;
    private final Map<String, TargetSnapshot> registry = new ConcurrentHashMap<>();

    public ConfiguredTargetConfigurationResolver(AtlasConnectorProperties properties) {
        this.properties = properties;
        if (properties.getTargets() != null) {
            for (AtlasConnectorProperties.TargetRegistration reg : properties.getTargets()) {
                if (reg.getTenantId() != null && reg.getTargetRef() != null && reg.getTargetVersion() > 0) {
                    register(reg.toSnapshot());
                }
            }
        }
    }

    public void register(TargetSnapshot snapshot) {
        registry.put(key(snapshot.tenantId(), snapshot.targetRef(), snapshot.targetVersion()), snapshot);
    }

    public void clearDynamicAndReloadDefaults() {
        registry.clear();
        if (properties.getTargets() != null) {
            for (AtlasConnectorProperties.TargetRegistration reg : properties.getTargets()) {
                if (reg.getTenantId() != null && reg.getTargetRef() != null && reg.getTargetVersion() > 0) {
                    register(reg.toSnapshot());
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
        return Optional.ofNullable(registry.get(key(tenantId, targetRef, targetVersion)));
    }

    private static String key(String tenantId, String targetRef, int targetVersion) {
        return tenantId.trim() + "::" + targetRef.trim() + "::v" + targetVersion;
    }
}

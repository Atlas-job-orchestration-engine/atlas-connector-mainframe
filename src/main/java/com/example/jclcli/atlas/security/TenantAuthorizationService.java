package com.example.jclcli.atlas.security;

import com.example.jclcli.atlas.configuration.AtlasConnectorProperties;
import com.example.jclcli.atlas.contract.TargetSnapshot;
import org.springframework.stereotype.Service;

import java.util.Set;

/**
 * Enforces explicit tenant and target scope authorization rather than trusting payload tenantId alone.
 */
@Service
public class TenantAuthorizationService {

    private final AtlasConnectorProperties properties;

    public TenantAuthorizationService(AtlasConnectorProperties properties) {
        this.properties = properties;
    }

    public boolean isTenantAuthorized(String tenantId) {
        if (tenantId == null || tenantId.isBlank()) {
            return false;
        }
        Set<String> allowed = properties.getConnector().getAuthorizedTenants();
        return allowed != null && allowed.contains(tenantId.trim());
    }

    public boolean isTargetAuthorized(String tenantId, String applicationId, TargetSnapshot target) {
        if (!isTenantAuthorized(tenantId) || target == null) {
            return false;
        }
        if (!tenantId.equals(target.tenantId())) {
            return false;
        }
        if (target.applicationId() != null && !target.applicationId().isBlank()
                && !target.applicationId().equals(applicationId)) {
            return false;
        }
        return true;
    }
}

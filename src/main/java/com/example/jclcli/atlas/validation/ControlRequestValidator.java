package com.example.jclcli.atlas.validation;

import com.example.jclcli.atlas.configuration.AtlasConnectorProperties;
import com.example.jclcli.atlas.configuration.TargetConfigurationResolver;
import com.example.jclcli.atlas.configuration.TargetConfigurationResolver.RegistryUnavailableException;
import com.example.jclcli.atlas.contract.ControlAction;
import com.example.jclcli.atlas.contract.ExecutionControlRequest;
import com.example.jclcli.atlas.contract.TargetSnapshot;
import com.example.jclcli.atlas.security.PayloadRedactor;
import com.example.jclcli.atlas.security.TenantAuthorizationService;
import org.springframework.stereotype.Component;

import java.util.Optional;

@Component
public class ControlRequestValidator {

    private static final String EXPECTED_EVENT_TYPE = "EXECUTION_CONTROL_REQUESTED";

    private final AtlasConnectorProperties properties;
    private final TargetConfigurationResolver targetResolver;
    private final TenantAuthorizationService tenantAuth;

    public ControlRequestValidator(
            AtlasConnectorProperties properties,
            TargetConfigurationResolver targetResolver,
            TenantAuthorizationService tenantAuth) {
        this.properties = properties;
        this.targetResolver = targetResolver;
        this.tenantAuth = tenantAuth;
    }

    public RequestValidationResult validate(ExecutionControlRequest req, String kafkaKey) {
        if (req == null) {
            return RequestValidationResult.rejected("MALFORMED_CONTROL", "Control payload cannot be null");
        }
        int expectedSchema = properties.getConnector().getSchemaVersion();
        if (req.getSchemaVersion() == null || req.getSchemaVersion() != expectedSchema) {
            return RequestValidationResult.rejected("UNSUPPORTED_SCHEMA_VERSION",
                    "Unsupported schemaVersion: " + req.getSchemaVersion());
        }
        if (!EXPECTED_EVENT_TYPE.equals(req.getEventType())) {
            return RequestValidationResult.rejected("UNSUPPORTED_EVENT_TYPE",
                    "Unexpected eventType: " + req.getEventType());
        }
        String missing = checkRequiredFields(req);
        if (missing != null) {
            return RequestValidationResult.rejected("MISSING_REQUIRED_FIELD", "Missing or invalid field: " + missing);
        }
        if (!properties.getConnector().getType().equals(req.getConnectorType())) {
            return RequestValidationResult.rejected("UNSUPPORTED_CONNECTOR_TYPE",
                    "Unsupported connectorType: " + req.getConnectorType());
        }
        try {
            ControlAction.valueOf(req.getControlAction());
        } catch (IllegalArgumentException ex) {
            return RequestValidationResult.rejected("UNSUPPORTED_CONTROL_ACTION",
                    "Unsupported controlAction: " + req.getControlAction());
        }

        String expectedKey = req.getTenantId() + ":" + req.getJobRunId();
        if (kafkaKey == null || !expectedKey.equals(kafkaKey)) {
            return RequestValidationResult.rejected("KAFKA_KEY_MISMATCH",
                    "Kafka message key mismatch: expected '" + expectedKey + "', got '" + kafkaKey + "'");
        }
        if (!tenantAuth.isTenantAuthorized(req.getTenantId())) {
            return RequestValidationResult.rejected("UNAUTHORIZED_TENANT",
                    "Tenant '" + req.getTenantId() + "' is not authorized");
        }
        for (String extraKey : req.getAdditionalProperties().keySet()) {
            if (PayloadRedactor.isProhibitedExecutionKey(extraKey)) {
                return RequestValidationResult.rejected("PROHIBITED_EXECUTION_CONTENT",
                        "Prohibited field in control payload: " + extraKey);
            }
        }

        try {
            Optional<TargetSnapshot> resolved = targetResolver.resolve(
                    req.getTenantId(), req.getTargetRef(), req.getTargetVersion());
            if (resolved.isEmpty()) {
                return RequestValidationResult.rejected("UNKNOWN_OR_UNAUTHORIZED_TARGET",
                        "Target '" + req.getTargetRef() + "' v" + req.getTargetVersion() + " not found");
            }
            TargetSnapshot target = resolved.get();
            if (!tenantAuth.isTargetAuthorized(req.getTenantId(), req.getApplicationId(), target)) {
                return RequestValidationResult.rejected("UNAUTHORIZED_TARGET",
                        "Tenant/application not authorized for target");
            }
            return RequestValidationResult.valid(target);
        } catch (RegistryUnavailableException ex) {
            return RequestValidationResult.registryUnavailable(ex.getMessage());
        }
    }

    private static String checkRequiredFields(ExecutionControlRequest r) {
        if (isBlank(r.getEventId())) return "eventId";
        if (r.getOccurredAt() == null) return "occurredAt";
        if (isBlank(r.getTenantId())) return "tenantId";
        if (isBlank(r.getApplicationId())) return "applicationId";
        if (isBlank(r.getWorkflowRunId())) return "workflowRunId";
        if (isBlank(r.getNodeId())) return "nodeId";
        if (isBlank(r.getJobRunId())) return "jobRunId";
        if (isBlank(r.getAttemptId())) return "attemptId";
        if (isBlank(r.getConnectorType())) return "connectorType";
        if (isBlank(r.getTargetRef())) return "targetRef";
        if (r.getTargetVersion() == null || r.getTargetVersion() <= 0) return "targetVersion";
        if (isBlank(r.getCorrelationId())) return "correlationId";
        if (isBlank(r.getControlAction())) return "controlAction";
        if (isBlank(r.getControlRequestId())) return "controlRequestId";
        return null;
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}

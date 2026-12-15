package com.example.jclcli.atlas.validation;

import com.example.jclcli.atlas.configuration.AtlasConnectorProperties;
import com.example.jclcli.atlas.configuration.TargetConfigurationResolver;
import com.example.jclcli.atlas.configuration.TargetConfigurationResolver.RegistryUnavailableException;
import com.example.jclcli.atlas.contract.ExecutionRequest;
import com.example.jclcli.atlas.contract.TargetSnapshot;
import com.example.jclcli.atlas.security.PayloadRedactor;
import com.example.jclcli.atlas.security.TenantAuthorizationService;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.Map;
import java.util.Optional;

@Component
public class ExecutionRequestValidator {

    private static final String EXPECTED_EVENT_TYPE = "EXECUTION_REQUESTED";

    private final AtlasConnectorProperties properties;
    private final TargetConfigurationResolver targetResolver;
    private final TenantAuthorizationService tenantAuth;
    private final ObjectMapper mapper;
    private final Clock clock;

    public ExecutionRequestValidator(
            AtlasConnectorProperties properties,
            TargetConfigurationResolver targetResolver,
            TenantAuthorizationService tenantAuth,
            ObjectMapper mapper,
            Clock clock) {
        this.properties = properties;
        this.targetResolver = targetResolver;
        this.tenantAuth = tenantAuth;
        this.mapper = mapper;
        this.clock = clock;
    }

    public RequestValidationResult validate(ExecutionRequest req, String kafkaKey) {
        if (req == null) {
            return RequestValidationResult.rejected("MALFORMED_REQUEST", "Request payload cannot be null");
        }
        int expectedSchema = properties.getConnector().getSchemaVersion();
        if (req.getSchemaVersion() == null || req.getSchemaVersion() != expectedSchema) {
            return RequestValidationResult.rejected("UNSUPPORTED_SCHEMA_VERSION",
                    "Unsupported schemaVersion: " + req.getSchemaVersion() + ", expected " + expectedSchema);
        }
        if (!EXPECTED_EVENT_TYPE.equals(req.getEventType())) {
            return RequestValidationResult.rejected("UNSUPPORTED_EVENT_TYPE",
                    "Unexpected eventType: " + req.getEventType() + ", expected " + EXPECTED_EVENT_TYPE);
        }
        String missing = checkRequiredFields(req);
        if (missing != null) {
            return RequestValidationResult.rejected("MISSING_REQUIRED_FIELD", "Missing or invalid field: " + missing);
        }

        if (!properties.getConnector().getType().equals(req.getConnectorType())) {
            return RequestValidationResult.rejected("UNSUPPORTED_CONNECTOR_TYPE",
                    "Unsupported connectorType: " + req.getConnectorType());
        }
        if (!properties.getConnector().getJobType().equals(req.getJobType())) {
            return RequestValidationResult.rejected("UNSUPPORTED_JOB_TYPE",
                    "Unsupported jobType: " + req.getJobType());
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

        if (req.getSubmissionDeadlineAt().isBefore(clock.instant())) {
            return RequestValidationResult.rejected("SUBMISSION_DEADLINE_EXPIRED",
                    "Submission deadline expired at " + req.getSubmissionDeadlineAt());
        }

        for (String extraKey : req.getAdditionalProperties().keySet()) {
            if (PayloadRedactor.isProhibitedExecutionKey(extraKey)) {
                return RequestValidationResult.rejected("PROHIBITED_EXECUTION_CONTENT",
                        "Prohibited field in request payload: " + extraKey);
            }
        }

        TargetSnapshot target;
        try {
            Optional<TargetSnapshot> resolved = targetResolver.resolve(
                    req.getTenantId(), req.getTargetRef(), req.getTargetVersion());
            if (resolved.isEmpty()) {
                return RequestValidationResult.rejected("UNKNOWN_OR_UNAUTHORIZED_TARGET",
                        "Target '" + req.getTargetRef() + "' version " + req.getTargetVersion()
                                + " is not registered for tenant '" + req.getTenantId() + "'");
            }
            target = resolved.get();
        } catch (RegistryUnavailableException ex) {
            return RequestValidationResult.registryUnavailable(ex.getMessage());
        }

        if (!tenantAuth.isTargetAuthorized(req.getTenantId(), req.getApplicationId(), target)) {
            return RequestValidationResult.rejected("UNAUTHORIZED_TARGET",
                    "Tenant/application not authorized for target '" + req.getTargetRef() + "'");
        }
        if (!req.getJobType().equals(target.jobType()) || !req.getConnectorType().equals(target.connectorType())) {
            return RequestValidationResult.rejected("TARGET_TYPE_MISMATCH",
                    "Target does not match connector/job type");
        }
        if (req.getJobDefinitionVersion() != target.jobDefinitionVersion()) {
            return RequestValidationResult.rejected("JOB_DEFINITION_VERSION_MISMATCH",
                    "Expected jobDefinitionVersion " + target.jobDefinitionVersion()
                            + " for target version " + target.targetVersion()
                            + ", got " + req.getJobDefinitionVersion());
        }

        String paramErr = validateParameters(req.getParameters(), target);
        if (paramErr != null) {
            return RequestValidationResult.rejected("INVALID_PARAMETERS", paramErr);
        }

        return RequestValidationResult.valid(target);
    }

    private String checkRequiredFields(ExecutionRequest r) {
        if (isBlank(r.getEventId())) return "eventId";
        if (r.getOccurredAt() == null) return "occurredAt";
        if (isBlank(r.getTenantId())) return "tenantId";
        if (isBlank(r.getApplicationId())) return "applicationId";
        if (isBlank(r.getWorkflowRunId())) return "workflowRunId";
        if (isBlank(r.getNodeId())) return "nodeId";
        if (isBlank(r.getJobRunId())) return "jobRunId";
        if (isBlank(r.getAttemptId())) return "attemptId";
        if (r.getAttemptNumber() == null || r.getAttemptNumber() <= 0) return "attemptNumber";
        if (isBlank(r.getConnectorType())) return "connectorType";
        if (isBlank(r.getJobType())) return "jobType";
        if (isBlank(r.getTargetRef())) return "targetRef";
        if (r.getTargetVersion() == null || r.getTargetVersion() <= 0) return "targetVersion";
        if (r.getJobDefinitionVersion() == null || r.getJobDefinitionVersion() <= 0) return "jobDefinitionVersion";
        if (isBlank(r.getIdempotencyKey())) return "idempotencyKey";
        if (isBlank(r.getCorrelationId())) return "correlationId";
        if (isBlank(r.getEffectivePriority())) return "effectivePriority";
        if (r.getParameters() == null) return "parameters";
        if (r.getSubmissionDeadlineAt() == null) return "submissionDeadlineAt";
        return null;
    }

    private String validateParameters(Map<String, Object> params, TargetSnapshot target) {
        int maxBytes = target.maxParameterBytes() != null
                ? target.maxParameterBytes()
                : properties.getConnector().getMaxParametersBytes();
        try {
            byte[] encoded = mapper.writeValueAsString(params).getBytes(StandardCharsets.UTF_8);
            if (encoded.length > maxBytes) {
                return "Parameters size " + encoded.length + " exceeds limit " + maxBytes + " bytes";
            }
        } catch (Exception ex) {
            return "Parameters could not be serialized: " + ex.getMessage();
        }

        for (Map.Entry<String, Object> entry : params.entrySet()) {
            String key = entry.getKey();
            if (PayloadRedactor.isProhibitedExecutionKey(key)) {
                return "Prohibited parameter key: " + key;
            }
            Object val = entry.getValue();
            if (val != null && !(val instanceof String || val instanceof Number || val instanceof Boolean)) {
                return "Parameter '" + key + "' must be scalar string/number/boolean";
            }
            if (val instanceof String s && s.length() > 1024) {
                return "Parameter '" + key + "' exceeds max string length 1024";
            }
            if (target.allowedParameters() != null && !target.allowedParameters().isEmpty()
                    && !target.allowedParameters().contains(key)) {
                return "Parameter '" + key + "' is not in allowedParameters for target '" + target.targetRef() + "'";
            }
        }

        if (target.requiredParameters() != null) {
            for (String required : target.requiredParameters()) {
                Object val = params.get(required);
                if (val == null || (val instanceof String s && s.isBlank())) {
                    return "Missing required parameter '" + required + "'";
                }
            }
        }
        return null;
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}

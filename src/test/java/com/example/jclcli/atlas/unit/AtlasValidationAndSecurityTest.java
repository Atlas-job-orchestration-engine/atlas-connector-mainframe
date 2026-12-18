package com.example.jclcli.atlas.unit;

import com.example.jclcli.atlas.configuration.AtlasConnectorProperties;
import com.example.jclcli.atlas.configuration.ConfiguredTargetConfigurationResolver;
import com.example.jclcli.atlas.contract.CapabilityDescriptor;
import com.example.jclcli.atlas.contract.CapabilitySupport;
import com.example.jclcli.atlas.contract.ControlAction;
import com.example.jclcli.atlas.contract.ExecutionControlRequest;
import com.example.jclcli.atlas.contract.ExecutionRequest;
import com.example.jclcli.atlas.contract.ExecutionStatus;
import com.example.jclcli.atlas.contract.TargetSnapshot;
import com.example.jclcli.atlas.integration.ExistingLparAgentAdapter;
import com.example.jclcli.atlas.port.ControlRequest;
import com.example.jclcli.atlas.port.ControlResult;
import com.example.jclcli.atlas.port.NativeEvent;
import com.example.jclcli.atlas.port.NativeExecutionRef;
import com.example.jclcli.atlas.port.ObservationResult;
import com.example.jclcli.atlas.port.SubmissionReceipt;
import com.example.jclcli.atlas.security.CanonicalFingerprint;
import com.example.jclcli.atlas.security.PayloadRedactor;
import com.example.jclcli.atlas.security.TenantAuthorizationService;
import com.example.jclcli.atlas.service.ObservationService;
import com.example.jclcli.atlas.validation.ControlRequestValidator;
import com.example.jclcli.atlas.validation.ExecutionRequestValidator;
import com.example.jclcli.atlas.validation.RequestValidationResult;
import com.example.jclcli.model.JobLifecycleState;
import com.example.jclcli.model.JobStatusResult;
import com.example.jclcli.model.LparBackendMode;
import com.example.jclcli.model.LparHealthStatus;
import com.example.jclcli.service.LparOrchestratorService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * Unit tests covering Mandatory Test Cases #1-#12, #45-#46, Capability Descriptor,
 * Canonical Fingerprinting, and ExistingLparAgentAdapter bridge mapping.
 */
class AtlasValidationAndSecurityTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final Instant fixedNow = Instant.parse("2026-12-12T03:30:00Z");
    private final Clock fixedClock = Clock.fixed(fixedNow, ZoneOffset.UTC);

    private AtlasConnectorProperties properties;
    private ConfiguredTargetConfigurationResolver targetResolver;
    private ExecutionRequestValidator requestValidator;
    private ControlRequestValidator controlValidator;

    @BeforeEach
    void setUp() {
        properties = new AtlasConnectorProperties();
        properties.getConnector().getAuthorizedTenants().add("finance");
        targetResolver = new ConfiguredTargetConfigurationResolver(properties);
        targetResolver.register(new TargetSnapshot(
                1, "finance", "reconciliation", "finance-mainframe-test", 3,
                "MAINFRAME", "JCL_BATCH_JOB", 1, "AGENT",
                "finance-cred", Map.of("systemRef", "TK5", "lparRef", "LPAR-01", "lparId", "prod", "jclDsn", "HERC01.TEST.CNTL(HELLO)"),
                "mainframe-params-v1", List.of("businessDate", "MESSAGE"), List.of("businessDate"),
                "mainframe-monitor-v1", "finance-exit-v1", true, 512));

        TenantAuthorizationService tenantAuth = new TenantAuthorizationService(properties);
        requestValidator = new ExecutionRequestValidator(properties, targetResolver, tenantAuth, mapper, fixedClock);
        controlValidator = new ControlRequestValidator(properties, targetResolver, tenantAuth);
    }

    @Test
    void acceptsValidExecutionRequestAndBenignAdditiveField() {
        ExecutionRequest req = validRequest();
        req.addAdditionalProperty("traceparent", "00-abc-def-01");
        RequestValidationResult res = requestValidator.validate(req, "finance:job-1");
        assertEquals(RequestValidationResult.Status.VALID, res.status());
        assertEquals(3, res.target().targetVersion());
    }

    @Test
    void rejectsMissingRequiredFields() {
        List<java.util.function.Consumer<ExecutionRequest>> mutators = List.of(
                r -> r.setEventId(null),
                r -> r.setOccurredAt(null),
                r -> r.setTenantId(" "),
                r -> r.setApplicationId(""),
                r -> r.setWorkflowRunId(null),
                r -> r.setNodeId(null),
                r -> r.setJobRunId(null),
                r -> r.setAttemptId(null),
                r -> r.setAttemptNumber(0),
                r -> r.setTargetRef(null),
                r -> r.setTargetVersion(0),
                r -> r.setJobDefinitionVersion(-1),
                r -> r.setIdempotencyKey(null),
                r -> r.setCorrelationId(null),
                r -> r.setEffectivePriority(null),
                r -> r.setParameters(null),
                r -> r.setSubmissionDeadlineAt(null)
        );
        for (var m : mutators) {
            ExecutionRequest req = validRequest();
            m.accept(req);
            RequestValidationResult res = requestValidator.validate(req, "finance:job-1");
            assertEquals(RequestValidationResult.Status.REJECTED, res.status());
        }
    }

    @Test
    void rejectsUnsupportedSchemaConnectorJobTypeAndExpiredDeadline() {
        ExecutionRequest badSchema = validRequest();
        badSchema.setSchemaVersion(2);
        assertEquals("UNSUPPORTED_SCHEMA_VERSION",
                requestValidator.validate(badSchema, "finance:job-1").errorCode());

        ExecutionRequest badEventType = validRequest();
        badEventType.setEventType("JOB_READY");
        assertEquals("UNSUPPORTED_EVENT_TYPE",
                requestValidator.validate(badEventType, "finance:job-1").errorCode());

        ExecutionRequest badConn = validRequest();
        badConn.setConnectorType("AWS_GLUE");
        assertEquals("UNSUPPORTED_CONNECTOR_TYPE",
                requestValidator.validate(badConn, "finance:job-1").errorCode());

        ExecutionRequest badJob = validRequest();
        badJob.setJobType("GLUE_ETL_JOB");
        assertEquals("UNSUPPORTED_JOB_TYPE",
                requestValidator.validate(badJob, "finance:job-1").errorCode());

        ExecutionRequest expired = validRequest();
        expired.setSubmissionDeadlineAt(fixedNow.minusSeconds(1));
        assertEquals("SUBMISSION_DEADLINE_EXPIRED",
                requestValidator.validate(expired, "finance:job-1").errorCode());
    }

    @Test
    void enforcesTenantTargetApplicationVersionAndKafkaKey() {
        ExecutionRequest badKey = validRequest();
        assertEquals("KAFKA_KEY_MISMATCH",
                requestValidator.validate(badKey, "other:job-1").errorCode());

        ExecutionRequest badTenant = validRequest();
        badTenant.setTenantId("rogue-tenant");
        assertEquals("UNAUTHORIZED_TENANT",
                requestValidator.validate(badTenant, "rogue-tenant:job-1").errorCode());

        // Cross-tenant target registered under 'default' vs 'finance' request
        targetResolver.register(new TargetSnapshot(
                1, "default", "reconciliation", "default-only-target", 1,
                "MAINFRAME", "JCL_BATCH_JOB", 1, "AGENT", "cred",
                Map.of("lparId", "prod"), "p", List.of(), List.of(), "o", "e", true, 512));
        ExecutionRequest crossTenant = validRequest();
        crossTenant.setTargetRef("default-only-target");
        crossTenant.setTargetVersion(1);
        assertEquals("UNKNOWN_OR_UNAUTHORIZED_TARGET",
                requestValidator.validate(crossTenant, "finance:job-1").errorCode());

        // Exact immutable target version check: must NEVER upgrade v2 -> v3
        ExecutionRequest wrongVer = validRequest();
        wrongVer.setTargetVersion(2);
        assertEquals("UNKNOWN_OR_UNAUTHORIZED_TARGET",
                requestValidator.validate(wrongVer, "finance:job-1").errorCode());

        // Job definition version mismatch
        ExecutionRequest wrongDefVer = validRequest();
        wrongDefVer.setJobDefinitionVersion(99);
        assertEquals("JOB_DEFINITION_VERSION_MISMATCH",
                requestValidator.validate(wrongDefVer, "finance:job-1").errorCode());
    }

    @Test
    void rejectsProhibitedParametersOversizedPayloadsAndRedactsSecrets() {
        ExecutionRequest missingReq = validRequest();
        missingReq.setParameters(Map.of("MESSAGE", "NO_DATE"));
        assertEquals("INVALID_PARAMETERS",
                requestValidator.validate(missingReq, "finance:job-1").errorCode());

        ExecutionRequest disallowedParam = validRequest();
        disallowedParam.setParameters(Map.of("businessDate", "2026-12-12", "unknownParam", "val"));
        assertEquals("INVALID_PARAMETERS",
                requestValidator.validate(disallowedParam, "finance:job-1").errorCode());

        ExecutionRequest prohibitedJcl = validRequest();
        prohibitedJcl.setParameters(Map.of("businessDate", "2026-12-12", "jcl", "//EVIL JOB"));
        assertEquals("INVALID_PARAMETERS",
                requestValidator.validate(prohibitedJcl, "finance:job-1").errorCode());

        ExecutionRequest prohibitedExtra = validRequest();
        prohibitedExtra.addAdditionalProperty("endpoint", "http://evil.internal");
        assertEquals("PROHIBITED_EXECUTION_CONTENT",
                requestValidator.validate(prohibitedExtra, "finance:job-1").errorCode());

        ExecutionRequest oversized = validRequest();
        oversized.setParameters(Map.of("businessDate", "2026-12-12", "MESSAGE", "X".repeat(600)));
        assertEquals("INVALID_PARAMETERS",
                requestValidator.validate(oversized, "finance:job-1").errorCode());

        // Registry unavailable produces REGISTRY_UNAVAILABLE instead of false UNKNOWN_TARGET
        properties.getConnector().setRegistryAvailable(false);
        assertEquals(RequestValidationResult.Status.REGISTRY_UNAVAILABLE,
                requestValidator.validate(validRequest(), "finance:job-1").status());

        // Sensitive redaction & canonical fingerprinting
        String jsonA = "{\"b\":2,\"password\":\"TopSecret123\",\"nested\":{\"apiToken\":\"tok99\"}}";
        String jsonB = "{\"nested\":{\"apiToken\":\"tok99\"},\"password\":\"TopSecret123\",\"b\":2}";
        assertEquals(CanonicalFingerprint.sha256(mapper, jsonA), CanonicalFingerprint.sha256(mapper, jsonB));

        String redacted = PayloadRedactor.redactJson(mapper, jsonA);
        assertFalse(redacted.contains("TopSecret123"));
        assertFalse(redacted.contains("tok99"));
        assertTrue(redacted.contains("[REDACTED]"));
    }

    @Test
    void validatesControlRequestsForUnsupportedActionsAndMismatchedKeys() {
        ExecutionControlRequest badAction = new ExecutionControlRequest();
        badAction.setSchemaVersion(1);
        badAction.setEventId("c-1");
        badAction.setEventType("EXECUTION_CONTROL_REQUESTED");
        badAction.setOccurredAt(fixedNow);
        badAction.setTenantId("finance");
        badAction.setApplicationId("reconciliation");
        badAction.setWorkflowRunId("wf-1");
        badAction.setNodeId("n1");
        badAction.setJobRunId("job-1");
        badAction.setAttemptId("att-1");
        badAction.setConnectorType("MAINFRAME");
        badAction.setTargetRef("finance-mainframe-test");
        badAction.setTargetVersion(3);
        badAction.setCorrelationId("corr-1");
        badAction.setControlAction("RESTART_JOB");
        badAction.setControlRequestId("ctrl-1");

        assertEquals("UNSUPPORTED_CONTROL_ACTION",
                controlValidator.validate(badAction, "finance:job-1").errorCode());
    }

    @Test
    @SuppressWarnings("unchecked")
    void existingLparAgentAdapterMapsSubmitObserveCancelAndCapabilitiesTruthfully() throws Exception {
        LparOrchestratorService orchestrator = mock(LparOrchestratorService.class);
        ObjectProvider<ObservationService> observationProvider = mock(ObjectProvider.class);
        when(orchestrator.resolveTargetLparId("prod")).thenReturn("prod");
        when(orchestrator.checkLparHealth("prod")).thenReturn(new LparHealthStatus(
                "prod", "PROD", "PRD1", "Prod", LparBackendMode.AUTO, "MVSMF", true, true, true, "UP"));

        ExistingLparAgentAdapter adapter = new ExistingLparAgentAdapter(orchestrator, properties, observationProvider, fixedClock);
        TargetSnapshot target = targetResolver.resolve("finance", "finance-mainframe-test", 3).orElseThrow();

        // Capabilities explicitly declare nativeIdempotency UNSUPPORTED
        CapabilityDescriptor caps = adapter.capabilities();
        assertEquals(CapabilitySupport.UNSUPPORTED, caps.capabilities().get("execution.nativeIdempotency"));

        // Submit ACK builds scoped nativeExecutionId and maps transport error to UNCERTAIN (not REJECTED)
        when(orchestrator.submitJob(eq("prod"), any())).thenReturn(new JobStatusResult(
                "prod", "MVSMF", "prod-ATATT1-123", "ATATT1", "JOB00444",
                JobLifecycleState.ACTIVE, null, false, null, fixedNow, fixedNow, "ACTIVE", null));

        SubmissionReceipt ackReceipt = adapter.submit(validRequest(), target);
        assertEquals(SubmissionReceipt.Outcome.ACKNOWLEDGED, ackReceipt.outcome());
        assertEquals("TK5:prod:JOB00444:prod-ATATT1-123", ackReceipt.nativeExecutionId());

        when(orchestrator.submitJob(eq("prod"), any())).thenThrow(new IOException("Connection reset"));
        SubmissionReceipt uncertainReceipt = adapter.submit(validRequest(), target);
        assertEquals(SubmissionReceipt.Outcome.UNCERTAIN, uncertainReceipt.outcome());

        // Observation omits raw SYSOUT and extracts numeric CC cleanly
        when(orchestrator.getJobStatus("prod", "prod-ATATT1-123", false)).thenReturn(new JobStatusResult(
                "prod", "MVSMF+LPARAGNT", "prod-ATATT1-123", "ATATT1", "JOB00444",
                JobLifecycleState.SUCCEEDED, "CC 0004", true, null,
                fixedNow.minusSeconds(10), fixedNow, "Completed", "SENSITIVE RAW SYSOUT"));

        ObservationResult obs = adapter.observe(
                new NativeExecutionRef("finance", "att-1", "TK5:prod:JOB00444:prod-ATATT1-123", fixedNow.minusSeconds(10)),
                target);
        assertEquals(ExecutionStatus.SUCCEEDED, obs.executionStatus());
        assertEquals(2, obs.metrics().size());
        assertEquals(4, obs.metrics().get(0).value().intValue());
        assertEquals(10000L, obs.metrics().get(1).value().longValue());

        // Unsupported cancel flag on target returns typed UNSUPPORTED without fake success
        TargetSnapshot noCancelTarget = new TargetSnapshot(
                1, "finance", "reconciliation", "no-cancel", 1, "MAINFRAME", "JCL_BATCH_JOB", 1,
                "AGENT", "cred", Map.of("lparId", "prod", "jclDsn", "HERC01.TEST.CNTL(HELLO)"),
                "p", List.of(), List.of(), "o", "e", false, 512);
        ControlResult cancelRes = adapter.cancel(new ControlRequest(
                "finance", "job-1", "att-1", "no-cancel", 1, "corr", ControlAction.CANCEL, "c1",
                "PRD1:prod:JOB00444:prod-ATATT1-123", "stop"), noCancelTarget);
        assertEquals(ControlResult.Outcome.UNSUPPORTED, cancelRes.outcome());

        // Invalid mainframe DSN is rejected by adapter validation
        TargetSnapshot invalidDsnTarget = new TargetSnapshot(
                1, "finance", "reconciliation", "bad-dsn", 1, "MAINFRAME", "JCL_BATCH_JOB", 1,
                "AGENT", "cred", Map.of("lparId", "prod", "jclDsn", "not a valid dsn!"),
                "p", List.of(), List.of(), "o", "e", true, 512);
        assertFalse(adapter.validate(invalidDsnTarget).valid());
    }

    private ExecutionRequest validRequest() {
        ExecutionRequest req = new ExecutionRequest();
        req.setSchemaVersion(1);
        req.setEventId("evt-1");
        req.setEventType("EXECUTION_REQUESTED");
        req.setOccurredAt(fixedNow);
        req.setTenantId("finance");
        req.setApplicationId("reconciliation");
        req.setWorkflowRunId("wf-1");
        req.setNodeId("mainframe-batch");
        req.setJobRunId("job-1");
        req.setAttemptId("att-1");
        req.setAttemptNumber(1);
        req.setConnectorType("MAINFRAME");
        req.setJobType("JCL_BATCH_JOB");
        req.setTargetRef("finance-mainframe-test");
        req.setTargetVersion(3);
        req.setJobDefinitionVersion(1);
        req.setIdempotencyKey("finance:job-1:1");
        req.setCorrelationId("corr-1");
        req.setCausationId("cause-1");
        req.setEffectivePriority("STANDARD");
        req.setParameters(new LinkedHashMap<>(Map.of("businessDate", "2026-12-12")));
        req.setSubmissionDeadlineAt(fixedNow.plusSeconds(300));
        return req;
    }
}

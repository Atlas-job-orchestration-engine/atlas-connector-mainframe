package com.example.jclcli.atlas.contract;

import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Inbound Atlas execution request payload on atlas.execution.requested.mainframe.v1 (proposed contract v1.0).
 * Isolated locally because shared artifact atlas-connector-contracts is not yet published.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public final class ExecutionRequest {

    private Integer schemaVersion;
    private String eventId;
    private String eventType;
    private Instant occurredAt;
    private String tenantId;
    private String applicationId;
    private String workflowRunId;
    private String nodeId;
    private String jobRunId;
    private String attemptId;
    private Integer attemptNumber;
    private String connectorType;
    private String jobType;
    private String targetRef;
    private Integer targetVersion;
    private Integer jobDefinitionVersion;
    private String idempotencyKey;
    private String correlationId;
    private String causationId;
    private String effectivePriority;
    private Map<String, Object> parameters;
    private Instant submissionDeadlineAt;

    @JsonIgnore
    private final Map<String, Object> additionalProperties = new LinkedHashMap<>();

    @JsonAnySetter
    public void addAdditionalProperty(String name, Object value) {
        additionalProperties.put(name, value);
    }

    public Integer getSchemaVersion() {
        return schemaVersion;
    }

    public void setSchemaVersion(Integer schemaVersion) {
        this.schemaVersion = schemaVersion;
    }

    public String getEventId() {
        return eventId;
    }

    public void setEventId(String eventId) {
        this.eventId = eventId;
    }

    public String getEventType() {
        return eventType;
    }

    public void setEventType(String eventType) {
        this.eventType = eventType;
    }

    public Instant getOccurredAt() {
        return occurredAt;
    }

    public void setOccurredAt(Instant occurredAt) {
        this.occurredAt = occurredAt;
    }

    public String getTenantId() {
        return tenantId;
    }

    public void setTenantId(String tenantId) {
        this.tenantId = tenantId;
    }

    public String getApplicationId() {
        return applicationId;
    }

    public void setApplicationId(String applicationId) {
        this.applicationId = applicationId;
    }

    public String getWorkflowRunId() {
        return workflowRunId;
    }

    public void setWorkflowRunId(String workflowRunId) {
        this.workflowRunId = workflowRunId;
    }

    public String getNodeId() {
        return nodeId;
    }

    public void setNodeId(String nodeId) {
        this.nodeId = nodeId;
    }

    public String getJobRunId() {
        return jobRunId;
    }

    public void setJobRunId(String jobRunId) {
        this.jobRunId = jobRunId;
    }

    public String getAttemptId() {
        return attemptId;
    }

    public void setAttemptId(String attemptId) {
        this.attemptId = attemptId;
    }

    public Integer getAttemptNumber() {
        return attemptNumber;
    }

    public void setAttemptNumber(Integer attemptNumber) {
        this.attemptNumber = attemptNumber;
    }

    public String getConnectorType() {
        return connectorType;
    }

    public void setConnectorType(String connectorType) {
        this.connectorType = connectorType;
    }

    public String getJobType() {
        return jobType;
    }

    public void setJobType(String jobType) {
        this.jobType = jobType;
    }

    public String getTargetRef() {
        return targetRef;
    }

    public void setTargetRef(String targetRef) {
        this.targetRef = targetRef;
    }

    public Integer getTargetVersion() {
        return targetVersion;
    }

    public void setTargetVersion(Integer targetVersion) {
        this.targetVersion = targetVersion;
    }

    public Integer getJobDefinitionVersion() {
        return jobDefinitionVersion;
    }

    public void setJobDefinitionVersion(Integer jobDefinitionVersion) {
        this.jobDefinitionVersion = jobDefinitionVersion;
    }

    public String getIdempotencyKey() {
        return idempotencyKey;
    }

    public void setIdempotencyKey(String idempotencyKey) {
        this.idempotencyKey = idempotencyKey;
    }

    public String getCorrelationId() {
        return correlationId;
    }

    public void setCorrelationId(String correlationId) {
        this.correlationId = correlationId;
    }

    public String getCausationId() {
        return causationId;
    }

    public void setCausationId(String causationId) {
        this.causationId = causationId;
    }

    public String getEffectivePriority() {
        return effectivePriority;
    }

    public void setEffectivePriority(String effectivePriority) {
        this.effectivePriority = effectivePriority;
    }

    public Map<String, Object> getParameters() {
        return parameters;
    }

    public void setParameters(Map<String, Object> parameters) {
        this.parameters = parameters;
    }

    public Instant getSubmissionDeadlineAt() {
        return submissionDeadlineAt;
    }

    public void setSubmissionDeadlineAt(Instant submissionDeadlineAt) {
        this.submissionDeadlineAt = submissionDeadlineAt;
    }

    @JsonIgnore
    public Map<String, Object> getAdditionalProperties() {
        return additionalProperties;
    }
}

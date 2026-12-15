package com.example.jclcli.atlas.configuration;

import com.example.jclcli.atlas.contract.TargetSnapshot;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Externalized configuration for the Atlas-facing Mainframe Connector integration layer.
 */
@ConfigurationProperties(prefix = "atlas.connector-runtime")
public class AtlasConnectorProperties {

    private boolean enabled = true;
    private KafkaSettings kafka = new KafkaSettings();
    private ConnectorSettings connector = new ConnectorSettings();
    private WorkerSettings workers = new WorkerSettings();
    private List<TargetRegistration> targets = new ArrayList<>();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public KafkaSettings getKafka() {
        return kafka;
    }

    public void setKafka(KafkaSettings kafka) {
        this.kafka = kafka;
    }

    public ConnectorSettings getConnector() {
        return connector;
    }

    public void setConnector(ConnectorSettings connector) {
        this.connector = connector;
    }

    public WorkerSettings getWorkers() {
        return workers;
    }

    public void setWorkers(WorkerSettings workers) {
        this.workers = workers;
    }

    public List<TargetRegistration> getTargets() {
        return targets;
    }

    public void setTargets(List<TargetRegistration> targets) {
        this.targets = targets;
    }

    public static class KafkaSettings {
        private boolean enabled = false;
        private String consumerGroup = "atlas-connector-mainframe-v1";
        private int concurrency = 3;
        private TopicSettings topics = new TopicSettings();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getConsumerGroup() {
            return consumerGroup;
        }

        public void setConsumerGroup(String consumerGroup) {
            this.consumerGroup = consumerGroup;
        }

        public int getConcurrency() {
            return concurrency;
        }

        public void setConcurrency(int concurrency) {
            this.concurrency = concurrency;
        }

        public TopicSettings getTopics() {
            return topics;
        }

        public void setTopics(TopicSettings topics) {
            this.topics = topics;
        }
    }

    public static class TopicSettings {
        private String executionRequested = "atlas.execution.requested.mainframe.v1";
        private String executionControl = "atlas.execution.control.mainframe.v1";
        private String executionObserved = "atlas.execution.observed.v1";

        public String getExecutionRequested() {
            return executionRequested;
        }

        public void setExecutionRequested(String executionRequested) {
            this.executionRequested = executionRequested;
        }

        public String getExecutionControl() {
            return executionControl;
        }

        public void setExecutionControl(String executionControl) {
            this.executionControl = executionControl;
        }

        public String getExecutionObserved() {
            return executionObserved;
        }

        public void setExecutionObserved(String executionObserved) {
            this.executionObserved = executionObserved;
        }
    }

    public static class ConnectorSettings {
        private String type = "MAINFRAME";
        private String jobType = "JCL_BATCH_JOB";
        private int schemaVersion = 1;
        private String implementationVersion = "1.0.0";
        private String evidenceSource = "APPROVED_AGENT";
        private String connectorEvidenceSource = "CONNECTOR_DURABLE_INBOX";
        private String returnCodeMetricName = "mainframe.return_code";
        private String durationMetricName = "execution.duration";
        private int maxParametersBytes = 8192;
        private boolean registryAvailable = true;
        private Set<String> authorizedTenants = new LinkedHashSet<>(Set.of("finance", "default"));

        public String getType() {
            return type;
        }

        public void setType(String type) {
            this.type = type;
        }

        public String getJobType() {
            return jobType;
        }

        public void setJobType(String jobType) {
            this.jobType = jobType;
        }

        public int getSchemaVersion() {
            return schemaVersion;
        }

        public void setSchemaVersion(int schemaVersion) {
            this.schemaVersion = schemaVersion;
        }

        public String getImplementationVersion() {
            return implementationVersion;
        }

        public void setImplementationVersion(String implementationVersion) {
            this.implementationVersion = implementationVersion;
        }

        public String getEvidenceSource() {
            return evidenceSource;
        }

        public void setEvidenceSource(String evidenceSource) {
            this.evidenceSource = evidenceSource;
        }

        public String getConnectorEvidenceSource() {
            return connectorEvidenceSource;
        }

        public void setConnectorEvidenceSource(String connectorEvidenceSource) {
            this.connectorEvidenceSource = connectorEvidenceSource;
        }

        public String getReturnCodeMetricName() {
            return returnCodeMetricName;
        }

        public void setReturnCodeMetricName(String returnCodeMetricName) {
            this.returnCodeMetricName = returnCodeMetricName;
        }

        public String getDurationMetricName() {
            return durationMetricName;
        }

        public void setDurationMetricName(String durationMetricName) {
            this.durationMetricName = durationMetricName;
        }

        public int getMaxParametersBytes() {
            return maxParametersBytes;
        }

        public void setMaxParametersBytes(int maxParametersBytes) {
            this.maxParametersBytes = maxParametersBytes;
        }

        public boolean isRegistryAvailable() {
            return registryAvailable;
        }

        public void setRegistryAvailable(boolean registryAvailable) {
            this.registryAvailable = registryAvailable;
        }

        public Set<String> getAuthorizedTenants() {
            return authorizedTenants;
        }

        public void setAuthorizedTenants(Set<String> authorizedTenants) {
            this.authorizedTenants = authorizedTenants;
        }
    }

    public static class WorkerSettings {
        private boolean schedulingEnabled = true;
        private int claimBatchSize = 16;
        private int maxConcurrentDispatches = 4;
        private long dispatchDelayMs = 200;
        private long leaseDurationMs = 15000;
        private long recoveryDelayMs = 1000;
        private long observeDelayMs = 500;
        private int outboxBatchSize = 64;
        private long outboxDelayMs = 100;
        private long outboxLeaseDurationMs = 45000;
        private int maxOutboxPublishConcurrency = 4;

        public boolean isSchedulingEnabled() {
            return schedulingEnabled;
        }

        public void setSchedulingEnabled(boolean schedulingEnabled) {
            this.schedulingEnabled = schedulingEnabled;
        }

        public int getClaimBatchSize() {
            return claimBatchSize;
        }

        public void setClaimBatchSize(int claimBatchSize) {
            this.claimBatchSize = claimBatchSize;
        }

        public int getMaxConcurrentDispatches() {
            return maxConcurrentDispatches;
        }

        public void setMaxConcurrentDispatches(int maxConcurrentDispatches) {
            this.maxConcurrentDispatches = maxConcurrentDispatches;
        }

        public long getDispatchDelayMs() {
            return dispatchDelayMs;
        }

        public void setDispatchDelayMs(long dispatchDelayMs) {
            this.dispatchDelayMs = dispatchDelayMs;
        }

        public long getLeaseDurationMs() {
            return leaseDurationMs;
        }

        public void setLeaseDurationMs(long leaseDurationMs) {
            this.leaseDurationMs = leaseDurationMs;
        }

        public long getRecoveryDelayMs() {
            return recoveryDelayMs;
        }

        public void setRecoveryDelayMs(long recoveryDelayMs) {
            this.recoveryDelayMs = recoveryDelayMs;
        }

        public long getObserveDelayMs() {
            return observeDelayMs;
        }

        public void setObserveDelayMs(long observeDelayMs) {
            this.observeDelayMs = observeDelayMs;
        }

        public int getOutboxBatchSize() {
            return outboxBatchSize;
        }

        public void setOutboxBatchSize(int outboxBatchSize) {
            this.outboxBatchSize = outboxBatchSize;
        }

        public long getOutboxDelayMs() {
            return outboxDelayMs;
        }

        public void setOutboxDelayMs(long outboxDelayMs) {
            this.outboxDelayMs = outboxDelayMs;
        }

        public long getOutboxLeaseDurationMs() {
            return outboxLeaseDurationMs;
        }

        public void setOutboxLeaseDurationMs(long outboxLeaseDurationMs) {
            this.outboxLeaseDurationMs = outboxLeaseDurationMs;
        }

        public int getMaxOutboxPublishConcurrency() {
            return maxOutboxPublishConcurrency;
        }

        public void setMaxOutboxPublishConcurrency(int maxOutboxPublishConcurrency) {
            this.maxOutboxPublishConcurrency = maxOutboxPublishConcurrency;
        }
    }

    public static class TargetRegistration {
        private int schemaVersion = 1;
        private String tenantId;
        private String applicationId;
        private String targetRef;
        private int targetVersion = 1;
        private String connectorType = "MAINFRAME";
        private String jobType = "JCL_BATCH_JOB";
        private int jobDefinitionVersion = 1;
        private String integrationStrategy = "AGENT";
        private String credentialRef;
        private Map<String, String> nativeConfig = new LinkedHashMap<>();
        private String parameterSchemaRef = "mainframe-params-v1";
        private List<String> allowedParameters = new ArrayList<>();
        private List<String> requiredParameters = new ArrayList<>();
        private String observationPolicyRef = "mainframe-monitor-v1";
        private String exitCriteriaRef;
        private boolean cancellationSupported = true;
        private Integer maxParameterBytes;

        public TargetSnapshot toSnapshot() {
            return new TargetSnapshot(
                    schemaVersion,
                    tenantId,
                    applicationId,
                    targetRef,
                    targetVersion,
                    connectorType,
                    jobType,
                    jobDefinitionVersion,
                    integrationStrategy,
                    credentialRef,
                    Map.copyOf(nativeConfig),
                    parameterSchemaRef,
                    List.copyOf(allowedParameters),
                    List.copyOf(requiredParameters),
                    observationPolicyRef,
                    exitCriteriaRef,
                    cancellationSupported,
                    maxParameterBytes);
        }

        public int getSchemaVersion() {
            return schemaVersion;
        }

        public void setSchemaVersion(int schemaVersion) {
            this.schemaVersion = schemaVersion;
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

        public String getTargetRef() {
            return targetRef;
        }

        public void setTargetRef(String targetRef) {
            this.targetRef = targetRef;
        }

        public int getTargetVersion() {
            return targetVersion;
        }

        public void setTargetVersion(int targetVersion) {
            this.targetVersion = targetVersion;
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

        public int getJobDefinitionVersion() {
            return jobDefinitionVersion;
        }

        public void setJobDefinitionVersion(int jobDefinitionVersion) {
            this.jobDefinitionVersion = jobDefinitionVersion;
        }

        public String getIntegrationStrategy() {
            return integrationStrategy;
        }

        public void setIntegrationStrategy(String integrationStrategy) {
            this.integrationStrategy = integrationStrategy;
        }

        public String getCredentialRef() {
            return credentialRef;
        }

        public void setCredentialRef(String credentialRef) {
            this.credentialRef = credentialRef;
        }

        public Map<String, String> getNativeConfig() {
            return nativeConfig;
        }

        public void setNativeConfig(Map<String, String> nativeConfig) {
            this.nativeConfig = nativeConfig;
        }

        public String getParameterSchemaRef() {
            return parameterSchemaRef;
        }

        public void setParameterSchemaRef(String parameterSchemaRef) {
            this.parameterSchemaRef = parameterSchemaRef;
        }

        public List<String> getAllowedParameters() {
            return allowedParameters;
        }

        public void setAllowedParameters(List<String> allowedParameters) {
            this.allowedParameters = allowedParameters;
        }

        public List<String> getRequiredParameters() {
            return requiredParameters;
        }

        public void setRequiredParameters(List<String> requiredParameters) {
            this.requiredParameters = requiredParameters;
        }

        public String getObservationPolicyRef() {
            return observationPolicyRef;
        }

        public void setObservationPolicyRef(String observationPolicyRef) {
            this.observationPolicyRef = observationPolicyRef;
        }

        public String getExitCriteriaRef() {
            return exitCriteriaRef;
        }

        public void setExitCriteriaRef(String exitCriteriaRef) {
            this.exitCriteriaRef = exitCriteriaRef;
        }

        public boolean isCancellationSupported() {
            return cancellationSupported;
        }

        public void setCancellationSupported(boolean cancellationSupported) {
            this.cancellationSupported = cancellationSupported;
        }

        public Integer getMaxParameterBytes() {
            return maxParameterBytes;
        }

        public void setMaxParameterBytes(Integer maxParameterBytes) {
            this.maxParameterBytes = maxParameterBytes;
        }
    }
}

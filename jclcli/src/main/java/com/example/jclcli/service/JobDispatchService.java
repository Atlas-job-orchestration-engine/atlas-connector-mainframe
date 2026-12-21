package com.example.jclcli.service;

import com.example.jclcli.client.AgentClient;
import com.example.jclcli.model.ExecutionRequest;
import com.example.jclcli.model.JobTarget;
import com.example.jclcli.repository.TargetConfigurationRepository;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;

@Service
public class JobDispatchService {


    private final TargetConfigurationRepository targetRepository;
    private final AgentClient agentClient;
    private final ObjectMapper mapper;

    public JobDispatchService(
            TargetConfigurationRepository targetRepository,
            AgentClient agentClient,
            ObjectMapper mapper) {
        this.targetRepository = targetRepository;
        this.agentClient = agentClient;
        this.mapper = mapper;
    }

    public void processMessage(String rawPayload, String topic, int partition, long offset) {
        ExecutionRequest request;
        try {
            request = mapper.readValue(rawPayload, ExecutionRequest.class);
        } catch (Exception ex) {
            throw new IllegalArgumentException("Malformed execution request");
        }
        if (request == null || !Integer.valueOf(1).equals(request.schemaVersion())
                || !"EXECUTION_REQUESTED".equals(request.eventType())
                || (request.connectorType() != null && !"MAINFRAME".equals(request.connectorType()))
                || (request.jobType() != null && !"JCL_BATCH_JOB".equals(request.jobType()))
                || java.util.stream.Stream.of(request.eventId(), request.tenantId(), request.applicationId(),
                    request.workflowRunId(), request.jobRunId(), request.nodeId(), request.attemptId(),
                    request.targetRef(), request.correlationId()).anyMatch(JobDispatchService::isBlank)
                || request.targetVersion() == null || request.targetVersion() <= 0
                || request.jobDefinitionVersion() == null || request.submissionDeadlineAt() == null
                || !Instant.now().isBefore(request.submissionDeadlineAt())) {
            throw new IllegalArgumentException("Invalid or expired execution request");
        }
        var route = targetRepository.findActive(request.tenantId(), request.targetRef(), request.targetVersion())
                .orElseThrow(() -> new IllegalStateException("Missing active target"));
        JobTarget target = route.target();
        if (!request.applicationId().equals(target.applicationId()) || !request.tenantId().equals(target.tenantId())
                || !request.targetRef().equals(target.targetRef())
                || request.jobDefinitionVersion() != target.jobDefinitionVersion()) {
            throw new IllegalArgumentException("Execution identity or definition mismatch");
        }
        try {
            agentClient.submitJob(route.lpar(), target, request);
        } catch (java.io.IOException ex) {
            throw new java.io.UncheckedIOException("Dispatch not confirmed", ex);
        }
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}

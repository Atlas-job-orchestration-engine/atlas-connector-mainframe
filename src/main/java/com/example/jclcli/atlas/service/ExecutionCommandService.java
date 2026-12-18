package com.example.jclcli.atlas.service;

import com.example.jclcli.atlas.configuration.AtlasConnectorProperties;
import com.example.jclcli.atlas.contract.ErrorDetail;
import com.example.jclcli.atlas.contract.Evidence;
import com.example.jclcli.atlas.contract.ExecutionRequest;
import com.example.jclcli.atlas.contract.ExecutionStatus;
import com.example.jclcli.atlas.contract.ObservationKind;
import com.example.jclcli.atlas.contract.TargetSnapshot;
import com.example.jclcli.atlas.observability.ConnectorMetrics;
import com.example.jclcli.atlas.observability.StructuredMdc;
import com.example.jclcli.atlas.port.NativeExecutionAdapter;
import com.example.jclcli.atlas.port.SubmissionReceipt;
import com.example.jclcli.atlas.service.ObservationService.AttemptContext;
import com.example.jclcli.atlas.validation.ExecutionRequestValidator;
import com.example.jclcli.atlas.validation.RequestValidationResult;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Stateless Kafka EXECUTION_REQUESTED handler:
 * validates against PostgreSQL target_configuration (read-only), dispatches to
 * the LPAR agent,
 * and publishes EXECUTION_OBSERVED events directly to Kafka.
 */
@Service
public class ExecutionCommandService {

    private static final Logger log = LoggerFactory.getLogger(ExecutionCommandService.class);

    private final ExecutionRequestValidator validator;
    private final NativeExecutionAdapter executionAdapter;
    private final ObservationService observationService;
    private final AtlasConnectorProperties properties;
    private final ConnectorMetrics metrics;
    private final ObjectMapper mapper;
    private final Clock clock;
    private final ExecutorService dispatchExecutor = Executors.newCachedThreadPool();

    public ExecutionCommandService(
            ExecutionRequestValidator validator,
            NativeExecutionAdapter executionAdapter,
            ObservationService observationService,
            AtlasConnectorProperties properties,
            ConnectorMetrics metrics,
            ObjectMapper mapper,
            Clock clock) {
        this.validator = validator;
        this.executionAdapter = executionAdapter;
        this.observationService = observationService;
        this.properties = properties;
        this.metrics = metrics;
        this.mapper = mapper;
        this.clock = clock;
    }

    @PreDestroy
    public void shutdown() {
        dispatchExecutor.shutdown();
    }

    public void processRawExecutionRequest(
            String rawPayload,
            String kafkaKey,
            String topic,
            int partition,
            long offset) {
        long startNanos = System.nanoTime();
        metrics.incrementCommandsReceived();

        ExecutionRequest req;
        try {
            req = mapper.readValue(rawPayload, ExecutionRequest.class);
        } catch (Exception ex) {
            metrics.incrementCommandsQuarantined();
            log.warn("Malformed EXECUTION_REQUESTED JSON on {}:{}@{}: {}", topic, partition, offset, ex.getMessage());
            return;
        }

        try (StructuredMdc.Scope ignored = StructuredMdc.withIds(
                req.getEventId(), req.getTenantId(), req.getApplicationId(),
                req.getWorkflowRunId(), req.getNodeId(), req.getJobRunId(),
                req.getAttemptId(), req.getCorrelationId())) {

            RequestValidationResult validation = validator.validate(req, kafkaKey);
            if (validation.status() != RequestValidationResult.Status.VALID) {
                metrics.incrementCommandsRejected();
                log.warn("Rejected EXECUTION_REQUESTED eventId={} reason={}",
                        req.getEventId(), validation.reason());
                return;
            }

            TargetSnapshot target = validation.target();
            AttemptContext ctx = observationService.registerAttempt(req, target);
            metrics.incrementCommandsAccepted();

            observationService.publishObservation(
                    ctx,
                    ObservationKind.COMMAND_ACCEPTED,
                    ExecutionStatus.SUBMITTING,
                    null,
                    null,
                    null,
                    List.of(),
                    null,
                    new Evidence("CONNECTOR_READ_ONLY", "attempt:" + req.getAttemptId(), null),
                    clock.instant());

            dispatchExecutor.execute(() -> dispatchToAgent(ctx));
        } finally {
            metrics.recordCommandLatencyMs((System.nanoTime() - startNanos) / 1_000_000L);
        }
    }

    private void dispatchToAgent(AttemptContext ctx) {
        ExecutionRequest req = ctx.request();
        TargetSnapshot target = ctx.target();
        try (StructuredMdc.Scope ignored = StructuredMdc.withIds(
                req.getEventId(), req.getTenantId(), req.getApplicationId(),
                req.getWorkflowRunId(), req.getNodeId(), req.getJobRunId(),
                req.getAttemptId(), req.getCorrelationId())) {

            if (req.getSubmissionDeadlineAt() != null && clock.instant().isAfter(req.getSubmissionDeadlineAt())) {
                observationService.publishObservation(
                        ctx,
                        ObservationKind.SUBMISSION_REJECTED,
                        ExecutionStatus.FAILED,
                        null,
                        "DEADLINE_EXPIRED",
                        null,
                        List.of(),
                        new ErrorDetail("SUBMISSION_DEADLINE_EXPIRED", "Submission deadline expired before dispatch",
                                false),
                        new Evidence("CONNECTOR_READ_ONLY", "attempt:" + req.getAttemptId(), null),
                        clock.instant());
                return;
            }

            SubmissionReceipt receipt = executionAdapter.submit(req, target);
            Instant now = receipt.observedAt() != null ? receipt.observedAt() : clock.instant();
            if (receipt.outcome() == SubmissionReceipt.Outcome.ACKNOWLEDGED) {
                observationService.bindNativeExecutionId(ctx, receipt.nativeExecutionId(), now);
                observationService.publishObservation(
                        ctx,
                        ObservationKind.SUBMISSION_ACKNOWLEDGED,
                        ExecutionStatus.SUBMITTED,
                        receipt.nativeExecutionId(),
                        receipt.nativeStatus(),
                        null,
                        List.of(),
                        null,
                        receipt.evidence(),
                        now);
            } else if (receipt.outcome() == SubmissionReceipt.Outcome.REJECTED) {
                observationService.publishObservation(
                        ctx,
                        ObservationKind.SUBMISSION_REJECTED,
                        ExecutionStatus.FAILED,
                        null,
                        receipt.nativeStatus(),
                        null,
                        List.of(),
                        receipt.error(),
                        receipt.evidence(),
                        now);
            } else {
                observationService.publishObservation(
                        ctx,
                        ObservationKind.UNCERTAIN,
                        ExecutionStatus.UNKNOWN,
                        receipt.nativeExecutionId(),
                        receipt.nativeStatus(),
                        null,
                        List.of(),
                        receipt.error(),
                        receipt.evidence(),
                        now);
            }
        } catch (Exception ex) {
            log.error("Dispatch error for attempt={}: {}", req.getAttemptId(), ex.getMessage(), ex);
            observationService.publishObservation(
                    ctx,
                    ObservationKind.UNCERTAIN,
                    ExecutionStatus.UNKNOWN,
                    null,
                    "DISPATCH_ERROR",
                    null,
                    List.of(),
                    new ErrorDetail("DISPATCH_ERROR", ex.getMessage(), true),
                    new Evidence(properties.getConnector().getEvidenceSource(), "attempt:" + req.getAttemptId(), null),
                    clock.instant());
        }
    }
}

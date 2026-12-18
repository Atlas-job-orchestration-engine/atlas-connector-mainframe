package com.example.jclcli.atlas.service;

import com.example.jclcli.atlas.contract.ErrorDetail;
import com.example.jclcli.atlas.contract.Evidence;
import com.example.jclcli.atlas.contract.ExecutionControlRequest;
import com.example.jclcli.atlas.contract.ExecutionStatus;
import com.example.jclcli.atlas.contract.ObservationKind;
import com.example.jclcli.atlas.contract.TargetSnapshot;
import com.example.jclcli.atlas.observability.ConnectorMetrics;
import com.example.jclcli.atlas.port.ControlRequest;
import com.example.jclcli.atlas.port.ControlResult;
import com.example.jclcli.atlas.port.NativeExecutionAdapter;
import com.example.jclcli.atlas.service.ObservationService.AttemptContext;
import com.example.jclcli.atlas.validation.ControlRequestValidator;
import com.example.jclcli.atlas.validation.RequestValidationResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

import java.time.Clock;
import java.util.List;
import java.util.Optional;

@Service
public class ControlCommandService {

    private static final Logger log = LoggerFactory.getLogger(ControlCommandService.class);

    private final ControlRequestValidator validator;
    private final NativeExecutionAdapter executionAdapter;
    private final ObservationService observationService;
    private final ConnectorMetrics metrics;
    private final ObjectMapper mapper;
    private final Clock clock;

    public ControlCommandService(
            ControlRequestValidator validator,
            NativeExecutionAdapter executionAdapter,
            ObservationService observationService,
            ConnectorMetrics metrics,
            ObjectMapper mapper,
            Clock clock) {
        this.validator = validator;
        this.executionAdapter = executionAdapter;
        this.observationService = observationService;
        this.metrics = metrics;
        this.mapper = mapper;
        this.clock = clock;
    }

    public void processRawControlRequest(
            String rawPayload,
            String kafkaKey,
            String topic,
            int partition,
            long offset) {
        ExecutionControlRequest req;
        try {
            req = mapper.readValue(rawPayload, ExecutionControlRequest.class);
        } catch (Exception ex) {
            metrics.incrementControlFailures();
            log.warn("Malformed EXECUTION_CONTROL_REQUESTED JSON on {}:{}@{}: {}", topic, partition, offset,
                    ex.getMessage());
            return;
        }

        RequestValidationResult validation = validator.validate(req, kafkaKey);
        if (validation.status() != RequestValidationResult.Status.VALID) {
            metrics.incrementControlFailures();
            log.warn("Rejected control requestId={} reason={}", req.getControlRequestId(), validation.reason());
            return;
        }

        Optional<AttemptContext> ctxOpt = observationService.findAttempt(req.getTenantId(), req.getAttemptId());
        if (ctxOpt.isEmpty()) {
            log.warn("Control requestId={} for untracked attemptId={}", req.getControlRequestId(), req.getAttemptId());
            return;
        }

        AttemptContext ctx = ctxOpt.get();
        TargetSnapshot target = validation.target();
        String nativeId = req.getNativeExecutionId() != null ? req.getNativeExecutionId() : ctx.nativeExecutionId();

        if ("RECONCILE".equalsIgnoreCase(req.getControlAction())) {
            metrics.incrementReconciliationAttempts();
            observationService.observeNow(ctx);
            return;
        }

        ControlResult res = executionAdapter.cancel(
                new ControlRequest(
                        req.getTenantId(), req.getJobRunId(), req.getAttemptId(),
                        req.getTargetRef(), req.getTargetVersion(), req.getCorrelationId(),
                        com.example.jclcli.atlas.contract.ControlAction.CANCEL,
                        req.getControlRequestId(), nativeId, req.getReason()),
                target);

        ExecutionStatus status = res.observedStatus() != null ? res.observedStatus() : ctx.lastStatus();
        ErrorDetail error = res.outcome() == ControlResult.Outcome.UNSUPPORTED
                || res.outcome() == ControlResult.Outcome.REJECTED
                        ? res.error()
                        : null;
        observationService.publishObservation(
                ctx,
                ObservationKind.CONTROL_OBSERVATION,
                status,
                nativeId,
                res.nativeStatus(),
                null,
                List.of(),
                error,
                res.evidence() != null ? res.evidence() : new Evidence("APPROVED_AGENT", nativeId, null),
                clock.instant());
    }
}

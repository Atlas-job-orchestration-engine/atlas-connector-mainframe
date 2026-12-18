package com.example.jclcli.atlas.service;

import com.example.jclcli.atlas.configuration.AtlasConnectorProperties;
import com.example.jclcli.atlas.contract.BusinessOutcome;
import com.example.jclcli.atlas.contract.ErrorDetail;
import com.example.jclcli.atlas.contract.Evidence;
import com.example.jclcli.atlas.contract.ExecutionMetric;
import com.example.jclcli.atlas.contract.ExecutionObservation;
import com.example.jclcli.atlas.contract.ExecutionRequest;
import com.example.jclcli.atlas.contract.ExecutionStatus;
import com.example.jclcli.atlas.contract.ExecutionTiming;
import com.example.jclcli.atlas.contract.ObservationKind;
import com.example.jclcli.atlas.contract.TargetSnapshot;
import com.example.jclcli.atlas.kafka.ObservationPublisher;
import com.example.jclcli.atlas.observability.ConnectorMetrics;
import com.example.jclcli.atlas.port.NativeEvent;
import com.example.jclcli.atlas.port.NativeExecutionRef;
import com.example.jclcli.atlas.port.NativeObservationAdapter;
import com.example.jclcli.atlas.port.ObservationResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Publishes normalized EXECUTION_OBSERVED events directly to Kafka.
 * Correlates async in-MVS LPARAGNT callbacks in memory without writing to PostgreSQL.
 */
@Service
public class ObservationService {

    private static final Logger log = LoggerFactory.getLogger(ObservationService.class);

    public static final class AttemptContext {
        private final ExecutionRequest request;
        private final TargetSnapshot target;
        private final AtomicLong sequence = new AtomicLong(0);
        private volatile String nativeExecutionId;
        private volatile Instant startedAt;
        private volatile ExecutionStatus lastStatus = ExecutionStatus.SUBMITTING;

        private AttemptContext(ExecutionRequest request, TargetSnapshot target) {
            this.request = request;
            this.target = target;
        }

        public ExecutionRequest request() {
            return request;
        }

        public TargetSnapshot target() {
            return target;
        }

        public String nativeExecutionId() {
            return nativeExecutionId;
        }

        public Instant startedAt() {
            return startedAt;
        }

        public ExecutionStatus lastStatus() {
            return lastStatus;
        }

        public long nextSequence() {
            return sequence.incrementAndGet();
        }
    }

    private final NativeObservationAdapter observationAdapter;
    private final ObservationPublisher observationPublisher;
    private final AtlasConnectorProperties properties;
    private final ConnectorMetrics metrics;
    private final ObjectMapper mapper;
    private final Clock clock;

    private final Map<String, AttemptContext> byAttemptKey = new ConcurrentHashMap<>();
    private final Map<String, AttemptContext> byNativeId = new ConcurrentHashMap<>();

    public ObservationService(
            NativeObservationAdapter observationAdapter,
            ObservationPublisher observationPublisher,
            AtlasConnectorProperties properties,
            ConnectorMetrics metrics,
            ObjectMapper mapper,
            Clock clock) {
        this.observationAdapter = observationAdapter;
        this.observationPublisher = observationPublisher;
        this.properties = properties;
        this.metrics = metrics;
        this.mapper = mapper;
        this.clock = clock;
    }

    public AttemptContext registerAttempt(ExecutionRequest request, TargetSnapshot target) {
        AttemptContext ctx = new AttemptContext(request, target);
        byAttemptKey.put(attemptKey(request.getTenantId(), request.getAttemptId()), ctx);
        return ctx;
    }

    public void bindNativeExecutionId(AttemptContext ctx, String nativeExecutionId, Instant startedAt) {
        if (nativeExecutionId != null && !nativeExecutionId.isBlank()) {
            ctx.nativeExecutionId = nativeExecutionId;
            if (startedAt != null && ctx.startedAt == null) {
                ctx.startedAt = startedAt;
            }
            byNativeId.put(nativeExecutionId, ctx);
        }
    }

    public Optional<AttemptContext> findAttempt(String tenantId, String attemptId) {
        return Optional.ofNullable(byAttemptKey.get(attemptKey(tenantId, attemptId)));
    }

    public void onNativeEvent(NativeEvent event) {
        if (event == null || event.nativeExecutionId() == null) {
            return;
        }
        AttemptContext ctx = byNativeId.get(event.nativeExecutionId());
        if (ctx == null) {
            log.debug("Ignoring native event for unknown/already-finished execution {}", event.nativeExecutionId());
            return;
        }
        if (ctx.lastStatus().isTerminal()) {
            return;
        }
        ObservationResult res = observationAdapter.normalize(event, ctx.target());
        if (res.outcome() == ObservationResult.Outcome.OBSERVATION && res.executionStatus() != null) {
            ObservationKind kind = res.executionStatus().isTerminal()
                    ? ObservationKind.NATIVE_TERMINAL
                    : ObservationKind.NATIVE_PROGRESS;
            publishObservation(
                    ctx,
                    kind,
                    res.executionStatus(),
                    event.nativeExecutionId(),
                    res.nativeStatus(),
                    res.timing(),
                    res.metrics(),
                    res.error(),
                    res.evidence(),
                    res.observedAt());
            if (res.executionStatus().isTerminal()) {
                byNativeId.remove(event.nativeExecutionId());
            }
        }
    }

    public void observeNow(AttemptContext ctx) {
        if (ctx.nativeExecutionId() == null) {
            return;
        }
        ObservationResult res = observationAdapter.observe(
                new NativeExecutionRef(
                        ctx.request().getTenantId(),
                        ctx.request().getAttemptId(),
                        ctx.nativeExecutionId(),
                        ctx.startedAt()),
                ctx.target());
        if (res.outcome() == ObservationResult.Outcome.OBSERVATION && res.executionStatus() != null) {
            ObservationKind kind = res.executionStatus().isTerminal()
                    ? ObservationKind.NATIVE_TERMINAL
                    : ObservationKind.RECONCILIATION;
            publishObservation(
                    ctx,
                    kind,
                    res.executionStatus(),
                    ctx.nativeExecutionId(),
                    res.nativeStatus(),
                    res.timing(),
                    res.metrics(),
                    res.error(),
                    res.evidence(),
                    res.observedAt());
            if (res.executionStatus().isTerminal()) {
                byNativeId.remove(ctx.nativeExecutionId());
            }
        }
    }

    public void publishObservation(
            AttemptContext ctx,
            ObservationKind kind,
            ExecutionStatus status,
            String nativeExecutionId,
            String nativeStatus,
            ExecutionTiming timing,
            List<ExecutionMetric> metricList,
            ErrorDetail error,
            Evidence evidence,
            Instant observedAt) {
        ExecutionRequest req = ctx.request();
        Instant now = clock.instant();
        Instant effectiveObserved = observedAt != null ? observedAt : now;
        long seq = ctx.nextSequence();
        ctx.lastStatus = status;

        ExecutionObservation observation = new ExecutionObservation(
                properties.getConnector().getSchemaVersion(),
                UUID.randomUUID().toString(),
                "EXECUTION_OBSERVED",
                now,
                req.getTenantId(),
                req.getApplicationId(),
                req.getWorkflowRunId(),
                req.getNodeId(),
                req.getJobRunId(),
                req.getAttemptId(),
                properties.getConnector().getType(),
                req.getTargetRef(),
                req.getTargetVersion(),
                req.getCorrelationId(),
                req.getEventId(),
                kind,
                status,
                nativeExecutionId,
                nativeStatus,
                effectiveObserved,
                seq,
                evidence != null ? evidence : new Evidence(properties.getConnector().getEvidenceSource(), nativeExecutionId, null),
                timing,
                BusinessOutcome.undetermined(),
                metricList != null ? metricList : List.of(),
                error);

        String topic = properties.getKafka().getTopics().getExecutionObserved();
        String key = req.getTenantId() + ":" + req.getJobRunId();
        try {
            String json = mapper.writeValueAsString(observation);
            observationPublisher.publishBlocking(topic, key, json);
        } catch (Exception ex) {
            metrics.incrementOutboxPublishFailures();
            log.error("Failed to publish EXECUTION_OBSERVED seq={} for attempt={}: {}",
                    seq, req.getAttemptId(), ex.getMessage(), ex);
        }
    }

    private static String attemptKey(String tenantId, String attemptId) {
        return tenantId + ":" + attemptId;
    }
}

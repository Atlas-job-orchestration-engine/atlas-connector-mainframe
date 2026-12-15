package com.example.jclcli.atlas.observability;

import com.example.jclcli.atlas.persistence.ConnectorOutboxRepository;
import com.example.jclcli.atlas.persistence.SubmissionIntentRepository;
import com.example.jclcli.atlas.port.NativeExecutionAdapter;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Operational Micrometer/Prometheus metrics for the Atlas Mainframe Connector (Section 27).
 * Intentionally avoids high-cardinality jobRunId/attemptId tags on Prometheus metrics.
 */
@Component
public class ConnectorMetrics {

    private final Counter commandsReceived;
    private final Counter commandsAccepted;
    private final Counter commandsRejected;
    private final Counter commandsDuplicate;
    private final Counter commandsQuarantined;
    private final Counter outboxPublishFailures;
    private final Counter databaseFailures;
    private final Counter reconciliationAttempts;
    private final Counter controlFailures;
    private final Counter auditConflicts;
    private final Timer commandProcessingLatency;
    private final AtomicInteger agentAvailableGauge = new AtomicInteger(0);

    public ConnectorMetrics(
            MeterRegistry registry,
            SubmissionIntentRepository intentRepo,
            ConnectorOutboxRepository outboxRepo,
            NativeExecutionAdapter executionAdapter,
            Clock clock) {
        this.commandsReceived = Counter.builder("atlas.connector.commands.received")
                .tag("connector", "MAINFRAME").register(registry);
        this.commandsAccepted = Counter.builder("atlas.connector.commands.accepted")
                .tag("connector", "MAINFRAME").register(registry);
        this.commandsRejected = Counter.builder("atlas.connector.commands.rejected")
                .tag("connector", "MAINFRAME").register(registry);
        this.commandsDuplicate = Counter.builder("atlas.connector.commands.duplicate")
                .tag("connector", "MAINFRAME").register(registry);
        this.commandsQuarantined = Counter.builder("atlas.connector.commands.quarantined")
                .tag("connector", "MAINFRAME").register(registry);
        this.outboxPublishFailures = Counter.builder("atlas.connector.observation.publish.failures")
                .tag("connector", "MAINFRAME").register(registry);
        this.databaseFailures = Counter.builder("atlas.connector.database.failures")
                .tag("connector", "MAINFRAME").register(registry);
        this.reconciliationAttempts = Counter.builder("atlas.connector.reconciliation.attempts")
                .tag("connector", "MAINFRAME").register(registry);
        this.controlFailures = Counter.builder("atlas.connector.control.failures")
                .tag("connector", "MAINFRAME").register(registry);
        this.auditConflicts = Counter.builder("atlas.connector.observation.conflicts")
                .tag("connector", "MAINFRAME").register(registry);
        this.commandProcessingLatency = Timer.builder("atlas.connector.command.processing.latency")
                .tag("connector", "MAINFRAME").register(registry);

        Gauge.builder("atlas.connector.submission.pending", intentRepo,
                r -> r.countByInternalState("PENDING_DISPATCH"))
                .tag("connector", "MAINFRAME").register(registry);
        Gauge.builder("atlas.connector.execution.active", intentRepo,
                SubmissionIntentRepository::countActiveAttempts)
                .tag("connector", "MAINFRAME").register(registry);
        Gauge.builder("atlas.connector.execution.uncertain", intentRepo,
                SubmissionIntentRepository::countUncertainAttempts)
                .tag("connector", "MAINFRAME").register(registry);
        Gauge.builder("atlas.connector.outbox.backlog", outboxRepo,
                ConnectorOutboxRepository::countPendingBacklog)
                .tag("connector", "MAINFRAME").register(registry);
        Gauge.builder("atlas.connector.outbox.oldest.age.seconds", outboxRepo,
                r -> r.oldestPendingAgeSeconds(clock.instant()))
                .tag("connector", "MAINFRAME").register(registry);
        Gauge.builder("atlas.connector.agent.available", agentAvailableGauge, AtomicInteger::get)
                .tag("connector", "MAINFRAME").register(registry);
    }

    public void incrementCommandsReceived() {
        commandsReceived.increment();
    }

    public void incrementCommandsAccepted() {
        commandsAccepted.increment();
    }

    public void incrementCommandsRejected() {
        commandsRejected.increment();
    }

    public void incrementCommandsDuplicate() {
        commandsDuplicate.increment();
    }

    public void incrementCommandsQuarantined() {
        commandsQuarantined.increment();
    }

    public void incrementOutboxPublishFailures() {
        outboxPublishFailures.increment();
    }

    public void incrementDatabaseFailures() {
        databaseFailures.increment();
    }

    public void incrementReconciliationAttempts() {
        reconciliationAttempts.increment();
    }

    public void incrementControlFailures() {
        controlFailures.increment();
    }

    public void incrementAuditConflicts() {
        auditConflicts.increment();
    }

    public void recordCommandLatencyNanos(long nanos) {
        commandProcessingLatency.record(Math.max(0L, nanos), TimeUnit.NANOSECONDS);
    }

    public void setAgentAvailable(boolean available) {
        agentAvailableGauge.set(available ? 1 : 0);
    }
}

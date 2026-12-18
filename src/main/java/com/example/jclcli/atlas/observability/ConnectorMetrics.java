package com.example.jclcli.atlas.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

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

    public ConnectorMetrics(MeterRegistry registry) {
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

    public void recordCommandLatencyMs(long millis) {
        commandProcessingLatency.record(millis, TimeUnit.MILLISECONDS);
    }
}

package com.example.jclcli.atlas.reliability;

import com.example.jclcli.atlas.configuration.AtlasConnectorProperties;
import com.example.jclcli.atlas.configuration.ConfiguredTargetConfigurationResolver;
import com.example.jclcli.atlas.contract.ControlAction;
import com.example.jclcli.atlas.contract.ExecutionControlRequest;
import com.example.jclcli.atlas.contract.ExecutionObservation;
import com.example.jclcli.atlas.contract.ExecutionRequest;
import com.example.jclcli.atlas.contract.ExecutionStatus;
import com.example.jclcli.atlas.contract.ObservationKind;
import com.example.jclcli.atlas.contract.TargetSnapshot;
import com.example.jclcli.atlas.integration.SimulatedNativeAgentAdapter;
import com.example.jclcli.atlas.integration.SimulatedNativeAgentAdapter.BehaviorMode;
import com.example.jclcli.atlas.kafka.ObservationPublisher;
import com.example.jclcli.atlas.persistence.CommandInboxRepository;
import com.example.jclcli.atlas.persistence.ConnectorOutboxRepository;
import com.example.jclcli.atlas.persistence.ConnectorOutboxRepository.OutboxRecord;
import com.example.jclcli.atlas.persistence.ControlInboxRepository;
import com.example.jclcli.atlas.persistence.ControlInboxRepository.ControlInboxRecord;
import com.example.jclcli.atlas.persistence.ObservationCursorRepository;
import com.example.jclcli.atlas.persistence.ObservationCursorRepository.CursorRecord;
import com.example.jclcli.atlas.persistence.SubmissionIntentRepository;
import com.example.jclcli.atlas.persistence.SubmissionIntentRepository.SubmissionIntentRecord;
import com.example.jclcli.atlas.port.NativeEvent;
import com.example.jclcli.atlas.port.SubmissionReceipt;
import com.example.jclcli.atlas.service.ControlCommandService;
import com.example.jclcli.atlas.service.ControlCommandService.ControlHandlingOutcome;
import com.example.jclcli.atlas.service.ExecutionCommandService;
import com.example.jclcli.atlas.service.ExecutionCommandService.CommandHandlingOutcome;
import com.example.jclcli.atlas.service.ExecutionCommandService.TransientRegistryException;
import com.example.jclcli.atlas.service.ExecutionLifecycleService;
import com.example.jclcli.atlas.service.ObservationService;
import com.example.jclcli.atlas.worker.OutboxRelay;
import com.example.jclcli.atlas.worker.RecoveryWorker;
import com.example.jclcli.atlas.worker.SubmissionWorker;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.reset;

/**
 * Exhaustive reliability, crash-boundary, idempotency, outbox backoff, lease fencing,
 * reconciliation, cancellation race, and bounded-concurrency verification suite.
 * Covers Mandatory Scenarios #8-#16, #26-#44, and #48-#50.
 */
@SpringBootTest(properties = {
        "tk5.cli.enabled=false",
        "mainframe.kafka.enabled=false",
        "atlas.connector-runtime.kafka.enabled=false",
        "atlas.connector-runtime.workers.scheduling-enabled=false",
        "atlas.connector-runtime.workers.max-concurrent-dispatches=4",
        "atlas.connector-runtime.workers.lease-duration-ms=15000",
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.datasource.url=jdbc:h2:mem:atlas_reliability_it;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH;DB_CLOSE_DELAY=-1"
})
@ActiveProfiles({"test", "local-simulator"})
@EmbeddedKafka(partitions = 1, topics = {"atlas.execution.observed.v1"})
class AtlasConnectorReliabilityTest {

    private static final Instant BASE_TIME = Instant.parse("2026-12-12T03:30:00Z");

    @TestConfiguration
    static class MutableClockConfig {
        @Bean
        @Primary
        MutableClock testMutableClock() {
            return new MutableClock();
        }
    }

    static class MutableClock extends Clock {
        private final AtomicReference<Instant> current = new AtomicReference<>(BASE_TIME);

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return current.get();
        }

        void set(Instant instant) {
            current.set(instant);
        }

        void advance(Duration delta) {
            current.updateAndGet(t -> t.plus(delta));
        }
    }

    @Autowired private MutableClock mutableClock;
    @Autowired private AtlasConnectorProperties properties;
    @Autowired private ConfiguredTargetConfigurationResolver targetResolver;
    @Autowired private ExecutionCommandService executionCommandService;
    @Autowired private ControlCommandService controlCommandService;
    @Autowired private ExecutionLifecycleService lifecycleService;
    @Autowired private ObservationService observationService;
    @Autowired private SimulatedNativeAgentAdapter simulator;
    @Autowired private SubmissionWorker submissionWorker;
    @Autowired private RecoveryWorker recoveryWorker;
    @Autowired private OutboxRelay outboxRelay;
    @Autowired private CommandInboxRepository commandInboxRepo;
    @Autowired private SubmissionIntentRepository intentRepo;
    @Autowired private ObservationCursorRepository cursorRepo;
    @Autowired private ConnectorOutboxRepository outboxRepo;
    @Autowired private ControlInboxRepository controlInboxRepo;
    @Autowired private TransactionTemplate txTemplate;
    @Autowired private JdbcTemplate jdbc;
    @Autowired private ObjectMapper mapper;

    @MockitoSpyBean
    private ObservationPublisher observationPublisher;

    @BeforeEach
    void setUp() {
        mutableClock.set(BASE_TIME);
        properties.getConnector().setRegistryAvailable(true);
        targetResolver.clearDynamicAndReloadDefaults();
        simulator.reset();
        reset(observationPublisher);
        jdbc.update("DELETE FROM connector_outbox");
        jdbc.update("DELETE FROM observation_audit");
        jdbc.update("DELETE FROM observation_cursor");
        jdbc.update("DELETE FROM control_inbox");
        jdbc.update("DELETE FROM submission_intent");
        jdbc.update("DELETE FROM command_inbox");
    }

    @AfterEach
    void restoreDefaults() {
        properties.getConnector().setRegistryAvailable(true);
        simulator.reset();
        reset(observationPublisher);
    }

    // Scenarios #8, #9, #10: Transient registry outage + immutable target snapshot pin
    @Test
    void transientRegistryUnavailableFailsLoudlyWithoutRejectionThenRecoversAndIsolatesTargetUpdates() throws Exception {
        properties.getConnector().setRegistryAvailable(false);
        ExecutionRequest req = request("evt-reg-1", "run-reg-1", "att-reg-1", 1);
        String json = mapper.writeValueAsString(req);

        assertThrows(TransientRegistryException.class, () ->
                executionCommandService.processRawExecutionRequest(json, "finance:run-reg-1",
                        "atlas.execution.requested.mainframe.v1", 0, 1L));
        assertTrue(commandInboxRepo.findByEventId("finance", "evt-reg-1").isEmpty());
        assertEquals(0, outboxRepo.countPendingBacklog());

        // Recover registry -> redelivery succeeds cleanly
        properties.getConnector().setRegistryAvailable(true);
        assertEquals(CommandHandlingOutcome.ACCEPTED,
                executionCommandService.processRawExecutionRequest(json, "finance:run-reg-1",
                        "atlas.execution.requested.mainframe.v1", 0, 1L));

        // Dynamic v4 registration must NOT mutate in-flight v3 attempt
        targetResolver.register(new TargetSnapshot(
                1, "finance", "reconciliation", "finance-mainframe-test", 4,
                "MAINFRAME", "JCL_BATCH_JOB", 2, "AGENT", "finance-cred-v4",
                Map.of("systemRef", "TK5", "lparRef", "LPAR-99", "lparId", "batch"),
                "mainframe-params-v1", List.of("businessDate"), List.of(),
                "o", "e", true, 512));

        submissionWorker.dispatchOnce();
        SubmissionIntentRecord rec = awaitInternalState("att-reg-1", "DISPATCHED");
        assertEquals(3, rec.targetVersion());
        assertTrue(rec.nativeExecutionId().contains("LPAR-01"), "Active v3 attempt must stay on v3 LPAR-01");
    }

    // Scenarios #11-#16: Duplicate eventId, conflicting eventId, duplicate attempt, conflicting params,
    // conflicting idempotencyKey reuse, poison pill quarantine
    @Test
    void enforcesInboxAndAttemptIdempotencyAndQuarantinesConflictsAndPoisonPills() throws Exception {
        ExecutionRequest req = request("evt-id-1", "run-id-1", "att-id-1", 1);
        String payload = mapper.writeValueAsString(req);

        assertEquals(CommandHandlingOutcome.ACCEPTED,
                executionCommandService.processRawExecutionRequest(payload, "finance:run-id-1", "t", 0, 1L));
        // Duplicate exact eventId
        assertEquals(CommandHandlingOutcome.DUPLICATE,
                executionCommandService.processRawExecutionRequest(payload, "finance:run-id-1", "t", 0, 1L));

        // Conflicting payload under SAME eventId
        ExecutionRequest modified = request("evt-id-1", "run-id-1", "att-id-1", 1);
        modified.setParameters(Map.of("businessDate", "2026-12-31"));
        assertEquals(CommandHandlingOutcome.QUARANTINED,
                executionCommandService.processRawExecutionRequest(
                        mapper.writeValueAsString(modified), "finance:run-id-1", "t", 0, 2L));
        assertTrue(cursorRepo.countAuditRecords("finance", "att-id-1") >= 1);

        // New eventId for SAME attemptId + identical execution semantics -> DUPLICATE
        ExecutionRequest redelivered = request("evt-id-2", "run-id-1", "att-id-1", 1);
        assertEquals(CommandHandlingOutcome.DUPLICATE,
                executionCommandService.processRawExecutionRequest(
                        mapper.writeValueAsString(redelivered), "finance:run-id-1", "t", 0, 3L));

        // New eventId for SAME attemptId with different parameters -> QUARANTINED
        ExecutionRequest conflictingAttempt = request("evt-id-3", "run-id-1", "att-id-1", 1);
        conflictingAttempt.setParameters(Map.of("businessDate", "2026-12-99"));
        assertEquals(CommandHandlingOutcome.QUARANTINED,
                executionCommandService.processRawExecutionRequest(
                        mapper.writeValueAsString(conflictingAttempt), "finance:run-id-1", "t", 0, 4L));

        // Different attemptId reusing SAME idempotencyKey -> QUARANTINED
        ExecutionRequest reusedKey = request("evt-id-4", "run-id-1", "att-id-2", 2);
        reusedKey.setIdempotencyKey(req.getIdempotencyKey());
        assertEquals(CommandHandlingOutcome.QUARANTINED,
                executionCommandService.processRawExecutionRequest(
                        mapper.writeValueAsString(reusedKey), "finance:run-id-1", "t", 0, 5L));

        // Poison pill malformed JSON -> QUARANTINED cleanly without exception
        assertEquals(CommandHandlingOutcome.QUARANTINED,
                executionCommandService.processRawExecutionRequest(
                        "{invalid-json", "finance:bad", "t", 0, 6L));

        // Only 1 dispatch happens for att-id-1
        submissionWorker.dispatchOnce();
        awaitInternalState("att-id-1", "DISPATCHED");
        assertEquals(1, simulator.getSubmitCallCount());
    }

    // Scenarios #26-#29: Crash after commit before ack/publish + Kafka outage exponential backoff keeping exact eventId
    @Test
    void outboxSurvivesBrokerOutageWithExponentialBackoffAndPreservesExactEventId() throws Exception {
        ExecutionRequest req = request("evt-outbox-1", "run-outbox-1", "att-outbox-1", 1);
        assertEquals(CommandHandlingOutcome.ACCEPTED,
                executionCommandService.processRawExecutionRequest(
                        mapper.writeValueAsString(req), "finance:run-outbox-1", "t", 0, 1L));

        List<OutboxRecord> initialOutbox = outboxRepo.findAllByAttempt("finance", "att-outbox-1");
        assertEquals(1, initialOutbox.size());
        String persistedEventId = initialOutbox.get(0).eventId();
        assertEquals("PENDING", initialOutbox.get(0).publishStatus());

        // Simulate Kafka broker outage during publishBlocking
        doThrow(new RuntimeException("Broker offline"))
                .when(observationPublisher).publishBlocking(anyString(), anyString(), anyString());

        assertEquals(0, outboxRelay.publishPendingOnce());

        OutboxRecord afterFirstFail = outboxRepo.findAllByAttempt("finance", "att-outbox-1").get(0);
        assertEquals("PENDING", afterFirstFail.publishStatus());
        assertEquals(1, afterFirstFail.publishAttempts());
        assertEquals(persistedEventId, afterFirstFail.eventId());
        assertTrue(afterFirstFail.nextRetryAt().isAfter(BASE_TIME));
        assertNotNull(afterFirstFail.lastError());

        // Immediate retry before backoff elapsed does not claim yet
        assertEquals(0, outboxRelay.publishPendingOnce());

        // Recover broker and advance mutable clock past backoff window
        reset(observationPublisher);
        mutableClock.set(afterFirstFail.nextRetryAt().plusSeconds(1));
        assertEquals(1, outboxRelay.publishPendingOnce());

        OutboxRecord published = outboxRepo.findAllByAttempt("finance", "att-outbox-1").get(0);
        assertEquals("PUBLISHED", published.publishStatus());
        assertEquals(persistedEventId, published.eventId(), "Redelivery must reuse exact durable eventId");
    }

    // Scenarios #30-#34: Duplicate/out-of-order/stale/terminal-regression/invalid evidence & early buffered events
    @Test
    void blocksDuplicateStaleRegressionInvalidObservationsAndBuffersEarlyNativeEvents() throws Exception {
        ExecutionRequest req = request("evt-obs-1", "run-obs-1", "att-obs-1", 1);
        executionCommandService.processRawExecutionRequest(
                mapper.writeValueAsString(req), "finance:run-obs-1", "t", 0, 1L);

        // Simulated hook buffers an early native event right BEFORE receipt updates submission_intent
        String preallocatedNativeId = "SIM:LPAR-01:JOB77777";
        NativeEvent earlyQueued = new NativeEvent(
                preallocatedNativeId, "nev-early-1", 1L, "QUEUED",
                null, null, "Early queue push", BASE_TIME, null, BASE_TIME.plusSeconds(1));
        assertFalse(lifecycleService.onNativeEvent(earlyQueued), "Event before nativeExecutionId persisted must buffer cleanly");

        simulator.setCustomSubmitHook(r -> {
            simulator.seedNativeState(preallocatedNativeId, ExecutionStatus.QUEUED, 0);
            return new SubmissionReceipt(
                    SubmissionReceipt.Outcome.ACKNOWLEDGED, preallocatedNativeId, "ACCEPTED",
                    BASE_TIME.plusMillis(100),
                    new com.example.jclcli.atlas.contract.Evidence("APPROVED_AGENT", preallocatedNativeId, null), null);
        });
        submissionWorker.dispatchOnce();
        SubmissionIntentRecord queued = awaitExecutionStatus("att-obs-1", ExecutionStatus.QUEUED);
        assertEquals(ExecutionStatus.QUEUED, queued.executionStatus());

        // Advance to RUNNING (sourceVersion=2)
        assertTrue(lifecycleService.onNativeEvent(new NativeEvent(
                preallocatedNativeId, "nev-run-2", 2L, "RUNNING",
                null, null, "Running", BASE_TIME.plusSeconds(2), null, BASE_TIME.plusSeconds(3))));

        // Duplicate nativeEventId ignored idempotently without audit conflict
        int auditBefore = cursorRepo.countAuditRecords("finance", "att-obs-1");
        assertFalse(lifecycleService.onNativeEvent(new NativeEvent(
                preallocatedNativeId, "nev-run-2", 2L, "RUNNING",
                null, null, "Duplicate", BASE_TIME.plusSeconds(2), null, BASE_TIME.plusSeconds(3))));
        assertEquals(auditBefore, cursorRepo.countAuditRecords("finance", "att-obs-1"));

        // Stale lower sourceVersion regression QUEUED after RUNNING -> blocked + audited
        assertFalse(lifecycleService.onNativeEvent(new NativeEvent(
                preallocatedNativeId, "nev-stale-1", 1L, "QUEUED",
                null, null, "Stale queued", BASE_TIME, null, BASE_TIME.plusSeconds(1))));
        assertTrue(cursorRepo.countAuditRecords("finance", "att-obs-1") > auditBefore);

        // Corrupt/invalid evidence -> blocked + audited
        int auditBeforeCorrupt = cursorRepo.countAuditRecords("finance", "att-obs-1");
        assertFalse(lifecycleService.onNativeEvent(new NativeEvent(
                preallocatedNativeId, "nev-corrupt", 3L, "CORRUPT_EVIDENCE",
                null, null, "Bad payload", null, null, BASE_TIME.plusSeconds(4))));
        assertTrue(cursorRepo.countAuditRecords("finance", "att-obs-1") > auditBeforeCorrupt);

        // Terminal SUCCEEDED
        assertTrue(lifecycleService.onNativeEvent(new NativeEvent(
                preallocatedNativeId, "nev-succ-4", 4L, "SUCCEEDED",
                0, null, "Completed OK", BASE_TIME.plusSeconds(2), BASE_TIME.plusSeconds(10), BASE_TIME.plusSeconds(10))));

        // Late terminal regression FAILED after SUCCEEDED -> blocked + audited, stays SUCCEEDED
        int auditBeforeTermReg = cursorRepo.countAuditRecords("finance", "att-obs-1");
        assertFalse(lifecycleService.onNativeEvent(new NativeEvent(
                preallocatedNativeId, "nev-late-fail", 5L, "FAILED",
                12, "ABEND", "Late failure", BASE_TIME.plusSeconds(2), BASE_TIME.plusSeconds(11), BASE_TIME.plusSeconds(11))));
        assertTrue(cursorRepo.countAuditRecords("finance", "att-obs-1") > auditBeforeTermReg);
        assertEquals(ExecutionStatus.SUCCEEDED,
                intentRepo.findByTenantAndAttempt("finance", "run-obs-1", "att-obs-1").orElseThrow().executionStatus());
    }

    // Scenarios #35-#38: Uncertain submission (NEVER blindly retried), deadline expiration, reconciliation
    @Test
    void uncertainSubmissionNeverBlindRetriesAndReconcilesProperlyAndDeadlineExpiresCleanly() throws Exception {
        // 1. Expired submission deadline before dispatch -> zero submit calls
        ExecutionRequest expiredReq = request("evt-exp-1", "run-exp-1", "att-exp-1", 1);
        expiredReq.setSubmissionDeadlineAt(BASE_TIME.plusSeconds(10));
        assertEquals(CommandHandlingOutcome.ACCEPTED,
                executionCommandService.processRawExecutionRequest(
                        mapper.writeValueAsString(expiredReq), "finance:run-exp-1", "t", 0, 1L));
        mutableClock.advance(Duration.ofSeconds(30));
        submissionWorker.dispatchOnce();
        SubmissionIntentRecord expRec = intentRepo.findByTenantAndAttempt("finance", "run-exp-1", "att-exp-1").orElseThrow();
        assertEquals(ExecutionStatus.FAILED, expRec.executionStatus());
        assertEquals("REJECTED", expRec.internalProcessingState());
        assertEquals(0, simulator.getSubmitCallCount());

        // 2. Uncertain submission -> stays UNKNOWN, submitCount MUST remain 1 across worker/recovery ticks
        ExecutionRequest uncReq = request("evt-unc-1", "run-unc-1", "att-unc-1", 1);
        uncReq.setSubmissionDeadlineAt(mutableClock.instant().plusSeconds(300));
        executionCommandService.processRawExecutionRequest(
                mapper.writeValueAsString(uncReq), "finance:run-unc-1", "t", 0, 2L);
        simulator.setModeForAttempt("att-unc-1", BehaviorMode.UNCERTAIN_SUBMISSION);

        submissionWorker.dispatchOnce();
        SubmissionIntentRecord uncRec = awaitExecutionStatus("att-unc-1", ExecutionStatus.UNKNOWN);
        assertEquals("UNCERTAIN", uncRec.internalProcessingState());
        assertEquals(1, simulator.getSubmitCallCount());

        // Multiple worker + recovery ticks MUST NOT re-submit
        submissionWorker.dispatchOnce();
        recoveryWorker.recoverOnce();
        recoveryWorker.recoverOnce();
        assertEquals(1, simulator.getSubmitCallCount(), "Uncertain submission MUST NEVER blindly retry");

        // RECONCILE without nativeExecutionId emits RECONCILIATION UNKNOWN (never fabricates outcome)
        ExecutionControlRequest reconcile = control("ctrl-rec-1", "creq-rec-1", "run-unc-1", "att-unc-1",
                ControlAction.RECONCILE, null, 3);
        assertEquals(ControlHandlingOutcome.PROCESSED,
                controlCommandService.processRawControlRequest(
                        mapper.writeValueAsString(reconcile), "finance:run-unc-1", "c", 0, 1L));

        List<OutboxRecord> uncOutbox = outboxRepo.findAllByAttempt("finance", "att-unc-1");
        ExecutionObservation lastObs = mapper.readValue(uncOutbox.get(uncOutbox.size() - 1).messagePayload(), ExecutionObservation.class);
        assertEquals(ObservationKind.RECONCILIATION, lastObs.observationKind());
        assertEquals(ExecutionStatus.UNKNOWN, lastObs.executionStatus());

        // Conflicting nativeExecutionId on subsequent control command when already stored -> REJECTED + audit
        String knownNative = "SIM:LPAR-01:JOB90909";
        jdbc.update("UPDATE submission_intent SET native_execution_id = ? WHERE attempt_id = ?", knownNative, "att-unc-1");
        ExecutionControlRequest badControl = control("ctrl-rec-bad", "creq-rec-bad", "run-unc-1", "att-unc-1",
                ControlAction.RECONCILE, "SIM:LPAR-01:JOBWRONG", 3);
        assertEquals(ControlHandlingOutcome.REJECTED,
                controlCommandService.processRawControlRequest(
                        mapper.writeValueAsString(badControl), "finance:run-unc-1", "c", 0, 2L));
        assertTrue(cursorRepo.countAuditRecords("finance", "att-unc-1") >= 1);
    }

    // Scenarios #39-#42: Early cancel before request, duplicate cancel, cancel racing success, unsupported cancel
    @Test
    void handlesEarlyDuplicateRacedAndUnsupportedCancellations() throws Exception {
        // 1. Early CANCEL before EXECUTION_REQUESTED arrives -> DEFERRED, then cancels before remote dispatch
        ExecutionControlRequest earlyCancel = control("ctrl-early-1", "creq-early-1", "run-early", "att-early",
                ControlAction.CANCEL, null, 3);
        assertEquals(ControlHandlingOutcome.DEFERRED,
                controlCommandService.processRawControlRequest(
                        mapper.writeValueAsString(earlyCancel), "finance:run-early", "c", 0, 1L));
        ControlInboxRecord deferred = controlInboxRepo.findByEventId("finance", "ctrl-early-1").orElseThrow();
        assertEquals("DEFERRED_NO_INTENT", deferred.processingStatus());

        ExecutionRequest lateReq = request("evt-early-1", "run-early", "att-early", 1);
        executionCommandService.processRawExecutionRequest(
                mapper.writeValueAsString(lateReq), "finance:run-early", "t", 0, 1L);
        submissionWorker.dispatchOnce();
        SubmissionIntentRecord cancelledBeforeDispatch = awaitExecutionStatus("att-early", ExecutionStatus.CANCELLED);
        assertEquals(ExecutionStatus.CANCELLED, cancelledBeforeDispatch.executionStatus());
        assertEquals(0, simulator.getSubmitCallCount(), "Cancelled-before-dispatch must not invoke remote submit");

        // 2. Duplicate CANCEL controlRequestId + CANCEL racing SUCCEEDED
        ExecutionRequest racedReq = request("evt-race-1", "run-race", "att-race", 1);
        simulator.setModeForAttempt("att-race", BehaviorMode.CANCEL_RACES_WITH_SUCCESS);
        executionCommandService.processRawExecutionRequest(
                mapper.writeValueAsString(racedReq), "finance:run-race", "t", 0, 2L);
        submissionWorker.dispatchOnce();
        SubmissionIntentRecord submitted = awaitExecutionStatus("att-race", ExecutionStatus.SUBMITTED);

        ExecutionControlRequest cancelRace = control("ctrl-race-1", "creq-race-1", "run-race", "att-race",
                ControlAction.CANCEL, submitted.nativeExecutionId(), 3);
        assertEquals(ControlHandlingOutcome.PROCESSED,
                controlCommandService.processRawControlRequest(
                        mapper.writeValueAsString(cancelRace), "finance:run-race", "c", 0, 2L));

        // Duplicate same controlRequestId under new eventId -> DUPLICATE
        ExecutionControlRequest dupCancel = control("ctrl-race-2", "creq-race-1", "run-race", "att-race",
                ControlAction.CANCEL, submitted.nativeExecutionId(), 3);
        assertEquals(ControlHandlingOutcome.DUPLICATE,
                controlCommandService.processRawControlRequest(
                        mapper.writeValueAsString(dupCancel), "finance:run-race", "c", 0, 3L));

        recoveryWorker.recoverOnce();
        assertEquals(ExecutionStatus.SUCCEEDED,
                intentRepo.findByTenantAndAttempt("finance", "run-race", "att-race").orElseThrow().executionStatus());

        // 3. Unsupported cancel target -> CONTROL_OBSERVATION records unsupported error without fake CANCELLED
        targetResolver.register(new TargetSnapshot(
                1, "finance", "reconciliation", "finance-nocancel", 1,
                "MAINFRAME", "JCL_BATCH_JOB", 1, "AGENT", "cred",
                Map.of("systemRef", "TK5", "lparRef", "LPAR-01", "lparId", "prod"),
                "mainframe-params-v1", List.of("businessDate", "MESSAGE"), List.of(),
                "o", "e", false, 512));
        ExecutionRequest noCancelReq = request("evt-nocan-1", "run-nocan", "att-nocan", 1);
        noCancelReq.setTargetRef("finance-nocancel");
        noCancelReq.setTargetVersion(1);
        executionCommandService.processRawExecutionRequest(
                mapper.writeValueAsString(noCancelReq), "finance:run-nocan", "t", 0, 3L);
        submissionWorker.dispatchOnce();
        SubmissionIntentRecord ncActive = awaitExecutionStatus("att-nocan", ExecutionStatus.SUBMITTED);

        ExecutionControlRequest ncCtrl = control("ctrl-nc-1", "creq-nc-1", "run-nocan", "att-nocan",
                ControlAction.CANCEL, ncActive.nativeExecutionId(), 1);
        ncCtrl.setTargetRef("finance-nocancel");
        assertEquals(ControlHandlingOutcome.PROCESSED,
                controlCommandService.processRawControlRequest(
                        mapper.writeValueAsString(ncCtrl), "finance:run-nocan", "c", 0, 4L));

        SubmissionIntentRecord ncAfter = intentRepo.findByTenantAndAttempt("finance", "run-nocan", "att-nocan").orElseThrow();
        assertNotEquals(ExecutionStatus.CANCELLED, ncAfter.executionStatus());
        List<OutboxRecord> ncOutbox = outboxRepo.findAllByAttempt("finance", "att-nocan");
        ExecutionObservation ncObs = mapper.readValue(ncOutbox.get(ncOutbox.size() - 1).messagePayload(), ExecutionObservation.class);
        assertEquals(ObservationKind.CONTROL_OBSERVATION, ncObs.observationKind());
        assertNotNull(ncObs.error());
    }

    // Scenarios #43, #44, #48: Worker claim contention, expired lease fencing token, bounded concurrency
    @Test
    void enforcesDisjointWorkerClaimsFencingTokensAndBoundedConcurrency() throws Exception {
        // 1. Concurrent claim contention across 2 workers -> disjoint intent claims
        for (int i = 0; i < 6; i++) {
            ExecutionRequest r = request("evt-claim-" + i, "run-claim-" + i, "att-claim-" + i, 1);
            executionCommandService.processRawExecutionRequest(
                    mapper.writeValueAsString(r), "finance:run-claim-" + i, "t", 0, i);
        }

        ExecutorService claimPool = Executors.newFixedThreadPool(2);
        Callable<List<SubmissionIntentRecord>> claimTaskA = () -> txTemplate.execute(s ->
                intentRepo.claimPendingIntents("worker-A", BASE_TIME.plusSeconds(15), BASE_TIME, 3));
        Callable<List<SubmissionIntentRecord>> claimTaskB = () -> txTemplate.execute(s ->
                intentRepo.claimPendingIntents("worker-B", BASE_TIME.plusSeconds(15), BASE_TIME, 3));
        Future<List<SubmissionIntentRecord>> fA = claimPool.submit(claimTaskA);
        Future<List<SubmissionIntentRecord>> fB = claimPool.submit(claimTaskB);
        List<SubmissionIntentRecord> claimsA = fA.get();
        List<SubmissionIntentRecord> claimsB = fB.get();
        claimPool.shutdownNow();

        Set<UUID> seen = new HashSet<>();
        assertNotNull(claimsA);
        assertNotNull(claimsB);
        for (SubmissionIntentRecord c : claimsA) {
            assertTrue(seen.add(c.intentId()), "Duplicate claim detected");
        }
        for (SubmissionIntentRecord c : claimsB) {
            assertTrue(seen.add(c.intentId()), "Workers claimed overlapping intent");
        }
        assertEquals(6, seen.size());

        // 2. Expired worker lease recovery & stale fencing rejection
        SubmissionIntentRecord target = claimsA.get(0);
        long staleFence = target.fencingToken();
        mutableClock.advance(Duration.ofSeconds(30)); // Exceed 15s lease
        recoveryWorker.recoverOnce();

        SubmissionIntentRecord fenced = intentRepo.findByIntentId(target.intentId()).orElseThrow();
        assertTrue(fenced.fencingToken() > staleFence);
        assertEquals(ExecutionStatus.UNKNOWN, fenced.executionStatus());

        // Stale worker tries to write delayed ACKNOWLEDGED with old fencingToken -> REJECTED!
        boolean staleWriteAccepted = intentRepo.recordSubmissionOutcomeWithFencing(
                target.intentId(), staleFence, "DISPATCHED", ExecutionStatus.SUBMITTED,
                "SIM:LPAR-01:STALE99", mutableClock.instant(), fenced.observationSequence() + 1, mutableClock.instant());
        assertFalse(staleWriteAccepted, "Stale worker with superseded fencing_token must be rejected");

        // 3. Bounded dispatch concurrency <= max-concurrent-dispatches (4)
        jdbc.update("DELETE FROM connector_outbox");
        jdbc.update("DELETE FROM observation_audit");
        jdbc.update("DELETE FROM observation_cursor");
        jdbc.update("DELETE FROM control_inbox");
        jdbc.update("DELETE FROM submission_intent");
        jdbc.update("DELETE FROM command_inbox");
        simulator.reset();
        simulator.setSimulatedSubmitDelayMs(120L);
        simulator.setDefaultMode(BehaviorMode.FAST_SUCCESS_SKIP_PROGRESS);

        for (int i = 0; i < 10; i++) {
            ExecutionRequest r = request("evt-conc-" + i, "run-conc-" + i, "att-conc-" + i, 1);
            r.setSubmissionDeadlineAt(mutableClock.instant().plusSeconds(600));
            executionCommandService.processRawExecutionRequest(
                    mapper.writeValueAsString(r), "finance:run-conc-" + i, "t", 0, i);
        }

        Instant concDeadline = Instant.now().plusSeconds(15);
        while (Instant.now().isBefore(concDeadline)) {
            submissionWorker.dispatchOnce();
            if (simulator.getSubmitCallCount() >= 10) {
                break;
            }
            Thread.sleep(25);
        }
        // Wait for final concurrent dispatches to record ACKNOWLEDGED
        for (int i = 0; i < 10; i++) {
            awaitExecutionStatus("att-conc-" + i, ExecutionStatus.SUBMITTED);
        }
        assertEquals(10, simulator.getSubmitCallCount());
        assertTrue(simulator.getPeakSubmitConcurrency() <= submissionWorker.maxConcurrentDispatches(),
                "Peak concurrent submits (" + simulator.getPeakSubmitConcurrency() + ") exceeded cap "
                        + submissionWorker.maxConcurrentDispatches());
    }

    private ExecutionRequest request(String eventId, String jobRunId, String attemptId, int attemptNumber) {
        ExecutionRequest req = new ExecutionRequest();
        req.setSchemaVersion(1);
        req.setEventId(eventId);
        req.setEventType("EXECUTION_REQUESTED");
        req.setOccurredAt(mutableClock.instant());
        req.setTenantId("finance");
        req.setApplicationId("reconciliation");
        req.setWorkflowRunId("wf-rel");
        req.setNodeId("mainframe-batch");
        req.setJobRunId(jobRunId);
        req.setAttemptId(attemptId);
        req.setAttemptNumber(attemptNumber);
        req.setConnectorType("MAINFRAME");
        req.setJobType("JCL_BATCH_JOB");
        req.setTargetRef("finance-mainframe-test");
        req.setTargetVersion(3);
        req.setJobDefinitionVersion(1);
        req.setIdempotencyKey("finance:" + jobRunId + ":" + attemptNumber);
        req.setCorrelationId("corr-" + attemptId);
        req.setCausationId("cause-" + attemptId);
        req.setEffectivePriority("STANDARD");
        req.setParameters(new LinkedHashMap<>(Map.of("businessDate", "2026-12-12", "MESSAGE", "RELIABILITY")));
        req.setSubmissionDeadlineAt(mutableClock.instant().plusSeconds(300));
        return req;
    }

    private ExecutionControlRequest control(
            String eventId,
            String controlRequestId,
            String jobRunId,
            String attemptId,
            ControlAction action,
            String nativeExecutionId,
            int targetVersion) {
        ExecutionControlRequest ctrl = new ExecutionControlRequest();
        ctrl.setSchemaVersion(1);
        ctrl.setEventId(eventId);
        ctrl.setEventType("EXECUTION_CONTROL_REQUESTED");
        ctrl.setOccurredAt(mutableClock.instant());
        ctrl.setTenantId("finance");
        ctrl.setApplicationId("reconciliation");
        ctrl.setWorkflowRunId("wf-rel");
        ctrl.setNodeId("mainframe-batch");
        ctrl.setJobRunId(jobRunId);
        ctrl.setAttemptId(attemptId);
        ctrl.setConnectorType("MAINFRAME");
        ctrl.setTargetRef("finance-mainframe-test");
        ctrl.setTargetVersion(targetVersion);
        ctrl.setCorrelationId("corr-" + attemptId);
        ctrl.setControlAction(action.name());
        ctrl.setControlRequestId(controlRequestId);
        ctrl.setNativeExecutionId(nativeExecutionId);
        ctrl.setReason("Reliability test control");
        return ctrl;
    }

    private SubmissionIntentRecord awaitInternalState(String attemptId, String expected) throws InterruptedException {
        Instant deadline = Instant.now().plusSeconds(10);
        while (Instant.now().isBefore(deadline)) {
            var opt = intentRepo.findByTenantAndAttemptId("finance", attemptId);
            if (opt.isPresent() && expected.equals(opt.get().internalProcessingState())) {
                return opt.get();
            }
            Thread.sleep(25);
        }
        fail("Timed out waiting for internalProcessingState=" + expected + " on attemptId=" + attemptId);
        return null;
    }

    private SubmissionIntentRecord awaitExecutionStatus(String attemptId, ExecutionStatus expected) throws InterruptedException {
        Instant deadline = Instant.now().plusSeconds(10);
        while (Instant.now().isBefore(deadline)) {
            var opt = intentRepo.findByTenantAndAttemptId("finance", attemptId);
            if (opt.isPresent() && opt.get().executionStatus() == expected) {
                return opt.get();
            }
            Thread.sleep(25);
        }
        fail("Timed out waiting for executionStatus=" + expected + " on attemptId=" + attemptId);
        return null;
    }
}

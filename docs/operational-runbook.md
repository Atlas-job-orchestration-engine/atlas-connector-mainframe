# Operational Runbook — Atlas Mainframe Connector

## 1. Prometheus Metrics & Health Probes

Endpoints (port `9080` by default):
- `/actuator/health` (includes `mainframeAgentHealth` and DB probe; batch job failures never flip connector health to `DOWN`)
- `/actuator/health/liveness` & `/actuator/health/readiness`
- `/actuator/prometheus`
- `/api/atlas/capabilities`

Key metrics exported by `ConnectorMetrics` (`tag connector="MAINFRAME"`):
- Counters: `atlas.connector.commands.received`, `atlas.connector.commands.accepted`, `atlas.connector.commands.rejected`, `atlas.connector.commands.duplicate`, `atlas.connector.commands.quarantined`, `atlas.connector.observation.publish.failures`, `atlas.connector.database.failures`, `atlas.connector.reconciliation.attempts`, `atlas.connector.control.failures`, `atlas.connector.observation.conflicts`
- Gauges: `atlas.connector.submission.pending`, `atlas.connector.execution.active`, `atlas.connector.execution.uncertain`, `atlas.connector.outbox.backlog`, `atlas.connector.outbox.oldest.age.seconds`, `atlas.connector.agent.available`
- Timer: `atlas.connector.command.processing.latency`

## 2. Structured Log & Correlation Inspection

Every log event carries MDC fields when present (`eventId`, `tenantId`, `applicationId`, `workflowRunId`, `nodeId`, `jobRunId`, `attemptId`, `correlationId`, `nativeExecutionId`, `observationSequence`). Secret-bearing keys (`password`, `token`, `secret`, `credential`, `authorization`, `apikey`) are stripped via `PayloadRedactor` before logging or persisting `command_inbox.raw_redacted_payload`.

## 3. Common Incident Procedures

### 3.1 Uncertain Executions Rising (`atlas.connector.execution.uncertain > 0`)
1. Inspect `submission_intent` rows in `UNKNOWN` / `UNCERTAIN`:
   ```sql
   SELECT intent_id, tenant_id, job_run_id, attempt_id, target_ref, native_execution_id, updated_at
   FROM submission_intent
   WHERE execution_status = 'UNKNOWN'
   ORDER BY updated_at DESC;
   ```
2. Do **not** manually re-submit the job; check LPAR agent health (`/api/lpars` if local multi-LPAR controller is active) and Hercules/JES2 status.
3. Send an Atlas `RECONCILE` control command once the LPAR agent recovers or let `RecoveryWorker` run adaptive reconciliation.

### 3.2 Outbox Backlog / Oldest Age Growing (`atlas.connector.outbox.backlog`)
1. Inspect failed rows and `last_error`:
   ```sql
   SELECT tenant_id, attempt_id, observation_sequence, publish_attempts, next_retry_at, last_error
   FROM connector_outbox
   WHERE publish_status != 'PUBLISHED'
   ORDER BY created_at ASC;
   ```
2. Check Kafka broker health (`KAFKA_BOOTSTRAP_SERVERS`); `OutboxRelay` automatically resumes delivery with exponential backoff + jitter once Kafka recovers.

### 3.3 Quarantined Commands or Conflicting Native Observations
- Query `command_inbox WHERE processing_status = 'QUARANTINED'` and `observation_audit ORDER BY recorded_at DESC` to inspect hash/parameter/status conflicts before escalating to Atlas or mainframe operations.

## 4. Test Execution Matrix & Local Environments

- **Embedded H2 (`MODE=PostgreSQL`) + `@EmbeddedKafka` + `SimulatedNativeAgentAdapter` / Mocked `LparOrchestratorService`**:
  ```bash
  mvn clean test
  ```
- **Real PostgreSQL 16 + Apache Kafka 3.8.1 via Testcontainers** (requires Docker daemon running):
  ```bash
  mvn clean verify
  ```
  Note: `AtlasConnectorPostgresKafkaIT` uses `@Testcontainers(disabledWithoutDocker = true)` so environments without `/var/run/docker.sock` skip that suite truthfully instead of failing build compilation.
- **Full Docker Compose Stack (PostgreSQL 16 + Apache Kafka 3.8.1 + Connector + Mock Atlas profile)**:
  ```bash
  docker compose up --build
  # Or trigger mock Atlas E2E sample run against Compose Kafka:
  CONNECTOR_SPRING_PROFILES=local-simulator,mock-atlas docker compose up --build
  ```

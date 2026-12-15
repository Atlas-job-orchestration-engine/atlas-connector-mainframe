# Kafka Communication, Message Formats, & Flow

This document describes how Apache Kafka communication works in the Mainframe Connector (`com.example.jclcli.atlas`), including topic contracts, message keys, JSON payload structures, and end-to-end delivery guarantees.

---

## 1. Topics, Consumer Group, & Message Key

Configured in [`application.properties`](../src/main/resources/application.properties) and [`KafkaConfiguration.java`](../src/main/java/com/example/jclcli/atlas/kafka/KafkaConfiguration.java):

| Direction | Topic | Event Type | Component |
| --- | --- | --- | --- |
| **Inbound** | `atlas.execution.requested.mainframe.v1` | `EXECUTION_REQUESTED` | [`ExecutionRequestConsumer.java`](../src/main/java/com/example/jclcli/atlas/kafka/ExecutionRequestConsumer.java) |
| **Inbound** | `atlas.execution.control.mainframe.v1` | `EXECUTION_CONTROL_REQUESTED` | [`ExecutionControlConsumer.java`](../src/main/java/com/example/jclcli/atlas/kafka/ExecutionControlConsumer.java) |
| **Outbound** | `atlas.execution.observed.v1` | `EXECUTION_OBSERVED` | [`OutboxRelay.java`](../src/main/java/com/example/jclcli/atlas/worker/OutboxRelay.java) → [`ObservationPublisher.java`](../src/main/java/com/example/jclcli/atlas/kafka/ObservationPublisher.java) |

- **Consumer Group**: `atlas-connector-mainframe-v1` (shared across connector replicas; `enable-auto-commit=false`; `AckMode.MANUAL_IMMEDIATE`).
- **Producer Durability**: `acks=all`, `enable.idempotence=true`.
- **Kafka Message Key (all 3 topics)**: `<tenantId>:<jobRunId>` (for example `finance:333333`). Both `ExecutionRequestValidator` and `ControlRequestValidator` reject records whose Kafka key does not match `tenantId:jobRunId`.

---

## 2. End-to-End Kafka Flow

```mermaid
sequenceDiagram
    participant Atlas as Atlas / Mock Atlas
    participant KafkaIn as Kafka Request / Control Topics
    participant Consumer as ExecutionRequestConsumer
    participant Cmd as ExecutionCommandService
    participant DB as PostgreSQL (Inbox/Intent/Outbox)
    participant Worker as SubmissionWorker
    participant Adapter as ExistingLparAgentAdapter
    participant LPAR as TK5 LPAR (mvsMF / LPARAGNT)
    participant Relay as OutboxRelay -> ObservationPublisher
    participant KafkaOut as Kafka Observed Topic

    Atlas->>KafkaIn: EXECUTION_REQUESTED (key tenantId:jobRunId)
    KafkaIn->>Consumer: Poll record (manual ack)
    Consumer->>Cmd: Validate schema, tenant, targetRef:version, params
    Cmd->>DB: TX: insert command_inbox + submission_intent + COMMAND_ACCEPTED outbox (seq=1)
    Cmd-->>Consumer: Committed
    Consumer-->>KafkaIn: ack.acknowledge() AFTER DB commit
    Relay->>DB: Claim PENDING outbox row
    Relay->>KafkaOut: Publish COMMAND_ACCEPTED (SUBMITTING, seq=1)

    Worker->>DB: Claim PENDING_DISPATCH with lease + fencing_token
    Note over Worker,LPAR: DB transaction closed before LPAR I/O
    Worker->>Adapter: submit(req, targetSnapshot)
    Adapter->>LPAR: Trigger registeredJobRef on LPAR
    LPAR-->>Adapter: trackingId / JES jobId
    Worker->>DB: Fenced TX: status=SUBMITTED, nativeExecutionId, outbox (seq=2)
    Relay->>KafkaOut: Publish SUBMISSION_ACKNOWLEDGED (SUBMITTED, seq=2)

    LPAR-->>Adapter: LPARAGNT push callback (/internal/lpars/{lparId}/events) or RecoveryWorker observe
    Adapter->>DB: Normalize -> NATIVE_TERMINAL outbox (seq=N, businessOutcome=UNDETERMINED)
    Relay->>KafkaOut: Publish NATIVE_TERMINAL (SUCCEEDED/FAILED/CANCELLED)
```

---

## 3. Message Formats (JSON)

JSON Schemas live in [`contracts/`](../contracts/) and sample payloads live in [`examples/`](../examples/).

### 3.1 Execution Request (`atlas.execution.requested.mainframe.v1`)

From [`examples/execution-request.json`](../examples/execution-request.json):

```json
{
  "schemaVersion": 1,
  "eventId": "11111111-1111-4111-8111-111111111111",
  "eventType": "EXECUTION_REQUESTED",
  "occurredAt": "2026-12-12T03:30:00Z",
  "tenantId": "finance",
  "applicationId": "reconciliation",
  "workflowRunId": "22222222-2222-4222-8222-222222222222",
  "nodeId": "mainframe-batch",
  "jobRunId": "33333333-3333-4333-8333-333333333333",
  "attemptId": "44444444-4444-4444-8444-444444444444",
  "attemptNumber": 1,
  "connectorType": "MAINFRAME",
  "jobType": "JCL_BATCH_JOB",
  "targetRef": "finance-mainframe-test",
  "targetVersion": 3,
  "jobDefinitionVersion": 1,
  "idempotencyKey": "finance:33333333-3333-4333-8333-333333333333:1",
  "correlationId": "finance-2026-12-12",
  "causationId": "55555555-5555-4555-8555-555555555555",
  "effectivePriority": "STANDARD",
  "parameters": {
    "businessDate": "2026-12-12",
    "MESSAGE": "FINANCE RECONCILIATION"
  },
  "submissionDeadlineAt": "2026-12-12T03:35:00Z"
}
```

- Benign additive fields are preserved via `@JsonAnySetter`.
- Structural keys (`script`, `inlineJcl`, `rawCommand`) inside `parameters` are rejected.

### 3.2 Control Request (`atlas.execution.control.mainframe.v1`)

Supports `controlAction` = `"CANCEL"` ([`examples/cancellation-request.json`](../examples/cancellation-request.json)) or `"RECONCILE"` ([`examples/reconciliation-request.json`](../examples/reconciliation-request.json)):

```json
{
  "schemaVersion": 1,
  "eventId": "77777777-7777-4777-8777-777777777777",
  "eventType": "EXECUTION_CONTROL_REQUESTED",
  "occurredAt": "2026-12-12T03:30:30Z",
  "tenantId": "finance",
  "applicationId": "reconciliation",
  "workflowRunId": "22222222-2222-4222-8222-222222222222",
  "nodeId": "mainframe-batch",
  "jobRunId": "33333333-3333-4333-8333-333333333333",
  "attemptId": "44444444-4444-4444-8444-444444444444",
  "connectorType": "MAINFRAME",
  "targetRef": "finance-mainframe-test",
  "targetVersion": 3,
  "correlationId": "finance-2026-12-12",
  "controlAction": "CANCEL",
  "controlRequestId": "cancel-101",
  "nativeExecutionId": "TK5:prod:JOB01234:prod-AT444444-abc12345",
  "reason": "AUTHORIZED_OPERATOR_REQUEST"
}
```

### 3.3 Execution Observation (`atlas.execution.observed.v1`)

From [`examples/execution-observation.json`](../examples/execution-observation.json):

```json
{
  "schemaVersion": 1,
  "eventId": "66666666-6666-4666-8666-666666666666",
  "eventType": "EXECUTION_OBSERVED",
  "occurredAt": "2026-12-12T03:31:00Z",
  "tenantId": "finance",
  "applicationId": "reconciliation",
  "workflowRunId": "22222222-2222-4222-8222-222222222222",
  "nodeId": "mainframe-batch",
  "jobRunId": "33333333-3333-4333-8333-333333333333",
  "attemptId": "44444444-4444-4444-8444-444444444444",
  "connectorType": "MAINFRAME",
  "targetRef": "finance-mainframe-test",
  "targetVersion": 3,
  "correlationId": "finance-2026-12-12",
  "causationId": "11111111-1111-4111-8111-111111111111",
  "observationKind": "NATIVE_TERMINAL",
  "executionStatus": "SUCCEEDED",
  "nativeExecutionId": "TK5:prod:JOB01234:prod-AT444444-abc12345",
  "nativeStatus": "COMPLETED",
  "observedAt": "2026-12-12T03:31:00Z",
  "observationSequence": 4,
  "evidence": {
    "source": "APPROVED_AGENT",
    "reference": "TK5:prod:JOB01234:prod-AT444444-abc12345",
    "nativeEventId": null
  },
  "timing": {
    "startedAt": "2026-12-12T03:30:10Z",
    "endedAt": "2026-12-12T03:31:00Z",
    "executionDurationMs": 50000
  },
  "businessOutcome": {
    "code": "UNDETERMINED"
  },
  "metrics": [
    {
      "name": "mainframe.return_code",
      "value": 0,
      "unit": "code",
      "observedAt": "2026-12-12T03:31:00Z",
      "source": "APPROVED_AGENT"
    },
    {
      "name": "execution.duration",
      "value": 50000,
      "unit": "ms",
      "observedAt": "2026-12-12T03:31:00Z",
      "source": "APPROVED_AGENT"
    }
  ],
  "error": null
}
```

Key contract invariants:
- `observationKind` values: `COMMAND_ACCEPTED`, `SUBMISSION_ACKNOWLEDGED`, `NATIVE_PROGRESS`, `NATIVE_TERMINAL`, `SUBMISSION_REJECTED`, `UNCERTAIN`, `RECONCILIATION`, `CONTROL_OBSERVATION`.
- `executionStatus` values: `SUBMITTING`, `SUBMITTED`, `QUEUED`, `RUNNING`, `SUCCEEDED`, `FAILED`, `CANCELLED`, `TIMED_OUT`, `UNKNOWN`.
- `observationSequence` starts at `1` and increments monotonically per `(tenantId, attemptId)`.
- Never emits `JOB_TERMINAL`, always sets `businessOutcome.code = "UNDETERMINED"`, and never leaks raw SYSOUT or secret values.

---

## 4. Reliability Guarantees in Kafka Processing

- **Inbox Deduplication & Quarantine**: Duplicate `eventId` or duplicate `(tenantId, jobRunId, attemptId)` with matching SHA-256 canonical fingerprint ([`CanonicalFingerprint.java`](../src/main/java/com/example/jclcli/atlas/security/CanonicalFingerprint.java)) is ignored as `DUPLICATE`. Conflicting payloads under the same `eventId`, `attemptId`, or `idempotencyKey`, as well as malformed JSON poison pills, are stored in `command_inbox` as `QUARANTINED` (with secrets stripped by [`PayloadRedactor.java`](../src/main/java/com/example/jclcli/atlas/security/PayloadRedactor.java)) and acked so they do not poison-loop the partition.
- **Transient Outages**: If the target registry is unavailable, `ExecutionCommandService` throws `TransientRegistryException`; the Kafka offset is **not** acked and `DefaultErrorHandler` retries cleanly without falsely rejecting the job.
- **Outbox Delivery**: If Kafka is temporarily unreachable during outbound publish, `OutboxRelay` keeps the exact persisted `eventId` and payload in `connector_outbox` and retries with exponential backoff + jitter until broker ack succeeds.

# Mainframe Execution Lifecycle & State Transitions

## 1. Two-State Separation (Internal Processing vs Atlas Execution Status)

The connector separates **internal orchestrator mechanics** (`submission_intent.internal_processing_state`) from **reported Atlas execution status** (`submission_intent.execution_status`).

| Phase | Internal State | Reported `executionStatus` | Emitted `observationKind` |
| --- | --- | --- | --- |
| Durable command accept | `PENDING_DISPATCH` | `SUBMITTING` | `COMMAND_ACCEPTED` |
| Worker claims lease | `CLAIMED` | `SUBMITTING` | (internal only) |
| Remote ack received | `DISPATCHED` | `SUBMITTED` | `SUBMISSION_ACKNOWLEDGED` |
| LPAR push / monitor queued | `DISPATCHED` | `QUEUED` | `NATIVE_PROGRESS` |
| LPAR push / monitor active | `DISPATCHED` | `RUNNING` | `NATIVE_PROGRESS` |
| Definite pre-exec rejection | `REJECTED` | `FAILED` | `SUBMISSION_REJECTED` |
| Uncertain transport / lease expiry | `UNCERTAIN` | `UNKNOWN` | `UNCERTAIN` |
| Cancel requested in-flight | `CANCEL_REQUESTED` | (preserved active until observed) | `CONTROL_OBSERVATION` |
| Terminal observed (`SUCCEEDED`, `FAILED`, `CANCELLED`, `TIMED_OUT`) | `TERMINAL` | Terminal status | `NATIVE_TERMINAL` |

## 2. End-to-End Nominal Sequence

```mermaid
sequenceDiagram
    participant Atlas as Atlas Coordinator
    participant KafkaIn as Kafka Request Topic
    participant Cmd as ExecutionCommandService
    participant DB as PostgreSQL (Inbox/Intent/Outbox)
    participant Worker as SubmissionWorker
    participant Adapter as ExistingLparAgentAdapter
    participant LPAR as LPAR Agent / MVS TK5
    participant Relay as OutboxRelay -> Kafka Observed

    Atlas->>KafkaIn: EXECUTION_REQUESTED (key tenantId:jobRunId)
    KafkaIn->>Cmd: Poll record (manual ack)
    Cmd->>DB: TX: insert command_inbox + submission_intent + COMMAND_ACCEPTED outbox
    Cmd-->>KafkaIn: ack.acknowledge() AFTER commit
    Relay->>DB: Claim & publish PENDING outbox
    Relay-->>Atlas: COMMAND_ACCEPTED (seq 1, status SUBMITTING)

    Worker->>DB: Claim PENDING_DISPATCH -> CLAIMED (lease + fencing_token)
    Note over Worker,Adapter: TX closed before native call
    Worker->>Adapter: submit(req, targetSnapshot)
    Adapter->>LPAR: Trigger registeredJobRef on LPAR
    LPAR-->>Adapter: native trackingId / JES jobId
    Adapter-->>Worker: SubmissionReceipt (ACKNOWLEDGED)
    Worker->>DB: TX (WHERE fencing_token = ?): state=DISPATCHED, status=SUBMITTED, SUB_ACK outbox
    Relay-->>Atlas: SUBMISSION_ACKNOWLEDGED (seq 2)

    LPAR-->>Adapter: LPARAGNT push completion (SUCCEEDED CC 0000)
    Adapter->>DB: Normalize -> NATIVE_TERMINAL outbox (seq 3, businessOutcome=UNDETERMINED)
    Relay-->>Atlas: NATIVE_TERMINAL (seq 3)
```

## 3. Fast & Terminal-Skip Rule

If native execution completes immediately without emitting `QUEUED` or `RUNNING` events, `ObservationService` transitions directly from `SUBMITTED` to `NATIVE_TERMINAL` without fabricating synthetic intermediate progress observations.

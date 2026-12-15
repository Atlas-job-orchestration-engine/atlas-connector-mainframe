# Failure Handling, Recovery, & Idempotency Model

## 1. Crash-Boundary & Transaction Rules

No remote LPAR agent network I/O ever occurs inside a PostgreSQL transaction, and no Kafka offset acknowledgment ever executes before the durable transaction commits:

```mermaid
stateDiagram-v2
    [*] --> PENDING_DISPATCH: Command TX commits
    PENDING_DISPATCH --> REJECTED: Expired deadline / Cancel before dispatch
    PENDING_DISPATCH --> CLAIMED: Worker lease + fencing_token++
    CLAIMED --> DISPATCHED: Receipt ACKNOWLEDGED (fenced CAS)
    CLAIMED --> REJECTED: Receipt REJECTED (fenced CAS)
    CLAIMED --> UNCERTAIN: Receipt UNCERTAIN or Lease Expired
    DISPATCHED --> CANCEL_REQUESTED: CANCEL received while active
    DISPATCHED --> TERMINAL: NATIVE_TERMINAL observed
    CANCEL_REQUESTED --> TERMINAL: Cancel observed / Already terminal
    UNCERTAIN --> DISPATCHED: RECONCILE proves active
    UNCERTAIN --> TERMINAL: RECONCILE proves terminal
```

| Failure Point | System Behavior | Outcome |
| --- | --- | --- |
| Registry / DB down on consume | Throws `TransientRegistryException`; no `command_inbox` or `REJECTED` row written; Kafka offset not acked | Redelivered cleanly when healthy |
| Crash before Command TX commits | Kafka offset unacked; DB rolled back | Cleanly redelivered on rebalance/restart |
| Crash after Command TX commits, before Kafka ack | Redelivered message hits `command_inbox (tenant_id, event_id)` + `submission_intent (tenant_id, job_run_id, attempt_id)` | Returns `DUPLICATE`; 1 intent, `OutboxRelay` delivers `COMMAND_ACCEPTED` |
| Conflicting payload on duplicate `eventId` or `attemptId` | SHA-256 `CanonicalFingerprint` or attempt metadata mismatch | Marked `QUARANTINED`, logged to `observation_audit`, counter incremented |
| Lease expires while worker `CLAIMED` | `RecoveryWorker` fences row (`fencing_token++`, state `UNCERTAIN`, status `UNKNOWN`), emits `UNCERTAIN` & invokes `ReconciliationService` | Stale worker fenced write (`WHERE fencing_token = ?`) returns `0` rows updated & audits `STALE_WORKER_FENCED` |
| Uncertain submission (`IOException` / timeout) | `nativeIdempotency == UNSUPPORTED` -> NEVER blindly retried | Remains `UNKNOWN` until `RECONCILE` or native status lookup establishes truth |
| Outbox publish fails (Kafka broker outage) | `OutboxRelay` keeps exact `event_id` and JSON payload, increments `publish_attempts`, sets exponential backoff + jitter `next_retry_at` | Delivered at-least-once when broker recovers |

## 2. Out-of-Order, Early, Stale, and Regressive Observations

- **Early Native Push Events**: Push callbacks arriving before `recordSubmissionReceipt` commits `native_execution_id` are buffered briefly in `ExecutionLifecycleService` and drained automatically right after receipt commit; `ExecutionLifecycleService` also resolves both exact `<systemRef>:<lparId>:<jobId>:<trackingId>` and `%:<lparId>:%:<trackingId>` durable suffix matches.
- **Duplicate `nativeEventId`**: Dropped idempotently without polluting `observation_audit`.
- **Stale / Regressive `nativeSourceVersion` or Status**: Lower `nativeSourceVersion` or regressive transition (`QUEUED` after `RUNNING`, or anything after terminal `SUCCEEDED`/`FAILED`/`CANCELLED`/`TIMED_OUT`) is blocked and audited in `observation_audit`.
- **Early Cancellation**: `CANCEL` arriving before `EXECUTION_REQUESTED` persists as `DEFERRED_NO_INTENT` in `control_inbox`; when `EXECUTION_REQUESTED` arrives afterward, `SubmissionIntent` starts with `cancel_requested = TRUE` and cancels prior to any native submission.

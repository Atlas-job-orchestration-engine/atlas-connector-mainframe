# Atlas Event Contracts & Capability Descriptor (Proposed v1.0)

JSON Schemas live in [`contracts/`](../contracts/) and sample payloads live in [`examples/`](../examples/).

## 1. Kafka Topics, Group, and Key

- **Execution Request Topic**: `atlas.execution.requested.mainframe.v1` (`EXECUTION_REQUESTED`)
- **Execution Control Topic**: `atlas.execution.control.mainframe.v1` (`EXECUTION_CONTROL_REQUESTED`)
- **Execution Observation Topic**: `atlas.execution.observed.v1` (`EXECUTION_OBSERVED`)
- **Consumer Group**: `atlas-connector-mainframe-v1` (shared across all connector replicas; `enable-auto-commit=false`; `AckMode.MANUAL_IMMEDIATE`)
- **Message Key (all three topics)**: `tenantId:jobRunId` (for example `finance:333333`)

## 2. Inbound Contracts

### 2.1 `EXECUTION_REQUESTED` ([schema](../contracts/execution-request-v1.schema.json))

Validated by `ExecutionRequestValidator`:
- Enforces `schemaVersion == 1`, `connectorType == "MAINFRAME"`, `jobType == "JCL_BATCH_JOB"`, `eventType == "EXECUTION_REQUESTED"`.
- Requires Kafka key equal to `tenantId:jobRunId`.
- Verifies tenant authorization (`TenantAuthorizationService`) against `atlas.connector-runtime.connector.authorized-tenants`.
- Resolves `(tenantId, targetRef, targetVersion)` strictly to an immutable `TargetSnapshot` (fails transiently with `TransientRegistryException` if registry unavailable).
- Validates required parameter keys, allowed parameter keys, banned structural keys (`script`, `inlineJcl`, `rawCommand`), and serialized parameter size limits (`maxParametersBytes`, default `8192`).
- Preserves unknown benign additive properties (`@JsonAnySetter`) without failing schema parsing.

### 2.2 `EXECUTION_CONTROL_REQUESTED` ([schema](../contracts/execution-control-v1.schema.json))

Validated by `ControlRequestValidator`:
- Supported `controlAction` values: `CANCEL`, `RECONCILE` (any other action is rejected as `UNSUPPORTED_CONTROL_ACTION`).
- Requires valid `controlRequestId`, matching Kafka key `tenantId:jobRunId`, authorized tenant, and matching target snapshot.

## 3. Outbound Contract: `EXECUTION_OBSERVED` ([schema](../contracts/execution-observation-v1.schema.json))

Produced solely through `connector_outbox` -> `OutboxRelay` -> `ObservationPublisher`:
- `observationKind` enum:
  - `COMMAND_ACCEPTED`
  - `SUBMISSION_ACKNOWLEDGED`
  - `NATIVE_PROGRESS`
  - `NATIVE_TERMINAL`
  - `SUBMISSION_REJECTED`
  - `UNCERTAIN`
  - `RECONCILIATION`
  - `CONTROL_OBSERVATION`
- `executionStatus` enum: `SUBMITTING`, `SUBMITTED`, `QUEUED`, `RUNNING`, `SUCCEEDED`, `FAILED`, `CANCELLED`, `TIMED_OUT`, `UNKNOWN`.
- **Forbidden fields/values**: Never emits `JOB_TERMINAL`; `businessOutcome.code` is always `"UNDETERMINED"`; raw SYSOUT/spool buffers and secret values are never placed into observations or logs.
- `observationSequence` starts at `1` on `COMMAND_ACCEPTED` and increments monotonically per `(tenantId, attemptId)`.

## 4. Machine-Readable Capability Descriptor (`GET /api/atlas/capabilities`)

`ExistingLparAgentAdapter.capabilities()` exposes explicit support levels:

| Capability Key | Classification | Notes |
| --- | --- | --- |
| `execution.submit` | `SUPPORTED` | Submits approved `registeredJobRef` templates to target LPAR |
| `execution.scopedNativeIdentity` | `SUPPORTED` | Format `<systemRef>:<lparId>:<jobId>:<trackingId>` |
| `observation.statusLookup` | `SUPPORTED` | Uses MVSMF/Hercules/LPARAGNT status lookup |
| `observation.nativePushEvents` | `CONDITIONAL` | Active when in-LPAR `LPARAGNT` STC pushes completion events to `/api/lpars/agent/events` |
| `control.cancel` | `CONDITIONAL` | Enabled per immutable target snapshot (`cancellationSupported`); requires JES job ID & agent support |
| `control.reconcile` | `SUPPORTED` | Queries native execution state & emits `RECONCILIATION` observation |
| `execution.nativeIdempotency` | `UNSUPPORTED` | JES2 JCL card submission is non-idempotent; connector never blindly retries uncertain submissions |
| `metrics.returnCode` | `CONDITIONAL` | Reported as `mainframe.return_code` when step/job CC is parsed |
| `metrics.executionDuration` | `CONDITIONAL` | Reported as `execution.duration` (ms) when start & end timestamps exist |
| `output.boundedRedactedReference` | `SUPPORTED` | Bounded diagnostic summary only; raw SYSOUT omitted |

# Atlas Mainframe Connector

## 1. Execution Flow

```mermaid
sequenceDiagram
    participant Atlas as Atlas Coordinator
    participant Kafka as Apache Kafka
    participant Conn as Mainframe Connector (9080)
    participant DB as PostgreSQL
    participant LPAR as LPAR Agent / mvsMF (HTTP)
    participant MVS as MVS JES2 + LPARAGNT

    Atlas->>Kafka: EXECUTION_REQUESTED (atlas.execution.requested.mainframe.v1)
    Kafka->>Conn: ExecutionRequestConsumer
    Conn->>DB: Lookup target_configuration (lpar_id, jcl_dsn)
    Conn->>DB: Insert command_inbox + submission_intent + outbox (#1 COMMAND_ACCEPTED)
    Conn-->>Kafka: OutboxRelay -> atlas.execution.observed.v1 (#1 SUBMITTING)

    Conn->>DB: Lookup lpar_connection (agent_url, auth_mode=BASIC)
    Conn->>LPAR: PUT /zosmf/restjobs/jobs {"file":"//'HERC01.TEST.CNTL(HELLO)'"}
    LPAR->>MVS: Submit JCL DSN to JES2 (JOB00029)
    LPAR-->>Conn: 200 OK {jobname: COBOLJOB, jobid: JOB00029, status: ACTIVE}
    Conn->>DB: Update submission_intent + outbox (#2 SUBMISSION_ACKNOWLEDGED)
    Conn-->>Kafka: OutboxRelay -> atlas.execution.observed.v1 (#2 SUBMITTED)

    MVS->>MVS: COBOLJOB executes and terminates (CC 0000)
    MVS->>Conn: LPARAGNT pushes POST /internal/lpars/prod/events (JOB00029, CC 0000)
    Conn->>DB: Update submission_intent (SUCCEEDED) + observation_cursor + outbox (#3 NATIVE_TERMINAL)
    Conn-->>Kafka: OutboxRelay -> atlas.execution.observed.v1 (#3 SUCCEEDED)
```

1. **Consume Command:** `ExecutionRequestConsumer` reads `EXECUTION_REQUESTED` from `atlas.execution.requested.mainframe.v1`, validates schema/tenant, and resolves `(lpar_id, jcl_dsn)` from `target_configuration`.
2. **Persist Intent:** Connector writes `command_inbox`, `submission_intent` (`PENDING_DISPATCH`), and `connector_outbox` (`#1 COMMAND_ACCEPTED`), then commits Kafka offset.
3. **Trigger Mainframe DSN:** `SubmissionWorker` resolves `agent_url` from `lpar_connection` and calls `PUT /zosmf/restjobs/jobs` with `{"file":"//'HERC01.TEST.CNTL(HELLO)'"}` using runtime credentials (`LPAR_MVSMF_USER` / `LPAR_MVSMF_PASSWORD`).
4. **Acknowledge Native ID:** Connector saves `native_execution_id` (`TK5:prod:JOB00029:...`) and emits `#2 SUBMISSION_ACKNOWLEDGED` (`SUBMITTED`).
5. **Agent Push Callback:** When the job finishes in JES2, the in-MVS `LPARAGNT` task pushes an HTTP `POST` to `/internal/lpars/{lparId}/events` with the return code (`CC 0000`), ABEND, or JCL error.
6. **Publish Terminal Observation:** Connector updates `submission_intent` / `observation_cursor` and `OutboxRelay` publishes `#3 NATIVE_TERMINAL` to `atlas.execution.observed.v1`.

---

## 2. Kafka Topics & Message Formats

| Topic | Direction | Key | Purpose |
|---|---|---|---|
| `atlas.execution.requested.mainframe.v1` | Atlas → Connector | `tenantId:jobRunId` | Submit a mainframe JCL job |
| `atlas.execution.control.mainframe.v1` | Atlas → Connector | `tenantId:jobRunId` | `CANCEL` or `RECONCILE` an attempt |
| `atlas.execution.observed.v1` | Connector → Atlas | `tenantId:jobRunId` | Lifecycle observations (`EXECUTION_OBSERVED`) |

### Input: `EXECUTION_REQUESTED` (`atlas.execution.requested.mainframe.v1`)
Key: `finance:e2e-run-1797499588`
```json
{
  "schemaVersion": 1,
  "eventId": "evt-d6a93ab2-2794-4c18-a416-cbf1044d8283",
  "eventType": "EXECUTION_REQUESTED",
  "occurredAt": "2026-12-17T09:26:30Z",
  "tenantId": "finance",
  "applicationId": "reconciliation",
  "workflowRunId": "wf-e2e-run-1797499588",
  "nodeId": "cobol-hello",
  "jobRunId": "e2e-run-1797499588",
  "attemptId": "e2e-att-1797499588",
  "attemptNumber": 1,
  "connectorType": "MAINFRAME",
  "jobType": "JCL_BATCH_JOB",
  "targetRef": "finance-mainframe-test",
  "targetVersion": 3,
  "jobDefinitionVersion": 1,
  "idempotencyKey": "finance:e2e-run-1797499588:1",
  "correlationId": "corr-e2e-att-1797499588",
  "effectivePriority": "STANDARD",
  "parameters": {},
  "submissionDeadlineAt": "2026-12-17T09:31:30Z"
}
```

### Input: `EXECUTION_CONTROL_REQUESTED` (`atlas.execution.control.mainframe.v1`)
Key: `finance:e2e-run-1797499588`
```json
{
  "schemaVersion": 1,
  "eventId": "evt-ctrl-101",
  "eventType": "EXECUTION_CONTROL_REQUESTED",
  "occurredAt": "2026-12-17T09:27:00Z",
  "tenantId": "finance",
  "applicationId": "reconciliation",
  "workflowRunId": "wf-e2e-run-1797499588",
  "nodeId": "cobol-hello",
  "jobRunId": "e2e-run-1797499588",
  "attemptId": "e2e-att-1797499588",
  "connectorType": "MAINFRAME",
  "targetRef": "finance-mainframe-test",
  "targetVersion": 3,
  "correlationId": "corr-e2e-att-1797499588",
  "controlAction": "CANCEL",
  "controlRequestId": "cancel-101",
  "nativeExecutionId": "TK5:prod:JOB00029:prod-ATE2EATT-7a5e611a",
  "reason": "AUTHORIZED_OPERATOR_REQUEST"
}
```

### Output: `EXECUTION_OBSERVED` (`atlas.execution.observed.v1`)

**1) `COMMAND_ACCEPTED` (`SUBMITTING`)**
```json
{
  "schemaVersion": 1,
  "eventId": "79de26a5-b36e-4b01-80f9-e5648cdebcba",
  "eventType": "EXECUTION_OBSERVED",
  "occurredAt": "2026-12-17T09:26:31.546224056Z",
  "tenantId": "finance",
  "applicationId": "reconciliation",
  "workflowRunId": "wf-e2e-run-1797499588",
  "nodeId": "cobol-hello",
  "jobRunId": "e2e-run-1797499588",
  "attemptId": "e2e-att-1797499588",
  "connectorType": "MAINFRAME",
  "targetRef": "finance-mainframe-test",
  "targetVersion": 3,
  "correlationId": "corr-e2e-att-1797499588",
  "causationId": "evt-d6a93ab2-2794-4c18-a416-cbf1044d8283",
  "observationKind": "COMMAND_ACCEPTED",
  "executionStatus": "SUBMITTING",
  "nativeExecutionId": null,
  "nativeStatus": null,
  "observedAt": "2026-12-17T09:26:31.546224056Z",
  "observationSequence": 1,
  "evidence": {
    "source": "CONNECTOR_DURABLE_INBOX",
    "reference": "intent:5ed6dfe9-7f25-40b2-9416-5319226b78a3",
    "nativeEventId": null
  },
  "timing": null,
  "businessOutcome": { "code": "UNDETERMINED" },
  "metrics": [],
  "error": null
}
```

**2) `SUBMISSION_ACKNOWLEDGED` (`SUBMITTED`)**
```json
{
  "schemaVersion": 1,
  "eventId": "62abdb54-a18b-4c02-8414-4a7dc6047ea2",
  "eventType": "EXECUTION_OBSERVED",
  "occurredAt": "2026-12-17T09:26:32.272274117Z",
  "tenantId": "finance",
  "applicationId": "reconciliation",
  "workflowRunId": "wf-e2e-run-1797499588",
  "nodeId": "cobol-hello",
  "jobRunId": "e2e-run-1797499588",
  "attemptId": "e2e-att-1797499588",
  "connectorType": "MAINFRAME",
  "targetRef": "finance-mainframe-test",
  "targetVersion": 3,
  "correlationId": "corr-e2e-att-1797499588",
  "causationId": "evt-d6a93ab2-2794-4c18-a416-cbf1044d8283",
  "observationKind": "SUBMISSION_ACKNOWLEDGED",
  "executionStatus": "SUBMITTED",
  "nativeExecutionId": "TK5:prod:JOB00029:prod-ATE2EATT-7a5e611a",
  "nativeStatus": "ACTIVE",
  "observedAt": "2026-12-17T09:26:32.256700272Z",
  "observationSequence": 2,
  "evidence": {
    "source": "APPROVED_AGENT",
    "reference": "TK5:prod:JOB00029:prod-ATE2EATT-7a5e611a",
    "nativeEventId": null
  },
  "timing": null,
  "businessOutcome": { "code": "UNDETERMINED" },
  "metrics": [],
  "error": null
}
```

**3) `NATIVE_TERMINAL` (`SUCCEEDED`)**
```json
{
  "schemaVersion": 1,
  "eventId": "22fb1f38-f629-4870-bf9d-734e00c1d3a7",
  "eventType": "EXECUTION_OBSERVED",
  "occurredAt": "2026-12-17T09:26:33.168364483Z",
  "tenantId": "finance",
  "applicationId": "reconciliation",
  "workflowRunId": "wf-e2e-run-1797499588",
  "nodeId": "cobol-hello",
  "jobRunId": "e2e-run-1797499588",
  "attemptId": "e2e-att-1797499588",
  "connectorType": "MAINFRAME",
  "targetRef": "finance-mainframe-test",
  "targetVersion": 3,
  "correlationId": "corr-e2e-att-1797499588",
  "causationId": "evt-d6a93ab2-2794-4c18-a416-cbf1044d8283",
  "observationKind": "NATIVE_TERMINAL",
  "executionStatus": "SUCCEEDED",
  "nativeExecutionId": "TK5:prod:JOB00029:prod-ATE2EATT-7a5e611a",
  "nativeStatus": "CC 0000",
  "observedAt": "2026-12-17T09:26:33.160977672Z",
  "observationSequence": 3,
  "evidence": {
    "source": "APPROVED_AGENT",
    "reference": "TK5:prod:JOB00029:prod-ATE2EATT-7a5e611a",
    "nativeEventId": null
  },
  "timing": {
    "startedAt": "2026-12-17T09:26:32.256700Z",
    "endedAt": "2026-12-17T09:26:33.160977672Z",
    "executionDurationMs": 904
  },
  "businessOutcome": { "code": "UNDETERMINED" },
  "metrics": [
    {
      "name": "mainframe.return_code",
      "value": 0,
      "unit": "code",
      "observedAt": "2026-12-17T09:26:33.160977672Z",
      "source": "APPROVED_AGENT"
    },
    {
      "name": "execution.duration",
      "value": 904,
      "unit": "ms",
      "observedAt": "2026-12-17T09:26:33.160977672Z",
      "source": "APPROVED_AGENT"
    }
  ],
  "error": null
}
```

---

## 3. PostgreSQL Table Structure & Example Data (Read-Only for Connector)

Only Atlas/migrations write to PostgreSQL; the connector performs **read-only `SELECT`** queries against these two tables.

### `lpar_connection` (LPAR agent endpoints — zero credentials)
| Column | Type | Example Row 1 (`prod`) | Example Row 2 (`uat`) | Example Row 3 (`batch`) |
|---|---|---|---|---|
| `lpar_id` (PK) | `TEXT` | `prod` | `uat` | `batch` |
| `lpar_name` | `TEXT` | `PROD` | `UAT` | `BATCH` |
| `sid` | `TEXT` | `PRD1` | `UAT1` | `BAT1` |
| `agent_url` | `TEXT` | `http://127.0.0.1:8080` | `http://127.0.0.1:8081` | `http://127.0.0.1:8082` |
| `auth_mode` | `TEXT` | `BASIC` | `BASIC` | `BASIC` |
| `active` | `BOOLEAN` | `true` | `true` | `true` |

### `target_configuration` (Maps immutable target ref → LPAR + mainframe JCL DSN)
| Column | Type | Example Row |
|---|---|---|
| `tenant_id` (PK) | `TEXT` | `finance` |
| `target_ref` (PK) | `TEXT` | `finance-mainframe-test` |
| `target_version` (PK) | `INT` | `3` |
| `application_id` | `TEXT` | `reconciliation` |
| `connector_type` | `TEXT` | `MAINFRAME` |
| `job_type` | `TEXT` | `JCL_BATCH_JOB` |
| `lpar_id` | `TEXT` | `prod` |
| `system_ref` | `TEXT` | `TK5` |
| `lpar_ref` | `TEXT` | `LPAR-01` |
| `jcl_dsn` | `TEXT` | `HERC01.TEST.CNTL(HELLO)` |
| `credential_ref` | `TEXT` | `finance-mainframe-credential` |
| `active` | `BOOLEAN` | `true` |

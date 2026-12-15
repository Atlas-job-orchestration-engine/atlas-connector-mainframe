# Atlas Mainframe Connector Integration Architecture

## 1. Purpose and Ownership Boundaries

The Mainframe Connector microservice (`com.example.jclcli`) bridges the **Atlas Execution Coordinator** over Apache Kafka to the existing **MVS 3.8j TK5 multi-LPAR agent infrastructure** (`LparOrchestratorService`, `LparAgentPushController`, `MvsmfJobClient`, `HerculesSocketJobClient`, and the in-LPAR `LPARAGNT` / `MVSMF` / Hercules subsystems).

Strict ownership boundaries are enforced in accordance with the Atlas Universal Connector Development Standard v1.0:

| Concern | Owner | Notes |
| --- | --- | --- |
| Workflow orchestration, DAG, scheduling, retry policies | Atlas Execution Coordinator | Connector never creates business attempts or retries jobs autonomously |
| Final logical business outcome evaluation | Atlas Execution Coordinator | Connector always emits `businessOutcome.code = "UNDETERMINED"` |
| `EXECUTION_REQUESTED` & `EXECUTION_CONTROL_REQUESTED` intake | Mainframe Connector | Durably committed via inbox + intent + outbox before Kafka offset ack |
| Immutable target snapshot resolution (`targetRef`, `targetVersion`) | Mainframe Connector | `ConfiguredTargetConfigurationResolver`; never substitutes newer versions automatically |
| Native agent delegation (`submit`, `observe`, `cancel`, `reconcile`) | Mainframe Connector (`ExistingLparAgentAdapter`) | Bridges cleanly to `LparOrchestratorService` without redesigning LPAR agents |
| JCL submission, JES2/TK5 monitoring, SYSOUT capture | Existing LPAR Agents (`LPARAGNT`, `MVSMF`, `LparOrchestratorService`) | Unmodified internal agent protocol; push callbacks normalize into `NativeEvent` |

## 2. Component Architecture

```mermaid
flowchart LR
    Atlas["Atlas Execution Coordinator"]
    ReqTopic["Kafka: atlas.execution.requested.mainframe.v1"]
    CtrlTopic["Kafka: atlas.execution.control.mainframe.v1"]
    ObsTopic["Kafka: atlas.execution.observed.v1"]

    subgraph Connector["Mainframe Connector (Spring Boot 4 / Java 21)"]
        ReqCons["ExecutionRequestConsumer"]
        CtrlCons["ExecutionControlConsumer"]
        CmdSvc["ExecutionCommandService"]
        CtrlSvc["ControlCommandService"]
        SubWorker["SubmissionWorker (Bounded Dispatcher)"]
        Lifecycle["ExecutionLifecycleService"]
        RecWorker["RecoveryWorker & ReconciliationService"]
        ObsSvc["ObservationService"]
        Relay["OutboxRelay -> ObservationPublisher"]
        Port["NativeExecutionAdapter / NativeObservationAdapter"]
        Bridge["ExistingLparAgentAdapter"]
        PG[("PostgreSQL 16 (Flyway V1/V2)")]
    end

    Orch["LparOrchestratorService & LPAR Agents (PROD/UAT/BATCH)"]

    Atlas -->|tenantId:jobRunId| ReqTopic --> ReqCons --> CmdSvc
    Atlas -->|tenantId:jobRunId| CtrlTopic --> CtrlCons --> CtrlSvc
    CmdSvc --> PG
    CtrlSvc --> PG
    SubWorker --> PG
    SubWorker --> Lifecycle
    RecWorker --> PG
    Lifecycle --> ObsSvc --> PG
    PG --> Relay --> ObsTopic -->|tenantId:jobRunId| Atlas
    Lifecycle --> Port
    RecWorker --> Port
    CtrlSvc --> Port
    Port --> Bridge <-->|submit / status / push / cancel| Orch
```

## 3. Codebase Package Map

- `com.example.jclcli.atlas.contract`: Local Atlas v1.0 contract DTOs (`ExecutionRequest`, `ExecutionControlRequest`, `ExecutionObservation`, `TargetSnapshot`, `CapabilityDescriptor`, `ObservationKind`, `ExecutionStatus`, `ControlAction`).
- `com.example.jclcli.atlas.port`: Clean native boundary (`NativeExecutionAdapter`, `NativeObservationAdapter`, `SubmissionReceipt`, `ObservationResult`, `ReconciliationResult`, `ControlResult`, `NativeEvent`).
- `com.example.jclcli.atlas.integration`:
  - `ExistingLparAgentAdapter`: Default production adapter bridging `LparOrchestratorService` and `@PostConstruct` push listener into `ExecutionLifecycleService.onNativeEvent(...)`.
  - `SimulatedNativeAgentAdapter`: `@Profile("local-simulator")` deterministic adapter used for isolated local runs and integration/reliability suites.
- `com.example.jclcli.atlas.configuration` & `security` & `validation`: Target snapshot configuration resolver, tenant authorization, canonical JSON SHA-256 fingerprinting, payload redaction, strict contract & control validation.
- `com.example.jclcli.atlas.persistence`: Spring JDBC repositories (`CommandInboxRepository`, `SubmissionIntentRepository`, `ObservationCursorRepository`, `ConnectorOutboxRepository`, `ControlInboxRepository`).
- `com.example.jclcli.atlas.service`, `kafka`, `worker`, `observability`, `api`: Command handling, outbox publishing, bounded workers, recovery/reconciliation, Prometheus/Actuator metrics, and `GET /api/atlas/capabilities`.

## 4. Documented Conflicts, Assumptions, and Unresolved Contract Items

### 4.1 Conflicts Identified

| Area | Standard / Prompt / Legacy Repo Conflict | Resolution Applied |
| --- | --- | --- |
| Shared Atlas Java Artifacts | `atlas-connector-contracts`, `atlas-connector-runtime`, `atlas-connector-testkit` are not published in local `.m2` or Maven Central | Implemented faithful local packages under `com.example.jclcli.atlas.{contract,port,...}` structured for drop-in replacement once official jars publish |
| Legacy Repo Prototype vs v1.0 | Legacy `MainframeKafkaAgent` used `atlas.job.ready.*`, `atlas.workflow.signal.standard.v1`, and emitted `JOB_TERMINAL` | Retained legacy component behind `mainframe.kafka.enabled=false` for existing tests; v1.0 connector uses `atlas.execution.*.v1`, group `atlas-connector-mainframe-v1`, never emits `JOB_TERMINAL`, and sets `businessOutcome.code = "UNDETERMINED"` |
| Spring Boot 4 / Jackson 3 / Testcontainers 2 | Project uses Spring Boot 4.2.0 (`tools.jackson.databind.*`, `org.springframework.boot.health.contributor.HealthIndicator`, Testcontainers 2.0.5) rather than Jackson 2 | Updated contracts, validation, tests, and redaction helpers to use Jackson 3 & Spring Boot 4 health APIs cleanly |
| Portable SQL Timestamps | H2 `MODE=PostgreSQL` used by embedded Spring unit/integration suites rejects `TIMESTAMPTZ` syntax in favor of standard SQL | `common/V1__atlas_connector.sql` uses `TIMESTAMP WITH TIME ZONE` (identical semantics in PG 16 & H2); PG partial indexes isolate in `postgresql/V2__postgres_partial_indexes.sql` with `h2/V2__h2_noop.sql` |

### 4.2 Explicit Assumptions & Unresolved Standard v1.0 Items

- **Proposed Mainframe Conventions (`connectorType=MAINFRAME`, `jobType=JCL_BATCH_JOB`, `schemaVersion=1`)**: Externalized under `atlas.connector-runtime.connector.*` until ratified by the Atlas core architecture board.
- **Metric Names (`mainframe.return_code`, `execution.duration`)**: Externalized under `atlas.connector-runtime.connector.{return-code-metric-name,duration-metric-name}`.
- **Native Execution Identity Format (`<systemRef>:<lparId>:<jobId>:<trackingId>`)**: Assumed scoped format so identical JES job numbers across distinct LPARs or restarts never collide. `ExecutionLifecycleService` and `ExistingLparAgentAdapter` resolve both exact scoped IDs and LPAR+trackingId suffixes.
- **Target Snapshot Source**: Currently loaded from immutable versioned entries in `application.properties` (`ConfiguredTargetConfigurationResolver`); replaceable with a remote target registry client implementing `TargetConfigurationResolver`.

See [the updated deployment and recovery guide](../README.md) before running this copy.

# Atlas Mainframe Connector

Stateless Spring Boot connector that bridges **Atlas** (over Apache Kafka) with a **z/OS LPAR Agent** (over mutual TLS).

- The connector is **read-only** against PostgreSQL (connects with a `SELECT`-only role).
- All LPAR connection details, Vault certificate references, and predefined JCL dataset locations live in PostgreSQL — nothing is hardcoded in the application.
- The **z/OS LPAR Agent** runs inside z/OS USS on the target LPAR, submits the predefined JCL dataset to JES2, monitors completion, and publishes `EXECUTION_OBSERVED` events **directly to Kafka**.

---

## End-to-End Flow

```text
Atlas
  │  1. EXECUTION_REQUESTED
  ▼
Kafka (atlas.execution.requested.mainframe.v1)
  │
  ▼
Mainframe Connector (jclcli)
  │  2. SELECT job details (target_configuration)
  │     SELECT LPAR & Vault refs (lpar_connection)
  ├──► PostgreSQL (read-only role: atlas_ro)
  │
  │  3. Fetch PKCS12 client cert, CA truststore & passwords
  ├──► Vault KV v2 (/v1/secret/data/...)
  │
  │  4. HTTPS mTLS POST /agent/jobs (jclDsn + Atlas correlation IDs)
  ▼
z/OS LPAR Agent (inside z/OS USS)
  │  5. /bin/submit //'HLQ.BATCH.JCL(JOBNAME)' -> JES2
  │  6. Monitor via tsocmd STATUS / OUTPUT
  │
  │  7. EXECUTION_OBSERVED (NATIVE_TERMINAL or MONITORING_UNKNOWN)
  ▼
Kafka (atlas.execution.observed.mainframe.v1)
  │
  ▼
Atlas
```

---

## Kafka Topics & Message Formats

| Direction | Topic | Key Format |
| --- | --- | --- |
| Atlas → Connector | `atlas.execution.requested.mainframe.v1` | `<tenantId>:<jobRunId>` |
| z/OS Agent → Atlas | `atlas.execution.observed.mainframe.v1` | `<tenantId>:<jobRunId>` |

Consumer group: `atlas-team-mainframe-worker` (manual offset ack after dispatch).

### 1. Request (`EXECUTION_REQUESTED`)

```json
{
  "schemaVersion": 1,
  "eventId": "evt-9f2c1a04-7d2a-4c3b-9b1f-1234567890ab",
  "eventType": "EXECUTION_REQUESTED",
  "occurredAt": "2026-12-20T08:00:00Z",
  "tenantId": "finance",
  "applicationId": "reconciliation",
  "workflowRunId": "wf-fin-20261220",
  "nodeId": "mainframe-batch",
  "jobRunId": "run-fin-001",
  "attemptId": "att-fin-001",
  "attemptNumber": 1,
  "targetRef": "prod-fin-recon",
  "targetVersion": 1,
  "jobDefinitionVersion": 1,
  "correlationId": "corr-fin-001",
  "parameters": {},
  "submissionDeadlineAt": "2026-12-20T08:05:00Z"
}
```

### 2. Observation (`EXECUTION_OBSERVED`)

Atlas owns business retries. The connector makes one dispatch call per delivery. On failure it reports DISPATCH_UNCONFIRMED with UNKNOWN at sequence 0 for correlatable requests, then dead-letters the request. Kafka redelivery remains possible. The Hercules agent emits SUBMISSION_ACKNOWLEDGED at sequence 1 after writing the reader. Both agents emit sequence 2 for NATIVE_TERMINAL or MONITORING_UNKNOWN. z/OS currently skips sequence 1. See the root README for ordering, permissions and recovery.

```json
{
  "schemaVersion": 1,
  "eventId": "obs-5b7e8d12-3c4a-4f10-8a2b-abcdef012345",
  "eventType": "EXECUTION_OBSERVED",
  "occurredAt": "2026-12-20T08:00:07Z",
  "tenantId": "finance",
  "applicationId": "reconciliation",
  "workflowRunId": "wf-fin-20261220",
  "nodeId": "mainframe-batch",
  "jobRunId": "run-fin-001",
  "attemptId": "att-fin-001",
  "connectorType": "MAINFRAME",
  "targetRef": "prod-fin-recon",
  "targetVersion": 1,
  "correlationId": "corr-fin-001",
  "causationId": "evt-9f2c1a04-7d2a-4c3b-9b1f-1234567890ab",
  "observationKind": "NATIVE_TERMINAL",
  "executionStatus": "SUCCEEDED",
  "nativeExecutionId": "SYS1:prod-lpar1:JOB08325:att-fin-001",
  "nativeStatus": "CC 0000",
  "observedAt": "2026-12-20T08:00:07Z",
  "observationSequence": 2,
  "evidence": {
    "source": "APPROVED_AGENT",
    "reference": "PROD.BATCH.JCL(FINRECON)",
    "nativeEventId": "JOB08325"
  },
  "timing": {
    "startedAt": "2026-12-20T08:00:01Z",
    "endedAt": "2026-12-20T08:00:07Z",
    "durationMs": 6000
  },
  "businessOutcome": {
    "code": "UNDETERMINED"
  },
  "metrics": [
    { "name": "mainframe.return_code", "value": 0, "unit": "code", "observedAt": "2026-12-20T08:00:07Z" },
    { "name": "execution.duration", "value": 6000, "unit": "ms", "observedAt": "2026-12-20T08:00:07Z" }
  ],
  "error": null
}
```

---

## PostgreSQL Schema (Read-Only for Connector)

Schema and seed data are managed externally (`db/init/01_schema.sql`, `db/init/02_seed.sql`). The connector authenticates as `atlas_ro`, which only has `SELECT` permission on both tables.

### `lpar_connection`

Stores LPAR endpoints and **Vault references** (no raw passwords or private keys).

| Column | Example | Description |
| --- | --- | --- |
| `lpar_id` (PK) | `prod-lpar1` | Logical LPAR identifier |
| `lpar_name` | `PROD` | Human-readable LPAR name |
| `sid` | `PRD1` | 4-character z/OS SMF System ID |
| `agent_url` | `https://lpar1-agent.internal:8443` | HTTPS endpoint of the z/OS LPAR Agent |
| `agent_type` | `ZOS_AGENT` | `ZOS_AGENT` or `HERCULES_AGENT` |
| `auth_mode` | `MTLS` | Must be `MTLS` |
| `client_cert_ref` | `vault://secret/data/mainframe/lpars/prod-lpar1/connector-mtls` | Vault KV v2 path to client keystore |
| `ca_trust_ref` | `vault://secret/data/mainframe/lpars/prod-lpar1/connector-mtls` | Vault KV v2 path to CA truststore |
| `connect_timeout_ms` | `5000` | HTTP connect timeout |
| `request_timeout_ms` | `15000` | HTTP request timeout |
| `active` | `true` | Enable/disable routing to this LPAR |

### `target_configuration`

Maps each Atlas `(tenant_id, target_ref, target_version)` to a predefined mainframe JCL dataset and target LPAR.

| Column | Example | Description |
| --- | --- | --- |
| `tenant_id` (PK) | `finance` | Tenant identifier |
| `application_id` | `reconciliation` | Application owner |
| `target_ref` (PK) | `prod-fin-recon` | Job reference sent by Atlas |
| `target_version` (PK) | `1` | Target configuration version |
| `job_definition_version` | `1` | Expected job definition version |
| `lpar_id` (FK) | `prod-lpar1` | Target row in `lpar_connection` |
| `system_ref` | `SYS1` | Mainframe system identifier |
| `jcl_dsn` | `PROD.BATCH.JCL(FINRECON)` | Predefined PDS/PDSE member path |
| `max_allowed_rc` | `0` | Highest `COND CODE` treated as `SUCCEEDED` |
| `active` | `true` | Enable/disable this job target |

---

## Vault-Backed mTLS Authentication

Both the connector and the z/OS LPAR Agent authenticate each other using **mutual TLS (mTLS)** backed by Vault KV v2:

1. `client_cert_ref` and `ca_trust_ref` in `lpar_connection` point to Vault KV v2 secrets containing base64-encoded PKCS12 stores and passwords (`keystore_b64`, `keystore_type`, `keystore_password`, `truststore_b64`, `truststore_type`, `truststore_password`).
2. `VaultCertificateClient` fetches these secrets at runtime using `VAULT_ADDR` and `VAULT_TOKEN` (from environment variables) and builds an in-memory `SSLContext`.
3. The z/OS LPAR Agent runs an `HttpsServer` with `setNeedClientAuth(true)` and rejects any request that does not present a valid CA-signed client certificate.

---

## Connector → z/OS LPAR Agent Contract

- **`GET /agent/health`** — returns agent status, LPAR ID, SID, and Kafka mode.
- **`POST /agent/jobs`** — submits a predefined JCL dataset over mTLS:

```json
{
  "jclDsn": "PROD.BATCH.JCL(FINRECON)",
  "agentType": "ZOS_AGENT",
  "submissionDeadlineAt": "2099-01-01T00:00:00Z",
  "jobDefinitionVersion": 1,
  "lparId": "prod-lpar1",
  "sid": "PRD1",
  "systemRef": "SYS1",
  "maxAllowedRc": 0,
  "eventId": "evt-9f2c1a04-7d2a-4c3b-9b1f-1234567890ab",
  "tenantId": "finance",
  "applicationId": "reconciliation",
  "workflowRunId": "wf-fin-20261220",
  "nodeId": "mainframe-batch",
  "jobRunId": "run-fin-001",
  "attemptId": "att-fin-001",
  "targetRef": "prod-fin-recon",
  "targetVersion": 1,
  "correlationId": "corr-fin-001",
  "parameters": {}
}
```

---

## Project Structure

```text
jclcli/
├── compose.yml                  # PostgreSQL & Kafka containers
├── db/init/
│   ├── 01_schema.sql            # Tables + read-only atlas_ro role
│   └── 02_seed.sql              # Sample LPAR & job rows
├── pom.xml
└── src/main/java/com/example/jclcli/
    ├── JclCliApplication.java
    ├── client/
    │   ├── AgentClient.java            # mTLS HTTP client -> LPAR agent
    │   └── VaultCertificateClient.java # Fetches PKCS12 stores from Vault
    ├── kafka/
    │   ├── ExecutionRequestConsumer.java
    │   └── KafkaConfiguration.java
    ├── model/
    │   ├── ExecutionRequest.java
    │   ├── JobTarget.java
    │   └── LparConnection.java
    ├── repository/
    │   └── TargetConfigurationRepository.java
    └── service/
        └── JobDispatchService.java
```

---

## Configuration (Environment Variables)

### Connector (`jclcli`)

| Variable | Description |
| --- | --- |
| `SERVER_PORT` | HTTP server port (e.g. `9080`) |
| `DB_URL` | PostgreSQL JDBC URL |
| `DB_USERNAME` | Read-only PostgreSQL user (`atlas_ro`) |
| `DB_PASSWORD` | Password for read-only PostgreSQL user |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker address(es) |
| `KAFKA_CONSUMER_GROUP` | Consumer group (`atlas-team-mainframe-worker`) |
| `KAFKA_AUTO_OFFSET_RESET` | e.g. `earliest` |
| `KAFKA_CONCURRENCY` | Listener concurrency (e.g. `1`) |
| `KAFKA_ENABLED` | `true` to enable Kafka listener |
| `KAFKA_EXECUTION_TOPIC` | `atlas.execution.requested.mainframe.v1` |
| `VAULT_ADDR` | Vault base URL |
| `VAULT_TOKEN` | Vault token with read access to cert paths |

### z/OS LPAR Agent (`zos-lpar-agent.jar`)

| Variable | Description |
| --- | --- |
| `AGENT_PORT` | HTTPS mTLS listen port (e.g. `8443`) |
| `LPAR_ID` | Logical LPAR ID |
| `LPAR_SID` | z/OS SMF System ID |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker address(es) |
| `KAFKA_OBSERVATION_TOPIC` | `atlas.execution.observed.mainframe.v1` |
| `KAFKA_SECURITY_PROTOCOL` | Optional (e.g. `SASL_SSL`) |
| `KAFKA_SASL_MECHANISM` | Optional (e.g. `SCRAM-SHA-512`) |
| `KAFKA_SASL_JAAS_CONFIG` | Optional JAAS login module string |
| `KAFKA_SSL_TRUSTSTORE_LOCATION` | Optional Kafka broker CA truststore |
| `KAFKA_SSL_TRUSTSTORE_PASSWORD` | Optional Kafka broker CA truststore password |

### Build & Run

```bash
mvn -f pom.xml clean package -DskipTests
java -jar target/tk5-jcl-cli-0.0.1-SNAPSHOT.jar
```

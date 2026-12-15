# Hercules TK5 Multi-LPAR Agent & Atlas Mainframe Connector

This repository provides:
1. **Multi-LPAR Hercules TK5 Control Plane** (`mainframe/scripts/`, `LparOrchestratorService`, `LparJobController`, `LparAgentPushController`, `MvsmfJobClient`, `HerculesSocketJobClient`) managing independent `PROD`, `UAT`, and `BATCH` MVS 3.8j TK5 LPARs with push-based `LPARAGNT` completion notification.
2. **Atlas Mainframe Connector Integration Layer** (`com.example.jclcli.atlas.*`) implementing the **Atlas Universal Connector Development Standard v1.0** over Apache Kafka (`atlas.execution.requested.mainframe.v1`, `atlas.execution.control.mainframe.v1`, `atlas.execution.observed.v1`), PostgreSQL 16 + Flyway persistence, transactional inbox/outbox, lease/fencing recovery, and clean bridging to `ExistingLparAgentAdapter`.

## Quick Start

### Prerequisites
- Java 21, Maven 3.9+
- Optional for full containerized runs: Docker & Docker Compose (for PostgreSQL 16 + Apache Kafka 3.8.1)
- Optional for live mainframe LPAR mode: Hercules + MVS 3.8j TK5 LPARs provisioned via `./mainframe/scripts/provision-lpars.sh`

### Build & Run Automated Verification Suite
```bash
# Compiles Java 21, runs unit, contract, @EmbeddedKafka E2E, ExistingLparAgentAdapter bridge,
# and reliability/recovery suites (automatically skips Testcontainers IT if Docker is unavailable)
mvn clean verify
```

### Run Locally with Docker Compose (PostgreSQL 16 + Apache Kafka 3.8.1)
```bash
# Isolated connector using SimulatedNativeAgentAdapter:
docker compose up --build

# Run mock Atlas smoke producer/observer alongside simulator:
CONNECTOR_SPRING_PROFILES=local-simulator,mock-atlas docker compose up --build
```

### Key Endpoints
- `GET http://localhost:9080/api/atlas/capabilities` — Machine-readable Atlas connector capability descriptor
- `GET http://localhost:9080/actuator/health` — Connector liveness, readiness, DB, and LPAR agent health
- `GET http://localhost:9080/actuator/prometheus` — Operational Micrometer/Prometheus metrics
- `GET http://localhost:9080/api/lpars` — Existing multi-LPAR Hercules/MVSMF status API

## Documentation
- [Atlas Integration Architecture & Conflict Log](docs/atlas-integration.md)
- [Kafka Communication, Message Formats & Flow](docs/kafka-communication.md)
- [Event Contracts, Schemas & Capabilities](docs/event-contracts.md)
- [Execution Lifecycle & State Separation](docs/execution-lifecycle.md)
- [Failure Recovery, Fencing & Idempotency](docs/failure-recovery.md)
- [Operational Runbook & Test Commands](docs/operational-runbook.md)

# Mock Atlas Web UI (Kafka Test Console)

Standalone web interface located **outside `src/`** for testing the Mainframe Connector over Kafka without an Atlas Execution Coordinator.

## Start
```bash
./mock-atlas-ui/start.sh
```
Open `http://localhost:8888`.

## Environment Overrides
- `MOCK_ATLAS_PORT` (default `8888`)
- `KAFKA_BOOTSTRAP_SERVERS` (default `localhost:9092`)
- `CONNECTOR_BASE_URL` (default `http://localhost:9080`, used only for the optional "Fetch Mainframe JES Spool" button)

#!/usr/bin/env python3
"""Standalone Mock Atlas Web UI communicating with the Mainframe Connector strictly over Kafka."""

from __future__ import annotations

import json
import os
import queue
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from kafka import KafkaConsumer, KafkaProducer

PORT = int(os.environ.get("MOCK_ATLAS_PORT", "8888"))
BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
EXECUTION_TOPIC = os.environ.get("ATLAS_EXECUTION_TOPIC", "atlas.execution.requested.mainframe.v1")
CONTROL_TOPIC = os.environ.get("ATLAS_CONTROL_TOPIC", "atlas.execution.control.mainframe.v1")
OBSERVATION_TOPIC = os.environ.get("ATLAS_OBSERVATION_TOPIC", "atlas.execution.observed.v1")
CONNECTOR_BASE_URL = os.environ.get("CONNECTOR_BASE_URL", "http://localhost:9080").rstrip("/")

STATIC_DIR = Path(__file__).resolve().parent / "static"
CLEAR_STATE_FILE = Path(__file__).resolve().parent / ".cleared_state.json"


def utc_now_iso(offset_seconds: int = 0) -> str:
    dt = datetime.now(timezone.utc) + timedelta(seconds=offset_seconds)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso_utc(ts: str | None) -> datetime | None:
    if not ts:
        return None
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except Exception:
        return None


class RunStore:
    """Thread-safe store for Atlas requests and incoming Kafka EXECUTION_OBSERVED events."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._runs: dict[str, dict[str, Any]] = {}
        self._subscribers: list[queue.Queue[dict[str, Any]]] = []
        self.kafka_connected = False
        self.last_kafka_error: str | None = None
        self._cleared_before: datetime | None = self._load_cleared_before()

    def _load_cleared_before(self) -> datetime | None:
        if CLEAR_STATE_FILE.exists():
            try:
                data = json.loads(CLEAR_STATE_FILE.read_text(encoding="utf-8"))
                return parse_iso_utc(data.get("clearedBefore"))
            except Exception:
                return None
        return None

    def register_submission(self, key: str, req: dict[str, Any]) -> dict[str, Any]:
        attempt_key = f"{req['tenantId']}:{req['attemptId']}"
        with self._lock:
            entry = self._runs.setdefault(
                attempt_key,
                {
                    "attemptKey": attempt_key,
                    "kafkaKey": key,
                    "tenantId": req["tenantId"],
                    "jobRunId": req["jobRunId"],
                    "attemptId": req["attemptId"],
                    "targetRef": req["targetRef"],
                    "targetVersion": req["targetVersion"],
                    "status": "PUBLISHED_TO_KAFKA",
                    "nativeExecutionId": None,
                    "returnCode": None,
                    "durationMs": None,
                    "createdAt": req["occurredAt"],
                    "updatedAt": req["occurredAt"],
                    "requestPayload": req,
                    "observations": [],
                },
            )
            snapshot = json.loads(json.dumps(entry))
        self._broadcast({"type": "run_updated", "run": snapshot})
        return snapshot

    def record_observation(self, key: str | None, obs: dict[str, Any]) -> None:
        tenant_id = obs.get("tenantId") or "unknown"
        attempt_id = obs.get("attemptId") or "unknown"
        attempt_key = f"{tenant_id}:{attempt_id}"
        obs_dt = parse_iso_utc(obs.get("occurredAt"))
        with self._lock:
            if self._cleared_before is not None and obs_dt is not None and obs_dt <= self._cleared_before:
                return
            entry = self._runs.setdefault(
                attempt_key,
                {
                    "attemptKey": attempt_key,
                    "kafkaKey": key or f"{tenant_id}:{obs.get('jobRunId', '')}",
                    "tenantId": tenant_id,
                    "jobRunId": obs.get("jobRunId"),
                    "attemptId": attempt_id,
                    "targetRef": obs.get("targetRef"),
                    "targetVersion": obs.get("targetVersion"),
                    "status": obs.get("executionStatus", "UNKNOWN"),
                    "nativeExecutionId": obs.get("nativeExecutionId"),
                    "returnCode": None,
                    "durationMs": None,
                    "createdAt": obs.get("occurredAt"),
                    "updatedAt": obs.get("occurredAt"),
                    "requestPayload": None,
                    "observations": [],
                },
            )
            seen_ids = {o.get("eventId") for o in entry["observations"]}
            if obs.get("eventId") not in seen_ids:
                entry["observations"].append(obs)
                entry["observations"].sort(key=lambda o: (o.get("observationSequence") or 0, o.get("occurredAt") or ""))

            latest = entry["observations"][-1]
            entry["status"] = latest.get("executionStatus", entry["status"])
            entry["updatedAt"] = latest.get("occurredAt", entry["updatedAt"])
            if latest.get("nativeExecutionId"):
                entry["nativeExecutionId"] = latest["nativeExecutionId"]
            for m in latest.get("metrics") or []:
                if m.get("name") == "mainframe.return_code":
                    entry["returnCode"] = m.get("value")
                elif m.get("name") == "execution.duration":
                    entry["durationMs"] = m.get("value")

            snapshot = json.loads(json.dumps(entry))
        self._broadcast({"type": "run_updated", "run": snapshot})

    def list_runs(self) -> list[dict[str, Any]]:
        with self._lock:
            runs = sorted(self._runs.values(), key=lambda r: r.get("createdAt") or "", reverse=True)
            return json.loads(json.dumps(runs))

    def clear_runs(self) -> None:
        now = datetime.now(timezone.utc)
        with self._lock:
            self._runs.clear()
            self._cleared_before = now
        try:
            CLEAR_STATE_FILE.write_text(
                json.dumps({"clearedBefore": now.isoformat()}),
                encoding="utf-8",
            )
        except Exception:
            pass
        self._broadcast({"type": "snapshot", "runs": []})

    def subscribe(self) -> queue.Queue[dict[str, Any]]:
        q: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=200)
        with self._lock:
            self._subscribers.append(q)
        return q

    def unsubscribe(self, q: queue.Queue[dict[str, Any]]) -> None:
        with self._lock:
            if q in self._subscribers:
                self._subscribers.remove(q)

    def _broadcast(self, event: dict[str, Any]) -> None:
        with self._lock:
            subs = list(self._subscribers)
        for q in subs:
            try:
                q.put_nowait(event)
            except queue.Full:
                pass


STORE = RunStore()
PRODUCER_LOCK = threading.Lock()
_PRODUCER: KafkaProducer | None = None


def get_producer() -> KafkaProducer:
    global _PRODUCER
    with PRODUCER_LOCK:
        if _PRODUCER is None:
            _PRODUCER = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                key_serializer=lambda k: k.encode("utf-8"),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                request_timeout_ms=10000,
            )
        return _PRODUCER


def observation_consumer_loop() -> None:
    group_id = f"mock-atlas-ui-{uuid.uuid4().hex[:8]}"
    while True:
        consumer = None
        try:
            consumer = KafkaConsumer(
                OBSERVATION_TOPIC,
                bootstrap_servers=BOOTSTRAP_SERVERS,
                group_id=group_id,
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                consumer_timeout_ms=1000,
            )
            STORE.kafka_connected = True
            STORE.last_kafka_error = None
            while True:
                records = consumer.poll(timeout_ms=500)
                for _tp, msgs in records.items():
                    for msg in msgs:
                        try:
                            key = msg.key.decode("utf-8") if msg.key else None
                            obs = json.loads(msg.value.decode("utf-8"))
                            STORE.record_observation(key, obs)
                        except Exception as parse_err:
                            STORE.last_kafka_error = f"Parse error: {parse_err}"
        except Exception as ex:
            STORE.kafka_connected = False
            STORE.last_kafka_error = str(ex)
            time.sleep(2.0)
        finally:
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:
                    pass


class MockAtlasHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:
        # Keep console logs clean
        pass

    def _send_json(self, code: int, payload: Any) -> None:
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _read_json(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length) if length > 0 else b"{}"
        return json.loads(body.decode("utf-8"))

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path in ("/", "/index.html"):
            html = (STATIC_DIR / "index.html").read_bytes()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(html)))
            self.end_headers()
            self.wfile.write(html)
            return

        if parsed.path == "/api/health":
            self._send_json(
                HTTPStatus.OK,
                {
                    "status": "UP",
                    "bootstrapServers": BOOTSTRAP_SERVERS,
                    "executionTopic": EXECUTION_TOPIC,
                    "controlTopic": CONTROL_TOPIC,
                    "observationTopic": OBSERVATION_TOPIC,
                    "kafkaConsumerConnected": STORE.kafka_connected,
                    "lastKafkaError": STORE.last_kafka_error,
                },
            )
            return

        if parsed.path == "/api/runs":
            self._send_json(HTTPStatus.OK, {"runs": STORE.list_runs()})
            return

        if parsed.path == "/api/stream":
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.end_headers()
            q = STORE.subscribe()
            try:
                init_payload = json.dumps({"type": "snapshot", "runs": STORE.list_runs()})
                self.wfile.write(f"data: {init_payload}\n\n".encode("utf-8"))
                self.wfile.flush()
                while True:
                    try:
                        evt = q.get(timeout=15)
                        msg = f"data: {json.dumps(evt)}\n\n".encode("utf-8")
                    except queue.Empty:
                        msg = b": keepalive\n\n"
                    self.wfile.write(msg)
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError):
                pass
            finally:
                STORE.unsubscribe(q)
            return

        if parsed.path == "/api/spool":
            qs = urllib.parse.parse_qs(parsed.query)
            lpar_id = qs.get("lparId", [""])[0]
            tracking_id = qs.get("trackingId", [""])[0]
            if not lpar_id or not tracking_id:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "lparId and trackingId are required"})
                return
            target_url = f"{CONNECTOR_BASE_URL}/api/lpars/{urllib.parse.quote(lpar_id)}/jobs/{urllib.parse.quote(tracking_id)}?includeOutput=true"
            try:
                with urllib.request.urlopen(target_url, timeout=5) as resp:
                    self._send_json(HTTPStatus.OK, json.loads(resp.read().decode("utf-8")))
            except urllib.error.HTTPError as err:
                self._send_json(err.code, {"error": err.read().decode("utf-8", errors="replace")})
            except Exception as ex:
                self._send_json(HTTPStatus.BAD_GATEWAY, {"error": str(ex)})
            return

        if parsed.path == "/api/clear":
            STORE.clear_runs()
            self._send_json(HTTPStatus.OK, {"cleared": True})
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

    def do_POST(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/api/submit":
            try:
                body = self._read_json()
                tenant_id = (body.get("tenantId") or "finance").strip()
                target_ref = (body.get("targetRef") or "finance-mainframe-test").strip()
                target_version = int(body.get("targetVersion") or 3)
                deadline_sec = max(10, int(body.get("deadlineSeconds") or 300))
                short_id = uuid.uuid4().hex[:8]
                job_run_id = (body.get("jobRunId") or f"ui-run-{short_id}").strip()
                attempt_id = (body.get("attemptId") or f"ui-att-{short_id}").strip()
                attempt_number = int(body.get("attemptNumber") or 1)
                params = body.get("parameters")
                if not isinstance(params, dict):
                    params = {
                        "businessDate": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
                        "MESSAGE": body.get("message") or f"HELLO FROM MOCK ATLAS UI {short_id}",
                    }

                req = {
                    "schemaVersion": 1,
                    "eventId": f"evt-{uuid.uuid4()}",
                    "eventType": "EXECUTION_REQUESTED",
                    "occurredAt": utc_now_iso(),
                    "tenantId": tenant_id,
                    "applicationId": (body.get("applicationId") or "reconciliation").strip(),
                    "workflowRunId": (body.get("workflowRunId") or f"wf-ui-{short_id}").strip(),
                    "nodeId": (body.get("nodeId") or "mainframe-batch").strip(),
                    "jobRunId": job_run_id,
                    "attemptId": attempt_id,
                    "attemptNumber": attempt_number,
                    "connectorType": "MAINFRAME",
                    "jobType": "JCL_BATCH_JOB",
                    "targetRef": target_ref,
                    "targetVersion": target_version,
                    "jobDefinitionVersion": 1,
                    "idempotencyKey": f"{tenant_id}:{job_run_id}:{attempt_number}",
                    "correlationId": f"corr-{attempt_id}",
                    "causationId": "mock-atlas-ui",
                    "effectivePriority": (body.get("effectivePriority") or "STANDARD").strip(),
                    "parameters": params,
                    "submissionDeadlineAt": utc_now_iso(deadline_sec),
                }
                key = f"{tenant_id}:{job_run_id}"
                meta = get_producer().send(EXECUTION_TOPIC, key=key, value=req).get(timeout=10)
                run = STORE.register_submission(key, req)
                self._send_json(
                    HTTPStatus.ACCEPTED,
                    {
                        "topic": EXECUTION_TOPIC,
                        "partition": meta.partition,
                        "offset": meta.offset,
                        "kafkaKey": key,
                        "request": req,
                        "run": run,
                    },
                )
            except Exception as ex:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(ex)})
            return

        if parsed.path == "/api/control":
            try:
                body = self._read_json()
                tenant_id = (body.get("tenantId") or "finance").strip()
                job_run_id = body["jobRunId"]
                attempt_id = body["attemptId"]
                target_ref = body["targetRef"]
                target_version = int(body["targetVersion"])
                action = body["controlAction"].strip().upper()
                ctrl = {
                    "schemaVersion": 1,
                    "eventId": f"ctrl-evt-{uuid.uuid4()}",
                    "eventType": "EXECUTION_CONTROL_REQUESTED",
                    "occurredAt": utc_now_iso(),
                    "tenantId": tenant_id,
                    "applicationId": "reconciliation",
                    "workflowRunId": "wf-ui",
                    "nodeId": "mainframe-batch",
                    "jobRunId": job_run_id,
                    "attemptId": attempt_id,
                    "connectorType": "MAINFRAME",
                    "targetRef": target_ref,
                    "targetVersion": target_version,
                    "correlationId": f"corr-{attempt_id}",
                    "controlAction": action,
                    "controlRequestId": f"ctrl-req-{uuid.uuid4().hex[:8]}",
                    "nativeExecutionId": body.get("nativeExecutionId"),
                    "reason": body.get("reason") or f"Manual {action} from Mock Atlas UI",
                }
                key = f"{tenant_id}:{job_run_id}"
                meta = get_producer().send(CONTROL_TOPIC, key=key, value=ctrl).get(timeout=10)
                self._send_json(
                    HTTPStatus.ACCEPTED,
                    {
                        "topic": CONTROL_TOPIC,
                        "partition": meta.partition,
                        "offset": meta.offset,
                        "kafkaKey": key,
                        "controlRequest": ctrl,
                    },
                )
            except Exception as ex:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(ex)})
            return

        if parsed.path == "/api/clear":
            STORE.clear_runs()
            self._send_json(HTTPStatus.OK, {"cleared": True})
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})


def main() -> None:
    consumer_thread = threading.Thread(target=observation_consumer_loop, daemon=True)
    consumer_thread.start()
    server = ThreadingHTTPServer(("0.0.0.0", PORT), MockAtlasHandler)
    print(f"Mock Atlas Web UI listening on http://localhost:{PORT} (Kafka: {BOOTSTRAP_SERVERS})")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()

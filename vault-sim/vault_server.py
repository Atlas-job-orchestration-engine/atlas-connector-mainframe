#!/usr/bin/env python3
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path

PORT = int(os.environ.get("VAULT_PORT", "8200"))
TOKEN = os.environ.get("VAULT_TOKEN", "")
SECRETS_FILE = Path(os.environ.get("VAULT_SECRETS_FILE", Path(__file__).parent / "store" / "secrets.json"))

if not TOKEN:
    raise SystemExit("VAULT_TOKEN environment variable is required")


def load_secrets():
    with SECRETS_FILE.open("r", encoding="utf-8") as f:
        return json.load(f)


class VaultKv2Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        print(f"[VaultSim] {fmt % args}", flush=True)

    def _send_json(self, status, payload):
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        if path == "/v1/sys/health":
            self._send_json(200, {"initialized": True, "sealed": False, "standby": False})
            return

        req_token = self.headers.get("X-Vault-Token", "")
        if req_token != TOKEN:
            self._send_json(403, {"errors": ["permission denied"]})
            return

        prefix = "/v1/secret/data/"
        if not path.startswith(prefix):
            self._send_json(404, {"errors": ["not found"]})
            return

        secret_key = path[len(prefix):].strip("/")
        secrets = load_secrets()
        data = secrets.get(secret_key)
        if data is None:
            self._send_json(404, {"errors": [f"secret not found: {secret_key}"]})
            return

        self._send_json(200, {"data": {"data": data, "metadata": {"version": 1}}})


if __name__ == "__main__":
    print(f"[VaultSim] Listening on 0.0.0.0:{PORT} store={SECRETS_FILE}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), VaultKv2Handler).serve_forever()

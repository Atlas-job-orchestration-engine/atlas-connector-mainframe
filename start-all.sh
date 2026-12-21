#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOG_DIR="$ROOT_DIR/.run-logs"
umask 077
mkdir -p "$LOG_DIR"

# Keep the stack alive when the launching terminal or command session closes.
if [[ ${1:-} != --in-service ]] && command -v systemd-run >/dev/null &&
    systemctl --user show-environment >/dev/null 2>&1; then
  settings=()
  while IFS= read -r name; do
    case "$name" in
      VAULT_*|ALLOW_HTTP_VAULT|KAFKA_*|HERC_*|MVSMF_*|AGENT_*|LPAR_*|SERVER_PORT|DB_*|MOCK_ATLAS_*|CONNECTOR_BASE_URL|ATLAS_*|COMPOSE_*|DOCKER_HOST|DOCKER_CONTEXT|JAVA_HOME)
        settings+=("--setenv=$name") ;;
    esac
  done < <(compgen -e)

  if [[ $(systemctl --user show -p LoadState --value atlas-local.service 2>/dev/null || true) == loaded ]]; then
    echo "Stopping existing atlas-local.service..."
    systemctl --user stop atlas-local.service || true
    systemctl --user reset-failed atlas-local.service 2>/dev/null || true
  fi

  startup_log="$LOG_DIR/startup.log"
  echo "Starting Atlas. Follow progress in $startup_log"
  if ! systemd-run --user --collect --unit=atlas-local --working-directory="$ROOT_DIR" \
      --property=Type=oneshot --property=RemainAfterExit=yes \
      --property=TimeoutStartSec=infinity --property=TimeoutStopSec=15s \
      --property="StandardOutput=truncate:$startup_log" --property=StandardError=inherit \
      "${settings[@]}" /bin/bash "$ROOT_DIR/start-all.sh" --in-service; then
    cat "$startup_log" >&2 || true
    echo "Check atlas-local.service and $startup_log" >&2
    exit 1
  fi
  cat "$startup_log"
  exit 0
fi

# Shared local dev settings (override via environment if desired)
export COMPOSE_PROJECT="${COMPOSE_PROJECT:-cli-fixed}"
export COMPOSE_FILE="${COMPOSE_FILE:-$ROOT_DIR/jclcli/compose.yml}"

export VAULT_PORT="${VAULT_PORT:-8200}"
export VAULT_ADDR="${VAULT_ADDR:-http://127.0.0.1:$VAULT_PORT}"
export VAULT_TOKEN="${VAULT_TOKEN:-dev-vault-token}"
export ALLOW_HTTP_VAULT="${ALLOW_HTTP_VAULT:-true}"
export KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}"

# Hercules LPAR paths
HERC_DIR="${HERC_DIR:-/home/srivatsan/mainframe/lpars/prod}"
export MVSMF_URL="${MVSMF_URL:-http://127.0.0.1:8080}"
# Use the saved login only for the local TK5 instance, never a remote URL.
if [[ ${MVSMF_URL%/} == http://127.0.0.1:8080 && -z ${MVSMF_USER:-} && -z ${MVSMF_PASS:-} ]]; then
  login="$HOME/.config/atlas/tk5-login"
  if [[ ! -f "$login" || ! -O "$login" || $(stat -c %a "$login") != 600 ]]; then
    echo "Expected an owner-only (0600) TK5 login at $login. See README.md." >&2
    exit 1
  fi
  {
    IFS= read -r MVSMF_USER
    IFS= read -r MVSMF_PASS || [[ -n ${MVSMF_PASS:-} ]]
  } < "$login"
fi
: "${MVSMF_USER:?Set MVSMF_USER to the mainframe submit account}"
: "${MVSMF_PASS:?Set MVSMF_PASS to the mainframe password}"

# Only the Hercules agent needs the mainframe credentials.
export -n MVSMF_USER MVSMF_PASS
export HERC_HARDCOPY_FILE="${HERC_HARDCOPY_FILE:-$HERC_DIR/log/hardcopy.log}"

# Agent settings
export AGENT_STATE_DIR="${AGENT_STATE_DIR:-$HOME/.local/state/atlas/hercules-t001}"
export LPAR_ID="${LPAR_ID:-t001}"
export LPAR_SID="${LPAR_SID:-PRD1}"
export AGENT_PORT="${AGENT_PORT:-8443}"
export AGENT_MTLS_REF="${AGENT_MTLS_REF:-vault://secret/data/mainframe/lpars/t001/agent-mtls}"
export KAFKA_OBSERVATION_TOPIC="${KAFKA_OBSERVATION_TOPIC:-atlas.execution.observed.mainframe.v1}"

# jclcli connector settings
export SERVER_PORT="${SERVER_PORT:-8081}"
export DB_URL="${DB_URL:-jdbc:postgresql://localhost:5432/atlas_mainframe}"
export DB_USERNAME="${DB_USERNAME:-atlas}"
export DB_PASSWORD="${DB_PASSWORD:-atlas_dev_only}"
export KAFKA_CONSUMER_GROUP="${KAFKA_CONSUMER_GROUP:-atlas-mainframe-connector}"
export KAFKA_AUTO_OFFSET_RESET="${KAFKA_AUTO_OFFSET_RESET:-earliest}"
export KAFKA_CONCURRENCY="${KAFKA_CONCURRENCY:-1}"
export KAFKA_ENABLED="${KAFKA_ENABLED:-true}"
export KAFKA_EXECUTION_TOPIC="${KAFKA_EXECUTION_TOPIC:-atlas.execution.requested.mainframe.v1}"

# Mock Atlas UI settings
export MOCK_ATLAS_PORT="${MOCK_ATLAS_PORT:-8888}"
export CONNECTOR_BASE_URL="${CONNECTOR_BASE_URL:-http://localhost:$SERVER_PORT}"

export ATLAS_EXECUTION_TOPIC="${ATLAS_EXECUTION_TOPIC:-$KAFKA_EXECUTION_TOPIC}"
export ATLAS_OBSERVATION_TOPIC="${ATLAS_OBSERVATION_TOPIC:-$KAFKA_OBSERVATION_TOPIC}"

fail() {
  echo "Startup failed: $*" >&2
  exit 1
}

wait_until_ready() {
  local service=$1 timeout=$2 pid=$3
  shift 3
  local deadline=$((SECONDS + timeout))
  until "$@" >/dev/null 2>&1; do
    if [[ -n "$pid" ]] && ! kill -0 "$pid" 2>/dev/null; then
      fail "$service exited. See $LOG_DIR/$service.log"
    fi
    (( SECONDS < deadline )) || fail "$service timed out. Check $LOG_DIR and the service configuration."
    sleep 1
  done
}

# The TK5 /info endpoint challenges anonymous requests. Never send credentials
# to an old connector still listening on the mvsMF port.
mvsmf_status() {
  curl -s --noproxy '*' --max-time 3 -o /dev/null -w '%{http_code}' "${MVSMF_URL%/}/zosmf/info" || true
}

mvsmf_ready() {
  [[ $(mvsmf_status) == 401 && -r "$HERC_HARDCOPY_FILE" ]]
}

kill_stale_hercules() {
  local herc_exe="$HERC_DIR/hercules/linux/64/bin/hercules"
  local pids=() cwd pid
  for cwd in /proc/[0-9]*/cwd; do
    if [[ "$cwd" -ef "$HERC_DIR" && "${cwd%/cwd}/exe" -ef "$herc_exe" ]]; then
      pid="${cwd#/proc/}"
      pid="${pid%/cwd}"
      pids+=("$pid")
    fi
  done
  (( ${#pids[@]} > 0 )) || return 0

  echo "Stopping existing Hercules process(es): ${pids[*]}"
  kill -TERM "${pids[@]}" 2>/dev/null || true
  local deadline=$((SECONDS + 10))
  while (( SECONDS < deadline )); do
    local alive=()
    for pid in "${pids[@]}"; do
      kill -0 "$pid" 2>/dev/null && alive+=("$pid")
    done
    (( ${#alive[@]} == 0 )) && return 0
    sleep 0.5
  done
  echo "Force-killing Hercules process(es): ${pids[*]}"
  kill -KILL "${pids[@]}" 2>/dev/null || true
  sleep 1
}

free_ports() {
  local start_herc=$1
  local mvsmf_local=$2
  python3 - "$start_herc" "$mvsmf_local" "$COMPOSE_PROJECT" "$HERC_DIR" <<'PYTHON'
import json
import os
import re
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import urlsplit

start_herc = sys.argv[1] == "true"
mvsmf_local = sys.argv[2] == "true"
compose_project = sys.argv[3]
herc_dir = Path(sys.argv[4])

DOCKER_COMM_PREFIXES = (
    "com.docker.",
    "dockerd",
    "docker-proxy",
    "vpnkit",
    "containerd",
    "qemu-system",
)

def parse_port(label, raw):
    try:
        port = int(raw)
    except ValueError as exc:
        sys.exit(f"Invalid port for {label}: {raw!r} ({exc})")
    if not (1 <= port <= 65535):
        sys.exit(f"Out-of-range port for {label}: {port}")
    return port

def read_tk5_parm(key, default):
    parm = herc_dir / "local_conf" / "tk5.parm"
    if parm.is_file():
        pattern = re.compile(rf"^\s*(?:export\s+)?{re.escape(key)}=['\"]?(\d+)['\"]?\s*$")
        for line in parm.read_text(encoding="utf-8", errors="ignore").splitlines():
            m = pattern.match(line)
            if m:
                return m.group(1)
    return default

def list_docker_containers():
    ids_out = subprocess.check_output(["docker", "ps", "-aq"], text=True).strip()
    if not ids_out:
        return []
    ids = ids_out.splitlines()
    raw = subprocess.check_output(["docker", "inspect", *ids], text=True)
    return json.loads(raw)

def container_host_ports(info):
    ports = set()
    bindings = (info.get("NetworkSettings") or {}).get("Ports") or {}
    for key, entries in bindings.items():
        if not key.endswith("/tcp") or not entries:
            continue
        for entry in entries:
            hp = entry.get("HostPort")
            if hp and hp.isdigit():
                ports.add(int(hp))
    return ports

def is_our_compose_container(info):
    name = (info.get("Name") or "").lstrip("/")
    labels = (info.get("Config") or {}).get("Labels") or {}
    return (
        name in ("atlas-mainframe-postgres", "atlas-mainframe-kafka")
        and labels.get("com.docker.compose.project") == compose_project
    )

def listening_owners(port):
    out = subprocess.check_output(
        ["ss", "-H", "-tlnp", f"sport = :{port}"],
        text=True,
        stderr=subprocess.DEVNULL,
    )
    owners = {}
    has_listener = False
    for line in out.splitlines():
        if line.strip():
            has_listener = True
            for comm, pid_s in re.findall(r'\("([^"]*)",pid=(\d+),', line):
                owners[int(pid_s)] = comm
    return has_listener, owners

def port_is_free(port):
    has_listener, _ = listening_owners(port)
    if has_listener:
        return False
    with socket.socket() as probe:
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            probe.bind(("0.0.0.0", port))
        except OSError:
            return False
    return True

def kill_pid(pid, sig):
    try:
        os.kill(pid, sig)
    except ProcessLookupError:
        pass

def wait_for_port_free(port, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if port_is_free(port):
            return True
        time.sleep(0.2)
    return port_is_free(port)

def free_one_port(label, port, preserve_our_compose=False):
    # Remove/stop conflicting Docker containers before touching host PIDs so we
    # never kill Docker Desktop's backend/proxy process.
    containers = list_docker_containers()
    for info in containers:
        name = (info.get("Name") or "").lstrip("/")
        running = bool((info.get("State") or {}).get("Running"))
        if not running:
            continue
        if port not in container_host_ports(info):
            continue
        if preserve_our_compose and is_our_compose_container(info):
            continue
        print(f"Stopping container '{name}' blocking {label} port {port}...", flush=True)
        subprocess.run(["docker", "stop", "-t", "5", info["Id"]], check=False, stdout=subprocess.DEVNULL)

    if preserve_our_compose:
        # Check again whether our own compose container legitimately holds it.
        for info in list_docker_containers():
            if bool((info.get("State") or {}).get("Running")) and is_our_compose_container(info):
                if port in container_host_ports(info):
                    return

    if port_is_free(port):
        return

    has_listener, owners = listening_owners(port)
    if not has_listener:
        # May be a bind race; wait briefly.
        if wait_for_port_free(port, 2.0):
            return
        sys.exit(f"{label} port {port} is unavailable.")

    if not owners:
        sys.exit(
            f"{label} port {port} is in use by a process whose PID cannot be inspected or killed as the current user."
        )

    docker_owners = {pid: comm for pid, comm in owners.items() if comm.startswith(DOCKER_COMM_PREFIXES)}
    if docker_owners:
        details = ", ".join(f"{comm}({pid})" for pid, comm in docker_owners.items())
        sys.exit(
            f"{label} port {port} is held by Docker runtime process {details}; refusing to kill Docker."
        )

    my_pid = os.getpid()
    targets = {pid: comm for pid, comm in owners.items() if pid != my_pid}
    if not targets:
        sys.exit(f"{label} port {port} is in use by the launcher itself.")

    desc = ", ".join(f"{comm}({pid})" for pid, comm in sorted(targets.items()))
    print(f"Port {port} ({label}) blocked by {desc}; sending SIGTERM...", flush=True)
    for pid in targets:
        kill_pid(pid, signal.SIGTERM)
    if wait_for_port_free(port, 5.0):
        return

    _, owners = listening_owners(port)
    targets = {
        pid: comm for pid, comm in owners.items()
        if pid != my_pid and not comm.startswith(DOCKER_COMM_PREFIXES)
    }
    if targets:
        desc = ", ".join(f"{comm}({pid})" for pid, comm in sorted(targets.items()))
        print(f"Port {port} ({label}) still blocked by {desc}; sending SIGKILL...", flush=True)
        for pid in targets:
            kill_pid(pid, signal.SIGKILL)
    if not wait_for_port_free(port, 3.0):
        sys.exit(f"Failed to free {label} port {port}.")

# Detect configuration self-conflicts before killing anything.
configured = [
    ("POSTGRES", 5432, True),
    ("KAFKA", 9092, True),
    ("KAFKA_INTERNAL", 29092, True),
    ("VAULT_PORT", parse_port("VAULT_PORT", os.environ["VAULT_PORT"]), False),
    ("AGENT_PORT", parse_port("AGENT_PORT", os.environ["AGENT_PORT"]), False),
    ("SERVER_PORT", parse_port("SERVER_PORT", os.environ["SERVER_PORT"]), False),
    ("MOCK_ATLAS_PORT", parse_port("MOCK_ATLAS_PORT", os.environ["MOCK_ATLAS_PORT"]), False),
]

url = urlsplit(os.environ["MVSMF_URL"])
mvsmf_port = url.port or (443 if url.scheme == "https" else 80)
if mvsmf_local:
    configured.append(("mvsMF", mvsmf_port, False))
if start_herc:
    cnsl_default = read_tk5_parm("CNSLPORT", "3270")
    http_default = read_tk5_parm("HTTPPORT", "8038")
    rdr_default = read_tk5_parm("RDRPORT", "3505")
    configured.extend([
        ("HERC_CONSOLE_PORT", parse_port("HERC_CONSOLE_PORT", os.environ.get("HERC_CONSOLE_PORT", cnsl_default)), False),
        ("HERC_HTTP_PORT", parse_port("HERC_HTTP_PORT", http_default), False),
        ("HERC_RDR_PORT", parse_port("HERC_RDR_PORT", rdr_default), False),
        ("HERC_EBCDIC_RDR_PORT", 3605, False),
    ])

seen = {}
for label, port, _ in configured:
    if port in seen:
        sys.exit(f"{label} conflicts with {seen[port]} on port {port}")
    seen[port] = label

# Remove stale non-compose containers using our reserved container names so
# `docker compose up -d` does not fail with a name conflict (volumes remain).
for info in list_docker_containers():
    name = (info.get("Name") or "").lstrip("/")
    if name in ("atlas-mainframe-postgres", "atlas-mainframe-kafka") and not is_our_compose_container(info):
        print(f"Removing non-compose container '{name}' (preserving volumes)...", flush=True)
        subprocess.run(["docker", "rm", "-f", info["Id"]], check=True, stdout=subprocess.DEVNULL)

for label, port, preserve in configured:
    if label == "mvsMF" and not start_herc:
        # Healthy external TK5 instance is intentionally reused.
        continue
    free_one_port(label, port, preserve_our_compose=preserve)
PYTHON
}

for tool in docker curl java python3 ss; do
  command -v "$tool" >/dev/null || fail "Missing $tool"
done
docker compose version >/dev/null 2>&1 || fail "Missing docker compose plugin"
docker info >/dev/null 2>&1 || fail "Docker daemon is not reachable. Start Docker Desktop (or dockerd) and retry."

AGENT_JAR="$ROOT_DIR/hercules-agent/hercules-lpar-agent.jar"
CONNECTOR_JAR="$ROOT_DIR/jclcli/target/tk5-jcl-cli-0.0.1-SNAPSHOT.jar"
CERT_DIR="$ROOT_DIR/vault-sim/store"
for file in "$COMPOSE_FILE" "$AGENT_JAR" "$CONNECTOR_JAR" "$CERT_DIR"/{ca.crt,connector.crt,connector.key}; do
  [[ -r "$file" ]] || fail "Missing $file"
done
"$ROOT_DIR/mock-atlas-ui/.venv/bin/python" -B -c 'import kafka' || fail "Check mock-atlas-ui/.venv"

mvsmf_local=$(python3 -c 'import os; from urllib.parse import urlsplit; h=(urlsplit(os.environ["MVSMF_URL"]).hostname or "").lower(); print("true" if h in ("127.0.0.1","localhost","::1") else "false")')
start_hercules=false
if "$mvsmf_local"; then
  if [[ $(mvsmf_status) == 401 && -r "$HERC_HARDCOPY_FILE" ]]; then
    start_hercules=false
  else
    start_hercules=true
    [[ -x "$HERC_DIR/mvs" ]] || fail "Missing $HERC_DIR/mvs"
    kill_stale_hercules
  fi
fi

echo "=== 0. Checking and freeing required ports ==="
free_ports "$start_hercules" "$mvsmf_local"

echo "=== 1. Starting PostgreSQL and Kafka (docker compose) ==="
compose_cmd=(docker compose -p "$COMPOSE_PROJECT" -f "$COMPOSE_FILE")
if [[ "$COMPOSE_FILE" -ef "$ROOT_DIR/jclcli/compose.yml" ]]; then
  compose_override="$LOG_DIR/compose.override.yml"
  cat > "$compose_override" <<'YAML'
# Avoid bind-mounting ./db/init when Docker Desktop does not share the repo path.
# start-all.sh initializes an empty database directly via psql below.
services:
  postgres:
    volumes: !override
      - postgres_data:/var/lib/postgresql/data
YAML
  compose_cmd+=(-f "$compose_override")
fi
"${compose_cmd[@]}" up -d

wait_until_ready PostgreSQL 60 "" docker exec atlas-mainframe-postgres pg_isready -h 127.0.0.1 -U atlas -d atlas_mainframe
psql_cmd=(docker exec -i atlas-mainframe-postgres psql -X -v ON_ERROR_STOP=1 -U atlas -d atlas_mainframe)
tables=$("${psql_cmd[@]}" -Atc "SELECT count(*) FROM information_schema.tables WHERE table_schema='public' AND table_name IN ('lpar_connection','target_configuration')")
case "$tables" in
  0)
    echo "Loading PostgreSQL schema and seed data..."
    cat "$ROOT_DIR/jclcli/db/init/"{01_schema,02_seed}.sql | "${psql_cmd[@]}" -1 -f -
    ;;
  2) ;;
  *) fail "Incomplete PostgreSQL schema. Check the existing database." ;;
esac
wait_until_ready Kafka 90 "" docker exec atlas-mainframe-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

echo "=== 2. Starting Hercules prod LPAR ==="
if "$start_hercules"; then
  (cd "$HERC_DIR" && exec nohup ./mvs) </dev/null > "$LOG_DIR/hercules.log" 2>&1 &
  hercules_pid=$!
  echo "$hercules_pid" > "$LOG_DIR/hercules.pid"
else
  echo "Using the running mvsMF service."
  hercules_pid=""
fi
wait_until_ready Hercules "${HERC_START_TIMEOUT:-180}" "$hercules_pid" mvsmf_ready

http_probe=(curl -fsS --noproxy '*' --max-time 8)
echo "=== 3. Starting Vault simulator ==="
nohup python3 "$ROOT_DIR/vault-sim/vault_server.py" > "$LOG_DIR/vault-sim.log" 2>&1 &
vault_pid=$!
echo "$vault_pid" > "$LOG_DIR/vault-sim.pid"
wait_until_ready vault-sim 15 "$vault_pid" "${http_probe[@]}" "$VAULT_ADDR/v1/sys/health"

echo "=== 4. Starting Hercules LPAR agent ==="
MVSMF_USER="$MVSMF_USER" MVSMF_PASS="$MVSMF_PASS" nohup java -jar "$AGENT_JAR" > "$LOG_DIR/hercules-agent.log" 2>&1 &
agent_pid=$!
echo "$agent_pid" > "$LOG_DIR/hercules-agent.pid"
agent_url="https://127.0.0.1:$AGENT_PORT"
# Wait for TLS startup, then check credentials once to avoid repeated failed logins.
agent_probe=(curl -sS --noproxy '*' --max-time 8 --cacert "$CERT_DIR/ca.crt"
  --cert "$CERT_DIR/connector.crt" --key "$CERT_DIR/connector.key")
wait_until_ready hercules-agent 30 "$agent_pid" "${agent_probe[@]}" "$agent_url/agent/jobs"
"${agent_probe[@]}" -f "$agent_url/agent/health" | grep -q 'MVSMF_MEMBER' ||
  fail "Agent unhealthy. Check mvsMF credentials, hardcopy path and $LOG_DIR/hercules-agent.log"

echo "=== 5. Starting jclcli connector ==="
nohup java -jar "$CONNECTOR_JAR" > "$LOG_DIR/jclcli.log" 2>&1 &
connector_pid=$!
echo "$connector_pid" > "$LOG_DIR/jclcli.pid"
wait_until_ready jclcli 60 "$connector_pid" "${http_probe[@]}" "http://127.0.0.1:$SERVER_PORT/actuator/health"

echo "=== 6. Starting Mock Atlas UI ==="
nohup bash "$ROOT_DIR/mock-atlas-ui/start.sh" > "$LOG_DIR/mock-atlas-ui.log" 2>&1 &
ui_pid=$!
echo "$ui_pid" > "$LOG_DIR/mock-atlas-ui.pid"
ui_ready() {
  "${http_probe[@]}" "http://127.0.0.1:$MOCK_ATLAS_PORT/api/health" |
    grep -Eq '"kafkaConsumerConnected":[[:space:]]*true'
}
wait_until_ready mock-atlas-ui 45 "$ui_pid" ui_ready

echo ""
echo "All services ready. Logs are in $LOG_DIR"
echo "  PostgreSQL      : localhost:5432 (compose: $COMPOSE_PROJECT)"
echo "  Kafka           : localhost:9092 (compose: $COMPOSE_PROJECT)"
echo "  Vault simulator : $VAULT_ADDR"
echo "  Hercules agent  : https://localhost:$AGENT_PORT (mTLS)"
echo "  jclcli connector: http://localhost:$SERVER_PORT/actuator/health"
echo "  Mock Atlas UI   : http://localhost:$MOCK_ATLAS_PORT"

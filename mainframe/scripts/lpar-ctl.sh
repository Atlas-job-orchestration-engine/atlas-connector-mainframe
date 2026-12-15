#!/usr/bin/env bash
set -euo pipefail

# Manage multiple emulated MVS-TK5 LPARs on Hercules.
#
# Usage:
#   ./mainframe/scripts/lpar-ctl.sh start [prod|uat|batch|all]
#   ./mainframe/scripts/lpar-ctl.sh stop  [prod|uat|batch|all]
#   ./mainframe/scripts/lpar-ctl.sh status
#   ./mainframe/scripts/lpar-ctl.sh console <lpar> "<hercules-or-/mvs-cmd>"
#   ./mainframe/scripts/lpar-ctl.sh attach <lpar>
#   ./mainframe/scripts/lpar-ctl.sh logs <lpar>

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MAINFRAME_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
CONF_FILE="${MAINFRAME_DIR}/lpars.conf"
LPARS_ROOT="${LPARS_ROOT:-/home/srivatsan/mainframe/lpars}"

list_lpars() {
  awk -F'|' '!/^#/ && NF>=10 {print $1}' "$CONF_FILE"
}

get_lpar_field() {
  local target="$1" field="$2"
  awk -F'|' -v t="$target" -v f="$field" '!/^#/ && $1==t {print $f; exit}' "$CONF_FILE"
}

resolve_targets() {
  local arg="${1:-all}"
  if [[ "$arg" == "all" ]]; then
    list_lpars
  else
    if [[ -z "$(get_lpar_field "$arg" 1)" ]]; then
      echo "Unknown LPAR: $arg" >&2
      exit 1
    fi
    echo "$arg"
  fi
}

find_cnf() {
  local lpar_dir="$1"
  if [[ -f "${lpar_dir}/conf/tk5.cnf" ]]; then
    echo "conf/tk5.cnf"
  else
    local first
    first="$(find "$lpar_dir" -maxdepth 2 -name '*.cnf' | head -n1 || true)"
    [[ -n "$first" ]] && echo "${first#${lpar_dir}/}"
  fi
}

find_hercules_pids() {
  local lpar_dir="$1"
  local real_dir
  real_dir="$(cd "$lpar_dir" 2>/dev/null && pwd -P || echo "$lpar_dir")"
  for proc_cmd in /proc/[0-9]*/cmdline; do
    [[ -r "$proc_cmd" ]] || continue
    local pid="${proc_cmd#/proc/}"
    pid="${pid%/cmdline}"
    local cmdline
    cmdline="$(tr '\0' ' ' < "$proc_cmd" 2>/dev/null || true)"
    if [[ "$cmdline" =~ (^|/)hercules([[:space:]]|$) ]]; then
      local cwd
      cwd="$(readlink -f "/proc/${pid}/cwd" 2>/dev/null || true)"
      if [[ "$cwd" == "$real_dir" || "$cwd" == "$real_dir/"* ]]; then
        echo "$pid"
      fi
    fi
  done
}

start_one() {
  local id="$1"
  local lpar_dir="${LPARS_ROOT}/${id}"
  local session="tk5-${id}"
  local log_file="${lpar_dir}/log/3033.log"
  local cnslport readerport herchttp mvsmfhttp
  cnslport="$(get_lpar_field "$id" 7)"
  readerport="$(get_lpar_field "$id" 8)"
  herchttp="$(get_lpar_field "$id" 9)"
  mvsmfhttp="$(get_lpar_field "$id" 10)"

  if [[ ! -d "$lpar_dir" ]]; then
    echo "ERROR: LPAR directory not found: $lpar_dir (run provision-lpars.sh first)" >&2
    return 1
  fi

  local running_pids
  running_pids="$(find_hercules_pids "$lpar_dir")"
  if [[ -n "$running_pids" ]]; then
    echo "[$id] Already running (Hercules PID: ${running_pids//$'\n'/ })."
    return 0
  fi

  local cnf_rel
  cnf_rel="$(find_cnf "$lpar_dir")"
  if [[ -z "$cnf_rel" ]]; then
    echo "ERROR: Could not find .cnf file inside $lpar_dir" >&2
    return 1
  fi

  mkdir -p "${lpar_dir}/log"

  if command -v tmux >/dev/null 2>&1; then
    if tmux has-session -t "$session" 2>/dev/null; then
      tmux kill-session -t "$session" 2>/dev/null || true
    fi
    if [[ -x "${lpar_dir}/mvs" ]]; then
      tmux new-session -d -s "$session" -c "$lpar_dir" "./mvs"
    else
      tmux new-session -d -s "$session" -c "$lpar_dir" "hercules -f '$cnf_rel' > '$log_file' 2>&1"
    fi
    echo "[$id] Started in tmux session '$session' (TN3270:${cnslport}, Reader:${readerport}, HercHTTP:${herchttp}, mvsMF:${mvsmfhttp})"
  else
    local pid_file="${lpar_dir}/log/hercules.pid"
    local fifo="${lpar_dir}/log/hercules.stdin"
    local wrapper_log="${lpar_dir}/log/hercules-lpar.log"
    rm -f "$fifo"
    mkfifo "$fifo"
    (
      cd "$lpar_dir"
      # Keep FIFO open on fd 3 so Hercules does not receive EOF and immediately shut down
      exec 3<>"$fifo"
      if [[ -x "./mvs" ]]; then
        nohup ./mvs <&3 >>"$wrapper_log" 2>&1 &
      else
        nohup hercules -f "$cnf_rel" <&3 >>"$log_file" 2>&1 &
      fi
      echo $! > "$pid_file"
    )
    sleep 1
    local real_pid
    real_pid="$(find_hercules_pids "$lpar_dir" | head -n1 || true)"
    echo "[$id] Started in background (Hercules PID ${real_pid:-starting}, TN3270:${cnslport}, Reader:${readerport}, HercHTTP:${herchttp})"
  fi
}

send_herc_cmd() {
  local id="$1" cmd="$2"
  local herchttp
  herchttp="$(get_lpar_field "$id" 9)"
  if command -v curl >/dev/null 2>&1; then
    curl -sS -G "http://127.0.0.1:${herchttp}/cgi-bin/tasks/cmd" --data-urlencode "cmd=${cmd}" 2>/dev/null || true
  fi
}

stop_one() {
  local id="$1"
  local lpar_dir="${LPARS_ROOT}/${id}"
  local session="tk5-${id}"
  local pid_file="${lpar_dir}/log/hercules.pid"
  local herchttp
  herchttp="$(get_lpar_field "$id" 9)"

  local running_pids
  running_pids="$(find_hercules_pids "$lpar_dir")"

  if [[ -n "$running_pids" ]] || (command -v tmux >/dev/null 2>&1 && tmux has-session -t "$session" 2>/dev/null); then
    echo "[$id] Sending graceful MVS shutdown (/C LPARAGNT -> /P HTTPD/FTPD/UFSD -> /Z EOD -> /\$PJES2 -> /QUIESCE -> quit)..."
    send_herc_cmd "$id" "/C LPARAGNT" >/dev/null || true
    send_herc_cmd "$id" "/P HTTPD" >/dev/null || true
    send_herc_cmd "$id" "/P FTPD" >/dev/null || true
    send_herc_cmd "$id" "/P UFSD" >/dev/null || true
    sleep 2
    send_herc_cmd "$id" "/Z EOD" >/dev/null
    sleep 2
    send_herc_cmd "$id" "/\$PJES2" >/dev/null || true

    if command -v curl >/dev/null 2>&1; then
      for _ in 1 2 3 4 5; do
        sleep 2
        if curl -fsS --max-time 1 "http://127.0.0.1:${herchttp}/cgi-bin/tasks/syslog" 2>/dev/null | grep -qi "HASP085\|JES2 TERMINATION"; then
          break
        fi
      done
    else
      sleep 4
    fi

    send_herc_cmd "$id" "/QUIESCE" >/dev/null || true
    sleep 2
    send_herc_cmd "$id" "quit" >/dev/null || true

    if command -v tmux >/dev/null 2>&1 && tmux has-session -t "$session" 2>/dev/null; then
      sleep 2
      if tmux has-session -t "$session" 2>/dev/null; then
        tmux send-keys -t "$session" "quit" Enter || true
        sleep 2
        tmux kill-session -t "$session" 2>/dev/null || true
      fi
    fi

    # Wait briefly, then terminate any remaining Hercules processes for this LPAR
    for _ in 1 2 3; do
      running_pids="$(find_hercules_pids "$lpar_dir")"
      [[ -z "$running_pids" ]] && break
      sleep 1
    done
    if [[ -n "$running_pids" ]]; then
      echo "[$id] Stopping remaining Hercules PID(s): ${running_pids//$'\n'/ }"
      kill $running_pids 2>/dev/null || true
      sleep 2
      running_pids="$(find_hercules_pids "$lpar_dir")"
      if [[ -n "$running_pids" ]]; then
        kill -9 $running_pids 2>/dev/null || true
      fi
    fi
  fi

  if [[ -f "$pid_file" ]]; then
    local wrap_pid
    wrap_pid="$(cat "$pid_file")"
    kill "$wrap_pid" 2>/dev/null || true
    rm -f "$pid_file"
  fi
  echo "[$id] Stopped."
}

show_status() {
  printf "%-8s %-8s %-5s %-6s %-7s %-7s %-8s %-8s %-9s %s\n" \
    "LPAR" "LPARNAME" "SID" "3270" "READER" "HERC" "MVSMF" "STATE" "HERC_HTTP" "MVSMF_HTTP"
  while IFS='|' read -r id lparname lparnum sid cpuserial cpumodel cnslport readerport herchttp mvsmfhttp _; do
    [[ -z "${id// }" || "$id" =~ ^# ]] && continue
    local lpar_dir="${LPARS_ROOT}/${id}"
    local state="STOPPED"
    if [[ -n "$(find_hercules_pids "$lpar_dir")" ]]; then
      state="RUNNING"
    fi
    local herc_ok="DOWN" mvsmf_ok="DOWN"
    if command -v curl >/dev/null 2>&1; then
      if curl -fsS --max-time 1 "http://127.0.0.1:${herchttp}/cgi-bin/tasks/syslog" >/dev/null 2>&1; then
        herc_ok="UP"
        state="RUNNING"
      fi
      if curl -s --max-time 1 -o /dev/null -w "%{http_code}" -H "X-CSRF-ZOSMF-HEADER: true" "http://127.0.0.1:${mvsmfhttp}/zosmf/info" 2>/dev/null | grep -qE "^(2|401)"; then
        mvsmf_ok="UP"
      fi
    fi
    printf "%-8s %-8s %-5s %-6s %-7s %-7s %-8s %-8s %-9s %s\n" \
      "$id" "$lparname" "$sid" "$cnslport" "$readerport" "$herchttp" "$mvsmfhttp" "$state" "$herc_ok" "$mvsmf_ok"
  done < "$CONF_FILE"
}

console_cmd() {
  local id="$1" cmd="$2"
  local herchttp
  herchttp="$(get_lpar_field "$id" 9)"
  send_herc_cmd "$id" "$cmd" >/dev/null
  sleep 1
  if command -v curl >/dev/null 2>&1; then
    curl -sS "http://127.0.0.1:${herchttp}/cgi-bin/tasks/syslog" \
      | python3 -c 'import sys,re,html; txt=html.unescape(re.sub(r"<[^>]+>","",sys.stdin.read())); lines=[l for l in txt.splitlines() if l.strip()]; print("\n".join(lines[-25:]))'
  fi
}

action="${1:-status}"
case "$action" in
  start)
    for t in $(resolve_targets "${2:-all}"); do start_one "$t"; done
    ;;
  stop)
    for t in $(resolve_targets "${2:-all}"); do stop_one "$t"; done
    ;;
  status)
    show_status
    ;;
  console)
    id="${2:?Usage: $0 console <lpar> \"<cmd>\"}"
    cmd="${3:?Usage: $0 console <lpar> \"<cmd>\"}"
    console_cmd "$id" "$cmd"
    ;;
  attach)
    id="${2:?Usage: $0 attach <lpar>}"
    exec tmux attach-session -t "tk5-${id}"
    ;;
  logs)
    id="${2:?Usage: $0 logs <lpar>}"
    if [[ -f "${LPARS_ROOT}/${id}/log/3033.log" ]]; then
      tail -n 100 -f "${LPARS_ROOT}/${id}/log/3033.log"
    else
      tail -n 100 -f "${LPARS_ROOT}/${id}/log/hercules-lpar.log"
    fi
    ;;
  *)
    echo "Usage: $0 {start|stop|status|console|attach|logs} ..." >&2
    exit 1
    ;;
esac

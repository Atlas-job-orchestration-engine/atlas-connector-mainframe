#!/usr/bin/env bash
set -euo pipefail

# Provision isolated MVS-TK5 LPAR directories from a golden TK5 installation.
#
# Usage:
#   ./mainframe/scripts/provision-lpars.sh [--force] [SOURCE_TK5_DIR] [TARGET_LPARS_DIR]

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MAINFRAME_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
CONF_FILE="${MAINFRAME_DIR}/lpars.conf"

SOURCE_TK5_DIR="/home/srivatsan/mainframe/mvs-tk5"
TARGET_LPARS_DIR="/home/srivatsan/mainframe/lpars"
FORCE=false

POSITIONAL=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --force)
      FORCE=true
      shift
      ;;
    -h|--help)
      echo "Usage: $0 [--force] [SOURCE_TK5_DIR] [TARGET_LPARS_DIR]"
      exit 0
      ;;
    -*)
      echo "Unknown option: $1" >&2
      exit 1
      ;;
    *)
      POSITIONAL+=("$1")
      shift
      ;;
  esac
done

if [[ ${#POSITIONAL[@]} -ge 1 ]]; then
  SOURCE_TK5_DIR="${POSITIONAL[0]}"
fi
if [[ ${#POSITIONAL[@]} -ge 2 ]]; then
  TARGET_LPARS_DIR="${POSITIONAL[1]}"
fi

if [[ ! -d "$SOURCE_TK5_DIR" ]]; then
  echo "ERROR: Source TK5 directory not found: $SOURCE_TK5_DIR" >&2
  echo "Pass your TK5 folder as the first argument, e.g.:" >&2
  echo "  $0 /path/to/mvs-tk5 /path/to/lpars" >&2
  exit 1
fi

SOURCE_TK5_REAL="$(cd "$SOURCE_TK5_DIR" && pwd -P)"

# Check if any running Hercules process has its CWD or cmdline inside SOURCE_TK5_DIR
for proc_cmd in /proc/[0-9]*/cmdline; do
  [[ -r "$proc_cmd" ]] || continue
  pid="${proc_cmd#/proc/}"
  pid="${pid%/cmdline}"
  cmdline="$(tr '\0' ' ' < "$proc_cmd" 2>/dev/null || true)"
  if [[ "$cmdline" =~ (^|/)hercules([[:space:]]|$) ]]; then
    cwd="$(readlink -f "/proc/${pid}/cwd" 2>/dev/null || true)"
    if [[ "$cwd" == "$SOURCE_TK5_REAL"* || "$cmdline" == *"$SOURCE_TK5_REAL"* ]]; then
      echo "ERROR: Hercules (PID $pid) appears to be running from $SOURCE_TK5_REAL." >&2
      echo "Shut down MVS cleanly (/Z EOD, /\$PJES2, quit) before cloning DASDs!" >&2
      exit 1
    fi
  fi
done

mkdir -p "$TARGET_LPARS_DIR"

echo "Provisioning LPARs from: $SOURCE_TK5_REAL"
echo "Target LPAR root:        $TARGET_LPARS_DIR"
echo ""

while IFS='|' read -r id lparname lparnum sid cpuserial cpumodel cnslport readerport herchttp mvsmfhttp portoffset; do
  [[ -z "${id// }" || "$id" =~ ^# ]] && continue
  portoffset="${portoffset:-0}"

  dest="${TARGET_LPARS_DIR}/${id}"
  echo "=== LPAR '${id}' (LPARNAME=${lparname}, SID=${sid}, CPU=${cpuserial}/${cpumodel}) ==="

  if [[ -d "$dest" ]]; then
    if [[ "$FORCE" == "true" ]]; then
      echo "  Removing existing directory (--force): $dest"
      rm -rf "$dest"
    else
      echo "  Directory already exists, patching configs only (use --force to re-clone DASD): $dest"
    fi
  fi

  if [[ ! -d "$dest" ]]; then
    echo "  Copying golden TK5 tree to $dest (this may take a moment for DASD images)..."
    cp -a "$SOURCE_TK5_REAL" "$dest"
  fi

  mkdir -p "${dest}/jcl/lpar-setup" "${dest}/prt" "${dest}/log"

  python3 "${SCRIPT_DIR}/patch_hercules_conf.py" \
    --lpar-dir "$dest" \
    --lpar-name "$lparname" \
    --lpar-num "$lparnum" \
    --cpu-serial "$cpuserial" \
    --cpu-model "$cpumodel" \
    --cnsl-port "$cnslport" \
    --reader-port "$readerport" \
    --herc-http-port "$herchttp" \
    --port-offset "$portoffset"

  sed -e "s/\${LPAR_ID}/${id}/g" \
      -e "s/\${LPAR_NAME}/${lparname}/g" \
      -e "s/\${SID}/${sid}/g" \
      -e "s/\${MVSMF_PORT}/${mvsmfhttp}/g" \
      "${MAINFRAME_DIR}/templates/jcl/verify-lpar.jcl" \
      > "${dest}/jcl/lpar-setup/01_verify_lpar.jcl"

  sed -e "s/\${LPAR_NAME}/${lparname}/g" \
      -e "s/\${SID}/${sid}/g" \
      "${MAINFRAME_DIR}/templates/jcl/set-smf-sid.jcl" \
      > "${dest}/jcl/lpar-setup/02_set_smf_sid.jcl"

  sed -e "s/\${LPAR_NAME}/${lparname}/g" \
      -e "s/\${MVSMF_PORT}/${mvsmfhttp}/g" \
      "${MAINFRAME_DIR}/templates/jcl/check-httpd-port.jcl" \
      > "${dest}/jcl/lpar-setup/03_check_httpd_port.jcl"

  sed -e "s/\${LPAR_ID}/${id}/g" \
      -e "s/\${LPAR_NAME}/${lparname}/g" \
      -e "s/\${SID}/${sid}/g" \
      -e "s/\${CALLBACK_HOST}/127.0.0.1/g" \
      -e "s/\${CALLBACK_PORT}/9080/g" \
      "${MAINFRAME_DIR}/templates/jcl/agntprm.txt" \
      > "${dest}/jcl/lpar-setup/agntprm0.txt"

  echo "  Ports: TN3270=${cnslport} | Reader=${readerport} | HerculesHTTP=${herchttp} | mvsMF/HTTPD=${mvsmfhttp} | Offset=+${portoffset}"
  echo ""
done < "$CONF_FILE"

echo "Done. Next steps:"
echo "  1. Start LPARs:   ${SCRIPT_DIR}/lpar-ctl.sh start all"
echo "  2. Check status:  ${SCRIPT_DIR}/lpar-ctl.sh status"
echo "  3. Tail IPL log:  ${SCRIPT_DIR}/lpar-ctl.sh logs prod"

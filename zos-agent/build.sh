#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUT_DIR="${SCRIPT_DIR}/out"
rm -rf "$OUT_DIR"
mkdir -p "$OUT_DIR"

javac --release 8 -d "$OUT_DIR" "${SCRIPT_DIR}/src/ZosLparAgent.java"
jar cfe "${SCRIPT_DIR}/zos-lpar-agent.jar" ZosLparAgent -C "$OUT_DIR" .
ls -lh "${SCRIPT_DIR}/zos-lpar-agent.jar"

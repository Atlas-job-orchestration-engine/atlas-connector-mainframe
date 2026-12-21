#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUT_DIR="${SCRIPT_DIR}/out"
FAT_DIR="${SCRIPT_DIR}/fat"
M2_REPO="${M2_REPO:-$HOME/.m2/repository}"

KAFKA_CLIENTS_JAR="${M2_REPO}/org/apache/kafka/kafka-clients/3.8.1/kafka-clients-3.8.1.jar"
SLF4J_API_JAR="${M2_REPO}/org/slf4j/slf4j-api/1.7.36/slf4j-api-1.7.36.jar"

if [[ ! -f "$KAFKA_CLIENTS_JAR" || ! -f "$SLF4J_API_JAR" ]]; then
  echo "Missing cached jars: $KAFKA_CLIENTS_JAR or $SLF4J_API_JAR" >&2
  exit 1
fi

rm -rf "$OUT_DIR" "$FAT_DIR"
mkdir -p "$OUT_DIR" "$FAT_DIR"

# compile agent against kafka-clients (java 8 compatible)
JSON_CP=""
for lib in jackson-core jackson-databind jackson-annotations; do
  version=2.21.8
  if [[ "$lib" == jackson-annotations ]]; then version=2.21; fi
  jarfile="$M2_REPO/com/fasterxml/jackson/core/$lib/$version/$lib-$version.jar"
  JSON_CP="$JSON_CP:$jarfile"
  (cd "$FAT_DIR" && jar xf "$jarfile")
done
javac --release 8 -cp "${KAFKA_CLIENTS_JAR}:${SLF4J_API_JAR}${JSON_CP}" "$(dirname "$0")/../agent-common/"*.java -d "$OUT_DIR" "${SCRIPT_DIR}/src/ZosLparAgent.java"

# unpack dependencies and agent classes into one self-contained runnable jar
(
  cd "$FAT_DIR"
  jar xf "$KAFKA_CLIENTS_JAR"
  jar xf "$SLF4J_API_JAR"
  find . -name module-info.class -delete
  cp -r "${OUT_DIR}/." "$FAT_DIR/"
  rm -f META-INF/*.SF META-INF/*.DSA META-INF/*.RSA
  rm -rf META-INF/MANIFEST.MF
)

jar cfe "${SCRIPT_DIR}/zos-lpar-agent.jar" ZosLparAgent -C "$FAT_DIR" .
rm -rf "$OUT_DIR" "$FAT_DIR"

ls -lh "${SCRIPT_DIR}/zos-lpar-agent.jar"

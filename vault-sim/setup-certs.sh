#!/usr/bin/env bash
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STORE_DIR="${DIR}/store"
rm -rf "$STORE_DIR"
mkdir -p "$STORE_DIR"

CA_PASS="$(openssl rand -hex 16)"
CONN_PASS="$(openssl rand -hex 16)"
AGENT_PASS="$(openssl rand -hex 16)"
TRUST_PASS="$(openssl rand -hex 16)"

# 1. Generate internal CA
openssl req -x509 -newkey rsa:2048 -nodes -days 365 \
  -keyout "$STORE_DIR/ca.key" \
  -out "$STORE_DIR/ca.crt" \
  -subj "/CN=atlas-mainframe-ca/O=Atlas" \
  >/dev/null 2>&1

# 2. Generate Connector client cert signed by CA
openssl req -newkey rsa:2048 -nodes \
  -keyout "$STORE_DIR/connector.key" \
  -out "$STORE_DIR/connector.csr" \
  -subj "/CN=atlas-mainframe-connector/O=Atlas" \
  >/dev/null 2>&1

cat > "$STORE_DIR/connector.ext" <<EOF
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=clientAuth
EOF

openssl x509 -req -days 365 \
  -in "$STORE_DIR/connector.csr" \
  -CA "$STORE_DIR/ca.crt" \
  -CAkey "$STORE_DIR/ca.key" \
  -CAcreateserial \
  -extfile "$STORE_DIR/connector.ext" \
  -out "$STORE_DIR/connector.crt" \
  >/dev/null 2>&1

openssl pkcs12 -export \
  -in "$STORE_DIR/connector.crt" \
  -inkey "$STORE_DIR/connector.key" \
  -certfile "$STORE_DIR/ca.crt" \
  -name connector-client \
  -passout "pass:${CONN_PASS}" \
  -out "$STORE_DIR/connector-client.p12"

# 3. Generate Hercules Agent server cert signed by CA
openssl req -newkey rsa:2048 -nodes \
  -keyout "$STORE_DIR/agent.key" \
  -out "$STORE_DIR/agent.csr" \
  -subj "/CN=localhost/O=Mainframe" \
  >/dev/null 2>&1

cat > "$STORE_DIR/agent.ext" <<EOF
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:localhost,IP:127.0.0.1
EOF

openssl x509 -req -days 365 \
  -in "$STORE_DIR/agent.csr" \
  -CA "$STORE_DIR/ca.crt" \
  -CAkey "$STORE_DIR/ca.key" \
  -CAcreateserial \
  -extfile "$STORE_DIR/agent.ext" \
  -out "$STORE_DIR/agent.crt" \
  >/dev/null 2>&1

openssl pkcs12 -export \
  -in "$STORE_DIR/agent.crt" \
  -inkey "$STORE_DIR/agent.key" \
  -certfile "$STORE_DIR/ca.crt" \
  -name lpar-agent \
  -passout "pass:${AGENT_PASS}" \
  -out "$STORE_DIR/hercules-agent.p12"

# 4. Generate shared CA truststore
keytool -importcert -noprompt \
  -alias atlas-mainframe-ca \
  -file "$STORE_DIR/ca.crt" \
  -keystore "$STORE_DIR/ca-truststore.p12" \
  -storetype PKCS12 \
  -storepass "$TRUST_PASS" \
  >/dev/null 2>&1

# 5. Write secret metadata JSON files served by simulated Vault KV v2 API
python3 - <<EOF
import base64, json, os

store = "$STORE_DIR"
def b64(name):
    with open(os.path.join(store, name), "rb") as f:
        return base64.b64encode(f.read()).decode("ascii")

secrets = {
    "mainframe/lpars/t001/connector-mtls": {
        "keystore_b64": b64("connector-client.p12"),
        "keystore_type": "PKCS12",
        "keystore_password": "$CONN_PASS",
        "truststore_b64": b64("ca-truststore.p12"),
        "truststore_type": "PKCS12",
        "truststore_password": "$TRUST_PASS",
    },
    "mainframe/lpars/t001/agent-mtls": {
        "keystore_b64": b64("hercules-agent.p12"),
        "keystore_type": "PKCS12",
        "keystore_password": "$AGENT_PASS",
        "truststore_b64": b64("ca-truststore.p12"),
        "truststore_type": "PKCS12",
        "truststore_password": "$TRUST_PASS",
    },
}

with open(os.path.join(store, "secrets.json"), "w", encoding="utf-8") as f:
    json.dump(secrets, f, indent=2)
EOF

chmod 600 "$STORE_DIR"/*.key "$STORE_DIR"/*.p12 "$STORE_DIR/secrets.json"
echo "Generated mTLS certificates and Vault secret store in $STORE_DIR"

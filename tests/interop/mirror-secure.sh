#!/usr/bin/env bash
# Provision test-only certificates, read-only Kafka credentials and isolated services.
set -euo pipefail
cd "$(dirname "$0")/../.."
MIRROR_CERT_DIR=$(mktemp -d)
export MIRROR_CERT_DIR
project="kbr-mirror-tls-$$"
compose() { docker compose -p "$project" -f compose.yaml -f compose.mirror.yaml -f tests/interop/mirror-secure.compose.yaml "$@"; }
cleanup() {
    result=$?
    if (( result != 0 )); then compose logs --tail=100 kafka-source >&2 || true; fi
    compose down -v
    rm -rf -- "$MIRROR_CERT_DIR"
}
trap cleanup EXIT
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=mirror-fixture-ca \
    -keyout "$MIRROR_CERT_DIR/ca.key" -out "$MIRROR_CERT_DIR/trusted.crt" 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj /CN=kafka-source \
    -keyout "$MIRROR_CERT_DIR/server.key" -out "$MIRROR_CERT_DIR/server.csr" 2>/dev/null
printf '%s\n' 'subjectAltName=DNS:kafka-source,DNS:kafka-bootstrap' 'extendedKeyUsage=serverAuth' > "$MIRROR_CERT_DIR/extensions"
openssl x509 -req -days 1 -in "$MIRROR_CERT_DIR/server.csr" -CA "$MIRROR_CERT_DIR/trusted.crt" \
    -CAkey "$MIRROR_CERT_DIR/ca.key" -CAcreateserial -extfile "$MIRROR_CERT_DIR/extensions" \
    -out "$MIRROR_CERT_DIR/server.crt" 2>/dev/null
openssl pkcs12 -export -name kafka -inkey "$MIRROR_CERT_DIR/server.key" -in "$MIRROR_CERT_DIR/server.crt" \
    -certfile "$MIRROR_CERT_DIR/trusted.crt" -passout pass:testonly -out "$MIRROR_CERT_DIR/server.p12"
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=unrelated-fixture-ca \
    -keyout "$MIRROR_CERT_DIR/wrong.key" -out "$MIRROR_CERT_DIR/wrong.crt" 2>/dev/null
chmod 644 "$MIRROR_CERT_DIR/server.p12"
compose up -d --wait kafka-source postgres azurite
for mechanism in SCRAM-SHA-256 SCRAM-SHA-512; do
    compose exec -T kafka-source /opt/kafka/bin/kafka-configs.sh \
        --bootstrap-server kafka-source:9092 --command-config /etc/kafka/mirror-seeder.properties \
        --alter --entity-type users --entity-name mirror \
        --add-config "$mechanism=[iterations=8192,password=mirror-demo-only]"
done
compose run --rm --no-deps --build --entrypoint python3 demo -u /opt/interop/mirror-secure.py

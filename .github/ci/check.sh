#!/usr/bin/env bash
set -euo pipefail

expected_sha=${1:?Pass the full commit SHA for the source under test}
actual_sha=$(git rev-parse HEAD)
if [[ ! $expected_sha =~ ^[0-9a-f]{40}$ || $actual_sha != "$expected_sha" ]]; then
  printf 'Expected source %s, checked out %s\n' "$expected_sha" "$actual_sha" >&2
  exit 1
fi
printf 'Source commit %s on %s %s\n' "$actual_sha" "$(uname -s)" "$(uname -m)"

work=$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/kafka-ci.XXXXXX")
postgres_bin=/usr/lib/postgresql/17/bin
azurite_pid=

cleanup() {
  local status=$?
  if [[ -n $azurite_pid ]]; then
    kill "$azurite_pid" 2>/dev/null || true
    wait "$azurite_pid" 2>/dev/null || true
  fi
  if [[ -f $work/postgres/postmaster.pid ]]; then
    "$postgres_bin/pg_ctl" -D "$work/postgres" -m immediate -w stop || true
  fi
  if (( status != 0 )); then
    for log in "$work/postgres.log" "$work/azurite.log"; do
      if [[ -f $log ]]; then
        printf '\n%s\n' "$log" >&2
        tail -n 80 "$log" >&2
      fi
    done
  fi
  rm -rf -- "$work"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

stage() {
  printf '\n--- %s ---\n' "$1"
}

stage 'Disposable benchmark group cleanup'
bash tests/interop/azure-region/cleanup-test.sh

stage 'Rust toolchain, format, lint and workspace tests'
rustup toolchain install --no-self-update --profile minimal --component clippy --component rustfmt
rustup show active-toolchain
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked

stage 'License in source package and installed binaries'
cargo package --list --locked | grep -Fx LICENSE
cargo install --debug --locked --path . --root "$work/kbr-install"
for binary in kbr kafka-broker; do
  "$work/kbr-install/bin/$binary" --license | cmp LICENSE -
done

stage 'Stock Kafka client across a broker crash'
tests/interop/local.sh

stage 'Start fresh PostgreSQL and Blob services'
export KAFKA_POSTGRES_URL='postgresql://kafka:kafka-test@127.0.0.1:15432/kafka_slice?sslmode=disable'
export KAFKA_DISKLESS_TEST_DATABASE_URL='postgresql://kafka:kafka-test@127.0.0.1:15432/catalog_test?sslmode=disable'
export KAFKA_AZURE_USE_EMULATOR=true
export KAFKA_AZURE_ENDPOINT='http://127.0.0.1:11000/devstoreaccount1'
export KAFKA_AZURE_CONTAINER=kafka-slice
export KAFKA_BRANCH_AZURITE_LOG="$work/azurite.log"

printf '%s\n' 'kafka-test' > "$work/postgres-password"
"$postgres_bin/initdb" -D "$work/postgres" -U kafka --pwfile="$work/postgres-password" \
  --auth-local=trust --auth-host=scram-sha-256 --no-locale --encoding=UTF8
rm -- "$work/postgres-password"
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj '/CN=localhost' \
  -addext 'subjectAltName=DNS:localhost' -addext 'basicConstraints=CA:FALSE' \
  -keyout "$work/postgres/server.key" -out "$work/postgres/server.crt" >/dev/null 2>&1
chmod 600 "$work/postgres/server.key"
"$postgres_bin/pg_ctl" -D "$work/postgres" -l "$work/postgres.log" -w -t 30 \
  -o "-h 127.0.0.1 -p 15432 -k '' -c ssl=on -c track_commit_timestamp=on" start
PGPASSWORD=kafka-test "$postgres_bin/createdb" -h 127.0.0.1 -p 15432 -U kafka kafka_slice
PGPASSWORD=kafka-test "$postgres_bin/createdb" -h 127.0.0.1 -p 15432 -U kafka catalog_test

stage 'Native catalog TLS with a trusted root and hostname verification'
for mode in require verify-full; do
  KBR_TLS_TEST_URL="host=localhost hostaddr=127.0.0.1 port=15432 dbname=catalog_test user=kafka password=kafka-test sslmode=$mode sslrootcert='$work/postgres/server.crt'" \
    cargo test --locked --lib catalog_tls::tests::verifies_server_tls_and_rejects_wrong_hostname -- --ignored --exact
done

stage 'Upgrade the populated preview catalog to mirror support'
cargo test --locked --lib upgrades_preview_catalog_with_existing_manifest -- --ignored

npm install --prefix "$work/npm" --ignore-scripts --no-audit --no-fund \
  azurite@3.35.0 @azure/storage-blob@12.28.0
mkdir "$work/blob"
"$work/npm/node_modules/.bin/azurite-blob" --blobHost 127.0.0.1 --blobPort 11000 \
  --location "$work/blob" --skipApiVersionCheck --disableTelemetry > "$KAFKA_BRANCH_AZURITE_LOG" 2>&1 &
azurite_pid=$!
for ((attempt=0; attempt<100; attempt++)); do
  if grep -Fq 'successfully listens on' "$KAFKA_BRANCH_AZURITE_LOG"; then
    break
  fi
  kill -0 "$azurite_pid"
  sleep 0.1
done
if (( attempt == 100 )); then
  echo 'Timed out waiting for Azurite' >&2
  exit 1
fi
(
  cd "$work/npm"
  node --input-type=module <<'NODE'
import { BlobServiceClient, StorageSharedKeyCredential } from "@azure/storage-blob";

const credential = new StorageSharedKeyCredential(
  "devstoreaccount1",
  "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==",
);
const client = new BlobServiceClient(process.env.KAFKA_AZURE_ENDPOINT, credential);
await client.getContainerClient(process.env.KAFKA_AZURE_CONTAINER).create({
  abortSignal: AbortSignal.timeout(10000),
});
NODE
)

stage 'Real provider and branch tests'
cargo test --locked --lib blob:: -- --include-ignored
cargo test --locked --all-features diskless:: -- --include-ignored
cargo test --locked --test branch_topics -- --include-ignored

stage 'Both diskless crash windows with a stock idempotent producer'
tests/interop/diskless-crash.sh

stage 'Writable fork, zero-copy Blob trace and recovery of both endpoints'
tests/interop/writable-branch.sh

stage 'Historical cut during active Kafka writes'
tests/interop/writable-branch.sh --at

stage 'Shared cutoff across active topics and an empty partition'
tests/interop/writable-branch.sh --multi

stage 'Per-partition cuts under concurrent writes'
tests/interop/writable-branch.sh --partitions

stage 'Consumer group isolation and offset recovery after SIGKILL'
tests/interop/branch-groups.sh both

stage 'librdkafka codecs, packed writes, group isolation, retention and fetch wakeups'
python3 -m venv "$work/python"
export KAFKA_TEST_PYTHON="$work/python/bin/python"
"$KAFKA_TEST_PYTHON" -m pip install confluent-kafka==2.16.2 'psycopg[binary]==3.2.12' prometheus-client==0.22.1
cargo build --release --locked --bins
stage 'Fork scaling smoke test on a fresh PostgreSQL and Azurite fixture'
PATH="$postgres_bin:$PATH" BIN_DIR="$PWD/target/release" SOAK_PYTHON="$KAFKA_TEST_PYTHON" \
  SOAK_NODE_MODULES="$work/npm/node_modules" \
  bash tests/interop/fork-scaling.sh "$work/fork-scaling" --smoke || {
    tail -n 60 "$work/fork-scaling/logs/workload.log" >&2
    exit 1
  }

stage 'Before-and-after Prometheus scrapes across a writable fork, GC and broker restart'
"$KAFKA_TEST_PYTHON" tests/interop/metrics.py --bin-dir target/release
stage 'Java and librdkafka TLS/SCRAM authentication and certificate validation'
"$KAFKA_TEST_PYTHON" tests/interop/security.py --broker target/release/kafka-broker
for codec in none gzip snappy lz4 zstd; do
  "$KAFKA_TEST_PYTHON" tests/interop/librdkafka.py --broker target/release/kafka-broker --compression "$codec"
done
"$KAFKA_TEST_PYTHON" tests/interop/packed-objects.py --broker target/release/kafka-broker
"$KAFKA_TEST_PYTHON" tests/interop/produce-batched.py --broker target/release/kafka-broker --records 1024 --repeats 1
"$KAFKA_TEST_PYTHON" tests/interop/produce-batched.py --broker target/release/kafka-broker --rate 100 --duration 2 --partitions 6 --profile tuned --repeats 1
# The consumer-group and retention fixtures are introduced together on the review branch.
if [[ -e tests/interop/librdkafka-groups.py || -e tests/interop/retention-policy.py ||
      $actual_sha == eb59f482993e8f5d1b0ee1a7203a43ac4e5bbf96 ]]; then
  "$KAFKA_TEST_PYTHON" tests/interop/librdkafka-groups.py --broker target/release/kafka-broker
  "$KAFKA_TEST_PYTHON" tests/interop/retention-policy.py --bin-dir target/release
fi
tests/interop/runtime-review.sh

stage 'Packed-object crash recovery'
cargo build --locked --features diskless-crash-tests --bins
"$KAFKA_TEST_PYTHON" tests/interop/packed-crash.py --broker target/debug/kafka-broker --kbr target/debug/kbr

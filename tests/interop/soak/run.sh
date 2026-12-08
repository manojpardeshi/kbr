#!/bin/bash
# Create and supervise disposable loopback fixtures for one soak or smoke run.
set -euo pipefail
umask 077

cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
run_dir=$(pwd -P)
export PATH="/opt/homebrew/opt/postgresql@17/bin:/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin:$PATH"
export BIN_DIR="${BIN_DIR:-$run_dir/target/release}"
python="${SOAK_PYTHON:-$run_dir/.venv/bin/python}"
node_modules="${SOAK_NODE_MODULES:-$run_dir/npm/node_modules}"
if [[ -z ${SOAK_NODE_MODULES:-} && ! -d $node_modules ]]; then
  node_modules="$run_dir/node_modules"
fi
sample_seconds="${SOAK_SAMPLE_SECONDS:-60}"
fixtures="$run_dir/fixtures"
logs="$run_dir/logs"
storage="$run_dir/storage.csv"
statuses="$fixtures/processes.tsv"

utc() { date -u +'%Y-%m-%dT%H:%M:%SZ'; }
log() { printf '%s %s\n' "$(utc)" "$*"; }

for program in "$python" "$BIN_DIR/kafka-broker" "$BIN_DIR/kbr" "$node_modules/.bin/azurite-blob"; do
  if [[ ! -x $program ]]; then
    log "Required executable is missing: $program" >&2
    exit 2
  fi
done
if [[ ! -r $run_dir/soak.py || ! -d $node_modules/@azure/storage-blob ]]; then
  log "Required soak.py or @azure/storage-blob package is missing" >&2
  exit 2
fi
if [[ ! $sample_seconds =~ ^[1-9][0-9]{0,5}$ ]]; then
  log "SOAK_SAMPLE_SECONDS must be a positive integer of up to six digits" >&2
  exit 2
fi

if ! mkdir "$fixtures"; then
  log "Fixture directory already exists or could not be created: $fixtures" >&2
  exit 2
fi
started_utc=$(utc)
reason=fixture_setup
pg_pid=
blob_pid=
root_pid=
workload_pid=
storage_started=0
sample_errors=0

write_status() {
  local state=$1 rc=$2
  {
    printf 'state=%s\nexit_code=%s\nreason=%s\n' "$state" "$rc" "$reason"
    printf 'started_utc=%s\nupdated_utc=%s\nelapsed_seconds=%s\n' "$started_utc" "$(utc)" "$SECONDS"
    printf 'storage_sample_errors=%s\n' "$sample_errors"
  } > "$run_dir/run.status.tmp"
  mv -f "$run_dir/run.status.tmp" "$run_dir/run.status"
}

process_event() {
  local service=$1 pid=$2 event=$3 rc=$4
  printf '%s\t%s\t%s\t%s\t%s\n' "$(utc)" "$service" "$pid" "$event" "$rc" >> "$statuses"
  log "$service pid=$pid $event${rc:+ exit=$rc}"
}

disk_bytes() {
  du -sk "$1" | awk '{ printf "%.0f\n", $1 * 1024 }'
}

pg_query() {
  PGHOST=127.0.0.1 PGPORT="$pg_port" PGUSER=soak PGPASSWORD="$pg_password" PGSSLMODE=disable \
    psql -XAtq -v ON_ERROR_STOP=1 "$@"
}

sample_storage() {
  local phase=$1 db_bytes pg_disk blob_disk blob_payload failures=0
  db_bytes=$(pg_query -d kafka_soak -c 'SELECT pg_database_size(current_database())' 2>> "$logs/storage-errors.log") ||
    { db_bytes=; failures=$((failures + 1)); }
  pg_disk=$(disk_bytes "$fixtures/pg-data" 2>> "$logs/storage-errors.log") ||
    { pg_disk=; failures=$((failures + 1)); }
  blob_disk=$(disk_bytes "$fixtures/azurite-data" 2>> "$logs/storage-errors.log") ||
    { blob_disk=; failures=$((failures + 1)); }
  blob_payload=0
  if [[ -d $fixtures/azurite-data/__blobstorage__ ]]; then
    blob_payload=$(disk_bytes "$fixtures/azurite-data/__blobstorage__" 2>> "$logs/storage-errors.log") ||
      { blob_payload=; failures=$((failures + 1)); }
  fi
  sample_errors=$((sample_errors + failures))
  printf '%s,%s,%s,%s,%s,%s,%s,%s,%s\n' "$(utc)" "$SECONDS" "$phase" \
    "$db_bytes" "$pg_disk" "$blob_disk" "$blob_payload" "$failures" "$sample_errors" >> "$storage"
  if (( failures > 0 )); then
    log "Storage sample $phase had $failures measurement errors"
    return 1
  fi
}

stop_process() {
  local service=$1 pid=$2 signal=$3 target deadline rc=0
  [[ -n $pid ]] || return 0
  target=$pid
  if [[ $service == workload ]]; then
    target=-$pid
  fi
  if kill -0 -- "$target" 2>/dev/null; then
    kill "-$signal" -- "$target" 2>/dev/null || true
    deadline=$((SECONDS + 10))
    while kill -0 -- "$target" 2>/dev/null && (( SECONDS < deadline )); do
      sleep 1
    done
    if kill -0 -- "$target" 2>/dev/null; then
      process_event "$service" "$pid" force_stop ""
      kill -KILL -- "$target" 2>/dev/null || true
    fi
  fi
  wait "$pid" 2>/dev/null || rc=$?
  process_event "$service" "$pid" stopped "$rc"
}

cleanup() {
  local rc=$? state=completed
  trap - EXIT
  trap '' TERM INT HUP
  set +e
  stop_process workload "$workload_pid" TERM
  if (( storage_started )) && ! sample_storage end && (( rc == 0 )); then
    reason=final_storage_sample_failed
    rc=1
  fi
  stop_process root "$root_pid" TERM
  stop_process azurite "$blob_pid" TERM
  stop_process postgres "$pg_pid" INT
  if (( rc != 0 )); then
    state=failed
  fi
  write_status "$state" "$rc"
  log "Run $state: $reason (exit $rc)"
  exit "$rc"
}

trap cleanup EXIT
trap 'reason=interrupted_term; exit 143' TERM
trap 'reason=interrupted_int; exit 130' INT
trap 'reason=interrupted_hup; exit 129' HUP

mkdir -p "$logs"
printf 'utc\tservice\tpid\tevent\texit_code\n' > "$statuses"
printf 'utc,elapsed_seconds,phase,pg_database_bytes,pg_disk_bytes,azurite_disk_bytes,azurite_blob_disk_bytes,errors,sample_errors_total\n' > "$storage"
write_status starting 0
process_event supervisor "$$" started ""

# Hold each socket until all choices have been checked for conflicts.
read -r pg_port blob_port root_port child_port < <("$python" - <<'PY'
import os
import socket

ports = ("SOAK_PG_PORT", "SOAK_BLOB_PORT", "SOAK_ROOT_PORT", "SOAK_CHILD_PORT")
sockets = {}
try:
    for name in sorted(ports, key=lambda name: not os.environ.get(name)):
        port = int(os.environ.get(name) or 0)
        if port < 0 or port > 65535 or (0 < port < 1024):
            raise ValueError(f"{name} must be 0 or an unprivileged TCP port")
        listener = socket.socket()
        sockets[name] = listener
        listener.bind(("127.0.0.1", port))
    print(*(sockets[name].getsockname()[1] for name in ports), flush=True)
finally:
    for listener in sockets.values():
        listener.close()
PY
)
export SOAK_ROOT_ENDPOINT="127.0.0.1:$root_port"
export SOAK_CHILD_ENDPOINT="127.0.0.1:$child_port"
export KAFKA_AZURE_USE_EMULATOR=true
export KAFKA_AZURE_ENDPOINT="http://127.0.0.1:$blob_port/devstoreaccount1"
export KAFKA_AZURE_CONTAINER=kafka-soak
export KAFKA_BRANCH_AZURITE_LOG="$logs/azurite.log"
export PGCONNECT_TIMEOUT=4
export PGOPTIONS="-c statement_timeout=8000"
export NO_PROXY="127.0.0.1,localhost${NO_PROXY:+,$NO_PROXY}"
export no_proxy="$NO_PROXY"
unset AZURITE_ACCOUNTS KAFKA_TEST_PAUSE_AT KBR_ADMIN_ADDR KBR_ADMIN_TOKEN

{
  printf 'SOAK_PG_PORT=%s\nSOAK_BLOB_PORT=%s\n' "$pg_port" "$blob_port"
  printf 'SOAK_ROOT_PORT=%s\nSOAK_CHILD_PORT=%s\n' "$root_port" "$child_port"
  printf 'SOAK_ROOT_ENDPOINT=%s\nSOAK_CHILD_ENDPOINT=%s\n' "$SOAK_ROOT_ENDPOINT" "$SOAK_CHILD_ENDPOINT"
  printf 'KAFKA_AZURE_ENDPOINT=%s\nKAFKA_AZURE_CONTAINER=%s\n' "$KAFKA_AZURE_ENDPOINT" "$KAFKA_AZURE_CONTAINER"
} > "$fixtures/ports.env"
log "Loopback ports: PostgreSQL $pg_port, Azurite $blob_port, root $root_port, child $child_port"

wait_listener() {
  local service=$1 pid=$2 port=$3 rc deadline=$((SECONDS + 60))
  while (( SECONDS < deadline )); do
    if ! kill -0 "$pid" 2>/dev/null; then
      rc=0
      wait "$pid" || rc=$?
      process_event "$service" "$pid" exited "$rc"
      return 1
    fi
    if lsof -a -nP -p "$pid" -iTCP:"$port" -sTCP:LISTEN >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  log "$service did not start listening on port $port within 60 seconds" >&2
  return 1
}

reason=postgres_setup
pg_password=$("$python" -c 'import secrets; print(secrets.token_hex(24))')
printf '%s\n' "$pg_password" > "$fixtures/pg-password"
initdb -D "$fixtures/pg-data" -U soak --locale=C --encoding=UTF8 \
  --auth-local=scram-sha-256 --auth-host=scram-sha-256 --pwfile="$fixtures/pg-password" \
  > "$logs/initdb.log" 2>&1
postgres -D "$fixtures/pg-data" -h 127.0.0.1 -p "$pg_port" -c unix_socket_directories= \
  -c track_commit_timestamp=on > "$logs/postgres.log" 2>&1 &
pg_pid=$!
process_event postgres "$pg_pid" started ""
wait_listener postgres "$pg_pid" "$pg_port"
pg_url="postgresql://soak:$pg_password@127.0.0.1:$pg_port"
postgres_ready=0
for ((attempt=0; attempt<20; attempt++)); do
  if pg_query -d postgres -c 'SELECT 1' >/dev/null 2>> "$logs/initdb.log"; then
    postgres_ready=1
    break
  fi
  kill -0 "$pg_pid"
  sleep 1
done
(( postgres_ready ))
pg_query -d postgres -c 'CREATE DATABASE kafka_soak' >> "$logs/initdb.log" 2>&1
export KAFKA_POSTGRES_URL="$pg_url/kafka_soak?sslmode=disable"
[[ $(pg_query -d kafka_soak -c 'SHOW track_commit_timestamp') == on ]]

reason=azurite_setup
mkdir "$fixtures/azurite-data"
"$node_modules/.bin/azurite-blob" --blobHost 127.0.0.1 --blobPort "$blob_port" \
  --location "$fixtures/azurite-data" --disableTelemetry --skipApiVersionCheck > "$logs/azurite.log" 2>&1 &
blob_pid=$!
process_event azurite "$blob_pid" started ""
wait_listener azurite "$blob_pid" "$blob_port"

node - "$node_modules" >> "$logs/azurite-init.log" 2>&1 <<'JS'
const path = require("node:path");
const { BlobServiceClient } = require(path.resolve(process.argv[2], "@azure/storage-blob"));
const account = "devstoreaccount1";
const key = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";
const endpoint = process.env.KAFKA_AZURE_ENDPOINT;
const connection = `DefaultEndpointsProtocol=http;AccountName=${account};AccountKey=${key};BlobEndpoint=${endpoint};`;
const service = BlobServiceClient.fromConnectionString(connection, { retryOptions: { maxTries: 1 } });
service.getContainerClient(process.env.KAFKA_AZURE_CONTAINER)
  .create({ abortSignal: AbortSignal.timeout(10000) })
  .then(() => console.log("Created Blob container", process.env.KAFKA_AZURE_CONTAINER))
  .catch(error => {
    console.error(error);
    process.exitCode = 1;
  });
JS

reason=root_setup
"$BIN_DIR/kafka-broker" --diskless --listen "$SOAK_ROOT_ENDPOINT" \
  --advertise "$SOAK_ROOT_ENDPOINT" > "$logs/root-broker.log" 2>&1 &
root_pid=$!
process_event root "$root_pid" started ""
wait_listener root "$root_pid" "$root_port"

reason=workload
storage_started=1
sample_storage start || true
write_status running 0

# Monitor this job as a dedicated process group, including its broker children.
set -m
"$python" -u "$run_dir/soak.py" "$@" > "$logs/workload.log" 2>&1 &
workload_pid=$!
set +m
process_event workload "$workload_pid" started ""
next_sample=$((SECONDS + sample_seconds))
while true; do
  for service in postgres azurite root; do
    case "$service" in
      postgres) pid=$pg_pid ;;
      azurite) pid=$blob_pid ;;
      root) pid=$root_pid ;;
    esac
    if ! kill -0 "$pid" 2>/dev/null; then
      rc=0
      wait "$pid" || rc=$?
      process_event "$service" "$pid" exited "$rc"
      reason="${service}_unexpected_exit"
      exit 1
    fi
  done
  if ! kill -0 "$workload_pid" 2>/dev/null; then
    rc=0
    wait "$workload_pid" || rc=$?
    process_event workload "$workload_pid" exited "$rc"
    if (( rc != 0 )); then
      reason=workload_failed
    else
      reason=workload_completed
    fi
    exit "$rc"
  fi
  if (( SECONDS >= next_sample )); then
    sample_storage periodic || true
    next_sample=$((SECONDS + sample_seconds))
  fi
  sleep 1
done

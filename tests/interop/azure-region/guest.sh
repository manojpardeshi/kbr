#!/usr/bin/env bash
# Invoked over SSH by run.sh. The broker binds only to loopback.
set -euo pipefail
phase=$1 client=$2 vm_id=$3 region=$4 pg_host=$5 account=$6 container=$7
case "$phase" in system|user|throughput|fork) ;; *) exit 2 ;; esac
[[ $pg_host =~ ^[a-zA-Z0-9-]+\.postgres\.database\.azure\.com$ ]]
meta=$(curl --fail --silent --show-error --noproxy '*' --max-time 5 -H 'Metadata: true' \
    'http://169.254.169.254/metadata/instance/compute?api-version=2021-02-01')
jq -e --arg vm "$vm_id" --arg r "$region" '.vmId==$vm and .location==$r' <<< "$meta" >/dev/null
cd "$HOME/kbr-benchmark"
broker_src="$HOME/kbr-broker-src"
broker="$HOME/kbr-bin/kafka-broker"
set -a
source "$HOME/.kbr-region.env"
set +a
: "${KBR_DB_USER:?}" "${KBR_DB_PASSWORD:?}" "${KBR_DB_NAME:?}" "${KBR_BROKER_COMMIT:?}" "${KBR_BENCH_COMMIT:?}"
test "$(git -C "$broker_src" rev-parse HEAD)" = "$KBR_BROKER_COMMIT"
test "$(git rev-parse HEAD)" = "$KBR_BENCH_COMMIT"
(cd "$HOME/kbr-bin" && sha256sum -c SHA256SUMS)
printf 'region=%s broker_commit=%s probe_commit=%s\n' "$region" "$KBR_BROKER_COMMIT" "$KBR_BENCH_COMMIT"
sha256sum "$broker"
unset KAFKA_AZURE_USE_EMULATOR KAFKA_AZURE_ACCESS_KEY KAFKA_AZURE_CLIENT_ID PYTHONOPTIMIZE
export KAFKA_AZURE_AUTH=managed-identity KAFKA_AZURE_ACCOUNT="$account" KAFKA_AZURE_CONTAINER="$container"
export KAFKA_AZURE_ENDPOINT="https://$account.blob.core.windows.net"
if [[ $phase == user ]]; then export KAFKA_AZURE_CLIENT_ID="${client:?}"; fi

# Each catalog persists the identity of exactly one Blob container.
export PGDATABASE="$KBR_DB_NAME"
if [[ $phase == user ]]; then
    : "${KBR_USER_DB_NAME:?}"
    [[ $KBR_USER_DB_NAME != "$KBR_DB_NAME" ]]
    export PGDATABASE="$KBR_USER_DB_NAME"
fi
printf 'phase=%s catalog=%s container=%s\n' "$phase" "$PGDATABASE" "$container"
export PGHOST="$pg_host" PGPORT=5432 PGUSER="$KBR_DB_USER" PGPASSWORD="$KBR_DB_PASSWORD"
export PGSSLMODE=verify-full PGSSLROOTCERT=/etc/ssl/certs/ca-certificates.crt
pg_isready -q -t 5
# Validate TLS on the same direct connection settings used by the broker.
test "$(psql -XAtqw -c 'SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid()')" = t
test "$(psql -XAtqw -c "SELECT current_setting('track_commit_timestamp')")" = on
psql -XAtqw -c "SELECT version(), current_setting('track_commit_timestamp')"
python="$HOME/kbr-venv/bin/python"
"$python" - <<'PY'
from importlib.metadata import version
for name in ("confluent-kafka", "psycopg", "psycopg-binary", "azure-identity", "azure-storage-blob"):
    print(f"package={name} version={version(name)}")
PY
KAFKA_POSTGRES_URL=$("$python" - <<'PY'
import os
from psycopg.conninfo import make_conninfo
print(make_conninfo(host=os.environ["PGHOST"], port=5432, dbname=os.environ["PGDATABASE"],
                    user=os.environ["PGUSER"], password=os.environ["PGPASSWORD"],
                    sslmode="verify-full", sslrootcert=os.environ["PGSSLROOTCERT"]))
PY
)
export KAFKA_POSTGRES_URL
if [[ $phase == throughput ]]; then
    "$python" tests/interop/produce-batched.py --broker "$broker" --suite \
        --records 16384 --record-bytes 1024 --repeats 3
elif [[ $phase == fork ]]; then
    "$python" tests/interop/azure-region/fork-benchmark.py --broker "$broker" \
        --kbr "$HOME/kbr-bin/kbr"
else
    "$python" "$broker_src/tests/interop/security.py" --broker "$broker"
fi

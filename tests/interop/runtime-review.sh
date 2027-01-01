#!/usr/bin/env bash
set -euo pipefail
: "${KAFKA_POSTGRES_URL:?Use a disposable database}"
: "${KAFKA_AZURE_CONTAINER:?Use a disposable container}"
here=$(cd "$(dirname "$0")" && pwd)
bin=${KAFKA_GROUP_BIN_DIR:-$here/../../target/release}
python=${KAFKA_TEST_PYTHON:-python3}
work=$(mktemp -d "${TMPDIR:-/tmp}/kbr-runtime.XXXXXX")
base=${KAFKA_REVIEW_PORT:-$((21000+RANDOM))}
reader=127.0.0.1:$base
writer=127.0.0.1:$((base+1))
child=127.0.0.1:$((base+2))
topic="runtime-${work##*.}"
branch="branch-${work##*.}"
reader_application="kbr-fetch-reader-${work##*.}"
# Tag the reader's pooled catalog, pin and LISTEN sessions. The writer and
# statistics observer use the original DSN. Support URI and keyword DSNs.
case $KAFKA_POSTGRES_URL in
  postgres://*'?'*|postgresql://*'?'*) separator='&' ;;
  postgres://*|postgresql://*) separator='?' ;;
  *) separator=' ' ;;
esac
export KBR_ADMIN_ADDR=127.0.0.1:$((base+3))
export KBR_ADMIN_TOKEN
KBR_ADMIN_TOKEN=$("$python" -c 'import secrets; print(secrets.token_hex(32))')
pids=()
cleanup(){
  local status=$?
  for pid in "${pids[@]:-}"; do [[ -z $pid ]] || kill "$pid" 2>/dev/null || true; done
  for pid in "${pids[@]:-}"; do [[ -z $pid ]] || wait "$pid" 2>/dev/null || true; done
  if ((status)); then echo "Runtime logs: $work" >&2; else rm -rf -- "$work"; fi
}
trap cleanup EXIT
start(){
  local marker=$1 log=$2; shift 2
  "$@" >"$work/$log" 2>&1 &
  local pid=$!; pids+=("$pid")
  for ((i=0;i<100;i++)); do
    grep -Fq "$marker" "$work/$log" && return
    if ! kill -0 "$pid" 2>/dev/null; then cat "$work/$log"; return 1; fi
    sleep .1
  done
  cat "$work/$log"; return 1
}
start "admin listening" admin "$bin/kbr" admin serve "$KBR_ADMIN_ADDR"
start "listening on $writer" writer "$bin/kafka-broker" --diskless --listen "$writer"
"$python" - "$writer" "$topic" <<'PY'
import sys
from confluent_kafka.admin import AdminClient, NewTopic
host, topic = sys.argv[1:]
admin = AdminClient({"bootstrap.servers":host})
admin.create_topics([NewTopic(topic,1,1)])[topic].result(10)
PY
if env -u KAFKA_POSTGRES_URL KBR_ADMIN_TOKEN=00000000000000000000000000000000 "$bin/kbr" branch create "$branch" --from prod --topic "$topic" 2>"$work/denied"; then exit 1; fi
grep -q 'authentication failed' "$work/denied"
env -u KAFKA_POSTGRES_URL "$bin/kbr" branch create "$branch" --from prod --topic "$topic"
KAFKA_POSTGRES_URL="${KAFKA_POSTGRES_URL}${separator}application_name=$reader_application" \
  start "listening on $reader" reader "$bin/kafka-broker" --diskless --listen "$reader" --branch-listener "$branch,$child,$child"
"$python" - "$reader" "$child" "$topic" <<'PY'
import sys
from confluent_kafka.admin import AdminClient
root, child, topic = sys.argv[1:]
groups = []
for address in [root,child]:
    meta = AdminClient({"bootstrap.servers":address}).list_topics(timeout=5)
    assert topic in meta.topics
    assert {f"{b.host}:{b.port}" for b in meta.brokers.values()} == {address}
    groups.append(meta.cluster_id)
assert all(groups) and groups[0] != groups[1]
PY
"$python" "$here/fetch-wake.py" "$reader" "$writer" --reader-application "$reader_application" --kbr "$bin/kbr" --delete-branch "$child" "$topic" "$branch"
if [[ ${KAFKA_AZURE_USE_EMULATOR:-} == true && -n ${KAFKA_BRANCH_AZURITE_LOG:-} ]]; then
  "$python" "$here/branch-cache.py" --root "$writer" --bin-dir "$bin"
fi
echo "PASS authenticated administration and multi-branch listeners"

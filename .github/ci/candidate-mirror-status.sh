#!/usr/bin/env bash
# Qualification-only probe based on the stock mirror fixture and its read-only status assertions.
set -euo pipefail
source_dir=${1:?Pass the product checkout}
archive_dir=${2:?Pass the assembled artifacts directory}
evidence=${3:?Pass the status evidence directory}
work=$(mktemp -d)
project="kbr-pkg-status-${GITHUB_RUN_ID:-local}-${GITHUB_RUN_ATTEMPT:-1}"
worker="$project-worker"
image=debian:12-slim
topic=candidate-mirror-status
source=kafka-source:9092
catalog='postgresql://kafka:kafka-test@postgres:5432/kafka_slice?sslmode=disable'
reader='postgresql://candidate_status:status-test@postgres:5432/kafka_slice?sslmode=disable'
compose() { docker compose -p "$project" -f "$source_dir/compose.yaml" -f "$source_dir/compose.mirror.yaml" "$@"; }
cleanup() {
  result=$?
  docker logs "$worker" > "$evidence/worker-last.log" 2>&1 || true
  if ((result)); then
    cat "$evidence/worker-last.log" >&2
    compose logs --tail=70 kafka-source postgres azurite >&2 || true
  fi
  docker rm -f "$worker" >/dev/null 2>&1 || true
  compose down -v || true
  rm -r -- "$work"
  exit "$result"
}
mkdir -p "$evidence"
trap cleanup EXIT

shopt -s nullglob
archives=("$archive_dir"/*-aarch64-unknown-linux-musl.tar.gz)
test "${#archives[@]}" -eq 1
archive=${archives[0]}
bundle=${archive##*/}
bundle=${bundle%.tar.gz}
tar -xzf "$archive" -C "$work"
package="$work/$bundle"
sha256sum "$archive" "$package/kafka-broker" | sed "s|$archive_dir/||;s|$work/||" | tee "$evidence/sha256.txt"
cp "$archive_dir/SOURCE_SHA" "$evidence/SOURCE_SHA"
test "$(uname -m)" = aarch64
docker pull --platform linux/arm64 "$image"
{
  printf 'host='; uname -srmo
  docker image inspect --format '{{.Os}}/{{.Architecture}} {{.Id}} {{join .RepoDigests " "}}' "$image"
  docker run --rm --network none --platform linux/arm64 --entrypoint sh "$image" -ec '
    . /etc/os-release; test "$ID:$VERSION_ID:$(uname -m)" = debian:12:aarch64
    printf "container=%s %s arch=%s\n" "$ID" "$VERSION_ID" "$(uname -m)"
  '
} | tee "$evidence/environment.txt"
timeout 150s docker compose -p "$project" -f "$source_dir/compose.yaml" -f "$source_dir/compose.mirror.yaml" \
  up -d --wait --wait-timeout 120 kafka-source postgres azurite
compose images | tee "$evidence/compose-images.txt"

kafka() {
  local command=$1
  shift
  timeout 20s docker compose -p "$project" -f "$source_dir/compose.yaml" -f "$source_dir/compose.mirror.yaml" \
    exec -T kafka-source "/opt/kafka/bin/kafka-$command.sh" --bootstrap-server "$source" \
    --command-config /etc/kafka/mirror-seeder.properties "$@"
}
psql() { compose exec -T postgres psql -XAtq -U kafka -d kafka_slice -v ON_ERROR_STOP=1 "$@"; }
heads() {
  psql -c "SELECT p.next_offset FROM kafka_diskless.root_partitions p JOIN kafka_diskless.topics t ON t.id=p.topic_id WHERE t.name='$topic' ORDER BY p.partition_index;"
}
records() { kafka console-producer --topic "$topic" --sync --command-property enable.idempotence=false; }

runtime=(--network "${project}_default" --user 10001:10001 --platform linux/arm64
  --mount "type=bind,src=$package,dst=/bundle,readonly" --entrypoint /bundle/kafka-broker
  -e KBR_MIRROR_SECURITY_PROTOCOL=SASL_PLAINTEXT -e KBR_MIRROR_SASL_MECHANISM=PLAIN
  -e KBR_MIRROR_SASL_USERNAME=mirror -e KBR_MIRROR_SASL_PASSWORD=mirror-demo-only)
start_worker() {
  docker run -d --name "$worker" "${runtime[@]}" -e "KAFKA_POSTGRES_URL=$catalog" \
    -e KAFKA_AZURE_USE_EMULATOR=true -e KAFKA_AZURE_ENDPOINT=http://azurite:10000/devstoreaccount1 \
    -e KAFKA_AZURE_CONTAINER=kafka-slice "$image" mirror --source "$source" --topic "$topic"
}
wait_for_head() {
  local deadline=$((SECONDS + 40))
  while ((SECONDS < deadline)); do
    if [[ $(heads 2>/dev/null) == "$1" ]]; then return; fi
    [[ $(docker inspect -f '{{.State.Running}}' "$worker") == true ]] || return 1
    sleep 1
  done
  printf 'Did not see expected durable head %s\n' "$1" >&2
  return 1
}
sample() {
  local label=$1 end=$2 head=$3 lag=$4 state=$5
  timeout 30s docker run --rm "${runtime[@]}" -e "KAFKA_POSTGRES_URL=$reader" \
    "$image" mirror status --source "$source" --topic "$topic" | tee "$evidence/$label.json"
  jq -e --arg topic "$topic" --argjson end "$end" --argjson head "$head" --argjson lag "$lag" \
    --arg state "$state" '
      .topic == $topic and (.source_cluster_id | length > 0) and
      (.source_topic_id | test("^[0-9a-f-]{36}$") and . != "00000000-0000-0000-0000-000000000000") and
      (.sample_started_at | endswith("Z")) and (.sample_completed_at | endswith("Z")) and
      .sample_started_at <= .sample_completed_at and .partitions == [
        {partition: 0, source_start: 0, source_end: $end, mirror_next: $head, lag_offsets: $lag, state: $state}
      ]' "$evidence/$label.json" >/dev/null
}

kafka topics --create --topic "$topic" --partitions 1 --replication-factor 1 --config cleanup.policy=delete
kafka acls --add --allow-principal User:mirror --operation Read --operation Describe --operation DescribeConfigs --topic "$topic"
printf '%s\n' prefix | records
start_worker
wait_for_head 1
psql <<'SQL'
CREATE ROLE candidate_status LOGIN PASSWORD 'status-test';
ALTER ROLE candidate_status SET default_transaction_read_only = on;
GRANT USAGE ON SCHEMA kafka_diskless TO candidate_status;
GRANT SELECT ON kafka_diskless.topics, kafka_diskless.root_partitions TO candidate_status;
SQL
read_only=$(compose exec -T -e PGPASSWORD=status-test postgres psql -XAtq -h 127.0.0.1 \
  -U candidate_status -d kafka_slice -v ON_ERROR_STOP=1 -c "SELECT current_setting('transaction_read_only'), has_table_privilege('kafka_diskless.root_partitions','SELECT'), has_table_privilege('kafka_diskless.root_partitions','UPDATE');")
test "$read_only" = 'on|t|f'
printf 'transaction_read_only|select_root_partitions|update_root_partitions\n%s\n' "$read_only" | tee "$evidence/reader-permissions.txt"
docker kill "$worker"
test "$(docker wait "$worker")" = 137
docker logs "$worker" > "$evidence/worker-before-kill.log" 2>&1
docker rm "$worker"
printf '%s\n' offline-1 offline-2 offline-3 | records
test "$(heads)" = 1
sample stopped 4 1 3 behind
test "$(heads)" = 1
start_worker
wait_for_head 4
sample resumed 4 4 0 caught_up
diff -u <(jq -c '[.source_cluster_id,.source_topic_id]' "$evidence/stopped.json") \
  <(jq -c '[.source_cluster_id,.source_topic_id]' "$evidence/resumed.json")
printf 'PASS: assembled ARM64 musl broker, Debian 12, stock Kafka and SELECT-only PostgreSQL, lag 3 stopped and 0 after recovery\n' | tee "$evidence/result.txt"

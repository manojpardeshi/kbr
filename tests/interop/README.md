# Kafka wire interoperability

The harness uses the stock `org.apache.kafka:kafka-clients:4.4.0` Java client and requires JDK 21 and Maven. The standalone rollover test creates a fresh topic through `Admin.createTopics` with two partitions and a replication factor of one. Its producer uses `acks=all`, `compression.type=none`, and `enable.idempotence=false`. The consumer explicitly assigns both partitions and seeks to known offsets without a consumer group or offset commits.

## Run the CI checks

Routine CI runs on GitHub’s standard `ubuntu-24.04-arm` runner with Java 21 and PostgreSQL 17. To reproduce it on an isolated Linux guest, use the same harness.

The [CI harness](../../.github/ci/check.sh) runs the Rust and interoperability checks in sequence. The guest needs Git, a C build toolchain, Rustup, JDK 21, Maven, PostgreSQL 17 with its client tools, Node.js 22 with npm, and Python 3 with venv support. Run as an unprivileged user from a clean checkout.

```sh
bash .github/ci/check.sh "$(git rev-parse HEAD)"
```

The harness starts a fresh PostgreSQL cluster and Azurite on loopback, captures the Blob access log, and removes both services and their data on exit. The Compose examples below provision services for individual fixtures.

## Diskless crash recovery

Use a disposable database and Blob container. The backing services run independently of every broker process. The Compose fixture starts PostgreSQL and Azurite and creates the `kafka-slice` Blob container.

```sh
docker compose -f tests/interop/diskless.compose.yml up --wait -d
export KAFKA_POSTGRES_URL='postgresql://kafka:kafka-test@127.0.0.1:25432/kafka_slice?sslmode=disable'
export KAFKA_AZURE_USE_EMULATOR=true
export KAFKA_AZURE_ENDPOINT=http://127.0.0.1:21000/devstoreaccount1
export KAFKA_AZURE_CONTAINER=kafka-slice
tests/interop/diskless-crash.sh
```

The script builds the broker with `diskless-crash-tests` or uses the executable at `KAFKA_DISKLESS_BROKER`. It starts each broker process from a fresh, unwritable working directory and checks that the directory stays empty. Set `KAFKA_DISKLESS_BASE_PORT` to choose the first of the two loopback ports or `KAFKA_DISKLESS_KEEP_WORK=1` to retain the logs and client checkpoints.

Each scenario creates a one-partition topic and starts one stock producer with `enable.idempotence=true` and `acks=all`. It acknowledges a seed at offset 0, then sends the test record once. The broker pauses on that batch immediately after upload or immediately after PostgreSQL commit. The script sends `SIGKILL` to the paused broker and requires exit 137. A temporary replacement advertises a separate probe listener while the producer's original endpoint is down. A fresh stock consumer checks the recovered topic ID, offsets, keys, values, and ordered headers.

| Crash window | Consumer end before retry | Offsets before retry |
| --- | ---: | --- |
| After upload, before commit | 1 | 0 |
| After commit, before acknowledgment | 2 | 0, 1 |

After the probe stops, a replacement returns at the original endpoint. The original producer JVM receives the retry acknowledgment at offset 1 in both cases. The script compares its Kafka producer ID, epoch, and sequence in the paused and replacement broker logs. A fresh consumer checks for exactly offsets 0 and 1. The same producer appends at offset 2 and a final consumer verifies end offset 3 and all three records.

### Run the client phases against externally managed brokers

Enable `KAFKA_TEST_PAUSE_AT=after-upload` or `KAFKA_TEST_PAUSE_AT=after-commit` on the original broker built with `diskless-crash-tests`. Give every replacement the same PostgreSQL and Blob settings. For each run, choose a new topic and checkpoint path.

```sh
scratch=$(mktemp -d)
export KAFKA_INTEROP_BUILD_DIR="$scratch/maven"
checkpoint="$scratch/checkpoint.properties"
topic="diskless-${scratch##*.}"
primary=127.0.0.1:19091
probe=127.0.0.1:19092

tests/interop/run.sh crash-producer "$primary" "$topic" "$checkpoint" >"$scratch/producer.log" 2>&1 &
producer_job=$!
# Wait for CRASH_SEED_ACKED in producer.log.
touch "$checkpoint.send"
# Wait for DISKLESS_PAUSED in the broker log, then SIGKILL the broker.
# Start a replacement without the test pause at the separate probe endpoint.
tests/interop/run.sh crash-probe-upload "$probe" "$topic" "$checkpoint"
# Use crash-probe-commit above for KAFKA_TEST_PAUSE_AT=after-commit.
# Stop the probe and start a replacement at the primary endpoint.
wait "$producer_job"
cat "$scratch/producer.log"
```

### Headless M2 Pro acceptance, 2026-11-27

A native arm64 broker used PostgreSQL 17.12 with fsync enabled and Azurite Blob 3.35.0 on the M2 Pro. A stock Java 4.4.0 client ran on a separate Mac through SSH over Thunderbolt. The original broker, isolated probe and replacement each used a different empty working directory with write permission removed. Both external services stayed online.

| Boundary at SIGKILL | Before the original producer could retry | Retry and subsequent append |
| --- | --- | --- |
| Blob upload completed, PostgreSQL publication pending | Blob properties confirmed the object existed. SQL and a fresh consumer saw only offset 0, with end offset 1. | The original producer's sequence 1 committed at offset 1. Sequence 2 committed at offset 2. |
| PostgreSQL committed, Produce acknowledgment pending | SQL and a fresh consumer saw offsets 0 and 1, with end offset 2. | The original producer's sequence 1 returned offset 1 again. Sequence 2 committed at offset 2. |

Each final manifest contained exactly three rows at offsets 0, 1 and 2 with sequences 0, 1 and 2 from the same producer ID and epoch. Consumers verified the record keys, values and headers, and the topic ID survived replacement. These results apply to broker process loss with the backing services available.

## Test a running broker

For a rollover check, configure the broker's segment size to 1 MiB or smaller. Choose a new topic and a fresh checkpoint path. The checkpoint is local to the client.

```sh
scratch=$(mktemp -d)
export KAFKA_INTEROP_BUILD_DIR="$scratch/target"
tests/interop/run.sh write 127.0.0.1:9092 interop-test "$scratch/checkpoint.properties"
```

Confirm both partitions have multiple `.log` segments. Kill the broker process with `SIGKILL`, then restart it on the same address with the same data directory and wait for it to become ready. Run the verification once against the recovered topic.

```sh
tests/interop/run.sh verify 127.0.0.1:9092 interop-test "$scratch/checkpoint.properties"
```

The write phase checks acknowledgments for 48 records on partition 0 and 49 on partition 1. Each value is 48 KiB. After restart, the verify phase checks earliest and latest offsets through `ListOffsets`, reads every record in partition order, and compares its offset, UTF-8 key, binary value, and ordered headers. The headers include duplicate keys and a null value. The phase then appends at offsets 48 and 49, confirms the new latest offsets are 49 and 50, and fetches both new records. The verify phase changes the topic. Use a fresh topic to repeat the complete test.

## Run against the local Rust broker

```sh
tests/interop/local.sh
```

The script builds the broker, starts it on a randomly chosen loopback port, and checks both partitions for segment rollover before and after a `SIGKILL` and restart. Set `KAFKA_LOCAL_PORT` to use a specific free port. The script cleans up its broker process, data directory, and build outputs on exit.

## Run against Apache Kafka 4.4.0

```sh
tests/interop/reference.sh
```

The script starts the official `apache/kafka:4.4.0` Docker image as a combined KRaft broker and controller. It uses a 1 MiB broker segment size and publishes to loopback on port 19092. Set `KAFKA_REFERENCE_PORT` to use a different free port. The script checks segment counts, sends `SIGKILL` to the container, verifies exit code 137, and restarts the same container with its existing data directory. It removes the test container and local scratch files on exit.

### Reference result, 2026-11-27

The full script passed on `linux/arm64` with Temurin JDK 21.0.6 and Maven 3.9.9. The Docker image digest was `sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f`.

| Check | Partition 0 | Partition 1 |
| --- | ---: | ---: |
| Segments before `SIGKILL` | 3 | 3 |
| Segments after restart | 3 | 3 |
| Earliest offset after restart | 0 | 0 |
| Recovered record offsets | 0–47 | 0–48 |
| First append offset after restart | 48 | 49 |
| Latest offset after append | 49 | 50 |

### Native M2 Pro result, 2026-11-27

Commit `69d1d2d999fcdec707360c164a12deaf316f31ae` built as an arm64 Mach-O release executable on the M2 Pro with Rust 1.99.1. All ten Rust tests passed there. A stock Kafka 4.4.0 Java client on a second Mac ran the write phase, the remote broker received SIGKILL, and a fresh client ran the verify phase after restart. The M2 Pro produced the same segment counts, record ranges and next offsets as the reference table above. Client traffic used an SSH local forward over Thunderbolt Bridge. An initial direct TCP Kafka request timed out.

To reproduce the forwarded setup, start the remote broker with `--listen 127.0.0.1:9092 --advertise 127.0.0.1:19093` and the same data directory and 1 MiB segment size for both phases. On the client host, keep `ssh -NT -L 127.0.0.1:19093:127.0.0.1:9092 "$SSH_HOST"` running and use `127.0.0.1:19093` as the Kafka bootstrap endpoint.

## Three-broker failover

The Raft broker, failover harness and commands are preserved in the [v0.2.0 interoperability guide](https://github.com/manojpardeshi/kbr/blob/v0.2.0/tests/interop/README.md#three-broker-failover).

## Writable branch interoperability

The Kafka 4.4.0 Java client creates a one-partition topic on the root and seeds offsets 0–41 with idempotence enabled. After the fork, a separate client connects to the child using the same topic name and verifies every inherited key, value, and ordered header. Each endpoint advertises only its own address and reports distinct cluster and topic IDs. Separate idempotent producers append to each endpoint. The root appends at offset 42 while the child's end remains 42. The child then appends its own record at 42. Both report beginning 0 and end 43, with their own key, value, and headers at offset 42. After both broker processes receive SIGKILL and restart, fresh clients read all 43 records from each endpoint and verify the saved IDs.

After provisioning the disposable Compose services and exporting the PostgreSQL and Blob settings described under [diskless crash recovery](#diskless-crash-recovery), run `tests/interop/writable-branch.sh`. The script checks that Azurite logged payload uploads during seeding, then compares the access log before and after `kbr branch create`. For a separate Azurite process, set `KAFKA_BRANCH_AZURITE_LOG` to its access log. Keep the store quiet during the measurement.

To run the client phases against externally managed brokers, follow the example below. Use a fresh topic and checkpoint path. The root and child endpoints must match the addresses advertised to the client.

```sh
scratch=$(mktemp -d)
export KAFKA_INTEROP_BUILD_DIR="$scratch/target"
root_endpoint=127.0.0.1:19092
child_endpoint=127.0.0.1:19093
topic="orders-${scratch##*.}"
checkpoint="$scratch/checkpoint.properties"

tests/interop/run.sh branch-seed "$root_endpoint" "$topic" "$checkpoint"
# On the broker host, with the broker configuration exported:
./target/release/kbr branch create incident-4521 --from prod --topic "$topic"
./target/release/kafka-broker --diskless --branch incident-4521 \
  --listen "$child_endpoint" --advertise "$child_endpoint" &
tests/interop/run.sh branch-diverge "$root_endpoint,$child_endpoint" "$topic" "$checkpoint"
# SIGKILL both brokers and restart each with its original branch, store and endpoint.
tests/interop/run.sh branch-audit "$root_endpoint,$child_endpoint" "$topic" "$checkpoint"
```

### M2 Pro branch acceptance

The binaries were built natively for `aarch64-apple-darwin` from [874eaf2](https://github.com/manojpardeshi/kbr/commit/874eaf28d32e4d3f7dfa321692966106327db9b9). On November 27, 2026, a stock Kafka Java 4.4.0 client on JDK 21 used two SSH forwards over Thunderbolt to reach the headless mini. PostgreSQL 17.12 (fsync on) and Azurite 3.35.0 stayed online through both broker kills.

| Observation for topic `orders`, partition 0 | `prod` | `incident-4521` |
| --- | --- | --- |
| Shared history | Offsets 0–41 | Same keys, values and ordered headers |
| Idempotent producer acknowledgment | 42 | 42 |
| Value read at offset 42 after restart | `order-root` | `order-child` |
| End offset after restart | 43 | 43 |
| Stored batch rows after both writes | 43 | 1 |

**Fork measurement.** Seeding the 2,068,700-byte prefix generated 42 batch PUTs and 42 batch GETs. We captured the dedicated Azurite access log immediately before and after running `kbr` with only PostgreSQL configured. Both captures were byte-for-byte identical (15,101 bytes, SHA-256 `57c09b953174b44065fccdd8757c62e3f22cbb424b8c0566c07a8450a8f3e051`). The total batch-row count stayed at 42, with zero child rows. The subsequent child write created its first batch object.

**Recovery.** Both broker processes received SIGKILL. Replacements started from fresh, empty, read-only working directories. A new client JVM read all 43 records on each endpoint, checked keys, values and ordered headers, and confirmed that both cluster IDs and both topic IDs survived. Each endpoint advertised only its own listener.

## Point-in-time forks

Use `kbr branch create REPLAY --from prod --topic TOPIC --at TIMESTAMP` for a retained root topic. Repeat `--topic` to select multiple topics. The CLI includes all partitions of each selected topic. Supply an RFC 3339 timestamp with a timezone. PostgreSQL commit times have microsecond precision. The fork includes complete batches committed at or before the cutoff and lets the child write independently at the resulting exclusive end. Omitting `--at` forks the current partition heads.

Start PostgreSQL with `track_commit_timestamp=on` for historical forks. The test Compose file sets it. Existing installations can check the setting with `SHOW track_commit_timestamp`. Changing this PostgreSQL setting requires a server restart. When upgrading an existing topic, the broker establishes a baseline at the current head. Earlier publications have no recorded time in the branch catalog. Future cutoffs and cutoffs before available history return an error. [PostgreSQL commit timestamp functions](https://www.postgresql.org/docs/17/functions-info.html#FUNCTIONS-COMMIT-TIMESTAMP)

A publication queues its topic ID, transaction ID and exclusive end in the same transaction that advances the Kafka head. After commit, the broker resolves the PostgreSQL commit timestamp and stores it in a durable index. Startup and subsequent operations can finish an interrupted lookup. If PostgreSQL has already discarded an unresolved timestamp, the usable history resumes at a later verified checkpoint. A detected clock regression makes historical forks for that topic fail closed.

### Run the active-writer test

With the Compose services, container and environment from [diskless crash recovery](#diskless-crash-recovery), run the following. The harness also uses `psql` and Python 3 on the broker host.

```sh
tests/interop/writable-branch.sh --at
```

The stock Java writer sends distinct keyed records with alternating event timestamps in 2023. An independent PostgreSQL session briefly locks the source head and reads its value and the database clock together. After more writes commit, the test queues a producer and the historical fork on the same topic lock and verifies both are waiting. When the lock is released, the CLI must return the earlier observed head. The test cross-checks every root batch against its PostgreSQL transaction's commit time and compares every key, value, header, timestamp and offset through Kafka.

To measure copying while ingestion continues, the harness captures the Azurite access log from before the writer starts until after it stops. Each request must be one successful PUT to the exact object key published by a root batch. The multiset of requests must equal the multiset of root object keys, and the child must have zero batch rows before its first write.

### Headless M2 Pro point-in-time result

The native arm64 broker and CLI were built from [3a39230](https://github.com/manojpardeshi/kbr/commit/3a392303aac1a22fcf914300323850cbcbc754f4). Kafka Java 4.4.0 on a separate Mac connected over Thunderbolt SSH forwards. The mini ran PostgreSQL 17.12 with commit timestamp tracking and fsync enabled, and Azurite 3.35.0.

| November 27, 2026 (UTC) | What the client and database observed |
| --- | --- |
| 17:46:58.992533 | Offset 7 committed on the root. |
| **17:46:59.041684** | The cutoff witness saw end offset **8**. |
| 17:46:59.052893 | Offset 8 committed on the root. A second fork using this exact commit instant included it and returned end offset **9**. |
| Fork and audit | The root reached end 11 before the CLI started and finished at 15. The child inherited exactly 0–7 and wrote its own value at 8. The root retained its original value at 8. |

During ingestion and fork creation, the trace contained **15 root uploads, zero additional requests, and zero bytes copied by the fork**. The child held zero payload references of its own until its first write.

## Multi-topic point-in-time forks

Repeat `--topic` to put several topics behind one branch listener. The CLI reports each partition's exclusive end. The cutoff must fall within the recorded history of every selected partition. An empty partition that existed at the cutoff has end offset 0. A missing topic or an unavailable cutoff aborts the entire fork.

```sh
kbr branch create before-deploy --from prod \
  --topic orders --topic payments --topic refunds --at "$DEPLOY_STARTED_AT"
```

With the PostgreSQL and Azurite test services configured as above, run `tests/interop/writable-branch.sh --multi`. Two stock Java producers write at different rates through separate root broker processes sharing the test catalog. A third topic stays empty. A fourth topic receives a control record and is omitted from the fork.

The harness locks the selected root heads together, reads the database clock once, and records the three ends. After both producers advance, it queues both publishing sessions and the fork on those rows. It checks each inherited end independently against the original batch transaction's PostgreSQL commit time. Fresh Kafka clients verify the exact topic membership, records, offsets, keys, values, timestamps and headers, then write a distinct record at each branch end.

### Headless M2 Pro multi-topic result

On November 27, 2026, a stock Kafka Java 4.4.0 client on JDK 21 connected over Thunderbolt SSH forwards. The headless M2 Pro ran the native Rust binaries, PostgreSQL 17.12 with commit timestamp tracking and fsync enabled, and a dedicated Azurite 3.35.0 instance. The shared cutoff was **2026-11-27T17:53:35.416202Z**. [Native build](https://github.com/manojpardeshi/kbr/commit/60b36904f17c178d6fd12ebec19f67b3577632a2)

| Topic | Root end at cutoff | Inherited offsets | First child write | Final root end |
| --- | ---: | --- | ---: | ---: |
| `orders-a` | 10 | 0–9 | 10 | 21 |
| `orders-b` | 5 | 0–4 | 5 | 11 |
| `orders-empty` | 0 | Empty | 0 | 0 |

The root heads had already reached 15, 8 and 0 when the CLI started. The child exposed exactly the three selected topics and left the root's keys, values and ends intact. The unselected control topic stayed on the root with one record.

**Zero payload bytes copied.** The inherited batches totaled 2,145 bytes. From before ingestion until both producers stopped, the Blob access trace contained exactly 33 successful PUTs, one for each root object (21 + 11 + 1 control). There were zero other requests. The branch catalog contained three topic mappings and zero child batch rows before the audit wrote to it.

## Multi-partition point-in-time forks

With the PostgreSQL and Azurite test services configured above, run:

```sh
tests/interop/writable-branch.sh --partitions
```

Two stock Java producers write through separate root broker processes to partitions 0 and 1 of the same topic. A second topic has one empty partition and one seeded partition. The test captures all five exclusive ends and one PostgreSQL timestamp while holding shared locks on the selected heads. It waits for both active partitions to advance, then queues the CLI and both publishing sessions before releasing the locks. Fresh Kafka clients check topic membership, partition IDs, offsets, keys, values, timestamps and ordered headers. The child writes to every partition at its recorded end.

### Headless M2 Pro multi-partition result

The headless mini ran native arm64 binaries, PostgreSQL 17.12 with commit timestamp tracking and fsync enabled, and Azurite 3.35.0. Stock Kafka Java 4.4.0 clients on JDK 21 connected from a separate Mac over Thunderbolt SSH forwards. The common cutoff was **2026-11-27T21:28:39.809185Z**. [Native build and test source](https://github.com/manojpardeshi/kbr/commit/ca6fc077a44dbf5eae5a36bd310f21907bf327bc)

| Topic | Partition | Root end at cutoff | Records inherited | First child write | Final root end |
| --- | ---: | ---: | --- | ---: | ---: |
| `orders-a` | 0 | 12 | 0–11 | 12 | 24 |
| `orders-a` | 1 | 6 | 0–5 | 6 | 12 |
| `orders-a` | 2 | 0 | Empty | 0 | 0 |
| `orders-b` | 0 | 0 | Empty | 0 | 0 |
| `orders-b` | 1 | 1 | 0 | 1 | 1 |

By the time the CLI started, the two active root partitions had reached ends 18 and 9. Every inherited batch’s publication transaction committed at or before the cutoff. Every later batch was absent from the branch. The unselected control topic remained accessible only on the root.

The inherited batches totaled **2,835 bytes**. During ingestion and fork creation, the Azurite trace contained exactly **38 PUTs** matching the 38 root objects, including the control record. There were **zero additional Blob requests**, **zero child batch rows** before the child’s first write, and **zero payload bytes copied by the fork**.

## Branch-isolated consumer groups

With the PostgreSQL and Azurite environment from the diskless setup, run the following on the host that will run both Kafka endpoints and the Java clients.

```sh
tests/interop/branch-groups.sh both
```

Use `classic` or `consumer` to run one protocol. Set `KAFKA_GROUP_BIN_DIR` to the absolute directory containing prebuilt `kafka-broker` and `kbr` binaries. Set `KAFKA_GROUP_KEEP_WORK=1` to keep the client checkpoints and broker logs.

### Headless M2 Pro restart result

On November 27, 2026, the headless Apple M2 Pro ran the native release build, both Kafka endpoints, PostgreSQL 17.12, Azurite 3.35.0 and the stock Java 4.4.0 clients on Temurin 21. Within each protocol run, root and child used an identical group ID and topic name. [Tested source](https://github.com/manojpardeshi/kbr/commit/c909cdcf639b7101bebba0f7d2dceaa610cf495a)

| Stock client protocol | Parent resumed on partitions 0, 1 | Branch resumed on partitions 0, 1 |
| --- | --- | --- |
| `group.protocol=classic` | 4, 5 | 6, 7 |
| `group.protocol=consumer` (KIP-848) | 4, 5 | 6, 7 |

Two parent consumers split the two partitions. When one left, the other took both back. During both rebalances the child kept both assignments. The active consumers then committed different positions and metadata, the client JVM exited without leaving the groups, and the harness sent SIGKILL to both brokers. All four broker exits across the two runs had status 137.

On restart, fresh consumers used `subscribe()`, disabled auto-commit and set `auto.offset.reset=none`. Their first records on each partition matched the offsets above and the expected branch-specific keys and values. Fetching the committed offsets returned the original metadata, including `classic-root:p0` and `classic-child:p0` for the same partition and group ID. A query against PostgreSQL confirmed all eight live-group positions.

A separate group had committed 1 and 8 before the fork, when both partition ends were 3. The branch inherited 1 and 3 with the original metadata. It kept those positions when the parent later committed 4 and 5. Historical `--at` forks start with empty consumer positions.

## Compressed batches and timestamp lookup

Against a diskless broker, use a fresh topic and run the Java fixture in three phases. Restart the broker after the write phase to measure reads with a cold cache.

```sh
tests/interop/run.sh codec-write 127.0.0.1:9092 codec-proof /tmp/codec-proof
tests/interop/run.sh codec-lookup 127.0.0.1:9092 codec-proof /tmp/codec-proof
tests/interop/run.sh codec-audit 127.0.0.1:9092 codec-proof /tmp/codec-proof
```

The stock Kafka 4.4.0 producer writes 75 three-record batches per codec using gzip, Snappy, LZ4 and Zstandard. Timestamps move backwards within and across batches. The lookup checks the first qualifying record at offset 691 and a target above the partition maximum. The audit checks every key, value, offset and timestamp with consumer CRC verification enabled.

On the headless M2 Pro, the Azurite access log showed **one Blob GET** for the hit and miss together across **300 indexed batches**. A second 300-batch fixture used manifests created before the timestamp migration. Its first lookup and miss populated all 300 missing maxima using 300 GETs. After a restart, the same two requests took one GET. The Java consumer read all 900 records in each fixture after restart.

## Packed objects, retention and garbage collection

With the disposable PostgreSQL and Azurite settings above, install `confluent-kafka` in a Python virtual environment and run the following. Set `KAFKA_BRANCH_AZURITE_LOG` to Azurite's access log to verify every PUT against the catalog. Use a dedicated test catalog. These checks invoke retention, branch deletion and zero-grace garbage collection.

```sh
cargo build --locked --bins --features diskless-crash-tests
python tests/interop/packed-objects.py --broker target/debug/kafka-broker
python tests/interop/packed-crash.py --broker target/debug/kafka-broker --kbr target/debug/kbr
cargo test --locked --all-features object_tests -- --ignored
```

On the headless Apple M2 Pro with Rust 1.97.0, six librdkafka 2.16.0 producers wrote 300 one-record batches across six partitions with the default 3 ms pack linger. The Azure trace recorded **77 PUTs**, one per committed object. **50 objects** contained batches from multiple partitions. The consumer verified all **300** values, partition numbers and offsets. A single producer issuing writes without overlap produced 300 objects in a separate run.

The packing regression sends 50 synchronized rounds of six writes with a 50 ms packing window by default. It checks that the 300 batches occupy at most 150 objects and verifies cross-partition sharing, the Blob PUTs, and the fetched values and offsets.

The crash test uses a 250 ms linger to place two producers' pending batches in one packed object before SIGKILL. A kill after upload left zero published ranges, and GC removed the object. A kill after the manifest commit left both ranges visible, and GC preserved the object. After restart both producers received retry offset 1 on their own partitions, and a consumer read both original records and both retried records.

The Rust provider tests cover a collector waiting on an in-flight PUT, loss of the upload lock's PostgreSQL session, an Azure PUT arriving after the deletion tombstone, cleanup resumption, retained producer receipts, and the last sibling reference keeping a shared object readable. A deleted branch's old listener remains fenced when the operator recreates its name.

## librdkafka interoperability

Use the disposable PostgreSQL and Azurite setup above. The fixture creates a fresh topic through AdminClient, lists topics, produces two idempotent records, and checks the stored batch's compression code through Fetch. It resolves the second record's timestamp, subscribes with the classic protocol, and synchronously commits offset 1 with metadata. After SIGKILL and broker restart, a fresh consumer reads the committed metadata and resumes with the expected value and timestamp at offset 1.

```sh
scratch=$(mktemp -d)
python3 -m venv "$scratch/venv"
"$scratch/venv/bin/python" -m pip install 'confluent-kafka==2.16.2'
cargo build --locked --release --bin kafka-broker
for codec in none gzip snappy lz4 zstd; do
  "$scratch/venv/bin/python" tests/interop/librdkafka.py --compression "$codec"
done
```

On the headless M2 Pro, confluent-kafka 2.16.2 with librdkafka 2.16.0 passed all five runs. The first stored batch matched the requested codec in every run, including Zstandard. A separate broker build capped OffsetFetch at v7 and OffsetCommit at v8. The Zstandard fixture passed with those versions, including offset metadata recovery.

| Scope | API | Advertised versions | librdkafka 2.16.0 in this fixture |
| --- | --- | ---: | ---: |
| All listeners | ApiVersions | 0–4 | 3 |
| All listeners | CreateTopics | 2–7 | 4 |
| All listeners | Metadata | 0–12 | 12 |
| All listeners | Produce | 3–9 | 9 |
| All listeners | Fetch | 4–10 | 10 |
| All listeners | ListOffsets | 1–6 | 6 |
| Diskless | InitProducerId | 0–2 | 2 |
| Diskless | FindCoordinator | 0–4 | 2 |
| Diskless | JoinGroup | 0–9 | 5 |
| Diskless | SyncGroup | 0–5 | 3 |
| Diskless | Heartbeat | 0–4 | 3 |
| Diskless | LeaveGroup | 0–5 | 1 |
| Diskless | OffsetCommit | 2–9 | 9 |
| Diskless | OffsetFetch | 2–9 | 9 |
| Diskless | ConsumerGroupHeartbeat | 0–1 | 1 (modern group) |

For Fetch v7–10 the broker answers full requests and returns session ID zero. Librdkafka checks for Fetch v10 and Produce v7 or higher before sending Zstandard batches. [Kafka KIP-227](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/74687799/KIP-227%2BIntroduce%2BIncremental%2BFetchRequests%2Bto%2BIncrease%2BPartition%2BScalability), [librdkafka feature negotiation](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_feature.c#L207-L215)

OffsetCommit v2–4 accepts the default retention setting (`-1`). A per-commit expiration request returns `UNSUPPORTED_VERSION`.

## Idle Fetch, cached reads and branch listeners

Run `tests/interop/runtime-review.sh` with a disposable PostgreSQL database and Blob container, prebuilt release binaries, and `KAFKA_TEST_PYTHON` pointing to a Python environment with confluent-kafka. Set `KAFKA_BRANCH_AZURITE_LOG` to the emulator access log to count repeated reads.

The test issues 40 concurrent ten-second Fetch requests for an empty partition. In a native run, PostgreSQL recorded two transactions in a 1.5-second idle sampling window, including the statistics queries. A producer connected to a second process published one record. All 40 readers received it within 90 ms of the send. Ten subsequent reads of that record issued zero Blob GETs. The same fixture verifies that a single process advertises separate root and child Kafka endpoints and that a token-authenticated CLI can create and delete the branch without database credentials.

## Stock Kafka mirror recovery

Run the [mirror Compose demo](../../README.md#try-a-writable-fork-of-an-apache-kafka-topic) on a clean checkout. The source is Apache Kafka 4.4.0 with topic ACLs. The seeder writes known offsets, null and binary values, keys, duplicate headers and out-of-order CreateTime timestamps. Use the [test fixture](mirror.py) to see each comparison.

The test begins with a nonzero retained start on partition 0. During bootstrap it holds the destination publication lock on partition 1 until partition 0 has committed. It kills the worker, appends on the source and starts a new worker against the same PostgreSQL catalog and Blob container. The following checkpoints came from the Linux ARM64 demo run. Each range is written as the inclusive start and exclusive end.

| Phase | Partition 0 | Partition 1 |
| --- | --- | --- |
| Source backlog at interruption | [4, 8) | [0, 2) |
| Durable mirror at interruption | [4, 8) | [0, 0) |
| Recovered mirror after new source writes | [4, 16) | [0, 6) |

The stock source denied Produce to the mirror principal. All 18 recovered records matched the source. With the worker polling and source writes quiet during the measurement, two writable forks added zero child manifest rows and issued zero Blob requests. After upstream writes resumed, the mirror and both children served three different records at offset 16. The fixture also checks that a retention gap or a recreated source topic stops ingestion without advancing the mirror.

## Repeat the produce throughput and lifecycle checks

Run these against disposable PostgreSQL and Blob services with release binaries and the Python client environment above.

```sh
python tests/interop/produce-throughput.py --broker target/release/kafka-broker --expect-atomic
python tests/interop/librdkafka-groups.py --broker target/release/kafka-broker
python tests/interop/retention-policy.py --bin-dir target/release
```

The throughput probe sends 64-byte records to one partition, with `acks=all`, one outstanding request per producer, and the default 3 ms broker linger. It checks every returned offset and counts distinct PostgreSQL insertion transactions and Blob keys in the committed manifests. The group probe checks librdkafka KIP-848 joins, reassignment, offset metadata and restart. The retention probe runs a policy worker, reads the preserved fork and checks collection after deleting the fork.

In a five-second run per concurrency level on the same native host, PostgreSQL 17 and Azurite, the published baseline and revised release builds produced the following rates. The 32-producer baseline put 5,024 batches in 157 objects using 5,024 manifest transactions. The revised build put 10,588 batches in 373 objects using 373 manifest transactions. These are emulator measurements.

| Concurrent producers | Baseline requests/s | Revised requests/s |
| ---: | ---: | ---: |
| 1 | 58 | 63 |
| 4 | 210 | 235 |
| 16 | 689 | 946 |
| 32 | 996 | 2,115 |

A separate reader fetched 320 one-record batches from 40 objects with 40 cold GETs. Reading on the writer immediately after upload and repeating the read on the warmed reader each took zero GETs. With eight consumers issuing 96 completed 100 ms empty Fetch requests, the PostgreSQL transaction count fell from 782 to two, including statistics sampling. The short-lived head cache can briefly return the previous empty end on a different broker while its commit notification is in flight. Cross-process writes, retention, branch deletion and reconnecting the notification listener are exercised by the fixture.

### Profile garbage collection

Start one diskless broker against an empty disposable PostgreSQL 17 database and Azurite container, with the same catalog and Blob environment variables exported to the shell. Start PostgreSQL with `shared_preload_libraries=pg_stat_statements` and `track_commit_timestamp=on`. Install the statistics view in that database. Supply separate release builds of the baseline and candidate CLI.

```sh
psql "$KAFKA_POSTGRES_URL" -c 'CREATE EXTENSION IF NOT EXISTS pg_stat_statements'
python tests/interop/gc-profile.py --bootstrap 127.0.0.1:9092 \
  --baseline /path/to/baseline/kbr --candidate /path/to/candidate/kbr
```

The probe acknowledges one record per object and runs each CLI three times on the same live objects at 32, 512, 2,048 and 21,556 keys. It prints process wall time and SQL calls to discover keys and check reachability. It then adds 288 empty owner prefixes to represent deleted branches, retires 16 records per CLI, and reads every surviving offset and value. Use `--counts 32 512 2048` for a shorter run. Discard the fixture afterward.

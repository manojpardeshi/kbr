# kbr: Git branches for Kafka topics

Fork a Kafka topic at its current end or at a past commit time. The parent and branch can read the same first 42 records and then write different records at offset 42. Each keeps its own consumer-group offsets. Creating the branch copies zero payload bytes.

**[Try the Docker demo](#quickstart) · [Download the preview binaries](https://github.com/manojpardeshi/kbr/releases/tag/v0.3.0-preview) · [How it works and FAQ](docs/faq.md) · [CI results](https://github.com/manojpardeshi/kbr/actions/workflows/headless-ci.yml?query=branch%3Amain)**

This preview branches topics written to Kbr, a single Rust broker with plaintext Kafka listeners. It stores record batches in Azure Blob Storage and tracks offsets in PostgreSQL. The Compose demo uses Azurite, the local Azure Blob emulator.

![Terminal recording of the Compose demo. The parent and branch read shared offsets 0–41, then read different records at offset 42.](docs/assets/quickstart.gif)

## Why branch a topic?

- **Replay an incident** against exactly the events production saw.
- **Test a new consumer** on real traffic before you ship it.
- **Give each pull request its own copy** of the event stream.
- **Go back to just before a bad deploy** with `--at` and replay from there.

Creating a branch writes partition metadata and reuses the existing record batches. The fork transfers zero payload bytes. [Fork timings by payload size and partition count](docs/benchmarks/2026-12-12-fork-scaling/README.md)

## How it works

```text
prod    orders-0:  0  1  2  …  41 | 42  43  44  …   production keeps writing
                     (shared)     |
branch  orders-0:  0  1  2  …  41 | 42' 43' …       the branch writes its own
```

- Producer batches are packed into immutable objects in Azure Blob Storage.
- PostgreSQL records which byte range of which object holds each batch, plus every partition's offsets.
- A branch stores, for each partition, a pointer to its parent and a fork offset, all created in one transaction.
- Reads below the fork offset use the parent's objects. Writes at or above it create new objects. Nothing is copied.

## Quickstart

Install Git and Docker with Compose, then run the demo from a fresh checkout.

```sh
git clone https://github.com/manojpardeshi/kbr.git
cd kbr
docker compose up --build --exit-code-from demo --attach demo
```

Compose starts PostgreSQL and Azurite, creates the Blob container, and builds the broker and demo client. The first run downloads images and compiles Rust inside Docker. One Linux ARM64 run took 82 seconds with cold build layers and the PostgreSQL and Azurite images already downloaded. A repeat with cached layers took 15 seconds. Image download times depend on your connection.

The demo writes 42 records, creates a writable branch, writes a different 43rd record to each listener, and checks both histories through the Kafka protocol. It then restarts both listeners, verifies both histories, deletes the branch, and checks that garbage collection removes its one exclusive object. Exit status zero means the offset and value checks passed. To remove the demo containers and their volumes, run `docker compose down -v` in this checkout.

For **Linux x86-64 or ARM64**, choose the archive ending in `linux-musl.tar.gz`. Both binaries are statically linked and run without a system glibc. The older `linux-gnu` downloads require **glibc 2.39 or newer**. For **Apple silicon macOS**, choose `aarch64-apple-darwin`. Windows and Intel Mac users can use the Docker demo. Each archive includes `kafka-broker`, `kbr` and the MIT license. Verify the archive against `SHA256SUMS`, then configure PostgreSQL and Blob storage. [Preview downloads](https://github.com/manojpardeshi/kbr/releases/tag/v0.3.0-preview) · [SHA256SUMS](https://github.com/manojpardeshi/kbr/releases/download/v0.3.0-preview/SHA256SUMS) · [Configuration guide](docs/run-broker.md)

### Connect your own Kafka client

To keep both listeners running, start the playground from a checkout of `main`.

```sh
docker compose -f compose.yaml -f compose.playground.yaml up --build -d --wait
```

Set your client's `bootstrap.servers` to `127.0.0.1:9092` for the parent or `127.0.0.1:19092` for the writable branch `incident-4521`. Both start with records 0–41 on partition 0 of `orders`. With kcat installed, you can write and read a distinct value at offset 42 on each fresh listener.

```sh
printf 'parent order\n' | kcat -P -b 127.0.0.1:9092 -t orders -p 0
printf 'branch order\n' | kcat -P -b 127.0.0.1:19092 -t orders -p 0
kcat -C -b 127.0.0.1:9092 -t orders -p 0 -o 42 -c 1
kcat -C -b 127.0.0.1:19092 -t orders -p 0 -o 42 -c 1
```

Stop with `docker compose -f compose.yaml -f compose.playground.yaml down`. The next start reuses the playground's volumes. Add `--volumes` to the stop command to discard the playground and start over at offset 42.

### Try a writable fork of an Apache Kafka topic

From a source checkout, this demo starts a stock Apache Kafka 4.4.0 container alongside Kbr, PostgreSQL and Azurite. A seeder creates the topic and writes the test records. The mirror runs as a different Kafka principal with read-only access to that topic.

```sh
docker compose -f compose.yaml -f compose.mirror.yaml up --build --exit-code-from demo --attach demo
docker compose -f compose.yaml -f compose.mirror.yaml down -v
```

A new mirror starts at Kafka’s earliest offset in each partition if a complete batch starts there. If Kafka has deleted the beginning of that batch, Kbr skips its remaining records and starts at the next batch offset. For example, if offsets 2 and 3 share a batch and only offset 3 is retained, the mirror starts at 4.

The demo interrupts ingestion, restarts the worker and compares offsets, keys, values, ordered headers and timestamps. A writable child shares the mirrored prefix and can write a different record at the same next offset while the mirror follows the source. The demo checks Azurite's request log during the fork. Mirror mode is available in source builds after `v0.3.0-preview`. [Worker setup and supported topics](docs/run-broker.md#mirror-a-topic-from-apache-kafka)

## Fork at a point in time

Fork several topics at one past instant. Every partition is cut at the same moment.

```sh
kbr branch create before-deploy --from prod \
  --topic orders --topic payments --at 2026-11-27T18:00:00Z
```

- The cut uses the time PostgreSQL committed each batch, not producer timestamps. A batch committed exactly at the cutoff is included.
- It needs `track_commit_timestamp=on` in PostgreSQL. The demo enables it.
- History starts when a topic is created, or when commit-time tracking is first enabled for an existing topic.

## Consumer groups on a branch

Keep your application's `group.id` and point `bootstrap.servers` at the branch.

- A branch taken at the current end copies the parent's committed offsets, capped at each fork offset. After that, the branch tracks its own members and commits.
- A branch taken with `--at` starts with no committed offsets, so `auto.offset.reset` decides the first read.

## Serve several branches from one broker

Branches must exist before the broker starts.

```sh
kafka-broker --diskless --listen 127.0.0.1:9092 \
  --branch-listener incident-4521,127.0.0.1:19092,127.0.0.1:19092 \
  --branch-listener before-deploy,127.0.0.1:19093,127.0.0.1:19093
```

Each listener reports its own address and cluster ID, so clients never mix branches.

## Commands

| Command | What it does |
| --- | --- |
| `kbr branch create NAME --from prod --topic T [--topic T ...] [--at TIME]` | Fork topics at their current end or at a past instant |
| `kbr branch delete NAME` | Remove a branch and its group offsets. Its listener stops serving. |
| `kbr retention BRANCH --topic T --partition N --before OFFSET` | Move a partition's earliest readable offset forward |
| `kbr gc [--min-age-seconds N]` | Delete objects that no branch can still read. The default minimum age is one hour. |
| `kbr maintain BRANCH --topic T [--retention-ms N] [--retention-bytes N]` | Enforce a time or size limit per partition and periodically collect unreachable objects. Requires direct catalog and Blob access. |
| `kbr admin serve 127.0.0.1:PORT` | Serve branch creation, deletion, offset retention and garbage collection for operators without database credentials. Set `KBR_ADMIN_TOKEN` on both ends and `KBR_ADMIN_ADDR` on the client. |

## What works today

| Area | Works today | Not yet |
| --- | --- | --- |
| Clients | Kafka Java client 4.4 and librdkafka 2.16 (used by Python, Go, .NET and Node clients): create topics, idempotent produce, fetch, offset and timestamp lookup | Transactions and exactly-once |
| Compression | gzip, Snappy, LZ4 and Zstandard, stored as sent | |
| Consumer groups | Classic and KIP-848 (`group.protocol=consumer`) with Java and librdkafka for explicit topic subscriptions. | Regular-expression subscriptions with KIP-848 |
| Branches | Current end or past instant, many topics at once, isolated consumer groups, deletion | `branch list`, `branch reset`, branches of branches |
| Storage | PostgreSQL and Azure Blob Storage. Produce and fetch benchmarked against live Azure and Azurite. | Production qualification on Azure, S3 and GCS backends |
| Operations | Retention by offset, scheduled time- and size-based retention with automatic garbage collection, token-protected admin endpoint on localhost, TLS and SCRAM-SHA-256 for Kafka clients, and [Prometheus metrics](docs/metrics.md) in source builds | Per-user ACLs, multiple brokers |
| Sources | Topics written to Kbr, plus one delete-retained Apache Kafka topic per mirror worker in source builds, including verified TLS and SASL/SCRAM or PLAIN | Compacted or transactional source topics and managed-service qualification |

Source builds support Java and librdkafka clients over `SASL_SSL`. The default Compose demo uses plaintext. [Configure certificates and SCRAM credentials](docs/run-broker.md#authenticate-kafka-clients-with-tls-and-scram)

A replayed consumer can still send real emails or charge real cards. Point it at sandbox services before you start it on a branch.

## Azure Blob and Azurite performance

One asynchronous producer sending **1 KiB records** to one partition with 10 ms linger and 64 KiB batches achieved the following on `v0.3.0-preview`. Each Produce request carried one batch averaging 62.8 records. Rates cover the first enqueue through the last acknowledgment.

| Blob backend | Acknowledged records/s | Payload MB/s |
| --- | ---: | ---: |
| Azure Blob, Central US over HTTPS | 1,008 | 1.03 |
| Azurite, loopback | 6,724 | 6.89 |

For **single-record latency**, 32 producers each waited for acknowledgment after every 64-byte record. The preview handled 303 requests/s on Azure (114 ms p95) and 3,196 requests/s on Azurite (11 ms p95). The broker, clients and PostgreSQL ran on one host. All live Blob operations included the network trip from that host to **Central US**. [Scripts, settings and cold-read timings](docs/faq.md#azure-blob-and-azurite-benchmark)

## Learn more

- [Run and configure the broker](docs/run-broker.md)
- [Test evidence and how to reproduce it](tests/interop/README.md)
- [Roadmap](ROADMAP.md)

Without `--diskless`, the broker runs a local-disk mode kept as a test reference. The three-node Raft cluster from v0.2.0 is archived under its [tag](https://github.com/manojpardeshi/kbr/tree/v0.2.0).

## License

MIT. Copyright (c) 2026 Manoj Pardeshi. Keep the copyright and permission notices with downstream copies and distributions. Both installed binaries display the full [license](LICENSE) with `--license`.

Apache Kafka® is a registered trademark of The Apache Software Foundation. This project is not affiliated with or endorsed by the Apache Software Foundation.

# kbr FAQ

## What does a writable branch give me?

A branch gives your application a Kafka endpoint with the same topic names and a fixed prefix of the root log. In the repository's restart test, both endpoints served the same records at offsets 0–41. Then the root and branch each accepted a different record at offset 42. Both records survived a restart, and each was visible only through its own endpoint. Creating the branch issued zero Blob requests. [Branch acceptance test](../tests/interop/README.md#m2-pro-branch-acceptance)

## Why does kbr use PostgreSQL?

Creating a branch while producers are writing requires a precise answer to “which batches belong to this branch?” After each Blob upload, one PostgreSQL transaction publishes the batch locations and advances the affected partition offsets. A fork records all its partition boundaries together. A historical fork uses PostgreSQL commit times, so a late-arriving event with an old producer timestamp still lands on the correct side of the cut. PostgreSQL and the Blob container both hold durable state and need to be preserved together. [Point-in-time tests](../tests/interop/README.md#point-in-time-forks) · [Storage runbook](run-broker.md#run-the-diskless-development-slice)

## Can I use S3 or an existing Kafka cluster?

The released preview branches topics written to Kbr. Current source builds also mirror a supported topic from Apache Kafka and let you fork the mirrored records. Its Blob adapter supports Azure Blob Storage. The preview has completed produce and fetch benchmarks against a live Central US container, and its CI suite uses Azurite. Production qualification on Azure and support for S3/MinIO and GCS remain roadmap items. [Mirror a topic](run-broker.md#mirror-a-topic-from-apache-kafka) [Run the diskless broker](run-broker.md#run-the-diskless-development-slice) · [Roadmap](../ROADMAP.md)

## What’s next?

The source-build demo mirrors a topic from a stock Apache Kafka container using a read-only source principal, then forks it while upstream producers keep writing. Source builds accept Java and librdkafka clients over TLS with SCRAM-SHA-256. The Azure VM managed-identity path has local token-provider tests. Source builds also expose an optional Prometheus endpoint for request rates, latencies and catalog activity. Live identity verification and a same-region benchmark remain on the launch plan. [Prometheus metrics](metrics.md) The static Linux downloads already ship with checksums. [One-week launch plan and acceptance tests](../ROADMAP.md#one-week-launch-plan)

**After the launch milestone**, the roadmap includes multiple diskless brokers, Kafka transactions and Jepsen-style fault testing. The current preview runs a single broker. Its published crash tests cover process loss and restart with PostgreSQL and Blob storage available. [Crash-test scope](../tests/interop/README.md#diskless-crash-recovery)

## How is this different from MirrorMaker 2?

MirrorMaker 2 continuously copies selected topics between Kafka clusters and can emit consumer offset checkpoints. A kbr fork takes a cut of data already in kbr's store. The child reads the existing objects below that cut, can append immediately and keeps its own consumer positions. A later root append stays on the root. Replicating source data into a separate system and creating more branches once the data is there are two distinct costs. [Apache Kafka mirroring guide](https://kafka.apache.org/41/operations/geo-replication-cross-cluster-data-mirroring/) · [Branch and group behavior](../tests/interop/README.md#branch-isolated-consumer-groups)

## How does kbr compare with other object-storage Kafka systems?

kbr's focus is a writable fork at a chosen offset boundary for each selected partition. Several other projects also separate broker compute from durable storage, with different deployment models and use cases.

| Project | What its documentation describes |
| --- | --- |
| WarpStream | Stateless Agents serve Kafka requests using object storage and a managed metadata service. Virtual clusters group topics and partitions. [WarpStream architecture](https://docs.warpstream.com/warpstream/overview/architecture) |
| AutoMQ | S3Stream combines a write-ahead log with shared object storage. The log absorbs writes before the broker uploads batches to longer-term storage. [S3Stream architecture](https://docs.automq.com/automq/architecture/s3stream-shared-streaming-storage/overview) |
| Bufstream | On May 8, 2026, Buf announced that CoreWeave had acquired its Kafka-compatible streaming platform and added it to the internal platform behind W&B Models and Weave. [Buf’s announcement](https://buf.build/blog/coreweave-acquires-bufstream) |
| Nisshi (formerly Tansu) | This stateless Rust broker supports PostgreSQL, SQLite and S3 storage engines. It can write schema-validated topics to Iceberg or Delta Lake tables. [Nisshi repository](https://github.com/nisshi-io/nisshi) |

## What latency, throughput and storage traffic have been measured?

### Azure Blob and Azurite benchmark

The same `v0.3.0-preview` binary, librdkafka 2.16.0 clients, and PostgreSQL 17.12 ran on a Mac mini for both backends. Azurite 3.35.0 ran on loopback. For the live run, the broker accessed a private Hot LRS Blob container in **Central US** over HTTPS. End-to-end latency for operations that accessed Azure includes that network trip. A broker deployed in Central US would have a different network path. [Tested release](https://github.com/manojpardeshi/kbr/releases/tag/v0.3.0-preview)

**Batched writes.** One asynchronous, idempotent producer sent 16,384 uncompressed 1 KiB values to one partition per run, with `acks=all`, `linger.ms=10`, `batch.size=65536` and up to five requests in flight. Each Produce request carried one Kafka batch. In every run the client counted 261 Produce requests and PostgreSQL recorded 261 batches, averaging 62.8 records per batch. The probe verified delivery offsets 0–16,383. Timing starts at the first enqueue and ends when the last acknowledgment arrives. MB/s counts value bytes only, with one MB equal to 1,000,000 bytes. [Batched producer probe](../tests/interop/produce-batched.py)

| Backend | Records/s in each of three runs | Median records/s | Median payload MB/s |
| --- | --- | ---: | ---: |
| Azure Blob, Central US | 993.0 / 1,007.8 / 1,008.6 | 1,007.8 | 1.032 |
| Azurite, loopback | 6,654.8 / 6,724.0 / 6,869.4 | 6,724.0 | 6.885 |

**Single-record writes.** Each Produce request carried one batch containing one 64-byte value. Each producer waited for `acks=all` before sending its next record to the same partition. The broker used its default 3 ms packing window. Each row gives the median of three five-second runs at that concurrency, including the median of the three per-run p50 and p95 values. Write latency covers the client call to `produce()` through acknowledgment in `flush()`. Both backends returned contiguous offsets and recorded one manifest transaction per packed object. [Throughput probe](../tests/interop/produce-throughput.py)

| Producers | Azure req/s | Azurite req/s | Azure p50 / p95 (ms) | Azurite p50 / p95 (ms) |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 17.5 | 69.9 | 54.92 / 60.88 | 14.12 / 17.26 |
| 4 | 70.3 | 286.8 | 56.23 / 63.08 | 13.76 / 17.16 |
| 16 | 256.8 | 1,331.7 | 61.56 / 70.21 | 12.20 / 14.21 |
| 32 | 303.2 | 3,196.2 | 105.77 / 113.98 | 9.97 / 11.13 |

**Fetch in the preview release.** The released broker reads object ranges serially. For the four-way reader on `main`, see the [comparison on the same Azure objects](run-broker.md#parallel-blob-reads). Each backend stored 320 one-record batches in 40 objects. A separate reader fetched the full range cold, then fetched it again with its cache populated. Each value below is a single observation. [Read workload](../tests/interop/fetch-wake.py)

| Reader | Azure Blob (ms) | Azurite (ms) |
| --- | ---: | ---: |
| Writing broker immediately after upload | 4.74 | 4.78 |
| Separate reader, cold | 2,028.98 | 34.66 |
| Same reader, cached repeat | 7.47 | 2.69 |

#### Reproduce the comparison

Use the scripts from this checkout and set `BROKER` to the absolute path of the extracted preview `kafka-broker`. Install PostgreSQL client tools and run `python -m pip install confluent-kafka==2.16.2 "psycopg[binary]>=3.2,<4"` in your Python environment. For each backend, use a fresh disposable database and container. The interop fixture provides both for Azurite. For Azure, set `KAFKA_AZURE_USE_EMULATOR=false`, supply the account name and key through `KAFKA_AZURE_ACCOUNT` and `KAFKA_AZURE_ACCESS_KEY`, and set `KAFKA_AZURE_ENDPOINT` to the account's HTTPS Blob endpoint. Set `KAFKA_AZURE_CONTAINER` and `KAFKA_POSTGRES_URL` for each run. [Local fixture settings](../tests/interop/README.md#diskless-crash-recovery)

```sh
python tests/interop/produce-batched.py --broker "$BROKER" --profile preview --records 16384 --record-bytes 1024 --repeats 3

for run in 1 2 3; do
  python tests/interop/produce-throughput.py --broker "$BROKER" --seconds 5 --writers 1 4 16 32 --expect-atomic
done
```

To time the three reads, start two fresh preview processes against the same catalog and container, on separate loopback ports. Run the probe once with the reader first and the writer second. It creates the topic, checks every batch offset and reports the actual number of packed objects. The count can vary between runs.

```sh
"$BROKER" --diskless --listen 127.0.0.1:19101   # reader, in one terminal
"$BROKER" --diskless --listen 127.0.0.1:19102   # writer, in a second terminal
python tests/interop/fetch-wake.py 127.0.0.1:19101 127.0.0.1:19102 --packed-only
```

### Earlier Azurite measurements

One release-build run used PostgreSQL 17 and Azurite on one host, 64-byte records, one partition, `acks=all`, and one outstanding request per producer. At 1, 4, 16 and 32 producers, it recorded 63, 235, 946 and 2,115 acknowledged requests/s respectively over five seconds per setting. At 32 producers the median client-side write took 14.62 ms and p95 took 21.15 ms, timed from `produce()` through acknowledgment in `flush()`. [Published workload and throughput results](../tests/interop/README.md#repeat-the-produce-throughput-and-lifecycle-checks) · [Latency probe](../tests/interop/produce-throughput.py)

In a separate repository test, a cold reader fetched 320 one-record batches from 40 packed objects in 40 GETs. The uploading broker and a repeat reader each issued zero GETs for the same records. Eight idle consumers completed 96 empty 100 ms Fetch requests with two PostgreSQL transactions counted across the run, including statistics sampling. [Read and idle measurements](../tests/interop/README.md#repeat-the-produce-throughput-and-lifecycle-checks)

# Roadmap: writable branches for Kafka

The next milestone lets a team try writable branches on its existing Kafka data. Its producers keep writing to Apache Kafka. Kbr follows a selected topic, and developers point their clients at a writable fork of the mirrored records.

## One-week launch plan

The days below are targets. For each milestone, share the PR or release, tested commit, reproduction command and results when it lands. Record any acceptance check that is still open.

### 1. Mirror one existing Kafka topic · days 1–2

The source-build Compose demo covers a two-partition Apache Kafka topic and its writable fork. CI also checks a catalog upgrade with an existing preview manifest. This first slice covers fixed partitions, delete retention and contiguous, nontransactional batches. [Run the mirror demo](README.md#try-a-writable-fork-of-an-apache-kafka-topic)

**Acceptance.** From a fresh clone, run a Compose demo with a pinned stock Apache Kafka 4.x container. Write keyed records with values, timestamps and ordered headers using a separate producer. Show that the mirror’s source credential can read the topic and is denied a Produce request. Kill the mirror partway through bootstrap, append more source records and restart it. Compare the source and mirrored partition offsets, keys, values, headers and timestamps. Fork while the mirror continues following the source. Read the shared prefix and then distinct values at the same next offset on the mirror and the child. Capture the object-store trace showing zero payload copies during fork creation.

### 2. Authenticate Kafka clients and use managed identity for Blob · days 3–4

Source builds support TLS and SCRAM-SHA-256 on every Kafka listener. The Java and librdkafka tests cover authenticated writes and reads, bad passwords, untrusted certificates and hostname mismatches. Plaintext and Azurite remain the local demo defaults. VM managed identity has a mock token-service test. The live Azure produce/restart/fetch gate remains open. [Configuration and client settings](docs/run-broker.md#authenticate-kafka-clients-with-tls-and-scram)

**Acceptance.** The stock Java client and librdkafka each produce and fetch over `SASL_SSL` with the same documented SCRAM mechanism and certificate hostname verification. Check that an incorrect password and an untrusted server certificate both fail. On Azure, run the broker with a managed identity granted Blob data access scoped to the benchmark container. Produce, restart the broker and fetch the records with the storage account key absent from the configuration. Document the client settings and identity setup.

### 3. Expose Prometheus metrics · day 5

The source-build broker exposes an optional HTTP scrape listener. The integration probe exercises a Kafka write and read, reports storage timings, and verifies that catalog activity from separate CLI processes survives a broker restart. [Metrics and reproduction commands](docs/metrics.md)

**Acceptance.** Scrape `/metrics` before and after a workload that produces, fetches, forks, deletes a branch and runs garbage collection. Provide request counters for produce and fetch rates, latency histograms for both request types, timing histograms for Blob and PostgreSQL operations, and counters for fork and GC activity. Show that observations advance for the operations exercised. Use bounded labels. Document each metric’s name, type, unit and labels, plus example queries for request rates and latency percentiles.

### 4. Benchmark inside one Azure region · day 6

**Acceptance.** Run the broker and benchmark client on an Azure VM, using a Blob container and Azure Database for PostgreSQL in the same region. Publish acknowledged records/s and client-side p50 and p99 latency from enqueue to acknowledgment. Report the sample count and per-run results for at least three repetitions. Record the region, VM and database sizes, storage tier, commit, producer settings, record size, partition count and repetitions. Check the returned offsets and publish the raw output with a script that reproduces the workload and instructions to remove the resources. Keep the earlier measurements labeled with their HTTPS round trip from the external host to Central US. [Existing workloads and measurements](docs/faq.md#azure-blob-and-azurite-benchmark)

The funded run will compare default and tuned producer settings at four steady rates, include five-minute and six-partition cases, and measure fork creation and cold reads on a 10 GiB topic. Each managed identity has its own container and catalog. The live identity checks and in-region results are pending. [Run the same-region benchmark](docs/benchmarks/azure-region.md)

### 5. Verify release downloads · day 7

The public `v0.3.0-preview` release contains five archives. The release validation job checks every archive against the published `SHA256SUMS` and inspects the ELF headers and dynamic dependencies of both `kafka-broker` and `kbr` in each Linux musl archive. The release workflow calls this check after it publishes the assets. To repeat it for an existing tag, run `gh workflow run validate-preview-download.yml -R manojpardeshi/kbr -f tag=v0.3.0-preview`. [Public downloads](https://github.com/manojpardeshi/kbr/releases/tag/v0.3.0-preview) · [Publication run](https://github.com/manojpardeshi/kbr/actions/runs/46283029284)

| Userspace | ARM64 runner | x86-64 runner |
|---|---|---|
| Ubuntu 22.04 | Native lifecycle | Native lifecycle |
| Debian 12 | Native lifecycle | Native lifecycle |
| Red Hat UBI 9 | Native lifecycle | Native lifecycle |
| Full RHEL 9 host or VM | Open | Open |

Release CI compiles the Java 21 client once and shares its classes and runtime dependencies as a verified workflow artifact. Each of the six lifecycle jobs runs the client directly with Java and uses a container on GitHub's native Ubuntu 24.04 runner kernel. Each logs the image digest, userspace version, CPU architecture and host kernel. The Java client verifies a shared prefix at offsets 0–41 and distinct acknowledged writes at offset 42. The test then sends SIGKILL to both brokers, keeps PostgreSQL and Azurite running, restarts the brokers, and reads the same prefix and divergent records again. Full RHEL 9 qualification still requires a RHEL host kernel. [All archive checks and six native lifecycle jobs](https://github.com/manojpardeshi/kbr/actions/runs/47536515674) · [Lifecycle script](.github/ci/validate-preview-download.sh)

**Acceptance.** Download the launch candidate from its public release page and verify its checksums. Produce, fork, read divergent records and restart using the published binaries on Ubuntu 22.04, Debian 12 and RHEL 9. Record the OS and architecture for each run and identify emulated runs. Confirm that the release workflow attached the candidate archives and matching checksum manifest automatically.

### 24-hour soak

The December 7–8 run passed on `fdc81c9` with 172,448 acknowledged parent records verified and 288 fork/delete/GC cycles. Median GC command time rose from 0.274 seconds in the first hour to 6.988 seconds in the last. [Readiness decision, measurements and reproduction](docs/benchmarks/2026-12-08-soak/README.md)

Continuously produce and consume while a second workload creates and deletes branches and runs GC. Check consumed offsets and values against acknowledged writes, including the prefixes pinned by live branches. Publish the full duration, workload, error counts, latency and storage trends, and any mismatches or interruptions alongside the reproduction command.

## v0.3.0 — branch and replay

The preview already supports current-head and historical forks across root topics and partitions, including empty partitions. Consumer groups resume independently on each branch. The Compose quickstart verifies distinct writes at offset 42 after restart and collects the branch-only object after deletion. These tests and the two diskless crash windows remain regression checks throughout the week. [Fork and group evidence](tests/interop/README.md#branch-isolated-consumer-groups) · [Crash recovery](tests/interop/README.md#diskless-crash-recovery) · [Quickstart](README.md#quickstart)

The stock Kafka demo exercises two writable children of a mirror and one historical fork across four partitions of two explicitly selected mirrored topics, including a partition with no locally committed records at the cutoff. Sparse offsets and lag reporting remain open. Exercise truncation, retention gaps and topic recreation before widening the supported source configurations. Branch listing, reset with active clients and historical consumer-group checkpoints also remain on the backlog.

### Snapshot and retention rules

- A fork offset is exclusive. Reads below it follow the pinned parent generation. Child writes start at that offset and go to new objects. Later parent appends, resets or deletion cannot change what the child inherits. Advertise only endpoints belonging to the selected branch. TLS hostname routing can follow the separate-port implementation.
- Use batch-boundary cuts and publish exactly which offsets were selected. Wall-clock selection means “visible in this mirror by this time.” An event's producer timestamp may be late or out of order. Historical forks and saved group positions are available only for history the mirror captured.
- For mirrored transactional sources, ingest committed data and bound cuts by the observed last stable offset per partition. Track what the source and mirror can prove. A per-partition LSO alone does not establish a transaction-consistent cut across partitions. Require transaction-aware checkpoints before promising that stronger property. Native transactional writes are later work.
- Reference tracking must keep inherited objects reachable through descendants. Delete removes the branch handle first. Reclaim payloads only after checking all live generations, readers and pending uploads. Report logical bytes visible, bytes pinned by retention and bytes eligible for reclamation separately. Test deletion in either parent/child order and a crash during cleanup.

## Launch evidence

A local Azurite benchmark measured 100 forks per case, varying retained payload from 1 MiB to 1 GiB at one partition and partition count from one to 32 at 64 MiB. All 500 forks issued zero Blob requests. [Timings, catalog row counts, raw trace and reproduction](docs/benchmarks/2026-12-12-fork-scaling/README.md) Include mirror bootstrap time and ongoing storage cost separately. Fork metadata can scale with partition count even when no payload bytes move. Use a size or latency in a Show HN title only after the public benchmark reproduces it. Pair the demo with a technical write-up on the offset boundary and object-store trace.

## v0.4.0 and beyond

- **Masked branches first.** Add schema registration, field-level read policies, restricted credentials and audit records. Test that protected fields cannot escape through raw fetch, caches, fallback decoding or direct blob access. Fail closed for unrecognized schemas. Masking governs what authorized branch readers see; the underlying source objects still contain the originals.
- **Developer workflows.** Add branch diffs, PR/agent sandbox automation and an optional MCP `create_branch` tool after the CLI and authorization model are proven. Evaluate point-in-time restore through explicit promotion with writer fencing and rollback. Replaying selected records into another stream is an explicit write operation. Stream merging is outside the plan.
- **Compatibility and operations.** Qualify real Azure Blob and native S3/MinIO, then GCS. Extend client and codec coverage and add tenant and branch-level ACLs. Require tenant authorization and a governed data-access policy before recommending production-to-dev mirroring. Build on the crash tests with Jepsen-style fault testing and publish the observed isolation histories.
- **Later broker features.** Multiple diskless brokers, Kafka Streams transactions, share groups and compaction follow reliable branch isolation and retention. Compaction must respect all pinned history. The tagged disk-backed cluster continues to serve as a reference.
- **Licensing.** Keep the MIT license and Manoj Pardeshi’s copyright notice in source distributions and installed binaries. CI compares the embedded notice in each executable with the repository's license.

# December 8 release readiness

**Go for local prototype evaluation at `fdc81c9`. Hold a release advertised as supporting authenticated upstream Kafka until the upstream TLS change lands and the release candidate passes its own checks.** This report covers a single-broker, single-partition soak and a separate two-partition mirror demo. [Tested source](https://github.com/manojpardeshi/kbr/commit/fdc81c98d586f2cb1f0bbf4b6cf60f94b9619df7)

| What to try | Available where |
|---|---|
| Writable forks of topics produced directly to Kbr, point-in-time cuts across partitions, and branch-isolated consumer offsets | Published `v0.3.0-preview`, with plaintext Kafka listeners. [Preview downloads](https://github.com/manojpardeshi/kbr/releases/tag/v0.3.0-preview) |
| Mirroring from stock Kafka, TLS/SCRAM on Kbr's client-facing listeners, native PostgreSQL TLS and Prometheus metrics | Source candidate `fdc81c9`. Its mirror demo uses a read-only upstream credential on an isolated plaintext network. [Runbook](../../run-broker.md) · [Metrics](../../metrics.md) |
| TLS with upstream SCRAM-SHA-256 or SHA-512 | PR #25 was open on December 8. Its separate stock Kafka test passed on `5f96147`. The 24-hour run used `fdc81c9`. [PR #25](https://github.com/manojpardeshi/kbr/pull/25) · [Secure mirror test](https://github.com/manojpardeshi/kbr/actions/runs/47670524324) |

## 24-hour diskless soak

From December 7 at 14:03:52.939 UTC through December 8 at 14:03:53.084 UTC, a stock librdkafka client produced batches of eight records roughly every four seconds, while a separate consumer continuously validated them. The timed interval measured **86,400.414 seconds** on the monotonic clock. The native arm64 release build used Rust 1.97.0, PostgreSQL 17.12 and Azurite 3.35.0 on one host with the broker Blob cache disabled. The service supervisor and workload both exited successfully. Setup and smoke tests ran separately.

| Check | Observed result |
|---|---|
| Acknowledgments and reads | 172,448 parent records acknowledged and consumed at offsets 0–172,447. The consumer compared offset, key, value, timestamp and ordered headers. A fresh consumer verified bounds `[0, 172448)`, reread the last eight records and observed EOF at 172,448. |
| Fork isolation | All 288 five-minute cycles created a fork, verified inherited data and wrote a distinct record at the same offset on the child and parent. The first cycle checked the full inherited prefix. Later large forks sampled beginning, middle and end. |
| GC and recovery of storage space | All 288 branches were deleted. Each GC sweep collected one child object. The workload verified its catalog tombstone, checked that no root object was tombstoned, and reread parent records around the fork offset. |
| Errors and interruptions | Zero workload errors, record mismatches, missed fork intervals, storage sampling errors or unexpected service exits. The root broker logged 424 socket closures (408 timeouts or would-block events, 11 broken pipes and five peer resets). Azurite returned HTTP 2xx for all 2,430,277 requests. |

**GC took longer as the workload accumulated history.** Median observed GC command time rose from **0.274 s** in the first hour to **6.988 s** in the last. Median time for the full fork, divergence, deletion, GC and readback cycle rose from **3.847 s** to **24.775 s**. The longest cycle took 25.713 s, within the five-minute interval. This workload measured client correctness at a steady low rate. It did not measure per-request latency percentiles or maximum throughput. [All 288 cycles](cycles.csv)

| Storage measurement | Start (bytes) | End (bytes) | Growth (MiB) |
|---|---:|---:|---:|
| PostgreSQL database size | 7,878,323 | 32,388,787 | 23.38 |
| PostgreSQL data directory on disk | 48,697,344 | 94,990,336 | 44.15 |
| Azurite directory on disk | 8,192 | 34,488,320 | 32.88 |
| Blob payload subdirectory within Azurite | 0 | 15,736,832 | 15.01 |

The parent retained its history throughout. The 1,440 storage samples include a baseline and a final reading. Directory sizes include allocated filesystem blocks. [Storage samples](storage.csv)

## Reproduce the soak

The fixture runner below was exercised on arm64 macOS with PostgreSQL 17 command-line tools, Bash, Node.js 22, npm, Python 3 and the pinned Rust toolchain. Run from a checkout containing the harness. It uses a fresh working directory, loopback services and an isolated catalog and Blob container. Allow 24 hours for the run and time for final verification.

```sh
work=$(mktemp -d)
cp tests/interop/soak/{soak.py,run.sh} "$work/"
git clone https://github.com/manojpardeshi/kbr.git "$work/source"
git -C "$work/source" checkout --detach fdc81c98d586f2cb1f0bbf4b6cf60f94b9619df7
(cd "$work/source" && CARGO_TARGET_DIR="$work/target" cargo build --release --locked --bins)
cd "$work"
python3 -m venv .venv
.venv/bin/python -m pip install confluent-kafka==2.16.2
npm install --prefix npm --ignore-scripts azurite@3.35.0 @azure/storage-blob@12.28.0
KAFKA_BLOB_CACHE_BYTES=0 caffeinate -i bash run.sh
```

The runner writes `status.json`, `run.status`, `evidence.jsonl`, `storage.csv` and process logs. It shuts its services down and retains the fixture directories for inspection. Preserve the evidence before removing the disposable data.

## Independent mirror check and open gates

A fresh GitHub-hosted Ubuntu ARM64 runner checked out exactly `fdc81c98d586f2cb1f0bbf4b6cf60f94b9619df7` and rebuilt the stock Apache Kafka 4.4.0 Compose demo. Kafka denied Produce by the mirror principal. After interruption the worker recovered 18 records across two partitions. Two forks made zero Blob payload requests during creation and wrote distinct records at offset 16 while the mirror continued following the source. [Checkout, workload and object-store evidence](https://github.com/manojpardeshi/kbr/actions/runs/48125009823)

Full RHEL 9 host qualification remains open. The existing native x86-64 and ARM64 lifecycle jobs used Ubuntu 22.04, Debian 12 and UBI 9 containers on Ubuntu runner kernels. The live Azure managed-identity checks and same-region Blob/PostgreSQL benchmark are also open. The 24-hour result applies to the emulator and workload above. [Linux validation](https://github.com/manojpardeshi/kbr/actions/runs/47536550354) · [Azure benchmark scope](../azure-region.md)

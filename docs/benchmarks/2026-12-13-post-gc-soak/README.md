# Post-GC-fix endurance run

During 21,186.657 seconds of continuous production, consumption and collection, the consumer verified all **42,304 acknowledged parent records**. All **71 fork/delete/GC cycles** completed on schedule. The workload reported zero errors and zero mismatches. [Per-cycle results](cycles.csv)

The workload started at 2026-12-13T15:37:33.476Z and ended at 2026-12-13T21:30:40.103Z. A fresh consumer verified partition bounds `[0, 42304)`, reread the final eight records and verified EOF. Each cycle checked the inherited offsets, keys, values, timestamps and ordered headers, then read distinct child and parent values at the fork offset. The first fork checked its full inherited prefix. Subsequent forks sampled the beginning, middle and end. Each of the 71 GC commands collected its single child object. The catalog showed zero tombstones for root objects, and a fresh consumer reread the parent on either side of the fork.

## GC and branch-cycle timing

The two runs used the same host, unmodified soak harness, single partition and workload cadence. The comparison takes the first 21,186 seconds of each, assigning each cycle to the window containing its start. The last-hour row covers the last 60 minutes of that matched interval. The December 7 baseline used a locally built release binary at `fdc81c9`. The December 13 run used the packaged candidate at `180fd80`, which includes the GC change. These are whole-commit observations on a shared host. [Earlier 24-hour report and measurements](../2026-12-08-soak/README.md)

| Window | Cycles per run | Dec 7 GC median (s) | Dec 13 GC median (s) | Dec 7 cycle median (s) | Dec 13 cycle median (s) |
|---|---:|---:|---:|---:|---:|
| First hour | 12 | 0.274 | 0.150 | 3.847 | 3.569 |
| Last hour | 12 | 1.689 | 0.363 | 7.897 | 6.429 |
| Entire matched interval | 71 | 0.968 | 0.247 | 5.706 | 5.127 |

Over the full December 13 run, GC command p99 was 0.404 s and full-cycle p99 was 6.797 s, using nearest rank. With 71 observations these p99 values are the observed maxima. GC time spans the start of collection through the CLI's exit. Full-cycle time also includes branch creation, client connections, reads, divergence, deletion and the final parent check. The reader and producer ran throughout at eight parent records approximately every four seconds. The broker's Blob cache was disabled. A separate short fixture exercised cache hits and eviction on a writable branch with a 72 KiB cache cap. [Finite-cache results](cache.md)

## Retained storage

After the emulator stopped, a separate audit compared every uploaded object key in the HTTP trace with Azurite 3.35's persisted catalog. All 5,288 parent objects were present. All 71 child objects had been removed. The trace contained 71 successful Blob Batch requests and 410,040 total requests with zero non-2xx responses. [Provider inventory check](verify-azurite.py)

The parent retained its history throughout. The supervisor recorded 354 storage samples with zero sampling errors. Filesystem values count allocated bytes. [Storage samples](storage.csv)

| Component | Start (bytes) | End (bytes) |
|---|---:|---:|
| PostgreSQL database | 8,664,755 | 14,997,171 |
| PostgreSQL data directory | 49,852,416 | 75,042,816 |
| Azurite data directory | 8,192 | 8,781,824 |
| Azurite payload subdirectory | 0 | 4,198,400 |

## Reproduce

The run used arm64 macOS 15.7.7 on a 10-core, 16-GiB host, PostgreSQL 17.12, Node.js 22.23.5, Azurite 3.35.0 and confluent-kafka 2.16.2. The supervisor launches a fresh database, Blob emulator and broker on loopback for each run. The candidate came from [Actions run 49006473206](https://github.com/manojpardeshi/kbr/actions/runs/49006473206) at [180fd80816698c34a499d489c6ce97a13302cb7e](https://github.com/manojpardeshi/kbr/commit/180fd80816698c34a499d489c6ce97a13302cb7e). The archive SHA-256 was `380440f8e91458b6263af3862fc3bc9a07e1970ff929e4326f87c2e6c179fed1`.

From a checkout containing this report, install PostgreSQL 17 client and server tools, Bash, Python 3, npm, Node.js 22 and lsof. Set `BIN_DIR` to the absolute path to the extracted candidate executables, or build them from the pinned commit with `cargo build --release --locked --bins` and use its `target/release` directory. Commands below use a new directory and keep the raw evidence there.

```sh
repo=$(pwd)
work=$(mktemp -d)
cp tests/interop/soak/run.sh tests/interop/soak/soak.py "$work/"
python3 -m venv "$work/.venv"
"$work/.venv/bin/python" -m pip install confluent-kafka==2.16.2
npm install --prefix "$work/npm" --ignore-scripts azurite@3.35.0 @azure/storage-blob@12.28.0
export BIN_DIR=/absolute/path/to/candidate/binaries
(cd "$work" && SOAK_DURATION_SECONDS=21186 KAFKA_BLOB_CACHE_BYTES=0 bash run.sh)
python3 "$repo/tests/interop/soak/report.py" "$work" > "$work/cycles.csv"
python3 "$repo/docs/benchmarks/2026-12-13-post-gc-soak/verify-azurite.py" "$work"
cat "$work/run.status"
```

The exporter verifies the final parent offsets, the per-fork offsets and the collection counts before emitting timings. It also reproduces the earlier 288-cycle CSV byte for byte from its original workload log. This fixture exercises local emulator correctness and low-rate latency. It leaves managed identity and same-region Azure performance for the funded benchmark.

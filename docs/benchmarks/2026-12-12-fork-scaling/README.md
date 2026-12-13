# Fork latency by retained bytes and partition count

Across 500 current-head forks on Azurite, the one-partition median was 10.36–10.37 ms as retained value payload grew from 1 MiB to 1 GiB. Holding payload at 64 MiB and increasing the partition count from one to 32 raised the median from 10.36 to 15.93 ms. All 500 forks issued zero Blob requests.

| Retained payload | Partitions | Stored objects | CLI p50 | CLI p99 | Catalog rows inserted |
|---:|---:|---:|---:|---:|---:|
| 1 MiB | 1 | 2 | 10.37 ms | 13.35 ms | 4 |
| 64 MiB | 1 | 69 | 10.36 ms | 13.41 ms | 4 |
| 1024 MiB | 1 | 1,093 | 10.36 ms | 13.16 ms | 4 |
| 64 MiB | 8 | 72 | 11.72 ms | 15.61 ms | 11 |
| 64 MiB | 32 | 102 | 15.93 ms | 20.09 ms | 35 |

The five control branches read all 19,472 inherited records and preserved their per-partition offsets. Each control also verified different parent and child values at the same exclusive fork offset. The saved trace contains 1,000 marker requests across the timed rounds, with zero intervening requests for every pair. In the JSONL, `trace_start` and `trace_end` are byte positions in the **uncompressed** access log. [Raw samples and controls](samples.jsonl) · [Azurite access log](azurite.log.gz)

## What was timed

Each sample runs a fresh `kbr branch create` process for one topic at the current head and records its elapsed wall time using a monotonic clock. The time includes process startup, the PostgreSQL connection, acquiring partition locks, committing the fork, formatting its offsets and exiting. The initial seed, trace controls, catalog checks, branch deletion and Kafka readback take place outside that interval.

The five topics share one loopback PostgreSQL catalog and Azurite container. A stock librdkafka producer wrote 64 KiB uncompressed values, distributing records evenly across the selected partitions and checking their acknowledged offsets. “Retained payload” counts value bytes. The seed entries in the raw data also give Kafka batch bytes and distinct stored object counts. Writers were idle during the measured forks, the catalog had no committed consumer-group offsets, and the broker's Blob cache was disabled. Growing the selected topic and growing its partition count are separate comparisons.

Each of the 100 rounds visits every case once in a reproducibly shuffled order. Each measured branch is deleted before the next sample. Owner registrations from deleted branches persist in the catalog. There is no discarded warm-up round. The p50 and p99 are the 50th and 99th ordered observations from each set of 100. A single-host run describes these workloads and gives no bound on production tail latency.

## Storage and readback checks

A unique HTTP HEAD request before the command and another after it delimit the measurement in Azurite's access log. The test requires the two marker lines to be adjacent. It verifies the selected topic, inherited start, exclusive fork offset and next offset on every partition. It also checks that the child has no batch manifest rows. After all timing rounds it creates a fresh control branch for each case, reads every inherited record, then writes and reads different values on parent and child at the same next offset on partition zero.

For a topic with *P* partitions in this fixture, the committed logical rows are one branch, one topic mapping, one owner registration and *P* partition mappings. The fork activity counter also advances by one. These counts describe catalog rows. Index maintenance, WAL bytes, and physical database I/O were outside the measurement.

## Reproduce

The product baseline is [180fd80816698c34a499d489c6ce97a13302cb7e](https://github.com/manojpardeshi/kbr/commit/180fd80816698c34a499d489c6ce97a13302cb7e). The run used the packaged Apple Silicon broker and CLI from the [candidate artifacts](https://github.com/manojpardeshi/kbr/actions/runs/49006473206/artifacts/16630173561). Its archive SHA-256 is `380440f8e91458b6263af3862fc3bc9a07e1970ff929e4326f87c2e6c179fed1`. The host had 10 physical Apple Silicon cores, 16 GiB of RAM and macOS 15.7.7. PostgreSQL 17.12 used commit timestamps. The client used Python 3.14.6, confluent-kafka 2.16.2 (librdkafka 2.16.0) and psycopg 3.3.3. The emulator used Node.js 22.23.5 and Azurite 3.35.0.

From a checkout containing the [benchmark runner](../../../tests/interop/fork-scaling.sh), supply a matching broker and CLI in `BIN_DIR`. The runner requires Bash, PostgreSQL 17 server and client tools on PATH, Node.js, npm, Python 3 and lsof. Each invocation needs a new output directory. The supervisor starts disposable loopback services, stops them on exit and retains their data and logs for inspection.

```bash
work=$(mktemp -d)
python3 -m venv "$work/python"
"$work/python/bin/pip" install confluent-kafka==2.16.2 'psycopg[binary]==3.3.3'
npm install --prefix "$work/npm" --no-audit --no-fund azurite@3.35.0 @azure/storage-blob@12.28.0
export SOAK_PYTHON="$work/python/bin/python"
export SOAK_NODE_MODULES="$work/npm/node_modules"
export BIN_DIR=/absolute/path/to/extracted/candidate
bash tests/interop/fork-scaling.sh "$work/smoke" --smoke
bash tests/interop/fork-scaling.sh "$work/full"
cat "$work/full/run.status"
```

The [earlier 10 GiB fork](../azure-region.md#10-gib-fork-on-azurite) measured a single fork and a full inherited read. This experiment measures repeated fork creation after data is already in Kbr. Mirror bootstrap time, upstream lag, cloud network latency and storage costs require separate measurements.

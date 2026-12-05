# Prometheus metrics

Enable a dedicated HTTP listener when starting a source-built broker. With the diskless storage environment configured, run:

```sh
kafka-broker --diskless --listen 127.0.0.1:9092 --metrics-listen 127.0.0.1:9404
curl -fsS http://127.0.0.1:9404/metrics
```

The flag is optional. All Kafka listeners in one process share the same process counters. The scrape listener serves plain HTTP without authentication. Bind it to loopback or an address reachable only by your monitoring system. For Prometheus running on the same host:

```yaml
scrape_configs:
  - job_name: kbr
    static_configs:
      - targets: ['127.0.0.1:9404']
```

## Exported series

| Name | Type and unit | Labels and meaning |
| --- | --- | --- |
| `kbr_kafka_requests_total` | Counter, requests | `api="produce"` or `"fetch"`. Counts each supported request at dispatch, including requests that later fail. A request may contain many batches or partitions. |
| `kbr_kafka_request_duration_seconds` | Histogram, seconds | Same `api` values. Handler time through response construction, including Fetch long polls. Socket reads and response writes fall outside the timer. |
| `kbr_blob_operation_duration_seconds` | Histogram, seconds | `operation="put"` for a packed payload upload, or `"get_range"` for a provider range read. Cache hits add no observation. A timed SDK call includes internal retries. |
| `kbr_postgres_operation_duration_seconds` | Histogram, seconds | `operation="publish"` for a pack's catalog publication, `"fetch_refs"` for the partition head and visible batch references, or `"end_offset"` for a catalog end-offset lookup. Each observation includes connection checkout and its group of SQL statements. |
| `kbr_catalog_forks_total` | Counter, branches | Committed fork creations, including multi-topic and historical forks. No labels. |
| `kbr_catalog_branch_deletes_total` | Counter, branches | Committed branch deletions. No labels. |
| `kbr_catalog_gc_runs_total` | Counter, sweeps | Completed catalog GC sweeps, including empty sweeps. No labels. |
| `kbr_catalog_gc_objects_deleted_total` | Counter, objects | Provider-confirmed object deletions in completed sweeps. Already-absent objects and partial sweeps are excluded. No labels. |

The request counters and operation histograms reset with the broker. Histograms record elapsed time on completion, including errors. The `_count` of a handler histogram can temporarily lag its request counter while requests are in flight. Histogram series have `_bucket`, `_sum`, and `_count` suffixes. Bucket upper bounds in seconds are 0.0001, 0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30 and +Inf. The `le` label appears only on buckets. Series cardinality stays fixed as topics, partitions, branches and groups grow.

The four catalog counters start at zero when schema version 12 is installed and survive broker restarts. They include activity from separate `kbr` processes using that catalog. Every diskless broker serving the same catalog exposes those same four values, so scrape one such target for catalog totals or deduplicate by catalog. A diskless scrape reads all four with one PostgreSQL query and returns HTTP 503 if that query fails. Local-disk brokers omit catalog counters. Blob and PostgreSQL latency series measure broker data-path operations in this process; commands such as `kbr gc` run in separate processes.

## Example queries

Produce and Fetch requests per second over five minutes:

```promql
sum by (api) (rate(kbr_kafka_requests_total[5m]))
```

p99 Kafka handler time in seconds by API:

```promql
histogram_quantile(0.99, sum by (api, le) (rate(kbr_kafka_request_duration_seconds_bucket[5m])))
```

p95 Blob operation time in seconds:

```promql
histogram_quantile(0.95, sum by (operation, le) (rate(kbr_blob_operation_duration_seconds_bucket[5m])))
```

## Reproduce the workload

Run against a **disposable PostgreSQL catalog and Blob container**. The probe performs retention and runs immediate GC on the test catalog. It disables the broker's Blob read cache to exercise a physical range GET. It scrapes before and after producing and consuming a record at offset 0, forking and deleting a branch, and reclaiming an object. A final scrape verifies the catalog counters after restart.

```sh
cargo build --release --locked --bins
python3 -m pip install confluent-kafka==2.16.2 prometheus-client==0.22.1
python3 tests/interop/metrics.py --bin-dir target/release
```

Use a Python virtual environment and the same storage configuration as the diskless integration suite. [Integration environment](run-broker.md#run-the-diskless-development-slice)

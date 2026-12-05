#!/usr/bin/env python3
"""Measure burst throughput and paced producer delivery latency."""
import argparse
import json
import math
import os
from pathlib import Path
import socket
import statistics
import sys
import tempfile
import time
import uuid

import psycopg
from confluent_kafka import Producer, libversion
from confluent_kafka.admin import AdminClient, NewTopic
from librdkafka import start_broker


PROFILES = {
    "default": {},
    "tuned": {"batch.size": 1_048_576, "linger.ms": 20},
    "preview": {"batch.size": 65_536, "linger.ms": 10},
}


def catalog_summary(topic):
    # libpq parses both URI and keyword DSNs without exposing them in argv.
    query = """
        WITH ranges AS (
            SELECT b.base_offset, b.record_count, b.object_key, p.partition_index,
                   b.base_offset + b.record_count AS end_offset,
                   lag(b.base_offset + b.record_count, 1, 0::bigint)
                       OVER (PARTITION BY p.partition_index ORDER BY b.base_offset) AS previous_end
            FROM kafka_diskless.batches b
            JOIN kafka_diskless.root_partitions p ON p.id = b.partition_id
            JOIN kafka_diskless.topics t ON t.id = p.topic_id
            WHERE t.name = %s
        )
        SELECT partition_index, count(*), coalesce(sum(record_count), 0),
               coalesce(min(base_offset), -1),
               coalesce(max(end_offset), 0) - 1,
               count(*) FILTER (WHERE base_offset != previous_end)
        FROM ranges GROUP BY partition_index ORDER BY partition_index
    """
    try:
        with psycopg.connect(os.environ["KAFKA_POSTGRES_URL"]) as conn:
            rows = conn.execute(query, (topic,)).fetchall()
            objects = conn.execute("""
                SELECT count(DISTINCT b.object_key) FROM kafka_diskless.batches b
                JOIN kafka_diskless.root_partitions p ON p.id=b.partition_id
                JOIN kafka_diskless.topics t ON t.id=p.topic_id WHERE t.name=%s
            """, (topic,)).fetchone()[0]
            return rows, objects
    except psycopg.Error as exc:
        raise RuntimeError(f"catalog verification failed (SQLSTATE {exc.sqlstate})") from None


def nearest_rank_ms(samples, fraction):
    return samples[math.ceil(len(samples) * fraction) - 1] * 1000


def measure(endpoint, count, size, *, partitions=1, rate=None, profile="default"):
    topic = "batched-" + uuid.uuid4().hex
    admin = AdminClient({"bootstrap.servers": endpoint})
    admin.create_topics([NewTopic(topic, partitions, 1)])[topic].result(15)
    delivered_counts = [0] * partitions
    latencies = []
    errors = []
    snapshots = []

    def delivered(error, message):
        if error:
            errors.append(str(error))
        else:
            partition = message.partition()
            expected = delivered_counts[partition]
            if message.offset() != expected:
                if not errors:
                    errors.append(f"partition {partition} acknowledged offset {message.offset()}, expected {expected}")
            delivered_counts[partition] += 1
            if rate is not None:
                # librdkafka measures produce() through broker acknowledgement.
                latency = message.latency()
                if latency is not None and math.isfinite(latency) and latency >= 0:
                    latencies.append(latency)

    def statistics_callback(raw):
        stats = json.loads(raw)
        # Each repetition has a fresh producer, whose only writes target this topic.
        requests = sum(b.get("req", {}).get("Produce", 0) for b in stats["brokers"].values())
        snapshots.append((requests, stats["txmsgs"]))

    config = {
        "bootstrap.servers": endpoint, "enable.idempotence": True, "acks": "all",
        "max.in.flight.requests.per.connection": 5,
        "compression.type": "none", "message.timeout.ms": 60000,
        "statistics.interval.ms": 100, "stats_cb": statistics_callback,
    }
    config.update(PROFILES[profile])
    producer = Producer(config)
    producer.list_topics(topic, timeout=15)
    value = b"x" * size
    max_enqueue_lag = 0.0
    started = time.monotonic()
    for index in range(count):
        if rate is not None:
            target = started + index / rate
            delay = target - time.monotonic()
            if delay > 0:
                time.sleep(delay)
        while True:
            try:
                producer.produce(topic, partition=index % partitions, value=value,
                                 on_delivery=delivered)
                break
            except BufferError:
                producer.poll(0.01)
        if rate is not None:
            max_enqueue_lag = max(max_enqueue_lag, time.monotonic() - target)
        producer.poll(0)
    enqueue_seconds = time.monotonic() - started
    remaining = producer.flush(65)
    elapsed = time.monotonic() - started
    expected_counts = [(count + partitions - 1 - p) // partitions for p in range(partitions)]
    if remaining or errors or delivered_counts != expected_counts:
        raise RuntimeError(f"delivery verification failed: pending={remaining}, "
                           f"acknowledged={delivered_counts}, expected={expected_counts}, "
                           f"first_error={errors[:1]}")
    if rate is not None and len(latencies) != count:
        raise RuntimeError(f"delivery latency verification failed: samples={len(latencies)}, {count=}")

    # Flush counts acknowledged messages. A subsequent client statistics snapshot
    # supplies the wire request count, including any Produce retries.
    before = len(snapshots)
    deadline = time.monotonic() + 5
    while len(snapshots) < before + 2 and time.monotonic() < deadline:
        producer.poll(0.1)
    if len(snapshots) < before + 2:
        raise RuntimeError("timed out waiting for final librdkafka statistics")
    requests, transmitted = snapshots[-1]
    if requests <= 0 or transmitted < count:
        raise RuntimeError(f"incomplete producer statistics: {requests=} {transmitted=}")

    rows, objects = catalog_summary(topic)
    if len(rows) != partitions:
        raise RuntimeError(f"catalog has {len(rows)} partitions, expected {partitions}")
    batches = 0
    for index, row in enumerate(rows):
        partition, batch_count, stored, first, last, invalid = row
        batches += batch_count
        if (partition != index or stored != expected_counts[index] or first != 0
                or last != expected_counts[index] - 1 or invalid):
            raise RuntimeError(f"catalog verification failed for partition {index}: {row}, "
                               f"expected records={expected_counts[index]}")
    result = {"mode": "steady" if rate is not None else "burst", "profile": profile,
            "topic": topic, "partitions": partitions, "records": count,
            "seconds": elapsed, "enqueue_seconds": enqueue_seconds,
            "records_per_s": count / elapsed,
            "payload_MB_per_s": count * size / 1_000_000 / elapsed,
            "produce_requests": requests, "record_batches": batches, "packed_objects": objects,
            "records_per_request": count / requests, "records_per_batch": count / batches,
            "delivered_offsets_by_partition": delivered_counts,
            "catalog_last_offsets_by_partition": [row[4] for row in rows],
            "delivered_offset_spans": [[0, n - 1] for n in delivered_counts],
            "catalog_offset_spans": [[row[3], row[4]] for row in rows]}
    if rate is not None:
        latencies.sort()
        result.update({"target_records_per_s": rate,
                       "offered_records_per_s": count / enqueue_seconds,
                       "max_enqueue_lag_ms": max_enqueue_lag * 1000,
                       "delivery_latency_samples": len(latencies),
                       "delivery_latency_p50_ms": nearest_rank_ms(latencies, .5),
                       "delivery_latency_p99_ms": nearest_rank_ms(latencies, .99),
                       "delivery_latency_p99_9_ms": nearest_rank_ms(latencies, .999)})
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", type=Path, required=True)
    parser.add_argument("--records", type=int, default=16384)
    parser.add_argument("--record-bytes", type=int, default=1024)
    parser.add_argument("--repeats", type=int, default=3, help="repetitions of each selected workload")
    parser.add_argument("--partitions", type=int, default=1)
    parser.add_argument("--rate", type=int, help="pace records per second and report delivery latency")
    parser.add_argument("--duration", type=int, default=60, help="seconds for --rate")
    parser.add_argument("--profile", choices=PROFILES, default="default")
    parser.add_argument("--suite", action="store_true", help="burst, steady, sustained, six-partition runs")
    parser.add_argument("--sustained-rate", type=int, default=1000)
    parser.add_argument("--steady-seconds", type=int, default=60)
    parser.add_argument("--sustained-seconds", type=int, default=300)
    args = parser.parse_args()
    if min(args.records, args.record_bytes, args.repeats, args.partitions, args.duration,
           args.sustained_rate, args.steady_seconds, args.sustained_seconds) <= 0:
        parser.error("counts, rates and durations must be positive")
    if args.rate is not None and args.rate <= 0:
        parser.error("rate must be positive")
    if args.suite and args.rate is not None:
        parser.error("choose either --suite or --rate")
    if not args.suite and args.partitions > (args.rate * args.duration if args.rate else args.records):
        parser.error("partitions cannot exceed records")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        endpoint = f"127.0.0.1:{sock.getsockname()[1]}"
    print(json.dumps({"librdkafka": libversion()[0], "record_bytes": args.record_bytes,
                      "acks": "all", "idempotent": True, "max_in_flight": 5,
                      "compression": "none", "default_profile": "librdkafka defaults",
                      "profile_overrides": PROFILES}), flush=True)
    with tempfile.TemporaryDirectory(prefix="kbr-produce-batched-") as directory:
        broker = start_broker(args.broker.resolve(), Path(directory), endpoint, "batched")
        try:
            cases = []
            if args.suite:
                for profile in ("default", "tuned"):
                    cases.append((args.records, None, 1, profile, "burst"))
                    cases.extend((rate * args.steady_seconds, rate, 1, profile, "steady")
                                 for rate in (500, 1000, 2000, 5000))
                    cases.append((args.sustained_rate * args.sustained_seconds,
                                  args.sustained_rate, 1, profile, "sustained"))
                    cases.append((2000 * args.steady_seconds, 2000, 6, profile, "six_partition"))
            else:
                count = args.rate * args.duration if args.rate is not None else args.records
                cases = [(count, args.rate, args.partitions, args.profile,
                          "steady" if args.rate else "burst")]
            results = []
            failures = []
            for number, (count, rate, partitions, profile, case) in enumerate(cases * args.repeats, 1):
                repetition = 1 + (number - 1) // len(cases)
                try:
                    result = measure(endpoint, count, args.record_bytes, partitions=partitions,
                                     rate=rate, profile=profile)
                except Exception as exc:
                    failures.append((number, str(exc)))
                    print(json.dumps({"run": number, "repetition": repetition, "case": case, "profile": profile,
                                      "target_records_per_s": rate, "partitions": partitions,
                                      "error": str(exc)}), flush=True)
                    continue
                result["case"] = case
                print(json.dumps({"run": number, "repetition": repetition, **result}), flush=True)
                results.append(result)
            groups = sorted({(r["case"], r["profile"], r.get("target_records_per_s"))
                             for r in results}, key=lambda x: (x[1], x[0], x[2] or 0))
            for case in groups:
                sample = [r for r in results if (r["case"], r["profile"],
                                                r.get("target_records_per_s")) == case]
                fields = ("records_per_s", "payload_MB_per_s", "records_per_request",
                          "records_per_batch")
                if sample[0]["mode"] == "steady":
                    fields += ("delivery_latency_p50_ms", "delivery_latency_p99_ms",
                               "delivery_latency_p99_9_ms")
                print(json.dumps({"case": case[0], "profile": case[1],
                                  "target_records_per_s": case[2], "runs": len(sample),
                                  "median": {key: statistics.median(r[key] for r in sample)
                                             for key in fields}}), flush=True)
            if failures:
                raise RuntimeError(f"{len(failures)} benchmark case(s) failed: {failures}")
        except Exception:
            for log in sorted(Path(directory).glob("broker-*.log")):
                with log.open("rb") as stream:
                    stream.seek(max(0, log.stat().st_size - 65_536))
                    tail = stream.read().decode(errors="replace")
                print(f"--- {log.name} (last 64 KiB) ---\n{tail}", file=sys.stderr)
            raise
        finally:
            broker.terminate()
            broker.wait(10)


if __name__ == "__main__":
    main()

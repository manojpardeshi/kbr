#!/usr/bin/env python3
"""Exercise stock Kafka mirroring, repeated crash recovery and writable forks on disposable services."""
import argparse
from contextlib import ExitStack, closing, contextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time
import uuid

import confluent_kafka as kafka
from confluent_kafka.admin import AdminClient

from librdkafka import start_broker
from mirror import (
    Catalog, MIRROR_PASSWORD, MIRROR_USERNAME, PARTITIONS, SEEDER_PASSWORD, SEEDER_USERNAME, TIMEOUT,
    allow_mirror_reads, available_endpoint, blob_marker, bounds, check_rejects_write, config, create,
    fixture, launch, source_auth, stop, wait_heads,
)


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def utc():
    return datetime.now(timezone.utc).isoformat()


def expected(partition, offset, label, epoch):
    return fixture(partition, offset, offset + 1, label, epoch + 1000 * offset)[0]


def producer(address, auth=None):
    return kafka.Producer({
        **config(address, auth), "enable.idempotence": False, "acks": "all",
        "linger.ms": 5, "compression.type": "gzip", "message.timeout.ms": 10000,
    })


def write_pair(writer, topic, offset, label, epoch):
    acks = []

    def delivered(error, message):
        acks.append((str(error) if error else None, message.partition(), message.offset()))

    for p in PARTITIONS:
        _, _, timestamp, key, value, headers = expected(p, offset, label, epoch)
        writer.produce(topic, partition=p, timestamp=timestamp, key=key, value=value,
                       headers=headers, on_delivery=delivered)
    require(writer.flush(TIMEOUT) == 0, "delivery timed out")
    require(len(acks) == 2 and all(err is None for err, _, _ in acks)
            and {(p, o) for _, p, o in acks} == {(p, offset) for p in PARTITIONS},
            f"unexpected acknowledgments {acks}")


@contextmanager
def reader(address, topic, offsets, auth=None):
    consumer = kafka.Consumer({
        **config(address, auth), "group.id": f"rehearsal-{uuid.uuid4().hex}",
        "enable.auto.commit": False, "enable.partition.eof": False, "auto.offset.reset": "error",
        "fetch.wait.max.ms": 100, "queued.max.messages.kbytes": 2048,
    })
    with closing(consumer):
        consumer.assign([kafka.TopicPartition(topic, p, offsets[p]) for p in PARTITIONS])
        yield consumer


def poll_one(consumer, topic, positions, epoch, label, timeout):
    message = consumer.poll(timeout)
    if message is None:
        return
    require(message.error() is None, f"consume failed: {message.error()}")
    p = message.partition()
    require(message.topic() == topic and p in PARTITIONS, "wrong topic or partition")
    timestamp_type, timestamp = message.timestamp()
    actual = (p, message.offset(), timestamp, message.key(), message.value(), message.headers())
    require(timestamp_type == kafka.TIMESTAMP_CREATE_TIME
            and actual == expected(p, positions[p], label, epoch),
            f"record mismatch at {topic}[{p}], expected {label} offset {positions[p]}, got {message.offset()}")
    positions[p] += 1


def catch_up(consumer, topic, positions, end, epoch, label, budget=TIMEOUT):
    deadline = time.monotonic() + budget
    while positions != [end, end]:
        require(max(positions) <= end and time.monotonic() < deadline,
                f"read stopped at {positions}, expected {end} on both partitions")
        poll_one(consumer, topic, positions, epoch, label, 0.25)


def verify_samples(address, topic, offsets, epoch, label, trace, observations):
    # Assign one partition at a time: a prefetched second record from the
    # faster partition must not count as a requested sample on the slower one.
    with reader(address, topic, [0, 0]) as consumer:
        for offset in offsets:
            for p in PARTITIONS:
                began = time.monotonic()
                trace_start = trace.stat().st_size
                consumer.assign([kafka.TopicPartition(topic, p, offset)])
                positions = [offset, offset]
                deadline = began + TIMEOUT
                try:
                    while positions[p] == offset:
                        require(time.monotonic() < deadline, f"missing sample at {topic}[{p}] offset {offset}")
                        poll_one(consumer, topic, positions, epoch, label, 0.25)
                finally:
                    trace_end = trace.stat().st_size
                    with trace.open('rb') as log:
                        log.seek(trace_start)
                        gets = log.read(trace_end - trace_start).count(b'"GET ')
                    observations.append(dict(partition=p, offset=offset, label=label,
                                             elapsed_ms=round((time.monotonic()-began)*1000, 1),
                                             verified=positions[p] > offset, observed_blob_gets=gets))


def emit(stream, event):
    line = json.dumps(event, sort_keys=True)
    stream.write(line + "\n")
    stream.flush()
    os.fsync(stream.fileno())
    print(line, flush=True)


def run(args, seeder, mirror, work, events, summary):
    topic = f"rehearsal-{uuid.uuid4().hex[:12]}"
    summary["topic"] = topic
    trace = Path(os.environ["KAFKA_BRANCH_AZURITE_LOG"])
    admin = AdminClient(config(args.source, seeder))
    create(admin, topic)
    allow_mirror_reads(admin, topic, mirror)
    check_rejects_write(args.source, topic, kafka.KafkaError.TOPIC_AUTHORIZATION_FAILED, auth=mirror)
    require(bounds(args.source, topic, auth=seeder) == [(0, 0), (0, 0)], "source ACL control wrote a record")
    epoch = int(time.time() * 1000) - 1000 * args.seed_pairs
    catalog = Catalog(topic)
    binary, kbr = (args.bin_dir / n for n in ("kafka-broker", "kbr"))
    root_addr = available_endpoint()
    mirror_env = {k: v for k, v in os.environ.items() if k not in (SEEDER_USERNAME, SEEDER_PASSWORD)}
    command = [binary, "mirror", "--source", args.source, "--topic", topic]
    writer = producer(args.source, seeder)

    def run_kbr(*argv):
        subprocess.run([kbr, *argv], check=True, capture_output=True, text=True, timeout=TIMEOUT)

    def heads(end):
        return [(0, end), (0, end)]

    with ExitStack() as processes:
        root = start_broker(binary, work, root_addr, "root")
        processes.callback(stop, root)

        def start_worker(number):
            worker = launch(command, work, f"worker-{number}", mirror_env)
            processes.callback(stop, worker)
            return worker

        worker = start_worker(0)
        wait_heads(catalog, worker, heads(0))
        # A deliberately inserted HTTP request must be visible between the
        # markers. Later zero-request windows must have adjacent marker lines.
        _, control_start = blob_marker(trace, "control-start")
        middle_start, middle_end = blob_marker(trace, "control-intervening")
        control_end, seed_start = blob_marker(trace, "control-end")
        require(control_start == middle_start < middle_end == control_end, "Blob trace control failed")
        emit(events, {"event": "controls", "utc": utc(), "denied_source_produce": True,
                      "intervening_head_bytes": middle_end - middle_start})

        positions = [0, 0]
        end = 0
        if args.seed_pairs:
            # Acknowledgment alone would allow many source Fetches to pack into
            # one object. The root must return both records before we write the
            # next pair. The final SQL witness checks actual object cardinality.
            seed_began = time.monotonic()
            with reader(root_addr, topic, positions) as seed_reader:
                while end < args.seed_pairs:
                    require(time.monotonic() - seed_began < 2700, "seed exceeded 45-minute deadline")
                    write_pair(writer, topic, end, "upstream", epoch)
                    end += 1
                    summary["acknowledged_source"] += 2
                    catch_up(seed_reader, topic, positions, end, epoch, "upstream")
                    summary["verified_root"] = sum(positions)
                    if end % 1000 == 0:
                        print(f"SEED pairs={end} elapsed_seconds={time.monotonic()-seed_began:.1f}", flush=True)
            counts = catalog.query("""
                SELECT p.partition_index, count(*), count(DISTINCT b.object_key), sum(b.record_count)
                  FROM kafka_diskless.batches b JOIN kafka_diskless.root_partitions p ON p.id=b.partition_id
                  JOIN kafka_diskless.topics t ON t.id=p.topic_id WHERE t.name=:'topic'
                 GROUP BY p.partition_index ORDER BY p.partition_index;
            """)
            observed = [list(map(int, line.split('|'))) for line in counts.splitlines()]
            require(observed == [[p,end,end,end] for p in PARTITIONS], f"unexpected seed shape {observed}")
            summary["seed_fixture"] = dict(pairs=end, seconds=round(time.monotonic()-seed_began, 3),
                                           partition_batch_object_record_counts=observed)
            print("SEED_CONFIRMED " + json.dumps(summary['seed_fixture'], sort_keys=True), flush=True)
        started = time.monotonic()
        finish = started + args.duration_seconds
        cycle = 0
        while cycle == 0 or time.monotonic() < finish:
            cycle += 1
            steady_end = min(finish, started + cycle * args.cycle_seconds)
            # Each source acknowledgment is checked. A live root reader verifies
            # partition order and record contents while the mirror follows.
            next_write = time.monotonic()
            prior = sum(positions)
            with reader(root_addr, topic, positions) as consumer:
                while time.monotonic() < steady_end or end == 0:
                    now = time.monotonic()
                    if now >= next_write:
                        write_pair(writer, topic, end, "upstream", epoch)
                        end += 1
                        summary["acknowledged_source"] += 2
                        next_write = time.monotonic() + 1
                    poll_one(consumer, topic, positions, epoch, "upstream",
                             max(0, min(0.25, next_write - now, steady_end - now)))
                steady_reads = sum(positions) - prior
                wait_heads(catalog, worker, heads(end))
                catch_up(consumer, topic, positions, end, epoch, "upstream")
            summary["verified_root"] = sum(positions)
            cut = end
            branch = f"{topic}-fork-{cycle}"
            start_marker, window_start = blob_marker(trace, f"{cycle}-before")
            if cycle == 1:
                with trace.open("rb") as stream:
                    stream.seek(seed_start)
                    access = stream.read(start_marker - seed_start)
                require(b'"PUT ' in access and b'"GET ' in access, "missing real Blob seed PUT or read GET")
            run_kbr("branch", "create", branch, "--from", "prod", "--topic", topic)
            window_end, _ = blob_marker(trace, f"{cycle}-after")
            require(window_start == window_end, f"Blob traffic during fork {cycle}: {window_start}..{window_end}")
            require(catalog.branch_partitions(branch).splitlines() ==
                    [f"{p}|0|{cut}|{cut}|0" for p in PARTITIONS], "unexpected inherited partition or manifest")
            summary["forks"] += 1

            worker.kill()
            require(worker.wait(TIMEOUT) == -signal.SIGKILL, "worker did not exit by SIGKILL")
            summary["mirror_sigkills"] += 1
            write_pair(writer, topic, end, "upstream", epoch)
            end += 1
            summary["acknowledged_source"] += 2
            require(bounds(args.source, topic, auth=seeder) == heads(end)
                    and catalog.heads() == heads(cut), "source advance while worker was down was not isolated")
            worker = start_worker(cycle)
            wait_heads(catalog, worker, heads(end))
            with reader(root_addr, topic, positions) as consumer:
                catch_up(consumer, topic, positions, end, epoch, "upstream")
            summary["verified_root"] = sum(positions)

            child_addr = available_endpoint()
            child = start_broker(binary, work, child_addr, f"fork-{cycle}", branch=branch)
            try:
                require(bounds(child_addr, topic) == heads(cut), "fork advanced with the source")
                samples = sorted({0, cut // 2, cut - 1})
                observations = []
                summary['last_cycle_samples'] = observations
                verify_samples(child_addr, topic, samples, epoch, "upstream", trace, observations)
                branch_writer = producer(child_addr)
                write_pair(branch_writer, topic, cut, "branch", epoch)
                del branch_writer
                verify_samples(child_addr, topic, [cut], epoch, "branch", trace, observations)
                require(bounds(child_addr, topic) == heads(end), "child write advanced an unexpected offset")
            finally:
                stop(child)
            run_kbr("branch", "delete", branch)
            summary["verified_inherited_samples"] += 2 * len(samples)
            summary["verified_branch_writes"] += 2
            summary["steady_reads"] += steady_reads
            summary["cycles"] = cycle
            emit(events, {"event": "cycle", "cycle": cycle, "utc": utc(),
                          "elapsed_seconds": round(time.monotonic() - started, 3), "fork_ends": [cut, cut],
                          "root_verified_ends": positions.copy(), "branch_verified_at": [cut, cut],
                          "inherited_offsets_sampled_per_partition": samples, "steady_reads": steady_reads,
                          "sample_reads": observations,
                          "trace_start": window_start, "trace_end": window_end, "blob_requests_during_fork": 0,
                          "mirror_restart_verified": True})

        # Audit both Kafka source partitions independently of the delivery callbacks.
        with reader(args.source, topic, [0, 0], seeder) as source_reader:
            cursor = [0, 0]
            catch_up(source_reader, topic, cursor, end, epoch, "upstream", budget=300)
        summary["verified_source"] = sum(cursor)
        summary["workload_seconds"] = round(time.monotonic() - started, 3)
        require(summary["verified_source"] == summary["verified_root"] == summary["acknowledged_source"],
                "final source and mirror counts differ")
        require(summary["cycles"] == summary["mirror_sigkills"] == summary["forks"]
                and summary["steady_reads"] > 0, "missing fork, restart or continuous read evidence")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True)
    parser.add_argument("--duration-seconds", type=int, required=True)
    parser.add_argument("--cycle-seconds", type=int, default=300)
    parser.add_argument("--seed-pairs", type=int, default=0, help="preseed this many acknowledged, separately stored pairs")
    parser.add_argument("--bin-dir", type=Path, default=Path("/usr/local/bin"))
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not 5 <= args.cycle_seconds <= args.duration_seconds <= 86400:
        parser.error("require 5 <= cycle seconds <= duration seconds <= 86400")
    if not 0 <= args.seed_pairs <= 15000:
        parser.error("seed pairs must be between 0 and 15000")
    seeder = source_auth(parser, SEEDER_USERNAME, SEEDER_PASSWORD)
    mirror = source_auth(parser, MIRROR_USERNAME, MIRROR_PASSWORD)
    if not seeder or not mirror or seeder["sasl.username"] == mirror["sasl.username"]:
        parser.error("distinct authenticated seeder and read-only mirror principals are required")
    args.output.mkdir(exist_ok=True, parents=True)
    summary = dict(started_utc=utc(), duration_seconds=args.duration_seconds, cycle_seconds=args.cycle_seconds,
                   cycles=0, forks=0, mirror_sigkills=0, acknowledged_source=0, verified_root=0,
                   verified_inherited_samples=0, verified_branch_writes=0, steady_reads=0)
    with (args.output / "cycles.jsonl").open("x") as events:
        try:
            with tempfile.TemporaryDirectory(prefix="kbr-mirror-rehearsal-") as work:
                run(args, seeder, mirror, Path(work), events, summary)
            summary["state"] = "passed"
        except Exception as exc:
            diagnostic = str(exc)
            for variable in ("KAFKA_POSTGRES_URL", SEEDER_PASSWORD, MIRROR_PASSWORD):
                if secret := os.getenv(variable):
                    diagnostic = diagnostic.replace(secret, "<redacted>")
            summary.update(state="failed", error=diagnostic[:2000])
        summary["ended_utc"] = utc()
        with (args.output / "summary.json").open("x") as out:
            emit(out, summary)
    raise SystemExit(0 if summary["state"] == "passed" else 1)


if __name__ == "__main__":
    main()

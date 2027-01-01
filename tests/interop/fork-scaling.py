#!/usr/bin/env python3
"""Measure head forks against a dedicated, quiescent PostgreSQL/Azurite fixture."""
import argparse
from contextlib import closing
import json
import math
import os
from pathlib import Path
import random
import subprocess
import tempfile
import time
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen
import uuid

import confluent_kafka as kafka
from confluent_kafka.admin import AdminClient, NewTopic
import psycopg

from librdkafka import start_broker
from mirror import available_endpoint, stop


MIB = 1024 * 1024
RECORD_BYTES = 64 * 1024
CASES = [(1, 1), (64, 1), (1024, 1), (64, 8), (64, 32)]
SMOKE_CASES = [(1, 1), (2, 1), (2, 2)]
SHUFFLE_SEED = 42


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def seed_record(partition, offset):
    key = partition.to_bytes(4, "big") + offset.to_bytes(8, "big")
    return key, key.ljust(RECORD_BYTES, b"x")


def seed(bootstrap, db, topic, mib, partitions):
    config = {"bootstrap.servers": bootstrap, "allow.auto.create.topics": False}
    admin = AdminClient(config)
    admin.create_topics([NewTopic(topic, partitions, 1)])[topic].result(30)
    producer = kafka.Producer({**config, "enable.idempotence": True, "acks": "all",
                               "compression.type": "none", "batch.size": MIB, "linger.ms": 10,
                               "queue.buffering.max.kbytes": 32768, "message.timeout.ms": 120000})
    total = mib * MIB // RECORD_BYTES
    seen = set()
    errors = []

    def delivered(error, msg):
        if error:
            errors.append(str(error))
        else:
            seen.add((msg.partition(), msg.offset(), msg.key()))

    for index in range(total):
        partition = index % partitions
        key, value = seed_record(partition, index // partitions)
        while True:
            try:
                producer.produce(topic, partition=partition, key=key, value=value, on_delivery=delivered)
                break
            except BufferError:
                producer.poll(0.05)
        producer.poll(0)
    require(producer.flush(150) == 0 and not errors, f"undelivered seed messages: {errors[:1]}")
    offsets = [total // partitions] * partitions
    require(sum(offsets) == total and len(seen) == total, "seed size or acknowledgement count mismatch")
    for p, end in enumerate(offsets):
        for offset in range(end):
            key = p.to_bytes(4, "big") + offset.to_bytes(8, "big")
            require((p, offset, key) in seen, f"incorrect acknowledgement at {p}:{offset}")
    stored, count, objects = db.execute("""
        SELECT sum(b.size_bytes), sum(b.record_count), count(DISTINCT b.object_key)
        FROM kafka_diskless.batches b JOIN kafka_diskless.root_partitions p ON p.id=b.partition_id
        JOIN kafka_diskless.topics t ON t.id=p.topic_id WHERE t.name=%s
    """, (topic,)).fetchone()
    require(count == total and stored >= mib * MIB and objects > 0, "unexpected root manifest")
    return dict(topic=topic, payload_bytes=mib * MIB, partitions=partitions, records=total,
                stored_batch_bytes=int(stored), objects=objects, fork_offsets=offsets)


def marker(log, endpoint, container):
    """Return the line boundaries of an observable HTTP request on this fixture."""
    token = "fork-scaling-" + uuid.uuid4().hex
    with log.open("rb") as stream:
        stream.seek(0, 2)
        start = stream.tell()
        request = Request(f"{endpoint.rstrip('/')}/{container}/{token}", method="HEAD")
        try:
            with urlopen(request, timeout=10):
                pass
        except HTTPError as exc:
            if exc.code not in (400, 403, 404):
                raise
            exc.close()
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            stream.seek(start)
            for line in iter(stream.readline, b""):
                if not line.endswith(b"\n"):
                    break
                end = stream.tell()
                if b"HEAD " in line and token.encode() in line:
                    return end - len(line), end
                start = end
            time.sleep(0.01)
    raise RuntimeError("control request missing from the Azurite HTTP access log")


def forks(db):
    return db.execute("SELECT forks FROM kafka_diskless.catalog_activity WHERE singleton").fetchone()[0]


def fork_state(db, branch, case):
    cluster, owner_count, topics, group_offsets, manifests = db.execute("""
        SELECT b.cluster_id,
          (SELECT count(*) FROM kafka_diskless.object_owners WHERE id=b.cluster_id),
          (SELECT count(*) FROM kafka_diskless.branch_topics WHERE cluster_id=b.cluster_id),
          (SELECT count(*) FROM kafka_diskless.group_offsets WHERE cluster_id=b.cluster_id),
          (SELECT count(*) FROM kafka_diskless.branch_batches m
           JOIN kafka_diskless.branch_partitions p ON p.id=m.partition_id
           JOIN kafka_diskless.branch_topics t ON t.topic_id=p.topic_id WHERE t.cluster_id=b.cluster_id)
        FROM kafka_diskless.branches b WHERE b.name=%s
    """, (branch,)).fetchone()
    partitions = db.execute("""
        SELECT t.name,p.partition_index,p.start_offset,p.fork_offset,p.next_offset
        FROM kafka_diskless.branch_partitions p JOIN kafka_diskless.branch_topics c ON c.topic_id=p.topic_id
        JOIN kafka_diskless.topics t ON t.id=c.parent_topic_id WHERE c.cluster_id=%s ORDER BY p.partition_index
    """, (cluster,)).fetchall()
    expected = [(case["topic"], p, 0, end, end) for p, end in enumerate(case["fork_offsets"])]
    require(partitions == expected, f"incorrect partition boundaries for {branch}: {partitions}")
    require((owner_count, topics, group_offsets, manifests) == (1, 1, 0, 0), "unexpected child catalog")
    counts = dict(branches=1, object_owners=owner_count, branch_topics=topics, group_offsets=group_offsets,
                  branch_partitions=len(partitions), branch_batches=manifests)
    return [row[3] for row in partitions], counts


def branch_command(args, operation, branch, *flags):
    # Block in waitpid; timed waits in some Python releases poll with an increasing delay.
    subprocess.run([args.kbr, "branch", operation, branch, *flags], check=True, stdout=subprocess.DEVNULL)


def sample(args, db, case, branch):
    previous = forks(db)
    _, start = marker(args.access_log, args.endpoint, args.container)
    began = time.perf_counter_ns()
    branch_command(args, "create", branch, "--from", "prod", "--topic", case["topic"])
    elapsed = time.perf_counter_ns() - began
    try:
        end, _ = marker(args.access_log, args.endpoint, args.container)
        require(start == end, f"Azurite logged traffic during fork at log bytes [{start}, {end})")
        offsets, counts = fork_state(db, branch, case)
        delta = forks(db) - previous
        require(delta == 1, "catalog fork counter did not advance exactly once")
        return dict(elapsed_ns=elapsed, fork_offsets=offsets, catalog_rows_inserted=counts,
                    activity_forks_delta=delta, trace_start=start, trace_end=end, blob_requests=0)
    finally:
        branch_command(args, "delete", branch)


def control_write(endpoint, topic, end, side):
    producer = kafka.Producer({"bootstrap.servers": endpoint, "acks": "all", "message.timeout.ms": 15000})
    delivered = []
    producer.produce(topic, partition=0, key=b"control", value=side,
                     on_delivery=lambda err, msg: delivered.append((err, msg.partition(), msg.offset())))
    require(producer.flush(20) == 0 and delivered == [(None, 0, end)], f"divergent write failed: {delivered}")


def verify_controls(args, case, branch, work):
    """Check each inherited record before testing isolated suffixes, outside all timing windows."""
    topic = case["topic"]
    offsets = case["fork_offsets"]
    branch_command(args, "create", branch, "--from", "prod", "--topic", topic)
    try:
        endpoint = available_endpoint()
        child = start_broker(args.broker, work, endpoint, branch, branch=branch)
        try:
            def reader(address):
                return kafka.Consumer({"bootstrap.servers": address, "group.id": branch,
                                       "enable.auto.commit": False, "queued.max.messages.kbytes": 32768})
            positions = [0] * len(offsets)
            with closing(reader(endpoint)) as client:
                client.assign([kafka.TopicPartition(topic, p, 0) for p in range(len(offsets))])
                for _ in range(case["records"]):
                    msg = client.poll(30)
                    require(msg is not None and not msg.error(), f"inherited read failed: {msg}")
                    p = msg.partition()
                    require(msg.offset() == positions[p] and (msg.key(), msg.value()) == seed_record(p, positions[p]),
                            f"inherited record mismatch at {p}:{positions[p]}")
                    positions[p] += 1
                require(positions == offsets, "incomplete inherited prefix")
            end = offsets[0]
            for address, side in [(args.bootstrap, b"parent"), (endpoint, b"child")]:
                control_write(address, topic, end, side)
            for address, side in [(args.bootstrap, b"parent"), (endpoint, b"child")]:
                with closing(reader(address)) as client:
                    client.assign([kafka.TopicPartition(topic, 0, end)])
                    msg = client.poll(30)
                    require(msg is not None and not msg.error() and
                            (msg.offset(), msg.key(), msg.value()) == (end, b"control", side),
                            f"{side!r} divergent read failed")
            return dict(inherited_records=sum(positions), verified_offsets=positions,
                        divergent_partition=0, divergent_offset=end, parent_value="parent", child_value="child")
        finally:
            stop(child)
    finally:
        branch_command(args, "delete", branch)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    binaries = Path(os.getenv("BIN_DIR", "target/release"))
    parser.add_argument("--bootstrap", default=os.getenv("SOAK_ROOT_ENDPOINT"))
    parser.add_argument("--kbr", type=Path, default=binaries / "kbr")
    parser.add_argument("--broker", type=Path, default=binaries / "kafka-broker")
    parser.add_argument("--access-log", type=Path, default=os.getenv("KAFKA_BRANCH_AZURITE_LOG"))
    parser.add_argument("--output", type=Path, default=Path("fork-scaling.jsonl"))
    parser.add_argument("--samples", type=int)
    parser.add_argument("--smoke", action="store_true", help="use three small datasets and two samples per case")
    args = parser.parse_args()
    args.samples = args.samples if args.samples is not None else (2 if args.smoke else 100)
    if args.samples < 1 or not args.bootstrap or not args.access_log:
        parser.error("require a bootstrap endpoint, HTTP access log, and positive sample count")
    args.kbr = args.kbr.resolve(strict=True)
    args.broker = args.broker.resolve(strict=True)
    args.endpoint = os.environ["KAFKA_AZURE_ENDPOINT"]
    args.container = os.environ["KAFKA_AZURE_CONTAINER"]
    catalog = os.environ["KAFKA_POSTGRES_URL"]
    for url in [args.endpoint, catalog, "kafka://" + args.bootstrap]:
        if urlsplit(url).hostname not in ("127.0.0.1", "localhost", "::1"):
            parser.error("use dedicated loopback Kafka, PostgreSQL and Azurite endpoints")
    if os.getenv("KAFKA_AZURE_USE_EMULATOR") != "true":
        parser.error("requires KAFKA_AZURE_USE_EMULATOR=true")
    with args.output.open("x") as output, psycopg.connect(catalog, autocommit=True) as db:
        def emit(event, **fields):
            print(json.dumps(dict(event=event, **fields)), file=output, flush=True)
        require(db.execute("SELECT count(*) FROM kafka_diskless.topics").fetchone()[0] == 0,
                "use a fresh empty catalog")
        token = uuid.uuid4().hex[:12]
        cases = {}
        emit("config", schema=1, samples=args.samples, record_bytes=RECORD_BYTES, shuffle_seed=SHUFFLE_SEED,
             clock="perf_counter_ns", compression="none")
        for mib, partitions in (SMOKE_CASES if args.smoke else CASES):
            name = f"{mib}MiB-{partitions}p"
            cases[name] = seed(args.bootstrap, db, f"scale-{token}-{name}", mib, partitions)
            emit("seed", case=name, **cases[name])
        rng = random.Random(SHUFFLE_SEED)
        timings = {name: [] for name in cases}
        for round_no in range(1, args.samples + 1):
            names = list(cases)
            rng.shuffle(names)
            for name in names:
                branch = f"scale-{token}-{round_no}-{name}"
                row = sample(args, db, cases[name], branch)
                emit("sample", case=name, round=round_no, **row)
                timings[name].append(row["elapsed_ns"])
        with tempfile.TemporaryDirectory() as work:
            for name, case in cases.items():
                emit("control", case=name, **verify_controls(args, case, f"verify-{token}-{name}", Path(work)))
                ordered = sorted(timings[name])
                emit("summary", case=name, samples=len(ordered),
                     p50_ns=ordered[math.ceil(len(ordered) * 0.50) - 1],
                     p99_ns=ordered[math.ceil(len(ordered) * 0.99) - 1])


if __name__ == "__main__":
    main()

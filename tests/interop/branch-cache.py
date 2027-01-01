#!/usr/bin/env python3
"""Check a writable branch's bounded Blob range cache against an Azurite access log."""
import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener
import uuid

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
import psycopg

from librdkafka import start_broker
from mirror import available_endpoint, stop

CACHE_BYTES = 72 * 1024
PARTITIONS = 3


def record(partition):
    key = f"key-{partition}".encode()
    return key, key.ljust(32 * 1024, bytes([65 + partition]))


def marker(trace, endpoint, token):
    """Wait for this HEAD to be logged and return its line's byte boundaries."""
    with trace.open("rb") as stream:
        start = stream.seek(0, 2)
        request = Request(f"{endpoint}/{token}", method="HEAD")
        try:
            with build_opener(ProxyHandler({})).open(request, timeout=10):
                pass
        except HTTPError as error:
            if error.code not in (400, 403, 404):
                raise
            error.close()
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            stream.seek(start)
            for line in iter(stream.readline, b""):
                if not line.endswith(b"\n"):
                    break
                end = stream.tell()
                if b'"HEAD ' in line and token.encode() in line:
                    return start, end
                start = end
            time.sleep(.02)
    raise RuntimeError(f"missing Azurite marker {token}")


def seed(root, topic):
    admin = AdminClient({"bootstrap.servers": root})
    admin.create_topics([NewTopic(topic, PARTITIONS, 1)])[topic].result(15)
    producer = Producer({"bootstrap.servers": root, "acks": "all", "compression.type": "none"})
    for p in range(PARTITIONS):
        key, value = record(p)
        ack = []
        producer.produce(topic, partition=p, key=key, value=value,
                         on_delivery=lambda e, m: ack.append((e, m.partition(), m.offset())))
        assert producer.flush(15) == 0 and ack == [(None, p, 0)], ack
    with psycopg.connect(os.environ["KAFKA_POSTGRES_URL"]) as db:
        rows = db.execute("""
            SELECT p.partition_index,b.object_key,b.size_bytes,b.object_offset,b.base_offset,b.record_count
            FROM kafka_diskless.batches b JOIN kafka_diskless.root_partitions p ON p.id=b.partition_id
            JOIN kafka_diskless.topics t ON t.id=p.topic_id WHERE t.name=%s ORDER BY p.partition_index
        """, (topic,)).fetchall()
    assert [r[0] for r in rows] == list(range(PARTITIONS)) and len({r[1] for r in rows}) == PARTITIONS, rows
    assert all(r[3:] == (0, 0, 1) for r in rows), rows
    sizes = [r[2] for r in rows]
    assert sum(sorted(sizes)[-2:]) <= CACHE_BYTES < sum(sizes), sizes
    return rows


def read_one(endpoint, topic, partition):
    # Use a fresh client for each observation so a client-side prefetched
    # message cannot masquerade as a broker cache hit.
    with closing(Consumer({"bootstrap.servers": endpoint, "group.id": topic, "enable.auto.commit": False,
                           "allow.auto.create.topics": False})) as client:
        client.assign([TopicPartition(topic, partition, 0)])
        msg = client.poll(15)
        assert msg is not None and msg.error() is None, msg
        assert (msg.topic(), msg.partition(), msg.offset()) == (topic, partition, 0)
        assert (msg.key(), msg.value()) == record(partition)


def probe(args, work):
    topic = "cache-" + uuid.uuid4().hex
    branch = topic + "-child"
    rows = seed(args.root, topic)
    subprocess.run([args.bin_dir / "kbr", "branch", "create", branch, "--from", "prod", "--topic", topic],
                   stdout=subprocess.DEVNULL, timeout=15, check=True)
    child_endpoint = available_endpoint()
    os.environ["KAFKA_BLOB_CACHE_BYTES"] = str(CACHE_BYTES)
    child = start_broker(args.bin_dir / "kafka-broker", work, child_endpoint, branch, branch=branch)
    try:
        trace = Path(os.environ["KAFKA_BRANCH_AZURITE_LOG"])
        azure = os.environ.get("KAFKA_AZURE_ENDPOINT", "http://127.0.0.1:10000/devstoreaccount1")
        container = os.environ["KAFKA_AZURE_CONTAINER"]
        endpoint = f"{azure.rstrip('/')}/{container}"
        token = f"{topic}-start"
        _, cursor = marker(trace, endpoint, token)
        phases = []
        for label, p, misses in [("cold_first", 0, 1), ("cold_second", 1, 1), ("warm_first", 0, 0),
                                 ("warm_second", 1, 0), ("cold_third", 2, 1), ("warm_third", 2, 0),
                                 ("evicted_first", 0, 1), ("reloaded_first", 0, 0)]:
            read_one(child_endpoint, topic, p)
            next_token = f"{topic}-{label}"
            end, after = marker(trace, endpoint, next_token)
            with trace.open("rb") as stream:
                stream.seek(cursor)
                window = stream.read(end - cursor).decode()
            gets = [line for line in window.splitlines() if '"GET ' in line]
            key = rows[p][1]
            expected_get = re.compile(r'"GET [^ ]*/' + re.escape(f"{container}/{key}") + r' HTTP/[\d.]+" 206 ')
            assert len(gets) == misses and all(expected_get.search(line) for line in gets), (label, gets)
            phases.append(dict(phase=label, partition=p, offset=0, blob_gets=len(gets), marker_before=token,
                               marker_after=next_token, trace_start=cursor, trace_end=end))
            token, cursor = next_token, after
        return dict(branch=branch, topic=topic, cache_bytes=CACHE_BYTES, value_bytes=len(record(0)[1]),
                    objects=[dict(partition=p, object_key=key, batch_bytes=size) for p, key, size, *_ in rows],
                    phases=phases)
    finally:
        stop(child)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, help="disposable root broker's bootstrap endpoint")
    parser.add_argument("--bin-dir", type=Path, required=True)
    args = parser.parse_args()
    args.bin_dir = args.bin_dir.resolve(strict=True)
    if os.environ.get("KAFKA_AZURE_USE_EMULATOR") != "true" or not os.environ.get("KAFKA_BRANCH_AZURITE_LOG"):
        parser.error("requires a disposable Azurite fixture and its live HTTP access log")
    with tempfile.TemporaryDirectory(prefix="kbr-cache-") as directory:
        print(json.dumps(probe(args, Path(directory))))

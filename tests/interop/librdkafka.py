#!/usr/bin/env python3
"""Run against disposable PostgreSQL and Blob services with confluent-kafka installed."""
import argparse
import os
from pathlib import Path
import socket
import struct
import subprocess
import tempfile
import time
import uuid

import confluent_kafka as kafka
from confluent_kafka.admin import AdminClient, NewTopic


RECORDS = (
    (1_700_000_000_001, b"first-" * 1024),
    (1_700_000_000_002, b"second-" * 1024),
)
OFFSET_METADATA = "librdkafka-restart"
CODECS = {"none": 0, "gzip": 1, "snappy": 2, "lz4": 3, "zstd": 4}


def assert_batch_codec(endpoint, topic, compression, offset=0):
    # Fetch v4 returns the stored record batches with their original attributes.
    name = topic.encode()
    request = (
        struct.pack(">hhih", 1, 4, 42, 0)
        + struct.pack(">iiiibi", -1, 0, 0, 65536, 0, 1)
        + struct.pack(">h", len(name))
        + name
        + struct.pack(">iiqi", 1, 0, offset, 65536)
    )
    host, port = endpoint.rsplit(":", 1)
    with socket.create_connection((host, int(port)), timeout=10) as sock:
        sock.sendall(struct.pack(">i", len(request)) + request)
        with sock.makefile("rb") as stream:
            length, = struct.unpack(">i", stream.read(4))
            response = stream.read(length)

    correlation, _, topics, name_length = struct.unpack_from(">iiih", response)
    assert (correlation, topics, name_length) == (42, 1, len(name))
    pos = struct.calcsize(">iiih") + len(name)
    partitions, partition, error, _, _, aborted = struct.unpack_from(">iihqqi", response, pos)
    assert (partitions, partition, error) == (1, 0, 0)
    pos += struct.calcsize(">iihqqi") + max(0, aborted) * 16
    records_length, base_offset = struct.unpack_from(">iq", response, pos)
    assert records_length > 61 and base_offset == offset
    batch = memoryview(response)[pos + 4:]
    assert batch[16] == 2
    attributes, = struct.unpack_from(">h", batch, 21)
    assert attributes & 7 == CODECS[compression], (compression, attributes)


def create_and_produce(endpoint, topic, compression, replication_factor):
    config = {"bootstrap.servers": endpoint}
    admin = AdminClient(config)
    admin.create_topics(
        [NewTopic(topic, num_partitions=1, replication_factor=replication_factor)],
        operation_timeout=5,
        request_timeout=10,
    )[topic].result(timeout=12)
    metadata = admin.list_topics(timeout=10)
    assert topic in metadata.topics, metadata.topics
    assert {f"{broker.host}:{broker.port}" for broker in metadata.brokers.values()} == {endpoint}
    print(f"Created {topic} through librdkafka AdminClient", flush=True)

    producer = kafka.Producer({
        **config,
        "enable.idempotence": True,
        "compression.codec": compression,
        "linger.ms": 100,
        "message.timeout.ms": 10_000,
    })
    delivered = []
    for timestamp, value in RECORDS:
        producer.produce(
            topic,
            partition=0,
            timestamp=timestamp,
            value=value,
            on_delivery=lambda error, message: delivered.append((error, message.offset())),
        )
    assert producer.flush(12) == 0
    assert delivered == [(None, 0), (None, 1)], delivered
    assert_batch_codec(endpoint, topic, compression)
    print(f"Produced two records and verified stored codec {compression}", flush=True)


def subscribe(endpoint, topic, group, expected_offset, commit=False):
    consumer = kafka.Consumer({
        "bootstrap.servers": endpoint,
        "group.id": group,
        "group.protocol": "classic",
        "partition.assignment.strategy": "range",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "session.timeout.ms": 6000,
        "heartbeat.interval.ms": 1000,
    })
    try:
        if commit:
            timestamp = RECORDS[1][0]
            [found] = consumer.offsets_for_times(
                [kafka.TopicPartition(topic, 0, timestamp)], timeout=10
            )
            assert found.error is None and found.offset == 1, found
            print(f"ListOffsets resolved timestamp {timestamp} to offset 1", flush=True)
        else:
            [stored] = consumer.committed([kafka.TopicPartition(topic, 0)], timeout=10)
            assert stored.error is None and stored.offset == expected_offset, stored
            assert stored.metadata == OFFSET_METADATA, stored.metadata

        consumer.subscribe([topic])
        deadline = time.monotonic() + 15
        message = None
        while message is None and time.monotonic() < deadline:
            message = consumer.poll(1)
        assert message is not None, "classic subscribe timed out"
        assert message.error() is None, message.error()
        timestamp, value = RECORDS[expected_offset]
        assert message.topic() == topic and message.partition() == 0
        assert message.offset() == expected_offset, message.offset()
        assert message.timestamp() == (kafka.TIMESTAMP_CREATE_TIME, timestamp), message.timestamp()
        assert message.value() == value
        if commit:
            next_offset = kafka.TopicPartition(topic, 0, message.offset() + 1, OFFSET_METADATA)
            [stored] = consumer.commit(offsets=[next_offset], asynchronous=False)
            assert stored.error is None and stored.offset == 1, stored
            print("Consumed offset 0 and synchronously committed offset 1", flush=True)
        else:
            print("Resumed at offset 1 after broker and consumer restart", flush=True)
    finally:
        consumer.close()


def start_broker(binary, work, endpoint, attempt, *, branch="prod", extra_args=()):
    log = work / f"broker-{attempt}.log"
    with log.open("wb") as output:
        broker = subprocess.Popen(
            [binary, "--diskless", "--branch", branch, "--listen", endpoint, "--advertise", endpoint, *extra_args],
            cwd=work,
            stdout=output,
            stderr=subprocess.STDOUT,
        )
    marker = f"listening on {endpoint}, advertising {endpoint}"
    deadline = time.monotonic() + 15
    while broker.poll() is None and time.monotonic() < deadline:
        if marker in log.read_text(errors="replace"):
            return broker
        time.sleep(0.1)
    broker.kill()
    broker.wait(timeout=5)
    raise RuntimeError(f"broker failed to start\n{log.read_text(errors='replace')}")


def test_interop(binary, endpoint, compression, replication_factor, work):
    topic = f"librdkafka-{uuid.uuid4().hex}"
    group = f"{topic}-classic"
    broker = None
    try:
        broker = start_broker(binary, work, endpoint, 1)
        create_and_produce(endpoint, topic, compression, replication_factor)
        subscribe(endpoint, topic, group, expected_offset=0, commit=True)
        broker.kill()
        assert broker.wait(timeout=5) == -9

        broker = start_broker(binary, work, endpoint, 2)
        subscribe(endpoint, topic, group, expected_offset=1)
    except Exception:
        for log in sorted(work.glob("broker-*.log")):
            print(log.read_text(errors="replace"), flush=True)
        raise
    finally:
        if broker is not None and broker.poll() is None:
            broker.kill()
            broker.wait(timeout=5)


def main():
    root = Path(__file__).resolve().parents[2]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", type=Path, default=root / "target/release/kafka-broker")
    parser.add_argument("--compression", choices=CODECS, default="gzip")
    parser.add_argument("--replication-factor", type=int, default=1)
    args = parser.parse_args()
    for variable in ("KAFKA_POSTGRES_URL", "KAFKA_AZURE_CONTAINER"):
        if not os.environ.get(variable):
            parser.error(f"set {variable} for the disposable services")

    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        endpoint = f"127.0.0.1:{listener.getsockname()[1]}"
    print(f"Testing librdkafka {kafka.libversion()[0]}", flush=True)
    with tempfile.TemporaryDirectory(prefix="kbr-librdkafka-") as directory:
        test_interop(
            args.broker.resolve(),
            endpoint,
            args.compression,
            args.replication_factor,
            Path(directory),
        )


if __name__ == "__main__":
    main()

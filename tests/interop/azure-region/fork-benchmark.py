#!/usr/bin/env python3
"""Seed at least 10 GB, time a metadata fork, and read its full inherited prefix."""
import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit
import uuid

import psycopg
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from librdkafka import start_broker


def free_endpoint():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{sock.getsockname()[1]}"


def catalog_bytes(topic):
    with psycopg.connect(os.environ["KAFKA_POSTGRES_URL"]) as conn:
        row = conn.execute("""
            SELECT coalesce(sum(b.size_bytes), 0), coalesce(sum(b.record_count), 0),
                   count(DISTINCT b.object_key)
            FROM kafka_diskless.batches b
            JOIN kafka_diskless.root_partitions p ON p.id=b.partition_id
            JOIN kafka_diskless.topics t ON t.id=p.topic_id WHERE t.name=%s
        """, (topic,)).fetchone()
        return {"stored_batch_bytes": row[0], "records": row[1], "objects": row[2]}


def verify_fork_catalog(branch, topic, count):
    with psycopg.connect(os.environ["KAFKA_POSTGRES_URL"]) as conn:
        rows = conn.execute("""
            SELECT t.name, p.partition_index, bp.fork_offset, bp.next_offset, count(b.partition_id)
            FROM kafka_diskless.branches c
            JOIN kafka_diskless.branch_topics bt ON bt.cluster_id = c.cluster_id
            JOIN kafka_diskless.branch_partitions bp ON bp.topic_id = bt.topic_id
            JOIN kafka_diskless.root_partitions p ON p.id = bp.parent_partition_id
            JOIN kafka_diskless.topics t ON t.id = p.topic_id
            LEFT JOIN kafka_diskless.branch_batches b ON b.partition_id = bp.id
            WHERE c.name = %s
            GROUP BY t.name, p.partition_index, bp.fork_offset, bp.next_offset
        """, (branch,)).fetchall()
    if rows != [(topic, 0, count, count, 0)]:
        raise RuntimeError(f"unexpected inherited partition or child manifests: {rows}")
    return {"fork_offset_exclusive": count, "child_manifest_rows": 0}


def blob_inventory(azurite):
    from azure.storage.blob import BlobServiceClient

    if azurite:
        # Azurite's public, fixed development credential.
        credential = {"account_name": "devstoreaccount1", "account_key":
                      "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="}
    else:
        from azure.identity import ManagedIdentityCredential
        credential = ManagedIdentityCredential(client_id=os.environ.get("KAFKA_AZURE_CLIENT_ID"))
    with BlobServiceClient(os.environ["KAFKA_AZURE_ENDPOINT"], credential=credential) as service:
        container = service.get_container_client(os.environ["KAFKA_AZURE_CONTAINER"])
        return {blob.name: (blob.size, blob.etag) for blob in container.list_blobs()}


def seed(endpoint, topic, count, value):
    admin = AdminClient({"bootstrap.servers": endpoint})
    admin.create_topics([NewTopic(topic, 1, 1)])[topic].result(15)
    delivered = []
    errors = []

    def callback(error, message):
        if error:
            errors.append(str(error))
        else:
            delivered.append(message.offset())

    producer = Producer({"bootstrap.servers": endpoint, "enable.idempotence": True,
                         "acks": "all", "compression.type": "none",
                         "batch.size": 1_048_576, "linger.ms": 20,
                         "message.timeout.ms": 600_000})
    producer.list_topics(topic, timeout=15)
    started = time.monotonic()
    for index in range(count):
        while True:
            try:
                producer.produce(topic, partition=0, key=index.to_bytes(8, "big"),
                                 value=value, on_delivery=callback)
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)
        if (index + 1) % 5000 == 0:
            print(json.dumps({"seed_progress_records": index + 1}), flush=True)
    pending = producer.flush(600)
    seconds = time.monotonic() - started
    if pending or errors or sorted(delivered) != list(range(count)):
        raise RuntimeError(f"seed delivery failed: {pending=} {len(delivered)=} {errors[:1]=}")
    return seconds


def read_branch(endpoint, topic, count, value, deadline_seconds):
    consumer = Consumer({"bootstrap.servers": endpoint,
                         "group.id": "fork-read-" + uuid.uuid4().hex,
                         "enable.auto.commit": False, "auto.offset.reset": "earliest",
                         "fetch.message.max.bytes": 8_388_608,
                         "queued.max.messages.kbytes": 65_536})
    consumer.assign([TopicPartition(topic, 0, 0)])
    started = time.monotonic()
    deadline = started + deadline_seconds
    read_bytes = 0
    first_record_seconds = None
    try:
        for expected in range(count):
            message = None
            while message is None and time.monotonic() < deadline:
                message = consumer.poll(1)
            if message is None:
                raise TimeoutError(f"branch read timed out at offset {expected}")
            if (message.error() or message.offset() != expected or message.key() != expected.to_bytes(8, "big")
                    or message.value() != value):
                raise RuntimeError(f"branch read mismatch at offset {expected}: {message.error()}")
            if first_record_seconds is None:
                first_record_seconds = time.monotonic() - started
            read_bytes += len(value)
        seconds = time.monotonic() - started
    finally:
        consumer.close()
    return {"read_records": count, "read_bytes": read_bytes,
            "first_record_seconds": first_record_seconds,
            "read_seconds": seconds, "read_MB_per_s": read_bytes / 1_000_000 / seconds,
            "first_read_offset": 0, "last_read_offset": count - 1}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", type=Path, required=True, help="pinned kafka-broker binary")
    parser.add_argument("--kbr", type=Path, required=True, help="matching pinned kbr binary")
    parser.add_argument("--azurite", action="store_true", help="use a loopback Azurite fixture")
    parser.add_argument("--seed-bytes", type=int, default=10 * 1024**3)
    parser.add_argument("--record-bytes", type=int, default=262_144)
    parser.add_argument("--read-timeout-seconds", type=int, default=3600)
    args = parser.parse_args()
    if args.seed_bytes < 10_000_000_000:
        parser.error("fork qualification requires at least 10 GB of payload")
    if not 0 < args.record_bytes <= 500_000 or args.read_timeout_seconds <= 0:
        parser.error("record-bytes must be 1–500000 and read timeout positive")
    for key in ("KAFKA_POSTGRES_URL", "KAFKA_AZURE_ENDPOINT", "KAFKA_AZURE_CONTAINER"):
        if not os.environ.get(key):
            parser.error(f"set {key} for the dedicated benchmark fixture")
    if args.azurite:
        endpoint = urlsplit(os.environ["KAFKA_AZURE_ENDPOINT"])
        if (endpoint.scheme != "http" or endpoint.hostname not in {"127.0.0.1", "localhost", "::1"}
                or endpoint.path.rstrip("/") != "/devstoreaccount1"
                or os.environ.get("KAFKA_AZURE_USE_EMULATOR") != "true"):
            parser.error("--azurite requires a loopback devstoreaccount1 emulator endpoint")
    elif (os.environ.get("KAFKA_AZURE_ACCESS_KEY") or os.environ.get("KAFKA_AZURE_USE_EMULATOR")
          or os.environ.get("KAFKA_AZURE_AUTH") != "managed-identity" or not os.environ.get("KAFKA_AZURE_ACCOUNT")):
        parser.error("Azure qualification requires keyless managed-identity Blob storage")

    count = (args.seed_bytes + args.record_bytes - 1) // args.record_bytes
    value = b"x" * args.record_bytes
    topic = "fork-bench-" + uuid.uuid4().hex
    branch = "fork-bench-" + uuid.uuid4().hex
    endpoint = free_endpoint()
    with tempfile.TemporaryDirectory(prefix="kbr-fork-benchmark-") as directory:
        work = Path(directory)
        root = start_broker(args.broker.resolve(), work, endpoint, "fork-root")
        child = None
        try:
            seed_seconds = seed(endpoint, topic, count, value)
            # Stop the writer before inventory and start a cold reader after the fork.
            root.terminate()
            root.wait(10)
            catalog = catalog_bytes(topic)
            if catalog["stored_batch_bytes"] < count * args.record_bytes or catalog["records"] != count:
                raise RuntimeError(f"incomplete seed in the catalog: {catalog}")
            before = blob_inventory(args.azurite)
            command = [str(args.kbr.resolve()), "branch", "create", branch,
                       "--from", "prod", "--topic", topic]
            # This CLI should need catalog access alone. The broker's Blob client
            # cannot open a store without its endpoint, account and container.
            catalog_env = {k: v for k, v in os.environ.items() if not k.startswith("KAFKA_AZURE_")}
            started = time.monotonic()
            result = subprocess.run(command, env=catalog_env, capture_output=True, text=True, timeout=120)
            fork_seconds = time.monotonic() - started
            if result.returncode:
                raise RuntimeError(f"branch create failed: {result.stderr}")
            after = blob_inventory(args.azurite)
            copied = sum(entry[0] for name, entry in after.items() if before.get(name) != entry)
            added = len(set(after) - set(before))
            removed = len(set(before) - set(after))
            if before != after:
                raise RuntimeError(f"fork changed Blob inventory: changed_bytes={copied} {added=} {removed=}")
            inherited = verify_fork_catalog(branch, topic, count)
            child = start_broker(args.broker.resolve(), work, endpoint, "fork-child",
                                 branch=branch)
            read = read_branch(endpoint, topic, count, value, args.read_timeout_seconds)
            print(json.dumps({"backend": "azurite" if args.azurite else "azure",
                              "topic": topic, "branch": branch,
                              "seed_payload_bytes": count * args.record_bytes,
                              "seed_seconds": seed_seconds, "catalog": catalog,
                              "blob_before_objects": len(before),
                              "blob_before_bytes": sum(size for size, _ in before.values()),
                              "blob_after_objects": len(after),
                              "blob_after_bytes": sum(size for size, _ in after.values()),
                              "blob_bytes_copied": copied,
                              "copy_evidence": "unchanged names, sizes and ETags; empty child manifest",
                              "blob_added_objects": added,
                              "blob_removed_objects": removed,
                              "fork_seconds": fork_seconds, "fork_cli": result.stdout.strip(),
                              **inherited, **read}), flush=True)
        except Exception:
            for log in sorted(work.glob("broker-*.log")):
                with log.open("rb") as stream:
                    stream.seek(max(0, log.stat().st_size - 65_536))
                    tail = stream.read().decode(errors="replace")
                print(f"--- {log.name} (last 64 KiB) ---\n{tail}", file=sys.stderr)
            raise
        finally:
            if child is not None:
                child.terminate()
                child.wait(10)
            if root.poll() is None:
                root.terminate()
                root.wait(10)


if __name__ == "__main__":
    main()

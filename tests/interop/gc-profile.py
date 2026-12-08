#!/usr/bin/env python3
"""Compare two kbr GC binaries against one disposable PostgreSQL/Azurite catalog."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import time

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic


def sql(statement):
    return subprocess.check_output(
        ["psql", os.environ["KAFKA_POSTGRES_URL"], "-XAtq", "-v", "ON_ERROR_STOP=1"],
        input=statement, text=True,
    ).strip()


def gc_statements():
    return int(sql("""
        SELECT coalesce(sum(calls), 0) FROM pg_stat_statements
        WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
          AND (query LIKE '%kafka_diskless.object_inventory%'
               OR query LIKE '%kafka_diskless.reachable_objects%');
    """))


def sweep(binary, objects, owners, expected_deletes):
    before = gc_statements()
    started = time.monotonic()
    output = subprocess.check_output([binary, "gc", "--min-age-seconds", "0"], text=True)
    elapsed = time.monotonic() - started
    assert output.strip() == f"Collected {expected_deletes} objects", output
    print(json.dumps({"binary": str(binary), "objects": objects, "owners": owners,
                      "deleted": expected_deletes, "gc_seconds": round(elapsed, 6),
                      "inventory_and_reachability_calls": gc_statements() - before}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", required=True, help="disposable broker endpoint")
    parser.add_argument("--baseline", required=True, type=Path)
    parser.add_argument("--candidate", required=True, type=Path)
    parser.add_argument("--counts", nargs="+", type=int, default=[32, 512, 2048, 21556])
    args = parser.parse_args()
    if args.counts != sorted(set(args.counts)) or args.counts[0] < 1 or args.counts[-1] <= 32:
        parser.error("counts must increase and the largest count must exceed the 32 retired objects")
    if os.getenv("KAFKA_AZURE_USE_EMULATOR") != "true":
        parser.error("use a dedicated Azurite container")
    if sql("SELECT count(*) FROM kafka_diskless.topics") != "0" or sql(
        "SELECT count(*) FROM kafka_diskless.object_owners"
    ) != "1":
        parser.error("the broker must have initialized an empty dedicated catalog")

    gc_statements()  # Fail before writing if pg_stat_statements is unavailable.
    binaries = [args.baseline.resolve(), args.candidate.resolve()]
    topic = "gc-profile"
    config = {"bootstrap.servers": args.bootstrap}
    admin = AdminClient(config)
    admin.create_topics([NewTopic(topic, 1, 1)])[topic].result(timeout=30)
    producer = Producer({**config, "acks": "all", "linger.ms": 0, "message.timeout.ms": 15000})
    delivered = []
    total = 0
    for count in args.counts:
        for offset in range(total, count):
            producer.produce(topic, partition=0, value=str(offset).encode(),
                             on_delivery=lambda err, msg: delivered.append((err, msg.offset())))
            assert producer.flush(20) == 0
            assert delivered.pop() == (None, offset)
        total = count
        assert int(sql("SELECT count(DISTINCT object_key) FROM kafka_diskless.batches")) == count
        for _ in range(3):
            for binary in binaries:
                sweep(binary, count, 1, 0)

    # Deleted branches leave owner rows. Insert only those rows to isolate the
    # cost of listing 288 empty prefixes, in addition to the one live prefix.
    sql("INSERT INTO kafka_diskless.object_owners SELECT gen_random_uuid() FROM generate_series(1,288)")
    for _ in range(3):
        for binary in binaries:
            sweep(binary, total, 289, 0)
    for index, binary in enumerate(binaries):
        start = (index + 1) * 16
        subprocess.run([binary, "retention", "prod", "--topic", topic, "--partition", "0",
                        "--before", str(start)], check=True)
        sweep(binary, total - index * 16, 289, 16)

    # One cold object per record makes the normal megabyte Fetch wait on
    # thousands of Blob GETs before delivering its first message.
    consumer = Consumer({**config, "group.id": topic, "enable.auto.commit": False,
                         "max.partition.fetch.bytes": 8192})
    try:
        consumer.assign([TopicPartition(topic, 0, 32)])
        for offset in range(32, total):
            msg = consumer.poll(20)
            assert msg and not msg.error() and msg.offset() == offset and msg.value() == str(offset).encode()
    finally:
        consumer.close()
    print(f"Verified remaining offsets and values [{32}, {total})", flush=True)


if __name__ == "__main__":
    main()

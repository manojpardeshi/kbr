#!/usr/bin/env python3
"""Prove cross-partition packing and read every range through stock librdkafka."""
import argparse
from collections import Counter
import re
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import uuid

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from librdkafka import start_broker


def run(endpoint, topic):
    config = {"bootstrap.servers": endpoint}
    admin = AdminClient(config)
    admin.create_topics([NewTopic(topic, 6, 1)])[topic].result(15)
    # Distinct sockets exercise overlapping writes from independent clients.
    ready = Barrier(6)
    trace = os.environ.get("KAFKA_BRANCH_AZURITE_LOG")
    cursor = os.path.getsize(trace) if trace else None

    def send(partition):
        producer = Producer({**config, "enable.idempotence": True, "batch.num.messages": 1,
                             "linger.ms": 0, "message.timeout.ms": 30000})
        acks = []
        producer.list_topics(topic, timeout=10)
        for index in range(partition, 300, 6):
            ready.wait(35)
            producer.produce(topic, partition=partition, value=str(index).encode(),
                             on_delivery=lambda error, message: acks.append((error, message.offset())))
            assert producer.flush(35) == 0
        assert acks == [(None, offset) for offset in range(50)], acks

    with ThreadPoolExecutor(max_workers=6) as workers:
        list(workers.map(send, range(6)))

    stats = subprocess.check_output(["psql", "-XAtq", "-d", os.environ["KAFKA_POSTGRES_URL"],
                                     "-v", "ON_ERROR_STOP=1", "-v", f"topic={topic}"],
                                    input="""
      SELECT count(*), sum(n), count(*) FILTER (WHERE partitions > 1)
      FROM (
         SELECT b.object_key, count(*) AS n, count(DISTINCT p.id) AS partitions
           FROM kafka_diskless.batches b JOIN kafka_diskless.root_partitions p ON p.id=b.partition_id
           JOIN kafka_diskless.topics t ON t.id=p.topic_id WHERE t.name=:'topic'
           GROUP BY b.object_key
      ) packs;
    """, text=True)
    objects, batches, shared = map(int, stats.split("|"))
    assert batches == 300 and objects <= batches // 2 and shared > 0, stats

    puts = None
    if trace:
        keys = subprocess.check_output(["psql", "-XAtq", "-d", os.environ["KAFKA_POSTGRES_URL"],
                                        "-v", "ON_ERROR_STOP=1", "-v", f"topic={topic}"],
                                       input="""
            SELECT DISTINCT b.object_key FROM kafka_diskless.batches b
              JOIN kafka_diskless.root_partitions p ON p.id=b.partition_id
              JOIN kafka_diskless.topics t ON t.id=p.topic_id WHERE t.name=:'topic';
        """, text=True).splitlines()
        prefix = f"/{os.environ['KAFKA_AZURE_CONTAINER']}/"
        owner = keys[0].split("/")[0]
        pattern = re.compile(r'"PUT [^ ]*' + re.escape(prefix + owner) + r'/([^ ]+) HTTP/[^ ]+" (\d+)')
        with open(trace, "rb") as log:
            log.seek(cursor)
            observed = pattern.findall(log.read().decode())
        assert all(status == "201" for _, status in observed), observed
        assert Counter(f"{owner}/{file}" for file, _ in observed) == Counter(keys), observed
        puts = len(observed)

    consumer = Consumer({**config, "group.id": topic, "enable.auto.commit": False})
    seen = set()
    try:
        consumer.assign([TopicPartition(topic, i, 0) for i in range(6)])
        deadline = time.monotonic() + 30
        while len(seen) < 300 and time.monotonic() < deadline:
            for message in consumer.consume(100, timeout=1):
                assert message.error() is None, message.error()
                number = int(message.value())
                assert (message.partition(), message.offset()) == (number % 6, number // 6)
                assert number not in seen
                seen.add(number)
        assert seen == set(range(300))
    finally:
        consumer.close()
    print(f"PACKED_OBJECTS records=300 batches={batches} objects={objects} "
          f"cross_partition_objects={shared} azure_puts={puts} fetched={len(seen)}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", type=Path, required=True)
    args = parser.parse_args()
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        endpoint = f"127.0.0.1:{listener.getsockname()[1]}"
    with tempfile.TemporaryDirectory(prefix="kbr-packed-") as directory:
        work = Path(directory)
        # Give each wave of six independent sockets time to reach the same pack.
        os.environ.setdefault("KAFKA_PACK_LINGER_MS", "50")
        broker = start_broker(args.broker.resolve(), work, endpoint, "packing")
        try:
            run(endpoint, f"pack-{uuid.uuid4().hex}")
        finally:
            broker.terminate()
            broker.wait(5)


if __name__ == "__main__":
    main()

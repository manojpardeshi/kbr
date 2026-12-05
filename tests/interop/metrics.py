#!/usr/bin/env python3
"""Compare real Prometheus scrapes around a disposable diskless workload."""
import argparse
import os
from pathlib import Path
import re
import socket
import subprocess
import tempfile
from urllib.request import urlopen
import uuid

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from prometheus_client.parser import text_string_to_metric_families

from librdkafka import start_broker


def scrape(work, attempt):
    log = (work / f"broker-{attempt}.log").read_text()
    address = re.search(r"metrics listening on (127\.0\.0\.1:\d+)", log).group(1)
    with urlopen(f"http://{address}/metrics", timeout=8) as response:
        assert response.status == 200 and "text/plain" in response.headers["Content-Type"]
        families = list(text_string_to_metric_families(response.read().decode()))
    values = {}
    for family in families:
        assert family.type in ("counter", "histogram"), family
        for sample in family.samples:
            assert sample.labels.keys() <= {"api", "operation", "le"}, sample
            values[sample.name, tuple(sorted(sample.labels.items()))] = sample.value
    return values


def sample(scraped, metric, **labels):
    return scraped[metric, tuple(sorted(labels.items()))]


def exercise(bin_dir, work, endpoint):
    topic = f"metrics-{uuid.uuid4().hex}"
    branch = f"{topic}-fork"
    def cli(*args):
        return subprocess.check_output([bin_dir / "kbr", *args], text=True, timeout=60)

    def broker(attempt):
        return start_broker(bin_dir / "kafka-broker", work, endpoint, attempt,
                            extra_args=("--metrics-listen", "127.0.0.1:0"))

    proc = broker("before")
    try:
        before = scrape(work, "before")
        config = {"bootstrap.servers": endpoint}
        admin = AdminClient(config)
        admin.create_topics([NewTopic(topic, 1, 1)])[topic].result(15)
        producer = Producer({**config, "enable.idempotence": False})
        deliveries = []
        producer.produce(topic, b"scrape-test", on_delivery=lambda err, msg: deliveries.append((err, msg.offset())))
        assert producer.flush(15) == 0 and deliveries == [(None, 0)], deliveries
        consumer = Consumer({**config, "group.id": topic, "enable.auto.commit": False})
        try:
            assert consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=10) == (0, 1)
            consumer.assign([TopicPartition(topic, 0, 0)])
            record = consumer.poll(15)
            assert record is not None and record.error() is None
            assert (record.offset(), record.value()) == (0, b"scrape-test")
        finally:
            consumer.close()

        del admin, producer
        cli("branch", "create", branch, "--from", "prod", "--topic", topic)
        cli("branch", "delete", branch)
        cli("retention", "prod", "--topic", topic, "--partition", "0", "--before", "1")
        collected = int(re.fullmatch(r"Collected (\d+) objects\s*", cli("gc", "--min-age-seconds", "0")).group(1))
        assert collected >= 1
        after = scrape(work, "before")
        def delta(name, **labels):
            return sample(after, name, **labels) - sample(before, name, **labels)

        for api in ("produce", "fetch"):
            count = delta("kbr_kafka_requests_total", api=api)
            assert count > 0
            print(f"METRICS requests api={api} delta={count:g}")
        for metric, labels in (
            ("kbr_kafka_request_duration_seconds", {"api": ("produce", "fetch")}),
            ("kbr_blob_operation_duration_seconds", {"operation": ("put", "get_range")}),
            ("kbr_postgres_operation_duration_seconds", {"operation": ("publish", "fetch_refs", "end_offset")}),
        ):
            for key, ops in labels.items():
                for op in ops:
                    dims = {key: op}
                    count = delta(metric + "_count", **dims)
                    elapsed = delta(metric + "_sum", **dims)
                    assert count > 0 and elapsed > 0
                    assert delta(metric + "_bucket", **dims, le="+Inf") == count
                    print(f"METRICS {metric} {key}={op} observations={count:g} elapsed_seconds={elapsed:.9f}")
        expected = {"forks": 1, "branch_deletes": 1, "gc_runs": 1, "gc_objects_deleted": collected}
        for counter, value in expected.items():
            assert delta(f"kbr_catalog_{counter}_total") == value, (counter, value)
        proc.kill()
        proc.wait(5)
        proc = broker("restarted")
        restarted = scrape(work, "restarted")
        for counter in expected:
            key = f"kbr_catalog_{counter}_total"
            assert sample(restarted, key) == sample(after, key)
        assert sample(restarted, "kbr_kafka_requests_total", api="produce") == 0
        print(f"PASS metrics catalog deltas {expected}, durable across broker restart")
    finally:
        proc.kill()
        proc.wait(5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, required=True)
    args = parser.parse_args()
    os.environ["KAFKA_BLOB_CACHE_BYTES"] = "0"  # exercise an actual Blob range GET
    with tempfile.TemporaryDirectory(prefix="kbr-metrics-") as temp:
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            endpoint = f"127.0.0.1:{listener.getsockname()[1]}"
        exercise(args.bin_dir.resolve(), Path(temp), endpoint)

"""Measure idle Fetch requests, LISTEN recovery and packed object reads on two brokers."""
import argparse
import concurrent.futures
import hashlib
import os
import socket
import struct
import subprocess
import threading
import time
import uuid

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic


def exact(sock, size):
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise RuntimeError("broker closed the Fetch connection")
        data.extend(chunk)
    return data


def fetch(endpoint, topic, timeout_ms=0, offset=0, sent=None, *, min_bytes=1):
    # Kafka Fetch v5 includes the log start offset, even in an empty response.
    name = topic.encode()
    request = (struct.pack(">hhih", 1, 5, 179, 0)
               + struct.pack(">iiiibi", -1, timeout_ms, min_bytes, 2**20, 0, 1)
               + struct.pack(">h", len(name)) + name
               + struct.pack(">iiqqi", 1, 0, offset, -1, 2**20))
    host, port = endpoint.rsplit(":", 1)
    with socket.create_connection((host, int(port)), timeout=15) as sock:
        sock.sendall(struct.pack(">i", len(request)) + request)
        if sent:
            sent.wait(8)
        length, = struct.unpack(">i", exact(sock, 4))
        data = exact(sock, length)
    assert struct.unpack_from(">i", data)[0] == 179
    pos = 14 + len(name)
    count, part, error, high, stable, start, aborted = struct.unpack_from(">iihqqqi", data, pos)
    assert (count, part) == (1, 0)
    pos += struct.calcsize(">iihqqqi") + max(0, aborted) * 16
    size, = struct.unpack_from(">i", data, pos)
    records = data[pos + 4:]
    assert len(records) == max(0, size)
    if not error:
        assert stable == high
    return error, start, high, records


def query(sql, **params):
    args = ["psql", "-XAtq", "-d", os.environ["KAFKA_POSTGRES_URL"], "-v", "ON_ERROR_STOP=1"]
    for key, value in params.items():
        args.extend(["-v", f"{key}={value}"])
    return subprocess.check_output(args, input=sql, text=True).strip()


def transactions():
    return int(query("SELECT xact_commit + xact_rollback FROM pg_stat_database WHERE datname=current_database()"))


def reader_activity(application):
    # Each snapshot uses a fresh observer transaction. Any statement on an
    # existing reader backend changes its query_start/state_change even if the
    # backend has returned to idle by the time we sample it.
    rows = query("""SELECT pid, backend_start, query_start, state_change, state,
                        CASE WHEN query = 'LISTEN kbr_' || replace(c.cluster_id::text, '-', '')
                             THEN 'root-listener'
                             WHEN query LIKE 'LISTEN %' THEN 'other-listener'
                             ELSE 'sql' END
                   FROM pg_stat_activity CROSS JOIN kafka_diskless.cluster c
                   WHERE c.singleton AND datname = current_database()
                     AND application_name = :'application' AND backend_type = 'client backend'
                   ORDER BY pid""", application=application)
    sessions = {pid: fields for pid, *fields in (row.split("|") for row in rows.splitlines())}
    kinds = {fields[-1] for fields in sessions.values()}
    assert {"root-listener", "sql"} <= kinds, f"missing tagged reader listener or data sessions: {kinds}"
    assert all(fields[-2] == "idle" for fields in sessions.values()), f"reader backend still active: {sessions}"
    return sessions


def create_topic(endpoint, topic):
    admin = AdminClient({"bootstrap.servers": endpoint})
    admin.create_topics([NewTopic(topic, 1, 1)])[topic].result(10)


def idle_and_wake(reader, writer, kbr, reader_application):
    topic = "wake-" + uuid.uuid4().hex
    create_topic(reader, topic)
    producer = Producer({"bootstrap.servers": writer, "compression.type": "none"})
    producer.list_topics(topic, timeout=5)
    assert fetch(reader, topic) == (0, 0, 0, b"")

    # Exercise both ends of each request, including its timeout and the next
    # request's initial lookup.
    def short_polls():
        for _ in range(12):
            start = time.monotonic()
            assert fetch(reader, topic, 100) == (0, 0, 0, b"")
            assert time.monotonic() - start >= .09

    time.sleep(1.1)  # let database-wide counters from setup reach PostgreSQL
    assert fetch(reader, topic) == (0, 0, 0, b"")
    before = transactions()
    sessions = reader_activity(reader_application) if reader_application else None
    with concurrent.futures.ThreadPoolExecutor(8) as pool:
        for f in [pool.submit(short_polls) for _ in range(8)]:
            f.result()
    if sessions is not None:
        after = reader_activity(reader_application)
        changed = {pid for pid in sessions.keys() | after.keys() if sessions.get(pid) != after.get(pid)}
        assert not changed, f"reader database activity during 96 idle Fetch requests on backends {sorted(changed)}"
    time.sleep(1.1)
    database_transactions = transactions() - before
    if sessions is None:
        # External brokers without a session tag need a quiet, dedicated database.
        assert database_transactions <= 12, f"96 completed idle Fetch requests observed {database_transactions} transactions"

    def publish_and_check(offset, workers, reconnect):
        barrier = threading.Barrier(workers + 1)
        with concurrent.futures.ThreadPoolExecutor(workers) as pool:
            pending = [pool.submit(fetch, reader, topic, 10000, offset, barrier) for _ in range(workers)]
            barrier.wait(8)
            time.sleep(.25)
            assert not any(f.done() for f in pending)
            if reconnect:
                killed = query("""SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                    WHERE datname=current_database() AND query = 'LISTEN kbr_' ||
                        (SELECT replace(cluster_id::text,'-','') FROM kafka_diskless.cluster WHERE singleton)""")
                assert killed.splitlines().count("t") >= 2, killed
            start = time.monotonic()
            errors = []
            producer.produce(topic, value=b"wake-up-marker", partition=0,
                             on_delivery=lambda err, _: errors.append(err))
            assert producer.flush(5) == 0 and errors == [None]
            for f in pending:
                err, _, end, data = f.result(timeout=3)
                assert err == 0 and end == offset + 1 and b"wake-up-marker" in data
            elapsed = time.monotonic() - start
            assert elapsed < 4, "Fetch waited for the 10-second request timeout"
            return elapsed

    elapsed = publish_and_check(0, 40, False)
    recovered = publish_and_check(1, 4, True)
    if kbr:
        assert fetch(reader, topic, offset=2) == (0, 0, 2, b"")
        subprocess.run([kbr, "retention", "prod", "--topic", topic, "--partition", "0", "--before", "2"],
                       check=True)
        deadline = time.monotonic() + 2
        while fetch(reader, topic, offset=2) != (0, 2, 2, b""):
            assert time.monotonic() < deadline, "retention did not update the cached start offset"
        assert fetch(reader, topic)[0] == 1
    measured = (f"reader_sessions_unchanged={len(sessions)} database_wide_transactions={database_transactions}"
                if sessions is not None else f"idle_transactions={database_transactions}")
    print(f"PASS completed_idle_fetches=96 {measured} waiters=40 "
          f"cross_broker_wake_seconds={elapsed:.3f} relisten_wake_seconds={recovered:.3f}", flush=True)


def packed_reads(reader, writer, comparison_reader=None):
    topic = "read-pack-" + uuid.uuid4().hex
    create_topic(writer, topic)
    workers, per_worker = 8, 40
    barrier = threading.Barrier(workers)

    def write(producer_id):
        producer = Producer({"bootstrap.servers": writer, "batch.num.messages": 1,
                             "enable.idempotence": True, "compression.type": "none", "linger.ms": 0})
        producer.list_topics(topic, timeout=8)
        barrier.wait(10)
        errors = []
        for n in range(per_worker):
            producer.produce(topic, partition=0, value=f"batch-{producer_id}-{n}".encode(),
                             on_delivery=lambda err, _: errors.append(err))
        assert producer.flush(30) == 0 and errors == [None] * per_worker

    with concurrent.futures.ThreadPoolExecutor(workers) as pool:
        list(pool.map(write, range(workers)))
    objects = query("""SELECT b.object_key, count(*) FROM kafka_diskless.batches b
        JOIN kafka_diskless.root_partitions p ON p.id=b.partition_id JOIN kafka_diskless.topics t ON p.topic_id=t.id
        WHERE t.name=:'topic' GROUP BY b.object_key""", topic=topic)
    counts = {line.split("|")[0]: int(line.split("|")[1]) for line in objects.splitlines()}
    total = workers * per_worker
    assert sum(counts.values()) == total and len(counts) < total // 2
    trace = os.environ.get("KAFKA_BRANCH_AZURITE_LOG")

    def read_all(endpoint, source, expected_digest=None):
        begin = os.path.getsize(trace) if trace else None
        before = time.monotonic()
        offset = 0
        checksum = hashlib.sha256()
        while offset < total:
            # The warm reader has 320 cached batch ranges. A capped nonempty
            # prefix must advance the client even when min_bytes exceeds it.
            check_cap = source == "cached-reader" and offset == 0 and comparison_reader is None
            if check_cap:
                error, start, end, records = fetch(endpoint, topic, timeout_ms=30_000, min_bytes=2**20)
            else:
                error, start, end, records = fetch(endpoint, topic, offset=offset)
            assert (error, start, end) == (0, 0, total) and records
            pos = 0
            while pos < len(records):
                base, length = struct.unpack_from(">qi", records, pos)
                assert base == offset and length >= 49
                pos += 12 + length
                offset += 1
            assert pos == len(records) and offset <= total
            if check_cap:
                assert 0 < offset < total, (offset, total)
            checksum.update(records)
        elapsed_ms = 1000 * (time.monotonic() - before)
        digest = checksum.digest()
        if expected_digest is not None:
            assert digest == expected_digest, f"record bytes differ on {source}"
        print(f"fetch={source} fetch_ms={elapsed_ms:.2f}", flush=True)
        if trace:
            with open(trace, "rb") as log:
                log.seek(begin)
                lines = log.read().splitlines()
            keys = [key.encode() for key in counts]
            return digest, sum(b'"GET ' in line and any(key in line for key in keys) for line in lines)
        return digest, None

    digest, uploaded = read_all(writer, "writing-broker")
    _, cold = read_all(reader, "cold-reader", digest)
    _, warm = read_all(reader, "cached-reader", digest)
    if comparison_reader:
        _, comparison = read_all(comparison_reader, "comparison-cold-reader", digest)
        if trace:
            assert comparison == len(counts), (comparison, len(counts))
    if trace:
        assert (uploaded, cold, warm) == (0, len(counts), 0), (uploaded, cold, warm, len(counts))
    print(f"PASS batches={total} packed_objects={len(counts)} after_upload_gets={uploaded} "
          f"cold_reader_gets={cold} repeat_reader_gets={warm}", flush=True)


def deleted_branch(child, topic, branch, kbr):
    assert fetch(child, topic) == (0, 0, 0, b"")
    barrier = threading.Barrier(2)
    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        blocked = pool.submit(fetch, child, topic, 10000, 0, barrier)
        barrier.wait(8)
        time.sleep(.25)
        assert not blocked.done()
        subprocess.run([kbr, "branch", "delete", branch], check=True)
        assert blocked.result(timeout=2)[0] != 0
    assert fetch(child, topic)[0] != 0
    print("PASS deleted_branch_woke_cached_fetch", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reader")
    parser.add_argument("writer", help="separate broker process serving the same root catalog")
    parser.add_argument("--packed-only", action="store_true", help="run only the packed-object read benchmark")
    parser.add_argument("--compare-reader", help="also fetch the same bytes from another fresh reader")
    parser.add_argument("--reader-application", help="PostgreSQL application_name used only by the reader process")
    parser.add_argument("--kbr", help="exercise catalog retention")
    parser.add_argument("--delete-branch", nargs=3, metavar=("ENDPOINT", "TOPIC", "BRANCH"))
    args = parser.parse_args()
    if not args.packed_only:
        idle_and_wake(args.reader, args.writer, args.kbr, args.reader_application)
    packed_reads(args.reader, args.writer, args.compare_reader)
    if args.delete_branch:
        deleted_branch(*args.delete_branch, args.kbr)

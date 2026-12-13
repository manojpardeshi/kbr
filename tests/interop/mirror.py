#!/usr/bin/env python3
"""Exercise mirror recovery and writable forks against a stock Apache Kafka source."""
import argparse
from contextlib import contextmanager
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import select
import signal
import socket
import socketserver
import subprocess
import tempfile
import threading
import time
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener
import uuid

import confluent_kafka as kafka
from confluent_kafka.admin import (
    AclBinding, AclOperation, AclPermissionType, AdminClient, NewTopic, ResourcePatternType, ResourceType,
)

from librdkafka import start_broker


TIMEOUT = 30
PARTITIONS = (0, 1)
SOURCE_START = 3
LOG_START = 4
PREFIX_END = 8
FORK_END = 16
SEEDER_USERNAME = "KBR_MIRROR_SEEDER_USERNAME"
SEEDER_PASSWORD = "KBR_MIRROR_SEEDER_PASSWORD"
MIRROR_USERNAME = "KBR_MIRROR_SASL_USERNAME"
MIRROR_PASSWORD = "KBR_MIRROR_SASL_PASSWORD"


def until(check, description):
    deadline = time.monotonic() + TIMEOUT
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(0.05)
    raise RuntimeError(f"Timed out waiting for {description}")


def config(endpoint, auth=None):
    return {"bootstrap.servers": endpoint, "allow.auto.create.topics": False, **(auth or {})}


def source_auth(parser, username_variable, password_variable):
    username, password = os.getenv(username_variable), os.getenv(password_variable)
    if username is None and password is None:
        return None
    if not username or not password:
        parser.error(f"set both {username_variable} and {password_variable}")
    return {
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": "PLAIN",
        "sasl.username": username,
        "sasl.password": password,
    }


def allow_mirror_reads(admin, topic, auth):
    if auth is None:
        return
    principal = f"User:{auth['sasl.username']}"
    acls = [
        AclBinding(ResourceType.TOPIC, topic, ResourcePatternType.LITERAL,
                   principal, "*", operation, AclPermissionType.ALLOW)
        for operation in (AclOperation.READ, AclOperation.DESCRIBE, AclOperation.DESCRIBE_CONFIGS)
    ]
    for future in admin.create_acls(acls, request_timeout=TIMEOUT).values():
        future.result(TIMEOUT)


def create(admin, topic):
    [future] = admin.create_topics(
        [NewTopic(topic, len(PARTITIONS), 1, config={"cleanup.policy": "delete"})],
        request_timeout=TIMEOUT,
    ).values()
    future.result(TIMEOUT)


def delete_before(admin, topic, offset):
    [future] = admin.delete_records([kafka.TopicPartition(topic, 0, offset)]).values()
    assert future.result(TIMEOUT).low_watermark == offset


def send(endpoint, topic, records, *, auth=None):
    producer = kafka.Producer({
        **config(endpoint, auth),
        "enable.idempotence": False,
        "compression.codec": "gzip",
        "batch.num.messages": 2,
        "linger.ms": 100,
        "max.in.flight.requests.per.connection": 1,
        "message.timeout.ms": 10000,
    })
    assert producer.list_topics(topic=topic, timeout=TIMEOUT).topics[topic].error is None
    results = []
    for start in range(0, len(records), 2):
        for partition, offset, timestamp, key, value, headers in records[start:start + 2]:
            def delivered(error, message, expected=(partition, offset)):
                results.append((expected, error, message.partition(), message.offset()))

            producer.produce(topic, partition=partition, timestamp=timestamp, key=key, value=value,
                             headers=headers, on_delivery=delivered)
        assert producer.flush(TIMEOUT) == 0
    assert len(results) == len(records), results
    for expected, error, partition, offset in results:
        assert error is None and (partition, offset) == expected, (expected, error, partition, offset)


def fixture(partition, start, end, label, epoch):
    return [
        (
            partition, offset, epoch - (offset % 3) * 1000,
            None if offset % 4 == 0 else f"{label}-key-{partition}-{offset}".encode(),
            None if offset % 4 == 1 else f"{label}-value-{partition}-{offset}".encode(),
            [("fixture", label.encode()), ("fixture", None), ("binary", b"\x00\xff"),
             ("empty", b"")],
        )
        for offset in range(start, end)
    ]


def consumer_for(endpoint, auth):
    return kafka.Consumer({
        **config(endpoint, auth),
        "group.id": f"mirror-proof-{uuid.uuid4().hex}",
        "enable.auto.commit": False,
        "enable.partition.eof": True,
        "auto.offset.reset": "error",
        "isolation.level": "read_uncommitted",
    })


def fetch_bounds(consumer, topic):
    return [
        consumer.get_watermark_offsets(kafka.TopicPartition(topic, partition), timeout=TIMEOUT)
        for partition in PARTITIONS
    ]


def bounds(endpoint, topic, *, auth=None):
    consumer = consumer_for(endpoint, auth)
    try:
        return fetch_bounds(consumer, topic)
    finally:
        consumer.close()


def read(endpoint, topic, expected_bounds, *, auth=None):
    actual = {partition: [] for partition in PARTITIONS}
    eof = set()
    consumer = consumer_for(endpoint, auth)
    try:
        observed = fetch_bounds(consumer, topic)
        assert observed == expected_bounds, (endpoint, observed, expected_bounds)
        consumer.assign([
            kafka.TopicPartition(topic, partition, start)
            for partition, (start, _) in zip(PARTITIONS, expected_bounds)
        ])
        deadline = time.monotonic() + TIMEOUT
        while len(eof) < len(PARTITIONS) and time.monotonic() < deadline:
            message = consumer.poll(0.25)
            if message is None:
                continue
            partition = message.partition()
            if message.error() is not None:
                assert message.error().code() == kafka.KafkaError._PARTITION_EOF, message.error()
                assert message.offset() == expected_bounds[partition][1], message.offset()
                eof.add(partition)
                continue
            assert message.topic() == topic and partition not in eof
            timestamp_type, timestamp = message.timestamp()
            assert timestamp_type == kafka.TIMESTAMP_CREATE_TIME, message.timestamp()
            actual[partition].append(
                (partition, message.offset(), timestamp, message.key(), message.value(), message.headers())
            )
        assert eof == set(PARTITIONS), (endpoint, actual, eof)
        return [record for partition in PARTITIONS for record in actual[partition]]
    finally:
        consumer.close()


class Catalog:
    ROOT_FROM = """
        FROM kafka_diskless.root_partitions p JOIN kafka_diskless.topics t ON t.id=p.topic_id
        WHERE t.name=:'topic'
    """

    def __init__(self, topic):
        self.args = [
            "psql", "-XAtq", "-d", os.environ["KAFKA_POSTGRES_URL"],
            "-v", "ON_ERROR_STOP=1", "-v", f"topic={topic}",
        ]

    def query(self, sql, *, branch=None):
        args = self.args if branch is None else [*self.args, "-v", f"branch={branch}"]
        return subprocess.check_output(args, input=sql, text=True, timeout=TIMEOUT).strip()

    def heads(self):
        rows = self.query("SELECT p.start_offset,p.next_offset " + self.ROOT_FROM +
                          " ORDER BY p.partition_index;")
        return [tuple(map(int, row.split("|"))) for row in rows.splitlines()]

    def manifests(self):
        return self.query("""
            SELECT p.partition_index,b.base_offset,b.record_count,b.object_key,encode(b.digest,'hex')
              FROM kafka_diskless.batches b
              JOIN kafka_diskless.root_partitions p ON p.id=b.partition_id
              JOIN kafka_diskless.topics t ON t.id=p.topic_id
             WHERE t.name=:'topic' ORDER BY p.partition_index,b.base_offset;
        """)

    def branch_partitions(self, branch):
        return self.query("""
            SELECT p.partition_index,p.start_offset,p.fork_offset,p.next_offset,count(b.base_offset)
              FROM kafka_diskless.branch_partitions p
              JOIN kafka_diskless.branch_topics t ON t.topic_id=p.topic_id
              JOIN kafka_diskless.branches c ON c.cluster_id=t.cluster_id
              JOIN kafka_diskless.topics root ON root.id=t.parent_topic_id
              LEFT JOIN kafka_diskless.branch_batches b ON b.partition_id=p.id
             WHERE c.name=:'branch' AND root.name=:'topic' GROUP BY p.id ORDER BY p.partition_index;
        """, branch=branch)

    @contextmanager
    def timeout_once_during_publication(self):
        # nextval survives rollback. Cancel the first matching manifest insert;
        # subsequent inserts succeed, including a retry in the same process.
        schema = f"mirror_proof_{uuid.uuid4().hex}"
        self.query(f"""
            CREATE SCHEMA {schema};
            CREATE SEQUENCE {schema}.calls;
            CREATE FUNCTION {schema}.timeout_once() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF EXISTS (SELECT FROM kafka_diskless.root_partitions p
                           JOIN kafka_diskless.topics t ON t.id=p.topic_id
                           WHERE p.id=NEW.partition_id AND t.name=TG_ARGV[0])
                   AND nextval('{schema}.calls') = 1 THEN
                    RAISE EXCEPTION 'mirror proof: statement timeout' USING ERRCODE = '57014';
                END IF;
                RETURN NEW;
            END $$;
            CREATE TRIGGER {schema} BEFORE INSERT ON kafka_diskless.batches
                FOR EACH ROW EXECUTE FUNCTION {schema}.timeout_once(:'topic');
        """)
        try:
            yield lambda: int(self.query(f"SELECT last_value FROM {schema}.calls;"))
        finally:
            self.query(f"DROP TRIGGER {schema} ON kafka_diskless.batches; DROP SCHEMA {schema} CASCADE;")

    @contextmanager
    def block_publication(self, work, partition):
        log = work / "catalog-lock.log"
        with log.open("w") as output, subprocess.Popen(
            self.args, stdin=subprocess.PIPE, stdout=output, stderr=subprocess.STDOUT, text=True,
        ) as transaction:
            try:
                transaction.stdin.write(
                    "BEGIN; SELECT p.id " + self.ROOT_FROM +
                    f" AND p.partition_index={partition:d} FOR UPDATE OF p; SELECT pg_backend_pid();\n"
                )
                transaction.stdin.flush()

                def locked():
                    assert transaction.poll() is None, log.read_text()
                    return len(log.read_text().splitlines()) == 2

                until(locked, f"partition {partition} catalog lock")
                blocker = int(log.read_text().splitlines()[1])
                # A later waiter can queue behind the publisher rather than the
                # original lock holder. Count each session in the chain once.
                yield lambda: int(self.query(f"""
                    WITH RECURSIVE blocked(pid) AS (
                        SELECT {blocker} UNION SELECT a.pid FROM pg_stat_activity a
                        JOIN blocked b ON b.pid=ANY(pg_blocking_pids(a.pid))
                    ) SELECT count(*)-1 FROM blocked;
                """))
            finally:
                transaction.stdin.write("ROLLBACK;\n\\q\n")
                transaction.stdin.flush()
                assert transaction.wait(TIMEOUT) == 0, log.read_text()


def launch(command, work, name, env):
    with (work / f"{name}.log").open("wb") as output:
        return subprocess.Popen(command, cwd=work, env=env, stdout=output, stderr=subprocess.STDOUT)


def stop(process):
    if process.poll() is None:
        process.kill()
        process.wait(TIMEOUT)


def wait_heads(catalog, process, expected):
    def reached():
        assert process.poll() is None, f"Mirror process exited with {process.returncode}"
        return catalog.heads() == expected

    until(reached, f"durable mirror heads {expected}")


def check_tail_retention(binary, source, admin, root_addr, work, env, processes, seeder_auth, mirror_auth, epoch):
    topic = f"retired-tail-{uuid.uuid4().hex[:12]}"
    create(admin, topic)
    allow_mirror_reads(admin, topic, mirror_auth)
    send(source, topic, fixture(0, 0, 4, "tail", epoch), auth=seeder_auth)
    delete_before(admin, topic, 2)
    catalog = Catalog(topic)
    command = [binary, "mirror", "--source", source, "--topic", topic]
    initial = launch(command, work, "retired-tail-seed", env)
    processes.append(initial)
    wait_heads(catalog, initial, [(2, 4), (0, 0)])
    stop(initial)
    # This relation is first read by the resume-time tail lookup, after Kafka
    # ListOffsets and catalog cursor validation. Wait for that exact query.
    with subprocess.Popen(catalog.args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as lock:
        try:
            lock.stdin.write("BEGIN; LOCK kafka_diskless.batches IN ACCESS EXCLUSIVE MODE; SELECT pg_backend_pid();\n")
            lock.stdin.flush()
            assert select.select([lock.stdout], [], [], TIMEOUT)[0], "timed out acquiring the tail lookup lock"
            locker = int(lock.stdout.readline())
            worker = launch(command, work, "retired-tail", env)
            processes.append(worker)

            def tail_is_blocked():
                assert worker.poll() is None, (work / "retired-tail.log").read_text()
                return catalog.query(f"""
                    SELECT EXISTS (SELECT FROM pg_stat_activity
                        WHERE {locker}=ANY(pg_blocking_pids(pid)) AND query LIKE '%b.source_leader_epoch%');
                """) == "t"

            until(tail_is_blocked, "resume digest lookup after source bounds were sampled")
            delete_before(admin, topic, 4)  # The committed [2,4) batch disappears; 4 is still readable.
            assert bounds(source, topic, auth=seeder_auth)[0] == (4, 4)
        finally:
            lock.communicate("ROLLBACK;\n", timeout=TIMEOUT)
            assert lock.returncode == 0
    send(source, topic, fixture(0, 4, 6, "tail", epoch), auth=seeder_auth)
    wait_heads(catalog, worker, [(2, 6), (0, 0)])
    assert read(root_addr, topic, [(2, 6), (0, 0)]) == fixture(0, 2, 6, "tail", epoch)
    stop(worker)
    print("MIRROR_TAIL_RETENTION previous_base=2 resumed_at=4 verified_end=6", flush=True)


def check_rejects_write(endpoint, topic, expected_error, *, auth=None):
    producer = kafka.Producer({**config(endpoint, auth), "enable.idempotence": False, "message.timeout.ms": 6000})
    result = []
    producer.produce(topic, partition=0, value=b"must be rejected",
                     on_delivery=lambda error, _: result.append(error))
    assert producer.flush(8) == 0
    assert len(result) == 1 and result[0] is not None, result
    assert result[0].code() == expected_error, result


def available_endpoint():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{listener.getsockname()[1]}"


def blob_marker(trace, label):
    """Return byte boundaries of a positively observed request in Azurite's log."""
    token = f"mirror-fork-{label}-{uuid.uuid4().hex}"
    endpoint = os.getenv("KAFKA_AZURE_ENDPOINT", "http://127.0.0.1:10000/devstoreaccount1").rstrip("/")
    request = Request(f"{endpoint}/{os.environ['KAFKA_AZURE_CONTAINER']}/{token}", method="HEAD")
    with trace.open("rb") as stream:
        start = stream.seek(0, 2)
        try:
            with build_opener(ProxyHandler({})).open(request, timeout=10):
                pass
        except HTTPError as error:
            if error.code not in (400, 403, 404):
                raise
            error.close()
        deadline = time.monotonic() + TIMEOUT
        while time.monotonic() < deadline:
            stream.seek(start)
            for line in iter(stream.readline, b""):
                if not line.endswith(b"\n"):
                    break
                end = stream.tell()
                if b'"HEAD ' in line and token.encode() in line:
                    return start, end
                start = end
            time.sleep(0.02)
    raise RuntimeError(f"missing {label} marker in {trace}")


@contextmanager
def drop_first_bootstrap(source):
    # Drop the first real connection during SASL/Metadata, then forward
    # subsequent bootstrap traffic. Kafka still advertises its real leaders.
    host, port = source.split(",")[0].rsplit(":", 1)
    dropped = threading.Event()

    class Handler(socketserver.BaseRequestHandler):
        def handle(self):
            if not dropped.is_set():
                dropped.set()
                return
            with socket.create_connection((host.strip("[]"), int(port)), TIMEOUT) as upstream:
                peers = {self.request: upstream, upstream: self.request}
                try:
                    while True:
                        for peer in select.select(list(peers), [], [], TIMEOUT)[0]:
                            data = peer.recv(65536)
                            if not data:
                                return
                            peers[peer].sendall(data)
                except (ConnectionError, TimeoutError):
                    return

    with socketserver.ThreadingTCPServer(("127.0.0.1", 0), Handler) as proxy:
        proxy.daemon_threads = True
        thread = threading.Thread(target=proxy.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"127.0.0.1:{proxy.server_address[1]}", dropped
        finally:
            proxy.shutdown()
            thread.join(TIMEOUT)


def test_mirror(source, binary, kbr, trace, work, seeder_auth, mirror_auth):
    topic = f"mirror-{uuid.uuid4().hex[:12]}"
    forks = [(f"{topic}-replay", "replay-after-fork"), (f"{topic}-debug", "debug-after-fork")]
    epoch = int(time.time() * 1000) - 60_000
    catalog = Catalog(topic)
    admin = AdminClient(config(source, seeder_auth))
    root_addr = available_endpoint()
    mirror_command = [binary, "mirror", "--source", source, "--topic", topic]
    mirror_env = {key: value for key, value in os.environ.items() if key not in (SEEDER_USERNAME, SEEDER_PASSWORD)}
    processes = []

    try:
        initial_trace = trace.read_bytes()
        create(admin, topic)
        allow_mirror_reads(admin, topic, mirror_auth)
        # Produce gzip batches [0,2) and [2,4), then retain only the suffix
        # at offset 3 of the second batch. The mirror must start at 4.
        send(source, topic, fixture(0, 0, LOG_START, "source", epoch), auth=seeder_auth)
        delete_before(admin, topic, SOURCE_START)
        empty_heads = [(LOG_START, LOG_START), (0, 0)]
        assert bounds(source, topic, auth=seeder_auth) == [(SOURCE_START, LOG_START), (0, 0)]
        if mirror_auth is not None:
            check_rejects_write(source, topic, kafka.KafkaError.TOPIC_AUTHORIZATION_FAILED, auth=mirror_auth)
            assert bounds(source, topic, auth=seeder_auth) == [(SOURCE_START, LOG_START), (0, 0)]
        root = start_broker(binary, work, root_addr, "mirror-root")
        processes.append(root)
        check_tail_retention(binary, source, admin, root_addr, work, mirror_env, processes,
                             seeder_auth, mirror_auth, epoch)

        # Initialize empty catalog rows so the fixture can lock one partition before importing data.
        with drop_first_bootstrap(source) as (bootstrap, dropped):
            initialize = launch([binary, "mirror", "--source", bootstrap, "--topic", topic],
                                work, "mirror-empty-catalog", mirror_env)
            processes.append(initialize)
            wait_heads(catalog, initialize, empty_heads)
            assert dropped.is_set()
            competitor = launch(mirror_command, work, "mirror-competitor", mirror_env)
            processes.append(competitor)
            assert competitor.wait(TIMEOUT) != 0
            diagnostic = (work / "mirror-competitor.log").read_text().lower()
            assert topic in diagnostic and "lock" in diagnostic, diagnostic
            # An aligned, nonempty start must retain its full first batch.
            # Bootstrap another topic while the first worker owns its lock.
            aligned = f"{topic}-aligned"
            create(admin, aligned)
            allow_mirror_reads(admin, aligned, mirror_auth)
            send(source, aligned, fixture(0, 0, 4, "aligned", epoch), auth=seeder_auth)
            delete_before(admin, aligned, 2)
            other = launch([binary, "mirror", "--source", source, "--topic", aligned],
                           work, "mirror-aligned", mirror_env)
            processes.append(other)
            aligned_catalog = Catalog(aligned)
            wait_heads(aligned_catalog, other, [(2, 4), (0, 0)])
            assert read(root_addr, aligned, [(2, 4), (0, 0)]) == fixture(0, 2, 4, "aligned", epoch)
            assert initialize.poll() is None
            stop(initialize)
        print(f"MIRROR_BOOTSTRAP source_start={SOURCE_START} catalog_start={LOG_START} "
              "aligned_start=2 empty_partition_start=0 bootstrap_disconnect=recovered competing_worker=rejected", flush=True)

        send(source, topic, fixture(0, LOG_START, PREFIX_END, "source", epoch), auth=seeder_auth)
        bootstrap_bounds = [(SOURCE_START, PREFIX_END), (0, 2)]
        prefix = [(LOG_START, PREFIX_END), (0, 0)]
        with catalog.block_publication(work, 1) as writer_is_blocked:
            first = launch(mirror_command, work, "mirror-first-bootstrap", mirror_env)
            processes.append(first)
            wait_heads(catalog, first, prefix)
            # Make partition 1 available only after partition 0 has committed.
            # An all-partition atomic pack cannot partially commit behind a lock.
            send(source, topic, fixture(1, 0, 2, "source", epoch), auth=seeder_auth)
            assert bounds(source, topic, auth=seeder_auth) == bootstrap_bounds
            until(writer_is_blocked, "partition 1 bootstrap publication blocked before its first commit")
            assert catalog.heads() == prefix, catalog.heads()
            # The first worker is blocked with uncommitted data on partition 1.
            # The second worker can still publish independently before the cutoff.
            aligned_prefix = [(2, 4), (0, 2)]
            send(source, aligned, fixture(1, 0, 2, "aligned", epoch), auth=seeder_auth)
            wait_heads(aligned_catalog, other, aligned_prefix)
            assert writer_is_blocked() and catalog.heads() == prefix
            cutoff = catalog.query("""
                SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"');
            """)
            # epoch is the maximum producer timestamp in every source fixture.
            assert epoch < datetime.fromisoformat(cutoff.replace("Z", "+00:00")).timestamp() * 1000
            first.kill()
            assert first.wait(TIMEOUT) == -signal.SIGKILL

        assert catalog.heads() == prefix
        prefix_manifests = set(catalog.manifests().splitlines())
        assert prefix_manifests and all(row.startswith("0|") for row in prefix_manifests)
        if mirror_auth is not None:
            print(f"MIRROR_SOURCE_ACL principal={mirror_auth['sasl.username']} "
                  "read=allowed produce=TOPIC_AUTHORIZATION_FAILED", flush=True)
        send(source, topic, fixture(0, PREFIX_END, FORK_END, "source", epoch), auth=seeder_auth)
        send(source, topic, fixture(1, 2, 6, "source", epoch), auth=seeder_auth)
        fork_bounds = [(LOG_START, FORK_END), (0, 6)]
        with catalog.timeout_once_during_publication() as publication_calls:
            resumed = launch(mirror_command, work, "mirror-resumed", mirror_env)
            processes.append(resumed)
            wait_heads(catalog, resumed, fork_bounds)
            assert publication_calls() > 1, "expected the timed-out publication to retry"
        # Both workers are running. Advance the second topic beyond the same
        # cutoff before creating the branch, including its other partition.
        aligned_followed = [(2, 6), (0, 4)]
        aligned_later = fixture(0, 4, 6, "aligned", epoch) + fixture(1, 2, 4, "aligned", epoch)
        send(source, aligned, aligned_later, auth=seeder_auth)
        wait_heads(aligned_catalog, other, aligned_followed)
        inherited = fixture(0, LOG_START, FORK_END, "source", epoch) + fixture(1, 0, 6, "source", epoch)
        # librdkafka's reference consumer uses a group coordinator even with manual
        # assignment. Read snapshots as the seeder so the mirror needs only topic ACLs.
        source_fork_bounds = [(SOURCE_START, FORK_END), (0, 6)]
        skipped = fixture(0, SOURCE_START, LOG_START, "source", epoch)
        assert read(source, topic, source_fork_bounds, auth=seeder_auth) == skipped + inherited
        assert read(root_addr, topic, fork_bounds) == inherited
        root_manifests = catalog.manifests()
        assert prefix_manifests <= set(root_manifests.splitlines())
        object_partitions = {}
        for row in root_manifests.splitlines():
            partition, _, _, key, _ = row.split("|")
            object_partitions.setdefault(key, set()).add(int(partition))
        assert set(PARTITIONS) in object_partitions.values(), object_partitions
        print(f"MIRROR_PACK objects={len(object_partitions)} batches={len(root_manifests.splitlines())} "
              "cross_partition=true publication_timeout=recovered", flush=True)
        for partition, (start, end) in enumerate(fork_bounds):
            cursor = start
            for row in root_manifests.splitlines():
                index, base, count, _, _ = row.split("|")
                if int(index) == partition:
                    assert int(base) == cursor, row
                    cursor += int(count)
            assert cursor == end, (partition, cursor, end)
        check_rejects_write(root_addr, topic, kafka.KafkaError.POLICY_VIOLATION)
        assert catalog.heads() == fork_bounds and catalog.manifests() == root_manifests
        print(f"MIRROR_RECOVERY topic={topic} bootstrap_source={bootstrap_bounds} "
              f"killed_heads={prefix} recovered_heads={fork_bounds} "
              f"matched_records={len(inherited)} root_produce=POLICY_VIOLATION", flush=True)

        # Keep the mirror polling the quiescent source during the access-log measurement.
        assert resumed.poll() is None
        before = trace.read_bytes()
        assert before.startswith(initial_trace), "Azurite access log rotated during the run"
        access = before[len(initial_trace):]
        assert b'"PUT ' in access and b'"GET ' in access, "Azurite did not log this run's PUT and GET"
        for branch, _ in forks:
            assert catalog.branch_partitions(branch) == ""
            command = [kbr, "branch", "create", branch, "--from", "prod", "--topic", topic]
            print(subprocess.check_output(command, text=True, timeout=TIMEOUT).strip(), flush=True)
        after = trace.read_bytes()
        assert resumed.poll() is None
        (work / "trace-before.log").write_bytes(before)
        (work / "trace-after.log").write_bytes(after)
        assert before == after, f"Azurite access log changed by {len(after) - len(before)} bytes"
        assert catalog.manifests() == root_manifests
        pristine_fork = [
            f"{partition}|{start}|{end}|{end}|0"
            for partition, (start, end) in enumerate(fork_bounds)
        ]
        for branch, _ in forks:
            assert catalog.branch_partitions(branch).splitlines() == pristine_fork
        print(f"MIRROR_FORK count={len(forks)} payload_requests=0 child_manifest_rows=0 "
              f"access_log_bytes={len(before)} sha256={hashlib.sha256(before).hexdigest()}", flush=True)

        children = []
        for branch, label in forks:
            child_addr = available_endpoint()
            child = start_broker(binary, work, child_addr, branch, branch=branch)
            processes.append(child)
            assert read(child_addr, topic, fork_bounds) == inherited
            suffix = fixture(0, FORK_END, FORK_END + 1, label, epoch)
            send(child_addr, topic, suffix)
            children.append((branch, child_addr, suffix))
        upstream = fixture(0, FORK_END, FORK_END + 2, "source-after-fork", epoch)
        assert bounds(source, topic, auth=seeder_auth) == source_fork_bounds
        assert bounds(root_addr, topic) == fork_bounds
        historical = f"{topic}-historical"
        # The publisher uploads before locking partition 0. Queue the historical
        # fork behind that publication so it must use the earlier cutoff even as
        # the head advances. With the upload already logged, every request in
        # the remaining window would violate the zero-request assertion.
        with catalog.block_publication(work, 0) as waiters:
            proof_start, upload_start = blob_marker(trace, "before-upload")
            send(source, topic, upstream, auth=seeder_auth)
            until(waiters, "mirror publication before the historical fork")
            until(lambda: b'"PUT ' in trace.read_bytes()[upload_start:], "source publication in the Blob log")
            _, window_start = blob_marker(trace, "before")
            command = [kbr, "branch", "create", historical, "--from", "prod",
                       "--topic", topic, "--topic", aligned, "--at", cutoff]
            cli = launch(command, work, "historical-fork", os.environ)
            processes.append(cli)
            until(lambda: waiters() >= 2, "mirror publisher and historical fork waiting together")
        assert cli.wait(TIMEOUT) == 0, (work / "historical-fork.log").read_text()
        window_end, marker_end = blob_marker(trace, "after")
        access = trace.read_bytes()
        (work / "trace-historical.log").write_bytes(access[proof_start:marker_end])
        assert window_start == window_end, access[window_start:window_end]
        assert catalog.branch_partitions(historical).splitlines() == [
            f"0|{LOG_START}|{PREFIX_END}|{PREFIX_END}|0", "1|0|0|0|0",
        ]
        assert aligned_catalog.branch_partitions(historical).splitlines() == [
            "0|2|4|4|0", "1|0|2|2|0",
        ]
        followed = [(LOG_START, FORK_END + 2), (0, 6)]
        wait_heads(catalog, resumed, followed)
        split = FORK_END - LOG_START
        expected_followed = inherited[:split] + upstream + inherited[split:]
        source_followed = [(SOURCE_START, FORK_END + 2), (0, 6)]
        assert read(source, topic, source_followed, auth=seeder_auth) == skipped + expected_followed
        assert read(root_addr, topic, followed) == expected_followed
        for branch, child_addr, suffix in children:
            assert read(child_addr, topic, [(LOG_START, FORK_END + 1), (0, 6)]) == (
                inherited[:split] + suffix + inherited[split:]
            )
            assert catalog.branch_partitions(branch).splitlines() == [
                f"0|{LOG_START}|{FORK_END}|{FORK_END + 1}|1",
                "1|0|6|6|0",
            ]
        print(f"MIRROR_ISOLATION offset={FORK_END} root=source-after-fork "
              "children=replay-after-fork,debug-after-fork "
              f"root_end={FORK_END + 2} child_end={FORK_END + 1}", flush=True)

        historical_addr = available_endpoint()
        child = start_broker(binary, work, historical_addr, historical, branch=historical)
        processes.append(child)
        history = fixture(0, LOG_START, PREFIX_END, "source", epoch)
        assert read(historical_addr, topic, prefix) == history
        suffixes = fixture(0, PREFIX_END, PREFIX_END + 1, "historical", epoch) + fixture(1, 0, 1, "historical", epoch)
        send(historical_addr, topic, suffixes)
        aligned_p0 = fixture(0, 2, 4, "aligned", epoch)
        aligned_p1 = fixture(1, 0, 2, "aligned", epoch)
        assert read(historical_addr, aligned, aligned_prefix) == aligned_p0 + aligned_p1
        aligned_writes = fixture(0, 4, 5, "child-aligned", epoch) + fixture(1, 2, 3, "child-aligned", epoch)
        send(historical_addr, aligned, aligned_writes)
        stop(child)
        restarted = start_broker(binary, work, historical_addr, "historical-restart", branch=historical)
        processes.append(restarted)
        assert read(historical_addr, topic, [(LOG_START, PREFIX_END + 1), (0, 1)]) == history + suffixes
        assert read(historical_addr, aligned, [(2, 5), (0, 3)]) == (
            aligned_p0 + aligned_writes[:1] + aligned_p1 + aligned_writes[1:]
        )
        assert read(root_addr, topic, followed) == expected_followed
        aligned_expected = fixture(0, 2, 6, "aligned", epoch) + fixture(1, 0, 4, "aligned", epoch)
        assert read(source, aligned, aligned_followed, auth=seeder_auth) == aligned_expected
        assert read(root_addr, aligned, aligned_followed) == aligned_expected
        assert other.poll() is None
        print(f"MIRROR_HISTORICAL cutoff={cutoff} fork_ends={PREFIX_END},0 root_ends={FORK_END + 2},6 "
              "topics=2 aligned_fork_ends=4,2 aligned_root_ends=6,4 "
              "payload_requests=0 child_manifest_rows_at_fork=0 restarted=true", flush=True)

        stop(resumed)
        followed_manifests = catalog.manifests()

        def expect_refusal(name, reason):
            attempt = launch(mirror_command, work, name, mirror_env)
            processes.append(attempt)
            assert attempt.wait(TIMEOUT) != 0, name
            diagnostic = (work / f"{name}.log").read_text().strip()
            assert reason in diagnostic, diagnostic
            assert catalog.heads() == followed and catalog.manifests() == followed_manifests
            print(f"{name}: {diagnostic}", flush=True)

        retention_end = FORK_END + 6
        send(source, topic, fixture(0, FORK_END + 2, retention_end, "trimmed", epoch), auth=seeder_auth)
        delete_before(admin, topic, retention_end)
        assert bounds(source, topic, auth=seeder_auth)[0] == (retention_end, retention_end)
        expect_refusal("MIRROR_RETENTION_GAP", "source retention gap")
        status_command = [binary, "mirror", "status", "--source", source, "--topic", topic]
        sample = json.loads(subprocess.check_output(status_command, env=mirror_env, text=True, timeout=TIMEOUT))
        assert sample["partitions"][0] == {
            "partition": 0, "source_start": retention_end, "source_end": retention_end,
            "mirror_next": followed[0][1], "lag_offsets": None, "state": "retention_gap",
        }
        assert sample["partitions"][1]["state"] == "caught_up"

        admin.delete_topics([topic], request_timeout=TIMEOUT)[topic].result(TIMEOUT)
        until(lambda: topic not in admin.list_topics(timeout=TIMEOUT).topics, "source topic deletion")
        create(admin, topic)
        send(source, topic, fixture(0, 0, retention_end, "recreated", epoch), auth=seeder_auth)
        assert bounds(source, topic, auth=seeder_auth)[0] == (0, retention_end)
        expect_refusal("MIRROR_SOURCE_RECREATED", "source cluster or topic ID changed")
        result = subprocess.run(status_command, env=mirror_env, text=True, capture_output=True, timeout=TIMEOUT)
        assert result.returncode != 0 and not result.stdout, (result.returncode, result.stdout)
        assert "source cluster or topic ID changed" in result.stderr, result.stderr
    finally:
        for process in reversed(processes):
            stop(process)


def main():
    root = Path(__file__).resolve().parents[2]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, help="disposable Apache Kafka 4.4 bootstrap address")
    parser.add_argument("--bin-dir", type=Path, default=root / "target/release")
    parser.add_argument("--work-dir", type=Path, help="parent directory for retained per-run artifacts")
    args = parser.parse_args()
    seeder_auth = source_auth(parser, SEEDER_USERNAME, SEEDER_PASSWORD)
    mirror_auth = source_auth(parser, MIRROR_USERNAME, MIRROR_PASSWORD)
    if (seeder_auth is None) != (mirror_auth is None):
        parser.error("set both seeder and mirror credentials to test source ACLs")
    if seeder_auth is not None and seeder_auth["sasl.username"] == mirror_auth["sasl.username"]:
        parser.error("seeder and mirror must be different source principals")
    for variable in ("KAFKA_POSTGRES_URL", "KAFKA_AZURE_CONTAINER", "KAFKA_BRANCH_AZURITE_LOG"):
        if not os.environ.get(variable):
            parser.error(f"set {variable} for the disposable services")
    trace = Path(os.environ["KAFKA_BRANCH_AZURITE_LOG"]).resolve()
    if not trace.is_file():
        parser.error(f"Azurite access log does not exist at {trace}")
    binary, kbr = (args.bin_dir.resolve() / name for name in ("kafka-broker", "kbr"))
    if not all(os.access(path, os.X_OK) for path in (binary, kbr)):
        parser.error(f"missing executable kafka-broker or kbr under {args.bin_dir}")
    if args.work_dir is not None:
        args.work_dir.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="kbr-mirror-", dir=args.work_dir)).resolve()
    print(f"Mirror proof using librdkafka {kafka.libversion()[0]}; artifacts at {work}", flush=True)
    try:
        test_mirror(args.source, binary, kbr, trace, work, seeder_auth, mirror_auth)
    except Exception:
        for log in sorted(work.glob("*.log")):
            if not log.name.startswith("trace-"):
                print(f"--- {log.name} ---\n{log.read_text(errors='replace')[-8000:]}", flush=True)
        raise
    print("PASS stock Kafka mirror recovery and writable forks", flush=True)


if __name__ == "__main__":
    main()

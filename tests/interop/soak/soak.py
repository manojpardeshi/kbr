#!/usr/bin/env python3
"""Validate a dedicated diskless Kafka catalog under continuous stock-client traffic."""

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import threading
import time
import traceback
import uuid

from confluent_kafka import Consumer, KafkaError, Producer, TIMESTAMP_CREATE_TIME, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic


TIMEOUT = 30
SEED_RECORDS = 16
PARENT_BATCH_RECORDS = 8
PARENT_BATCH_INTERVAL = 4


def utc_now():
    return datetime.now(timezone.utc)


def utc_string(instant):
    return instant.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def positive_seconds(name, default):
    seconds = int(os.environ.get(name, default))
    if seconds < 1:
        raise ValueError(f"{name} must be at least one second")
    return seconds


class Mismatch(RuntimeError):
    pass


def check(condition, description):
    if not condition:
        raise Mismatch(description)


def config(endpoint):
    return {"bootstrap.servers": endpoint, "allow.auto.create.topics": False}


def new_producer(endpoint):
    return Producer({
        **config(endpoint),
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 50,
        "batch.num.messages": PARENT_BATCH_RECORDS,
        "message.timeout.ms": TIMEOUT * 1000,
    })


@contextmanager
def consumer_for(endpoint):
    consumer = Consumer({
        **config(endpoint),
        "group.id": f"soak-check-{uuid.uuid4().hex}",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "enable.partition.eof": True,
        "auto.offset.reset": "error",
        "fetch.wait.max.ms": 250,
    })
    try:
        yield consumer
    finally:
        consumer.close()


class Soak:
    def __init__(self, evidence):
        self.root = os.environ["SOAK_ROOT_ENDPOINT"]
        self.child = os.environ["SOAK_CHILD_ENDPOINT"]
        if self.root == self.child:
            raise ValueError("root and child endpoints must differ")
        binaries = Path(os.environ["BIN_DIR"]).resolve()
        self.kbr = binaries / "kbr"
        self.broker = binaries / "kafka-broker"
        self.duration = positive_seconds("SOAK_DURATION_SECONDS", 86400)
        self.fork_interval = positive_seconds("SOAK_FORK_INTERVAL_SECONDS", 300)
        self.status_interval = positive_seconds("SOAK_STATUS_INTERVAL_SECONDS", 30)
        self.gc_timeout = positive_seconds("SOAK_GC_TIMEOUT_SECONDS", 600)
        self.topic = f"soak-{uuid.uuid4().hex[:12]}"
        self.evidence = evidence
        self.lock = threading.RLock()
        self.stop_requested = threading.Event()
        self.stop_producer = threading.Event()
        self.producer_done = threading.Event()
        self.seeded = threading.Event()
        self.failed = threading.Event()
        self.signal_number = None
        self.started = None
        self.started_monotonic = None
        self.target_monotonic = None
        self.ended = None
        self.epoch_ms = None
        self.counters = {
            "parent_acked": 0, "parent_consumed": 0, "branches_created": 0,
            "branches_deleted": 0, "child_acked": 0, "child_records_verified": 0,
            "parent_fork_records_verified": 0, "gc_sweeps": 0, "gc_deleted_objects": 0,
            "cycles_completed": 0, "errors": 0, "mismatches": 0,
        }
        self.last_error = None
        self.active_cycle = None
        self.last_cycle = None

    def evidence_event(self, event, **details):
        with self.lock:
            line = json.dumps({"utc": utc_string(utc_now()), "event": event, **details}, sort_keys=True)
            self.evidence.write(line + "\n")
            self.evidence.flush()

    def status(self, state):
        with self.lock:
            snapshot = {
                "state": state, "updated_utc": utc_string(utc_now()), "pid": os.getpid(),
                "started_utc": utc_string(self.started) if self.started else None,
                "target_utc": utc_string(self.started + timedelta(seconds=self.duration)) if self.started else None,
                "ended_utc": utc_string(self.ended) if self.ended else None,
                "elapsed_seconds": round(time.monotonic() - self.started_monotonic, 3)
                if self.started_monotonic is not None else 0,
                "duration_seconds": self.duration,
                "fork_interval_seconds": self.fork_interval,
                "parent_batch_records": PARENT_BATCH_RECORDS, "parent_batch_interval_seconds": PARENT_BATCH_INTERVAL,
                "topic": self.topic, "root": self.root, "child": self.child,
                "fixture_epoch_ms": self.epoch_ms, "signal": self.signal_number,
                "active_cycle": self.active_cycle, "last_cycle": self.last_cycle,
                "last_error": self.last_error, **self.counters,
            }
            temporary = Path("status.json.tmp")
            temporary.write_text(json.dumps(snapshot, indent=2, sort_keys=True) + "\n")
            temporary.replace("status.json")
            self.evidence_event("status", **snapshot)
            print(json.dumps(snapshot, sort_keys=True), flush=True)

    def failure(self, worker, error):
        with self.lock:
            self.counters["errors"] += 1
            if isinstance(error, Mismatch):
                self.counters["mismatches"] += 1
            self.last_error = {"worker": worker, "error": str(error), "type": type(error).__name__}
            self.evidence_event("error", **self.last_error, traceback=traceback.format_exc())
        self.failed.set()
        self.stop_requested.set()
        self.stop_producer.set()

    def guarded(self, worker, action):
        try:
            action()
        except Exception as error:
            self.failure(worker, error)

    def add(self, **increments):
        with self.lock:
            for key, value in increments.items():
                self.counters[key] += value

    def fixture(self, offset, source):
        timestamp = self.epoch_ms - offset % 7 * 701
        suffix = f"{source}:{offset}".encode()
        key = None if source == "parent" and offset % 11 == 0 else b"key:" + suffix
        value = None if source == "parent" and offset % 13 == 0 else b"value:\x00\xff:" + suffix
        headers = [("source", source.encode()), ("source", None), ("bytes", b"\x00\xff"), ("empty", b"")]
        return timestamp, key, value, headers

    def send(self, producer, start, source, count=1):
        replies = []

        def delivered(error, message):
            replies.append((error, message.topic(), message.partition(), message.offset()))

        for offset in range(start, start + count):
            timestamp, key, value, headers = self.fixture(offset, source)
            producer.produce(
                self.topic, partition=0, timestamp=timestamp, key=key, value=value, headers=headers,
                on_delivery=delivered,
            )
        if producer.flush(TIMEOUT + 1):
            raise RuntimeError(f"{source} delivery timed out for offsets [{start}, {start + count})")
        check(len(replies) == count,
              f"{source} expected {count} delivery callbacks from offset {start}: {replies!r}")
        for expected, (error, topic, partition, actual) in enumerate(replies, start):
            if error is not None:
                raise RuntimeError(f"{source} delivery failed at offset {expected}: {error}")
            check((topic, partition, actual) == (self.topic, 0, expected),
                  f"{source} delivery expected {self.topic}[0]@{expected}, got {topic}[{partition}]@{actual}")

    def validate(self, message, offset, source):
        timestamp, key, value, headers = self.fixture(offset, source)
        actual = (message.topic(), message.partition(), message.offset(), message.timestamp(),
                  message.key(), message.value(), message.headers())
        expected = (self.topic, 0, offset, (TIMESTAMP_CREATE_TIME, timestamp), key, value, headers)
        check(actual == expected, f"{source} record mismatch at offset {offset}: {actual!r} != {expected!r}")

    def parent_writer(self):
        try:
            producer = new_producer(self.root)
            offset = 0
            while not self.stop_producer.is_set():
                batch_started = time.monotonic()
                self.send(producer, offset, "parent", PARENT_BATCH_RECORDS)
                offset += PARENT_BATCH_RECORDS
                self.add(parent_acked=PARENT_BATCH_RECORDS)
                if offset == SEED_RECORDS:
                    self.seeded.set()
                    self.evidence_event("seeded", count=offset)
                if offset >= SEED_RECORDS:
                    self.stop_producer.wait(max(0, PARENT_BATCH_INTERVAL - (time.monotonic() - batch_started)))
        finally:
            self.producer_done.set()

    def parent_reader(self):
        with consumer_for(self.root) as consumer:
            consumer.assign([TopicPartition(self.topic, 0, 0)])
            offset = 0
            last_progress = time.monotonic()
            while True:
                with self.lock:
                    acked = self.counters["parent_acked"]
                if self.producer_done.is_set():
                    # Re-read after the producer publishes its final counter.
                    with self.lock:
                        acked = self.counters["parent_acked"]
                    if offset >= acked:
                        check(offset == acked, f"parent read {offset} records against {acked} acknowledgments")
                        return
                message = consumer.poll(0.25)
                if message is not None:
                    error = message.error()
                    if error is None:
                        self.validate(message, offset, "parent")
                        offset += 1
                        last_progress = time.monotonic()
                        self.add(parent_consumed=1)
                    elif error.code() != KafkaError._PARTITION_EOF:
                        raise RuntimeError(f"parent fetch failed at offset {offset}: {error}")
                if offset < acked and time.monotonic() - last_progress > TIMEOUT:
                    raise RuntimeError(f"parent fetch stalled at offset {offset}, acknowledgments at {acked}")

    def bounds(self, consumer):
        return consumer.get_watermark_offsets(TopicPartition(self.topic, 0), timeout=TIMEOUT, cached=False)

    def read_range(self, consumer, start, end, expected_source, endpoint, exact_eof=False):
        consumer.unassign()
        consumer.assign([TopicPartition(self.topic, 0, start)])
        offset = start
        deadline = time.monotonic() + TIMEOUT
        while time.monotonic() < deadline:
            if offset == end and not exact_eof:
                return
            message = consumer.poll(0.25)
            if message is None:
                continue
            if message.error() is not None:
                if message.error().code() != KafkaError._PARTITION_EOF:
                    raise RuntimeError(f"{endpoint} fetch failed at offset {offset}: {message.error()}")
                if exact_eof:
                    check(offset == end and message.offset() == end,
                          f"{endpoint} expected EOF {end}, got {message.offset()} after reading to {offset}")
                    return
                continue
            check(offset < end, f"{endpoint} returned an unexpected record at or beyond snapshot end {end}")
            self.validate(message, offset, expected_source)
            offset += 1
        raise RuntimeError(f"{endpoint} range [{start}, {end}) stalled at {offset}, exact_eof={exact_eof}")

    def run_kbr(self, cycle, phase, *arguments, timeout=TIMEOUT):
        result = subprocess.run([self.kbr, *arguments], text=True, capture_output=True, timeout=timeout)
        self.evidence_event("kbr", cycle=cycle, phase=phase, arguments=list(arguments),
                            returncode=result.returncode, stdout=result.stdout.strip(), stderr=result.stderr.strip())
        if result.returncode:
            raise RuntimeError(f"kbr {phase} exited {result.returncode}: {result.stderr.strip()}")
        return result.stdout

    def sql(self, statement, **variables):
        arguments = ["psql", "-XAtq", "-d", os.environ["KAFKA_POSTGRES_URL"], "-v", "ON_ERROR_STOP=1"]
        for name, value in variables.items():
            arguments.extend(["-v", f"{name}={value}"])
        result = subprocess.run(arguments, input=statement, text=True, capture_output=True, timeout=TIMEOUT)
        if result.returncode:
            raise RuntimeError(f"catalog audit exited {result.returncode}: {result.stderr.strip()}")
        return result.stdout.strip()

    def live_child_object(self, branch, cut):
        result = self.sql("""
            SELECT b.object_key, i.deleted,
                   EXISTS (SELECT FROM kafka_diskless.reachable_objects r WHERE r.object_key = b.object_key)
            FROM kafka_diskless.branch_batches b
            JOIN kafka_diskless.branch_partitions p ON p.id = b.partition_id
            JOIN kafka_diskless.branch_topics t ON t.topic_id = p.topic_id
            JOIN kafka_diskless.branches n ON n.cluster_id = t.cluster_id
            JOIN kafka_diskless.object_inventory i ON i.object_key = b.object_key
            WHERE n.name = :'branch' AND p.partition_index = 0 AND b.base_offset = :'cut'::bigint
              AND split_part(b.object_key, '/', 1) = n.cluster_id::text;
        """, branch=branch, cut=cut)
        cells = result.split("|")
        check(len(cells) == 3 and cells[1:] == ["f", "t"],
              f"expected one live child object at {branch}[0]@{cut}, got {result!r}")
        return cells[0]

    def verify_collection(self, branch, key):
        result = self.sql("""
            SELECT (SELECT deleted FROM kafka_diskless.object_inventory WHERE object_key = :'object_key'),
                   EXISTS (SELECT FROM kafka_diskless.reachable_objects WHERE object_key = :'object_key'),
                   EXISTS (SELECT FROM kafka_diskless.branches WHERE name = :'branch'),
                   (SELECT count(*) FROM kafka_diskless.object_inventory i
                    CROSS JOIN kafka_diskless.cluster c
                    WHERE i.deleted AND split_part(i.object_key, '/', 1) = c.cluster_id::text);
        """, branch=branch, object_key=key)
        check(result == "t|f|f|0",
              f"expected deleted, unreachable child object {key}, no branch, and zero root tombstones: {result!r}")

    @contextmanager
    def child_listener(self, branch, number):
        directory = Path("children") / f"{number:03d}"
        directory.mkdir(parents=True)
        path = directory / "broker.log"
        with path.open("wb") as log:
            child_env = {**os.environ, "KAFKA_BLOB_CACHE_BYTES": "0"}
            process = subprocess.Popen(
                [self.broker, "--diskless", "--branch", branch, "--listen", self.child, "--advertise", self.child],
                cwd=directory, env=child_env, stdout=log, stderr=subprocess.STDOUT,
            )
            self.evidence_event("child_listener_started", cycle=number, pid=process.pid, log=str(path))
            try:
                marker = f"listening on {self.child}, advertising {self.child}".encode()
                deadline = time.monotonic() + TIMEOUT
                while marker not in path.read_bytes():
                    if process.poll() is not None:
                        raise RuntimeError(f"{branch} listener exited {process.returncode}; see {path}")
                    if time.monotonic() >= deadline:
                        raise RuntimeError(f"{branch} listener startup timed out; see {path}")
                    time.sleep(0.05)
                yield
                exit_status = process.poll()
                if exit_status is not None:
                    raise RuntimeError(f"{branch} listener exited unexpectedly ({exit_status}); see {path}")
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)
                self.evidence_event("child_listener_stopped", cycle=number, returncode=process.returncode)

    def cycle_phase(self, phase, **details):
        with self.lock:
            self.active_cycle.update(phase=phase, **details)
            self.evidence_event("cycle_phase", **self.active_cycle)

    def cycle(self, number):
        branch = f"{self.topic}-replay-{number:03d}"
        with self.lock:
            self.active_cycle = {"cycle": number, "branch": branch}
        self.cycle_phase("forking")
        with consumer_for(self.root) as parent:
            parent_start, parent_before = self.bounds(parent)
            output = self.run_kbr(number, "fork", "branch", "create", branch, "--from", "prod",
                                  "--topic", self.topic)
            self.add(branches_created=1)
            match = re.search(r"at exclusive fork offset (\d+)", output)
            check(match is not None, f"missing exclusive fork offset: {output!r}")
            cut = int(match.group(1))
            parent_after_start, parent_after = self.bounds(parent)
            check(parent_start == parent_after_start == 0 and 0 < parent_before <= cut <= parent_after,
                  f"fork end {cut} is outside parent bounds around fork: "
                  f"{(parent_start, parent_before)} -> {(parent_after_start, parent_after)}")
            # Every fork checks the oldest, middle and newest offsets, with a full first read.
            prefix_ranges = ([(0, cut)] if number == 1 or cut <= 48 else
                             [(0, 8), (cut // 2 - 4, cut // 2 + 4), (cut - 16, cut)])
            self.cycle_phase("reading_snapshot", cut=cut, parent_bounds_before=[parent_start, parent_before],
                             parent_bounds_after=[parent_after_start, parent_after], prefix_ranges=prefix_ranges)
            source = f"child-{number}"
            with self.child_listener(branch, number), consumer_for(self.child) as child:
                before = self.bounds(child)
                check(before == (0, cut), f"{branch} inherited bounds {before} instead of {(0, cut)}")
                for start, end in prefix_ranges:
                    self.read_range(child, start, end, "parent", branch, exact_eof=end == cut)
                    self.add(child_records_verified=end - start)
                self.cycle_phase("writing_divergent_record", child_bounds_before=before)
                self.send(new_producer(self.child), cut, source)
                self.add(child_acked=1)
                after = self.bounds(child)
                check(after == (0, cut + 1), f"{branch} divergent append gave bounds {after}")
                self.read_range(child, cut - 1, cut, "parent", branch)
                self.read_range(child, cut, cut + 1, source, branch, exact_eof=True)
                self.add(child_records_verified=2)
                self.read_range(parent, cut, cut + 1, "parent", "parent")
                self.add(parent_fork_records_verified=1)
                key = self.live_child_object(branch, cut)

            self.cycle_phase("deleting", child_bounds_after=after, child_object_key=key)
            self.run_kbr(number, "delete", "branch", "delete", branch)
            self.add(branches_deleted=1)
            with self.lock:
                acked_before = self.counters["parent_acked"]
            self.cycle_phase("collecting", parent_acked_before_gc=acked_before)
            # GC fences active readers/publishers with catalog locks and tombstones.
            # The dedicated catalog has exactly one unreachable object from this branch.
            output = self.run_kbr(number, "gc", "gc", "--min-age-seconds", "0", timeout=self.gc_timeout)
            with self.lock:
                acked_after = self.counters["parent_acked"]
            match = re.search(r"Collected (\d+) objects", output)
            check(match is not None, f"missing collected object count: {output!r}")
            count = int(match.group(1))
            self.add(gc_sweeps=1, gc_deleted_objects=count)
            check(count == 1, f"expected to collect only the orphaned child object {key}, collected {count}")
            self.verify_collection(branch, key)

            self.cycle_phase("verifying_parent_after_gc", parent_acked_after_gc=acked_after, gc_deleted=count)
            with consumer_for(self.root) as fresh_parent:
                for start, end in [(0, 1), (cut - 1, cut + 1)]:
                    self.read_range(fresh_parent, start, end, "parent", "parent after GC")
                    self.add(parent_fork_records_verified=end - start)
                parent_low, parent_high = self.bounds(fresh_parent)
                check(parent_low == 0 and parent_high > cut,
                      f"post-GC parent bounds {(parent_low, parent_high)} do not contain divergent offset {cut}")

        with self.lock:
            self.counters["cycles_completed"] += 1
            self.active_cycle.update(phase="verified", parent_bounds_after_gc=[parent_low, parent_high],
                                     child_object_tombstoned=True, root_tombstones=0)
            self.last_cycle = self.active_cycle
            self.active_cycle = None
            self.evidence_event("cycle_completed", **self.last_cycle)

    def lifecycle(self):
        while not self.seeded.wait(0.25):
            if self.stop_requested.is_set():
                return
        number = 1
        next_fork = time.monotonic()
        while not self.stop_requested.is_set():
            now = time.monotonic()
            if number > 1 and self.target_monotonic - now < 3:
                return
            if now < next_fork:
                self.stop_requested.wait(min(next_fork - now, 0.25))
                continue
            self.cycle(number)
            number += 1
            next_fork += self.fork_interval
            if next_fork <= time.monotonic():
                skipped = int((time.monotonic() - next_fork) // self.fork_interval) + 1
                next_fork += skipped * self.fork_interval
                self.evidence_event("fork_schedule_overrun", skipped_intervals=skipped)

    def receive_signal(self, number, _frame):
        # The main loop stops the schedule and drains its worker threads.
        self.signal_number = number

    def run(self):
        self.status("starting")
        threads = {}
        try:
            admin = AdminClient(config(self.root))
            admin.create_topics([NewTopic(self.topic, 1, 1)],
                                request_timeout=TIMEOUT)[self.topic].result(TIMEOUT + 1)
            self.started = utc_now()
            self.started_monotonic = time.monotonic()
            self.target_monotonic = self.started_monotonic + self.duration
            self.epoch_ms = int(self.started.timestamp() * 1000)
            self.status("running")
            for worker, action in (("parent_writer", self.parent_writer), ("parent_reader", self.parent_reader),
                                   ("lifecycle", self.lifecycle)):
                thread = threading.Thread(target=self.guarded, name=worker, args=(worker, action))
                thread.start()
                threads[worker] = thread

            next_status = time.monotonic() + self.status_interval
            draining = False
            while any(thread.is_alive() for thread in threads.values()):
                now = time.monotonic()
                if self.signal_number or self.failed.is_set() or now >= self.target_monotonic:
                    self.stop_requested.set()
                    if not draining:
                        draining = True
                        self.status("draining")
                if draining and (self.failed.is_set() or self.signal_number or not threads["lifecycle"].is_alive()):
                    self.stop_producer.set()
                if now >= next_status:
                    self.status("draining" if draining else "running")
                    next_status = now + self.status_interval
                time.sleep(0.1)

            if not self.failed.is_set() and not self.signal_number:
                acked = self.counters["parent_acked"]
                consumed = self.counters["parent_consumed"]
                check(self.counters["cycles_completed"] > 0, "no branch and collection cycle completed")
                with consumer_for(self.root) as consumer:
                    actual = self.bounds(consumer)
                    check(acked == consumed and actual == (0, acked),
                          f"parent ended with {acked} acknowledgments, {consumed} reads and bounds {actual}")
                    tail = max(0, acked - PARENT_BATCH_RECORDS)
                    self.read_range(consumer, tail, acked, "parent", "parent final read", exact_eof=True)
                self.evidence_event("parent_final_bounds", bounds=actual, acked=acked, consumed=consumed,
                                    fresh_tail_range=[tail, acked])
        except Exception as error:
            self.failure("main", error)
        finally:
            self.stop_requested.set()
            self.stop_producer.set()
            for thread in threads.values():
                thread.join()
            self.ended = utc_now()

        state = "passed"
        if self.failed.is_set():
            state = "failed"
        elif self.signal_number:
            state = "interrupted"
        self.status(state)
        if self.failed.is_set():
            return 1
        return 128 + self.signal_number if self.signal_number else 0


def main():
    with open("evidence.jsonl", "x", encoding="utf-8", buffering=1) as evidence:
        soak = Soak(evidence)
        signal.signal(signal.SIGINT, soak.receive_signal)
        signal.signal(signal.SIGTERM, soak.receive_signal)
        return soak.run()


if __name__ == "__main__":
    raise SystemExit(main())

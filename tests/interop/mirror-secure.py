"""Stock Kafka SASL_SSL mirror interoperability on bootstrap and advertised leader connections."""
from datetime import datetime
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time
from urllib.parse import urlsplit
import uuid

from confluent_kafka import KafkaError
from confluent_kafka.admin import AdminClient
from mirror import (
    TIMEOUT, Catalog, allow_mirror_reads, available_endpoint, bounds, check_rejects_write,
    config, create, fixture, launch, read, send, start_broker, stop, wait_heads,
)


BIN_DIR = Path("/usr/local/bin")
SOURCE = "kafka-source:9092"
BOOTSTRAP = "kafka-bootstrap:9094"


def status_reader(catalog, env):
    # This login can inspect durable offsets while a worker owns the ingestion lock.
    role = "status_" + uuid.uuid4().hex
    password = uuid.uuid4().hex
    catalog.query(f"""
        CREATE ROLE {role} LOGIN PASSWORD '{password}';
        GRANT USAGE ON SCHEMA kafka_diskless TO {role};
        GRANT SELECT ON kafka_diskless.topics, kafka_diskless.root_partitions TO {role};
    """)
    url = urlsplit(env["KAFKA_POSTGRES_URL"])
    host = url.netloc.rsplit("@", 1)[-1]
    catalog_url = url._replace(netloc=f"{role}:{password}@{host}").geturl()
    return {**{key: value for key, value in env.items() if not key.startswith("KAFKA_AZURE_")},
            "KAFKA_POSTGRES_URL": catalog_url}


def check_status(command, env, topic, expected):
    result = subprocess.run([*command[:2], "status", *command[2:]], env=env,
                            check=True, text=True, capture_output=True, timeout=TIMEOUT)
    sample = json.loads(result.stdout)
    assert sample["topic"] == topic and sample["source_cluster_id"]
    assert uuid.UUID(sample["source_topic_id"]).int != 0
    start, end = [datetime.fromisoformat(sample[field].replace("Z", "+00:00"))
                  for field in ("sample_started_at", "sample_completed_at")]
    assert start.utcoffset().total_seconds() == end.utcoffset().total_seconds() == 0 and start <= end
    fields = ("partition", "source_start", "source_end", "mirror_next", "lag_offsets", "state")
    rows = [tuple(row[key] for key in fields) for row in sample["partitions"]]
    assert rows == expected, rows
    return sample["source_cluster_id"], sample["source_topic_id"]


def prove_mirror(work, address, topic, mechanism, seeder, env):
    catalog = Catalog(topic)
    command = [BIN_DIR / "kafka-broker", "mirror", "--source", BOOTSTRAP, "--topic", topic]
    epoch = int(time.time() * 1000) - 60_000
    prefix_end = 4
    fork_offset = 7
    prefix = fixture(0, 0, prefix_end, "prefix", epoch)
    prefix_bounds = [(0, prefix_end), (0, 0)]
    mirror_auth = {
        "security.protocol": env["KBR_MIRROR_SECURITY_PROTOCOL"],
        "ssl.ca.location": env["KBR_MIRROR_TLS_CA_FILE"],
        "sasl.mechanism": mechanism,
        "sasl.username": env["KBR_MIRROR_SASL_USERNAME"],
        "sasl.password": env["KBR_MIRROR_SASL_PASSWORD"],
    }
    send(SOURCE, topic, prefix, auth=seeder)
    assert bounds(BOOTSTRAP, topic, auth=mirror_auth) == prefix_bounds
    check_rejects_write(BOOTSTRAP, topic, KafkaError.TOPIC_AUTHORIZATION_FAILED, auth=mirror_auth)
    assert bounds(SOURCE, topic, auth=seeder) == prefix_bounds
    print(f"PASS TLS {mechanism}: authenticated mirror Produce returned TOPIC_AUTHORIZATION_FAILED",
          flush=True)

    processes = []
    try:
        first = launch(command, work, f"{mechanism}-first", env)
        processes.append(first)
        wait_heads(catalog, first, prefix_bounds)
        assert read(address, topic, prefix_bounds) == prefix
        prefix_manifests = catalog.manifests().splitlines()
        assert prefix_manifests
        first.kill()
        assert first.wait(TIMEOUT) == -signal.SIGKILL

        offline = fixture(0, prefix_end, fork_offset, "offline", epoch)
        fork_bounds = [(0, fork_offset), (0, 0)]
        inherited = prefix + offline
        send(SOURCE, topic, offline, auth=seeder)
        assert read(SOURCE, topic, fork_bounds, auth=seeder) == inherited
        assert catalog.heads() == prefix_bounds
        assert catalog.manifests().splitlines() == prefix_manifests

        reader = status_reader(catalog, env)
        source_identity = check_status(command, reader, topic, [
            (0, 0, fork_offset, prefix_end, fork_offset - prefix_end, "behind"),
            (1, 0, 0, 0, 0, "caught_up"),
        ])

        resumed = launch(command, work, f"{mechanism}-resumed", env)
        processes.append(resumed)
        wait_heads(catalog, resumed, fork_bounds)
        assert read(address, topic, fork_bounds) == inherited
        assert source_identity == check_status(command, reader, topic, [
            (0, 0, fork_offset, fork_offset, 0, "caught_up"), (1, 0, 0, 0, 0, "caught_up"),
        ])
        print(f"PASS TLS {mechanism}: read-only mirror status measured lag 3 with the worker stopped "
              "and lag 0 after catch-up", flush=True)
        resumed_manifests = catalog.manifests().splitlines()
        assert resumed_manifests[:len(prefix_manifests)] == prefix_manifests
        print(f"PASS TLS {mechanism}: recovered offsets 0 through {fork_offset - 1} after SIGKILL "
              "with an unchanged prefix", flush=True)

        branch = f"{topic}-fork"
        subprocess.run(
            [BIN_DIR / "kbr", "branch", "create", branch, "--from", "prod", "--topic", topic],
            cwd=work, check=True, timeout=TIMEOUT,
        )
        branch_address = available_endpoint()
        child = start_broker(BIN_DIR / "kafka-broker", work, branch_address, branch, branch=branch)
        processes.append(child)
        assert read(branch_address, topic, fork_bounds) == inherited
        fork_suffix = fixture(0, fork_offset, fork_offset + 1, "fork", epoch + 1000)
        source_suffix = fixture(0, fork_offset, fork_offset + 2, "source", epoch + 2000)
        send(branch_address, topic, fork_suffix)
        assert bounds(SOURCE, topic, auth=seeder) == fork_bounds
        send(SOURCE, topic, source_suffix, auth=seeder)
        followed_bounds = [(0, fork_offset + 2), (0, 0)]
        wait_heads(catalog, resumed, followed_bounds)
        assert read(SOURCE, topic, followed_bounds, auth=seeder) == inherited + source_suffix
        assert read(address, topic, followed_bounds) == inherited + source_suffix
        assert read(branch_address, topic, [(0, fork_offset + 1), (0, 0)]) == inherited + fork_suffix
        print(f"PASS TLS {mechanism}: writable fork diverged from the followed source at offset "
              f"{fork_offset}, preserving keys, timestamps, values and headers", flush=True)
    finally:
        for process in reversed(processes):
            stop(process)


def reject_invalid_tls(topic, mechanism, env):
    for label, endpoint, overrides, reason in [
        ("password", BOOTSTRAP, {"KBR_MIRROR_SASL_PASSWORD": "wrong"}, "SaslAuthenticate"),
        ("untrusted CA", BOOTSTRAP, {"KBR_MIRROR_TLS_CA_FILE": "/tmp/wrong.crt"}, "UnknownIssuer"),
        ("hostname", "wrong-host:9094", {}, "valid for"),
    ]:
        result = subprocess.run(
            [BIN_DIR / "kafka-broker", "mirror", "--source", endpoint, "--topic", topic],
            env={**env, **overrides}, timeout=20, text=True, capture_output=True,
        )
        assert result.returncode != 0 and reason.lower() in result.stderr.lower(), result.stderr
        print(f"PASS TLS {mechanism}: rejected {label}", flush=True)


def main():
    env = {k: v for k, v in os.environ.items() if not k.startswith("KBR_MIRROR_SEEDER_")}
    env.update(KBR_MIRROR_SECURITY_PROTOCOL="SASL_SSL", KBR_MIRROR_TLS_CA_FILE="/tmp/trusted.crt")
    seeder = {"security.protocol": "SASL_PLAINTEXT", "sasl.mechanism": "PLAIN",
              "sasl.username": os.environ["KBR_MIRROR_SEEDER_USERNAME"],
              "sasl.password": os.environ["KBR_MIRROR_SEEDER_PASSWORD"]}
    admin = AdminClient(config(SOURCE, seeder))
    with tempfile.TemporaryDirectory() as directory:
        work = Path(directory)
        address = available_endpoint()
        broker = start_broker(BIN_DIR / "kafka-broker", work, address, "read")
        try:
            for mechanism in ("SCRAM-SHA-256", "SCRAM-SHA-512", "PLAIN"):
                env["KBR_MIRROR_SASL_MECHANISM"] = mechanism
                topic = f"secure-{uuid.uuid4().hex}"
                create(admin, topic)
                allow_mirror_reads(admin, topic, {"sasl.username": env["KBR_MIRROR_SASL_USERNAME"]})
                prove_mirror(work, address, topic, mechanism, seeder, env)
                reject_invalid_tls(topic, mechanism, env)
        except Exception:
            for log in sorted(work.glob("*.log")):
                print(f"--- {log.name} ---\n{log.read_text(errors='replace')[-8000:]}", flush=True)
            raise
        finally:
            stop(broker)


if __name__ == "__main__":
    main()

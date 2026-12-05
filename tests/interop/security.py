#!/usr/bin/env python3
"""Check a diskless SASL_SSL listener with the stock Java client and librdkafka."""
import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
import hashlib
import hmac
import json
import os
from pathlib import Path
import secrets
import socket
import ssl
import subprocess
import tempfile
import time
import uuid

import confluent_kafka as kafka
from librdkafka import start_broker


def make_credentials(work):
    def openssl(*args):
        subprocess.run(["openssl", *args], cwd=work, check=True, stdout=subprocess.DEVNULL,
                       stderr=subprocess.PIPE)

    for ca in ("ca", "untrusted"):
        openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", f"/CN={ca}",
                "-addext", "basicConstraints=critical,CA:TRUE", "-keyout", f"{ca}.key", "-out", f"{ca}.pem")
    openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=kbr-test",
            "-keyout", "server.key", "-out", "server.csr")
    (work / "server.ext").write_text("subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\n")
    openssl("x509", "-req", "-in", "server.csr", "-days", "2", "-CA", "ca.pem", "-CAkey", "ca.key",
            "-CAcreateserial", "-extfile", "server.ext", "-out", "server.pem")

    password = secrets.token_hex(24)
    salt = secrets.token_bytes(32)
    iterations = 8192
    salted = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, iterations)
    client_key = hmac.digest(salted, b"Client Key", "sha256")
    verifier = {"username": "client", "iterations": iterations}
    for name, value in (("salt", salt), ("stored_key", hashlib.sha256(client_key).digest()),
                        ("server_key", hmac.digest(salted, b"Server Key", "sha256"))):
        verifier[name] = base64.b64encode(value).decode("ascii")
    credentials = work / "users.json"
    credentials.write_text(json.dumps([verifier]))
    credentials.chmod(0o600)
    return password


def check_idle_login(work, endpoint):
    host, port = endpoint.split(":")
    context = ssl.create_default_context(cafile=work / "ca.pem")
    with socket.create_connection((host, int(port)), timeout=3) as tcp:
        with context.wrap_socket(tcp, server_hostname=host) as login:
            # Hold one ordinary TLS connection before its Kafka login. An
            # authenticated Java client exercises the same listener concurrently.
            login.settimeout(13)
            assert login.recv(1) == b"", "logged-out connection stayed open"
    print("PASS idle TLS login expired while the listener served another client", flush=True)


def rejected(config, reason=None):
    errors = []
    client = kafka.Producer({**config, "error_cb": errors.append, "reconnect.backoff.ms": 300})
    try:
        client.list_topics(timeout=3)
    except kafka.KafkaException as failure:
        errors.append(failure.args[0])
    else:
        raise AssertionError("Unexpected metadata access")
    client.poll(0)  # deliver queued asynchronous transport/authentication diagnostics
    if reason and not any(error.code() == reason for error in errors):
        raise AssertionError(f"Expected {reason}, observed {[(e.code(), e.str()) for e in errors]}")


def librdkafka_check(work, endpoint, topic, password):
    config = {
        "bootstrap.servers": endpoint, "security.protocol": "SASL_SSL",
        "ssl.ca.location": str(work / "ca.pem"), "ssl.endpoint.identification.algorithm": "https",
        "sasl.mechanism": "SCRAM-SHA-256", "sasl.username": "client", "sasl.password": password,
    }
    producer = kafka.Producer({**config, "enable.idempotence": False, "message.timeout.ms": 8000})
    delivered = []
    producer.produce(topic, partition=0, key="librdkafka", value="authenticated",
                     on_delivery=lambda error, message: delivered.append((error, message.offset())))
    assert producer.flush(10) == 0 and delivered == [(None, 1)], delivered
    consumer = kafka.Consumer({**config, "group.id": topic, "enable.auto.commit": False})
    try:
        consumer.assign([kafka.TopicPartition(topic, 0, 0)])
        records = []
        deadline = time.monotonic() + 15
        while len(records) < 2 and time.monotonic() < deadline:
            msg = consumer.poll(0.5)
            if msg is not None:
                assert msg.error() is None, msg.error()
                records.append((msg.offset(), msg.key(), msg.value()))
        assert records == [(0, b"java", b"authenticated"), (1, b"librdkafka", b"authenticated")], records
    finally:
        consumer.close()

    rejected({**config, "sasl.password": "incorrect"}, kafka.KafkaError._AUTHENTICATION)
    rejected({**config, "sasl.username": "unconfigured"}, kafka.KafkaError._AUTHENTICATION)
    rejected({**config, "ssl.ca.location": str(work / "untrusted.pem")}, kafka.KafkaError._SSL)
    # The certificate covers the IP address only. Reaching the same listener
    # as localhost with the trusted CA must fail hostname validation.
    port = endpoint.rsplit(":", 1)[1]
    rejected({**config, "bootstrap.servers": f"localhost:{port}", "broker.address.family": "v4"}, kafka.KafkaError._SSL)
    # A client which trusts the certificate but supplies no SASL exchange must
    # also be refused metadata. The listener remains reachable throughout.
    tls_only = {key: value for key, value in config.items() if not key.startswith("sasl.")}
    rejected({**tls_only, "security.protocol": "SSL"})
    assert topic in producer.list_topics(timeout=5).topics
    print("PASS librdkafka SASL_SSL SCRAM-SHA-256 produce/fetch, wrong password, untrusted CA, hostname mismatch and TLS-only denial")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="kbr-scram-") as directory:
        work = Path(directory)
        password = make_credentials(work)
        os.environ.update(KBR_TLS_CERT_FILE=str(work / "server.pem"), KBR_TLS_KEY_FILE=str(work / "server.key"),
                          KBR_SCRAM_CREDENTIALS_FILE=str(work / "users.json"))
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            endpoint = f"127.0.0.1:{listener.getsockname()[1]}"
        partial = os.environ.copy()
        del partial["KBR_SCRAM_CREDENTIALS_FILE"]
        rejected_start = subprocess.run(
            [args.broker.resolve(), "--listen", endpoint, "--data-dir", work / "partial"],
            env=partial, capture_output=True, timeout=5, check=False,
        )
        assert rejected_start.returncode != 0 and b"KBR_SCRAM_CREDENTIALS_FILE" in rejected_start.stderr
        require = [args.broker.resolve(), "--require-security", "--listen", endpoint, "--data-dir", work / "required"]
        without_files = {k: v for k, v in os.environ.items()
                         if k not in ("KBR_TLS_CERT_FILE", "KBR_TLS_KEY_FILE", "KBR_SCRAM_CREDENTIALS_FILE")}
        missing = subprocess.run(require, env=without_files, capture_output=True, timeout=5)
        assert missing.returncode != 0 and b"KBR_TLS_CERT_FILE" in missing.stderr
        for name in ("KBR_TLS_CERT_FILE", "KBR_TLS_KEY_FILE", "KBR_SCRAM_CREDENTIALS_FILE"):
            path = str(work / f"missing-{name}")
            bad_path = subprocess.run(require, env={**os.environ, name: path}, capture_output=True, timeout=5)
            assert bad_path.returncode != 0 and path.encode() in bad_path.stderr
        broker = start_broker(args.broker.resolve(), work, endpoint, "security")
        try:
            topic = f"security-{uuid.uuid4().hex}"
            runner = Path(__file__).resolve().with_name("run.sh")
            with ThreadPoolExecutor(max_workers=1) as pool:
                idle = pool.submit(check_idle_login, work, endpoint)
                subprocess.run([runner, "tls-scram", endpoint, topic, work], check=True, timeout=120,
                               env={**os.environ, "KBR_TEST_SCRAM_PASSWORD": password})
                idle.result()
            # Reopen both clients and storage on a fresh broker. Reading Java's
            # offset 0 through librdkafka now exercises the cold Blob read path.
            broker.kill()
            assert broker.wait(timeout=5) == -9
            broker = start_broker(args.broker.resolve(), work, endpoint, "security-restarted")
            librdkafka_check(work, endpoint, topic, password)
            audit = (work / "broker-security-restarted.log").read_text(errors="replace")
            assert any('login failed peer=127.0.0.1:' in line and 'username="client"' in line
                       for line in audit.splitlines()), "missing SCRAM rejection audit"
            assert password not in audit, "credentials appeared in broker log"
            print("PASS authenticated records at offsets 0 and 1 after broker restart", flush=True)
        except Exception:
            for log in sorted(work.glob("broker-*.log")):
                print(log.read_text(errors="replace"), flush=True)
            raise
        finally:
            broker.kill()
            broker.wait(timeout=5)


if __name__ == "__main__":
    main()

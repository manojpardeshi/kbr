"""Stock Kafka SASL_SSL mirror interoperability on bootstrap and advertised leader connections."""
import os
from pathlib import Path
import subprocess
import tempfile
import time
import uuid

from confluent_kafka.admin import AdminClient
from mirror import (Catalog, allow_mirror_reads, available_endpoint, config, create, fixture,
                    launch, read, send, start_broker, stop, wait_heads)


def main():
    binary = Path("/usr/local/bin/kafka-broker")
    source = "kafka-source:9092"
    bootstrap = "kafka-bootstrap:9094"
    env = {k: v for k, v in os.environ.items() if not k.startswith("KBR_MIRROR_SEEDER_")}
    env.update(KBR_MIRROR_SECURITY_PROTOCOL="SASL_SSL", KBR_MIRROR_TLS_CA_FILE="/tmp/trusted.crt")
    seeder = {"security.protocol": "SASL_PLAINTEXT", "sasl.mechanism": "PLAIN",
              "sasl.username": os.environ["KBR_MIRROR_SEEDER_USERNAME"],
              "sasl.password": os.environ["KBR_MIRROR_SEEDER_PASSWORD"]}
    admin = AdminClient(config(source, seeder))
    with tempfile.TemporaryDirectory() as directory:
        work = Path(directory)
        address = available_endpoint()
        broker = start_broker(binary, work, address, "read")
        try:
            for mechanism in ("SCRAM-SHA-256", "SCRAM-SHA-512", "PLAIN"):
                env["KBR_MIRROR_SASL_MECHANISM"] = mechanism
                topic = f"secure-{uuid.uuid4().hex}"
                create(admin, topic)
                allow_mirror_reads(admin, topic, {"sasl.username": env["KBR_MIRROR_SASL_USERNAME"]})
                records = fixture(0, 0, 4, "secure", int(time.time() * 1000))
                send(source, topic, records, auth=seeder)
                command = [binary, "mirror", "--source", bootstrap, "--topic", topic]
                worker = launch(command, work, mechanism, env)
                try:
                    wait_heads(Catalog(topic), worker, [(0, 4), (0, 0)])
                    assert read(address, topic, [(0, 4), (0, 0)]) == records
                except Exception:
                    print((work / f"{mechanism}.log").read_text(), flush=True)
                    raise
                finally:
                    stop(worker)
                print(f"PASS TLS {mechanism}: mirror read and preserved four records", flush=True)
                for label, endpoint, overrides, reason in [
                    ("password", bootstrap, {"KBR_MIRROR_SASL_PASSWORD": "wrong"}, "SaslAuthenticate"),
                    ("untrusted CA", bootstrap, {"KBR_MIRROR_TLS_CA_FILE": "/tmp/wrong.crt"}, "UnknownIssuer"),
                    ("hostname", "wrong-host:9094", {}, "valid for"),
                ]:
                    result = subprocess.run(
                        [binary, "mirror", "--source", endpoint, "--topic", topic],
                        env={**env, **overrides}, timeout=20, text=True, capture_output=True,
                    )
                    assert result.returncode != 0 and reason.lower() in result.stderr.lower(), result.stderr
                    print(f"PASS TLS {mechanism}: rejected {label}", flush=True)
        finally:
            stop(broker)


if __name__ == "__main__":
    main()

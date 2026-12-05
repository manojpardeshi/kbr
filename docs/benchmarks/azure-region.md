# Benchmark Kbr inside one Azure region

The broker and asynchronous producer run on the same Linux VM. PostgreSQL Flexible Server and two Hot LRS Blob containers run in the same Azure region. The burst probe measures throughput only: queueing makes its latency unsuitable as a service-latency result. Steady-rate probes at 500, 1,000, 2,000 and 5,000 records/s for 60 seconds each report producer enqueue-to-acknowledgment p50, p99 and p99.9. The suite also includes a five-minute sustained rate, default versus tuned producer settings (`batch.size=1048576`, `linger.ms=20`), and a six-partition topic. Report achieved rate, payload MB/s, sample count, and inclusive offset spans next to the latency percentiles. Each run uses a fresh topic and verifies delivery and catalog offsets.

## Qualification status

The full in-region suite and both live managed-identity checks await a funded Azure run. The pinned broker passed native TLS tests on PostgreSQL 17 for both `sslmode=require` and `verify-full`, including rejection of a mismatched DNS name at the same reachable server address. The November Azure comparison included the network trip from the external host to Central US. [Earlier Azure and Azurite results](../faq.md#azure-blob-and-azurite-benchmark)

On December 2 the earlier burst-only code ran against PostgreSQL 17.12 and Azurite on arm64 macOS with broker commit `886653d117501a6b0f095c9e5d967a17a2d6569f`. Three runs each confirmed offsets 0–16,383 in the delivery reports and catalog. Median throughput was 7,261 records/s. The previous 1,119 ms p50 and 2,202 ms p99 describe burst queueing and are not qualified steady-rate latency. [Raw emulator output](2026-12-02-azurite-probe.txt)

### 10 GiB fork on Azurite

One run with the pinned broker forked a 10 GiB topic in **34.9 ms**. The Azurite access log contained six inventory list requests across the fork window and zero payload requests. The child had zero batch manifests. A fresh child broker returned the first record in 56.1 ms and read all 40,960 records at **225.85 MB/s**, checking each key, value and offset from 0 through 40,959. The reader started with an empty broker cache. The emulator and operating-system caches retained their normal state. [Raw fork measurements](2026-12-02-azurite-fork.jsonl)

To repeat this measurement with a disposable local PostgreSQL and Azurite fixture, use the fork probe with the pinned binaries. Install the producer dependencies and `azure-storage-blob==12.31.1`. Set the fixture environment, including `KAFKA_AZURE_USE_EMULATOR=true`, the loopback Blob endpoint and the dedicated container. [Fixture settings](../../tests/interop/README.md#diskless-crash-recovery)

```bash
python tests/interop/azure-region/fork-benchmark.py --broker "$BROKER" --kbr "$KBR" --azurite
```

## Disposable resource request

Use a fresh, exclusively owned resource group in **Central US**. The provision script requests a Linux Standard_D2as_v5 VM (2 vCPU, 8 GiB, 32 GiB Standard SSD OS disk), PostgreSQL 17 Flexible Server on Standard_B2ms (2 vCores, burstable, 32 GiB, HA off) and a Standard GPv2 Hot LRS account. Record SKU or placement changes before comparing results. SSH is restricted to the operator IP; PostgreSQL ingress is restricted to the VM public IP. Kafka and client connections stay on loopback. The 10 GB fork seed and steady runs can exceed the earlier two-hour and $2 estimate; record actual elapsed time and Azure charges after teardown.

Three repetitions of both producer profiles schedule 60 minutes of paced traffic and about 5.81 GB of value payload across the burst and paced cases. Allow additional time for provisioning, compilation, draining producers, the 10 GiB fork seed and cold read, and teardown. Check the subscription budget, regional quota and current prices before starting. The wrapper tears down on success or failure, and the resource group must be deleted within the same operator session. [Azure Retail Prices API](https://learn.microsoft.com/en-us/rest/api/cost-management/retail-prices/azure-retail-prices)

## Prepare the disposable environment

1. `provision.sh` creates a system-assigned identity and a separate user-assigned identity on one VM. It creates two private containers with shared keys disabled and gives each identity **Storage Blob Data Contributor** only on its own container. The VM waits for role propagation and uses Blob data-plane requests to prove that each identity can reach its own container and receives HTTP 403 for the other. The driver also rejects cross-container or inherited grants.
2. The script creates one PostgreSQL 17 server with a separate catalog database for each container. Each catalog binds to one Blob store. Provisioning sets the static parameter `track_commit_timestamp=on`, restarts the server and reads back the parameter. The guest verifies the effective setting with SQL and checks native PostgreSQL TLS on its session. The Rust catalog connects with `sslmode=verify-full` and the system CA bundle as `sslrootcert`. [Azure commit timestamp setting](https://learn.microsoft.com/en-us/azure/postgresql/parameters/parameters-replication-sending-servers) · [Azure PostgreSQL TLS](https://learn.microsoft.com/en-us/azure/postgresql/security/security-tls-how-to-connect)
3. The script installs Git, Rust, C build tools, jq, curl, system CA certificates, PostgreSQL client tools, Python with venv, JDK 21 and Maven on the VM. It clones the benchmark and broker commits separately, builds the pinned broker and `kbr` CLI on the VM with `cargo build --release --locked --bins`, hashes the binaries, and installs Python clients. The broker is pinned to main commit `5d592a49ad908dbd6d4f97505dcd88518b0eb956`, the merge commit of native TLS PR #21 after PR #17. The driver and guest probes use the same benchmark SHA. Provisioning verifies it is on the first-parent history of main at or after the PR #20 merge.

## Run and retain evidence

Check out the main commit containing these scripts on the operator machine and sign Azure CLI into the approved subscription. With Bash, jq, SSH and OpenSSL available, set the following. `RG` is a name prefix starting with `kbr-`. Provisioning appends a random run ID and records the exact resource group in `$EVIDENCE_DIR/resource-group.json`. `SSH_SOURCE_IP` is the operator's public IPv4 address without `/32`. Record the exact full SHAs before launching. If the matching private key is not the public key path without `.pub`, set `SSH_PRIVATE_KEY` as well.

```bash
export SUBSCRIPTION=... RG=kbr-region-... SSH_PUBLIC_KEY="$HOME/.ssh/id_ed25519.pub"
export SSH_SOURCE_IP=... BENCH_COMMIT=$(git rev-parse HEAD)
export EVIDENCE_DIR=evidence-centralus-$(date -u +%Y%m%dT%H%M%SZ)
tests/interop/azure-region/run-funded.sh
```

`run-funded.sh` invokes `provision.sh`, then `run.sh`, and always invokes `teardown.sh` before exiting. The driver records SKUs, locations, the effective commit-timestamp setting and grants. It verifies the SSH destination's VM ID through instance metadata. Before each phase it reads back `allowSharedKeyAccess=false`. Each guest process clears account keys and emulator settings. The security runs use independent fresh topics and must acknowledge offset 0, survive SIGKILL, acknowledge offset 1, then fetch both records. System mode clears the identity client ID and uses only the system container. User mode selects the attached client ID and uses only the user container, so ignoring that ID fails the operation.

The workload uses the system identity. The evidence folder contains resource metadata, one log per phase, statuses, provision log, teardown log and the pinned broker hash. Retain raw output and check it before publishing. The fork probe first creates a topic of at least 10 GB, times `kbr branch create`, compares Blob names, sizes and ETags before and after, verifies that the child inherited the expected offset with zero child batch manifests, and starts a fresh broker to measure first-record time and full-branch read throughput. The parent broker is stopped during the fork. The inventory records visible object changes across the operation.

```bash
~/kbr-venv/bin/python tests/interop/produce-batched.py --broker ~/kbr-bin/kafka-broker --suite
```

## Cleanup

The wrapper calls `teardown.sh` for the recorded group even after a failed gate. Teardown checks the subscription and ownership tag before deletion and confirms the group no longer exists. Keep the resource-group name privately for a later billing check. If the wrapper is interrupted outside a catchable shell signal or the host crashes, run this immediately in the same operator session using the original evidence directory and verify that the group is gone.

```bash
tests/interop/azure-region/teardown.sh
az group exists --subscription "$SUBSCRIPTION" --name "$(jq -r .group "$EVIDENCE_DIR/resource-group.json")"
```

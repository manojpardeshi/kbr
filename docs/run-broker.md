# Run and verify the broker

Run these commands from the repository root. The diskless mode is the product: it stores data in Azure Blob Storage and PostgreSQL and supports branches. Without `--diskless`, the broker runs a local-disk mode kept as a test reference. The three-broker Raft mode is archived at v0.2.0.

## Run the diskless development slice

Start PostgreSQL and an Azure Blob-compatible test endpoint. Provision a database and a Blob container first. For local PostgreSQL and Azurite, see the [repeatable setup and crash tests](../tests/interop/README.md#diskless-crash-recovery).

```sh
export KAFKA_POSTGRES_URL='postgresql://kafka:kafka-test@127.0.0.1:25432/kafka_slice?sslmode=disable'
export KAFKA_AZURE_USE_EMULATOR=true
export KAFKA_AZURE_ENDPOINT='http://127.0.0.1:21000/devstoreaccount1'
export KAFKA_AZURE_CONTAINER=kafka-slice
cargo run --locked --bin kafka-broker -- --diskless --listen 127.0.0.1:9092
```

For Azure PostgreSQL, use its DNS hostname and connect directly over TLS:

```sh
export KAFKA_POSTGRES_URL='postgresql://kafka:password@server.postgres.database.azure.com/kafka_slice?sslmode=verify-full&sslrootcert=/etc/ssl/certs/ca-certificates.crt'
```

The broker, mirror worker and `kbr` CLI share this connector. `sslmode=require` also negotiates TLS and validates the server certificate and hostname against the operating system trust roots; adding `sslrootcert` selects a specific PEM CA file. `sslmode=verify-full` requires `sslrootcert`. Local `sslmode=disable` remains available for isolated development. Keep the URL and its password out of logs and shell history.

Create diskless topics with 1–4,096 partitions and replication factor one. The partition count is fixed at creation. Stock Java 4.4.0 and librdkafka 2.16 producers are tested with `enable.idempotence=true`, `acks=all` and every Kafka compression type. Consumers can subscribe by topic or use explicit partition assignment. Writes publish a checksummed object reference and the next offset in one PostgreSQL transaction after the object upload. A retry within the last five batches on the same partition for the same producer ID, epoch and sequence range can return its original offset. Restarting the producer application starts a new producer session.

Before upgrading an existing diskless catalog, stop older brokers and CLI processes that use it. The first upgraded process migrates the catalog in a PostgreSQL transaction. It adopts the last released catalog layout once and applies subsequent numbered migrations in order. An existing single-partition log becomes partition 0. Offsets, retry history and blob references are preserved. Branch and topic IDs survive the upgrade.

The broker writes no local partition files in this mode. Preserve the PostgreSQL database and Blob container together. Run `kbr gc` to reclaim unreachable payloads after the grace period. Use a private PostgreSQL connection for this slice. Transactions and production Azure qualification are later release gates.

### Authenticate Kafka clients with TLS and SCRAM

In a source build, set all three variables below to require `SASL_SSL` with `SCRAM-SHA-256` on **every Kafka listener** in the broker process, including branch listeners. The default local demo uses plaintext when all three are unset. A partial configuration stops startup. Use `--require-security` on deployed brokers to stop startup even when all three settings are absent. Use a server certificate whose subject alternative names include each advertised hostname, and an **unencrypted** PEM private key readable by the broker service account.

```sh
python3 tools/create-scram-users.py /etc/kbr/users.json replay-client
export KBR_TLS_CERT_FILE=/etc/kbr/broker-chain.pem
export KBR_TLS_KEY_FILE=/etc/kbr/broker-key.pem
export KBR_SCRAM_CREDENTIALS_FILE=/etc/kbr/users.json
kafka-broker --require-security --diskless --listen 0.0.0.0:9093 --advertise kafka.example.com:9093
```

Run the Python command as the service account or give it ownership of the generated file. Usernames cannot contain commas or equals signs. The tool prompts for a password per username and creates a mode-0600 file containing salted SCRAM verifiers. The generator uses 32-byte salts and 16,384 iterations, matching the challenge format used for unknown usernames. Imported verifiers with different parameters disclose that difference to a client. To rotate credentials or certificates, prepare replacement files, replace them and restart the process. All SCRAM users have the same Kafka permissions on every branch this process serves. Each can produce, fetch, create topics, and use any consumer group wherever the branch supports that operation. The mirrored root still rejects ordinary Produce. Per-user topic, group and branch ACLs are future work. The separate administrative endpoint uses its own token. Listener TLS protects client-to-Kbr traffic. Configure the upstream connection separately with the mirror security settings below.

Each secure listener admits up to 16 pending logins, with a 10-second deadline from accept through TLS and SCRAM, and up to 128 established connections. Failed logins are briefly delayed and logged with the peer address and the claimed username when available.

For the Java client, use the following properties with a PEM CA file and your actual credential. Protect the client configuration file.

```properties
bootstrap.servers=kafka.example.com:9093
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-256
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="replay-client" password="<password>";
ssl.truststore.type=PEM
ssl.truststore.location=/etc/kbr/ca.pem
ssl.endpoint.identification.algorithm=https
```

For librdkafka, use the following properties.

```properties
bootstrap.servers=kafka.example.com:9093
security.protocol=SASL_SSL
sasl.mechanisms=SCRAM-SHA-256
sasl.username=replay-client
sasl.password=<password>
ssl.ca.location=/etc/kbr/ca.pem
ssl.endpoint.identification.algorithm=https
```

To reproduce the client checks with the test PostgreSQL and Azurite settings, run `python3 tests/interop/security.py --broker target/release/kafka-broker` after a release build. The script uses Java 21, Maven, OpenSSL and Python with `confluent-kafka`. It generates temporary test credentials and certificates.

### Use an Azure VM managed identity for Blob

Attach a system-assigned or user-assigned identity to the Azure VM. On the existing destination container, assign the identity the **Storage Blob Data Contributor** role so the broker can write and read objects and GC can delete them. The role assignment scope is the storage account resource ID followed by `/blobServices/default/containers/CONTAINER`. [Configure a VM identity](https://learn.microsoft.com/en-us/entra/identity/managed-identities-azure-resources/how-to-configure-managed-identities) · [Assign a role at container scope](https://learn.microsoft.com/en-us/azure/storage/blobs/assign-azure-role-data-access)

```sh
unset KAFKA_AZURE_USE_EMULATOR KAFKA_AZURE_ACCESS_KEY
export KAFKA_AZURE_AUTH=managed-identity
export KAFKA_AZURE_ACCOUNT=examplestorage
export KAFKA_AZURE_CONTAINER=kafka-slice
export KAFKA_AZURE_ENDPOINT="https://${KAFKA_AZURE_ACCOUNT}.blob.core.windows.net"
# For a user-assigned identity, also set KAFKA_AZURE_CLIENT_ID to its client ID.
```

Apply these settings to each process that opens the Blob store. The SDK requests storage tokens from the VM instance metadata service. This slice accepts the account's canonical public-Azure Blob endpoint for bearer tokens. The catalog retains its existing store identity when you switch authentication methods for the same account, endpoint and container. Local tests exercise token requests for both VM identity types against a mock metadata service. For the live gate, point `KAFKA_POSTGRES_URL` at the disposable catalog, apply the identity environment above and run the same `tests/interop/security.py` command on the VM. It produces over TLS, kills and restarts the broker, then reads the original record at offset 0 and the next write at offset 1. For qualification on the benchmark VM, use a dedicated account with shared-key access disabled. Confirm `allowSharedKeyAccess` is `false` before each run. First unset `KAFKA_AZURE_CLIENT_ID` to test the system-assigned identity. Then set it to the client ID of the user-assigned identity attached to the same VM and repeat the test with a fresh topic. Grant both principals container-scoped access and retain each run’s offsets separately. Both live checks are pending.

### Mirror a topic from Apache Kafka

Build the binaries from current source. Give the worker the same PostgreSQL and Blob settings as the destination broker. On the source Kafka cluster, grant its principal `Read`, `Describe` and `DescribeConfigs` for the selected topic. A separate source producer needs write access. The worker reads partitions directly and stores its positions in PostgreSQL.

```sh
# Start the worker against an existing source topic.
kafka-broker mirror --source "$APACHE_BOOTSTRAP" --topic orders

# In another terminal, serve the mirrored topic to consumers.
kafka-broker --diskless --listen 127.0.0.1:19092

# Fork the currently published prefix and serve its writable child.
kbr branch create replay --from prod --topic orders
kafka-broker --diskless --branch replay --listen 127.0.0.1:29092
```

For a TLS-protected source, set the protocol and mechanism explicitly. Use the hostname from the source provider as the bootstrap address. Kbr verifies both the bootstrap certificate and each advertised broker's certificate against its own hostname. It authenticates again on each new connection.

```sh
export KBR_MIRROR_SECURITY_PROTOCOL=SASL_SSL
export KBR_MIRROR_SASL_MECHANISM=SCRAM-SHA-512
export KBR_MIRROR_SASL_USERNAME=mirror
# Supply KBR_MIRROR_SASL_PASSWORD from your secret store.
# For a private CA, also set KBR_MIRROR_TLS_CA_FILE to its PEM bundle.
kafka-broker mirror --source "$APACHE_BOOTSTRAP" --topic orders
```

| Upstream setting | Supported values |
| --- | --- |
| `KBR_MIRROR_SECURITY_PROTOCOL` | `SSL` for TLS-only or `SASL_SSL` for authenticated TLS. The local Compose demo uses `SASL_PLAINTEXT`, and an unconfigured worker uses plain TCP. |
| `KBR_MIRROR_SASL_MECHANISM` | `SCRAM-SHA-256`, `SCRAM-SHA-512` or `PLAIN` for authenticated TLS. The default SASL mechanism is `PLAIN`. |
| `KBR_MIRROR_TLS_CA_FILE` | PEM trust bundle. Omit it to use the operating system trust store. |
| `KBR_MIRROR_SASL_USERNAME`, `KBR_MIRROR_SASL_PASSWORD` | Both are required for SASL. Supplying only the credential pair preserves the existing isolated demo's unencrypted SASL/PLAIN behavior. |

The source transport is tested against stock Apache Kafka 4.4.0. For Amazon MSK's SCRAM option use SHA-512. Confluent Cloud API keys and Azure Event Hubs connection strings use PLAIN over TLS. With Event Hubs, the SAS username is the literal `$ConnectionString`. [MSK SCRAM limitations](https://docs.aws.amazon.com/msk/latest/developerguide/msk-password-limitations.html) · [Confluent Cloud client settings](https://docs.confluent.io/cloud/current/cp-component/clients-cloud-config.html) · [Event Hubs client settings](https://learn.microsoft.com/en-us/azure/event-hubs/apache-kafka-configurations)

The worker sends its client name and version via ApiVersions v3 before SASL. Live vendor qualification is pending. In addition to authentication, the mirror needs the Metadata, DescribeConfigs, ListOffsets and Fetch versions implemented here, stable topic IDs, and the source characteristics described below. The stock Kafka test uses separate bootstrap and advertised hostnames. For both SCRAM mechanisms it verifies read-only source access, resuming from a checkpoint after SIGKILL, and independent writes to a fork. It also checks rejection of incorrect passwords, untrusted CAs and hostname mismatches. Run `tests/interop/mirror-secure.sh` from a source checkout with Docker Compose. [Local mirror demo](../README.md#try-a-writable-fork-of-an-apache-kafka-topic)

On first use, the worker probes each partition at Kafka’s earliest offset before creating the mirror topic in PostgreSQL. A full first batch keeps its original base offset. If retention or `DeleteRecords` has removed part of that batch, the worker skips the records left in it. For example, a batch at offsets 2–3 with a source log start of 3 gives a mirror start of 4. An empty partition starts at its source end offset. Existing mirrors always resume from their durable heads. At restart the worker verifies its last published batch against Kafka while the batch remains readable. If retention overtakes that verification, the worker resamples the source bounds and can resume at its durable head when Kafka still retains every unread offset. If the source deletes unread offsets, the worker reports a retention gap.

The worker groups Fetch requests by leader and long-polls up to 500 ms with a one-byte minimum. It packs whole batches across partitions and successive fetches into each Blob object. The default linger is 3 ms (`KAFKA_PACK_LINGER_MS`, 0–250 ms). A pack holds up to 128 batches or 4 MiB. A larger supported batch gets its own object. After upload, one PostgreSQL transaction publishes the object ranges and advances all affected partition heads. Set `KBR_MIRROR_LOG=debug` to log one checkpoint per published object.

One worker can own a topic in a destination catalog. A second worker for that topic exits with a lock diagnostic. Different topics can run concurrently. The worker refreshes metadata and retries transient connection, leader and storage failures with backoff. It observes Kafka throttle delays. After a process restart or a lost commit response it reads the committed heads before resuming.

Clients can consume the mirrored root and write to its children. A current-head fork captures the last locally published offset in each partition. For a historical fork, pass an RFC3339 time with its timezone:

```sh
kbr branch create replay --from prod --topic orders --topic payments --at '2026-12-13T09:00:00Z'
```

The cutoff uses the time each batch became visible in Kbr's PostgreSQL catalog. A record can already be readable in Apache Kafka and carry a producer timestamp before the cutoff, yet arrive too late to appear in the branch. Every selected partition uses that same cutoff. A partition with no published batch by that time stays empty if it already existed in the mirror catalog. The parent continues following Kafka, and the child can write at its own next offset.

The worker supports a fixed partition set, `cleanup.policy=delete` and contiguous, nontransactional magic-2 batches. Header keys must be valid UTF-8. Header values can contain arbitrary bytes. A changed source topic ID, detected history divergence, authentication or authorization failure, or an unsupported batch stops the worker. History below the source log start is unavailable for divergence checks. A partition-count change or permanent loss of unread history requires a fresh catalog. Test managed Kafka services separately before relying on them.

#### Measure mirror lag

Run the following once to sample every partition of an existing mirrored topic. Use the same upstream security settings as the worker. The status command can run while the worker is stopped.

```sh
kafka-broker mirror status --source "$APACHE_BOOTSTRAP" --topic orders
```

The JSON report includes the source cluster and topic IDs and the UTC start and end of the sample. For each partition, `source_start` is Kafka’s earliest readable offset, `source_end` is its exclusive end, and `mirror_next` is the next offset durably recorded in PostgreSQL. The command samples the earliest offsets first, reads all catalog heads in one snapshot, then samples the source ends. Producers can advance during this interval.

| State | Meaning | `lag_offsets` |
|---|---|---|
| `caught_up` | The two ends matched when sampled. A stopped worker can also be caught up. | 0 |
| `behind` | Kafka has offsets awaiting publication in the mirror. | `source_end - mirror_next` |
| `retention_gap` | Kafka has already deleted offsets the mirror needs. | `null` |
| `source_truncated` | The recorded mirror head exceeds the current source end. | `null` |

A complete report exits successfully, including when it reports a gap. Check the per-partition states when monitoring. A changed source identity or a failed sample exits with an error. The command uses the Kafka and PostgreSQL connections only. The PostgreSQL login needs database `CONNECT`, schema `USAGE`, and `SELECT` on `kafka_diskless.topics` and `kafka_diskless.root_partitions`.

#### Run the mirror under systemd

For a worker installed at `/usr/local/bin/kafka-broker`, use a service such as the following. Put the source address (`APACHE_BOOTSTRAP`), catalog and Blob settings, and any source credentials in a protected `/etc/kbr/mirror.env` file. Use a service account that can run the binary.

```ini
[Unit]
Description=Kbr mirror for orders
After=network-online.target
Wants=network-online.target

[Service]
User=kbr
EnvironmentFile=/etc/kbr/mirror.env
ExecStart=/usr/local/bin/kafka-broker mirror --source ${APACHE_BOOTSTRAP} --topic orders
Restart=always
RestartSec=15s

[Install]
WantedBy=multi-user.target
```

With `Restart=always`, systemd also restarts workers that exited on a fatal error. If the same diagnostic recurs, stop the unit, correct the cause and start it again. Published records and existing forks remain readable while ingestion is stopped.

### Serve several branches and administer the catalog

For an existing branch named `replay`, start both Kafka listeners in one broker process. Repeat `--branch-listener NAME,BIND,ADVERTISE` for other existing branches. Each listener advertises its own Kafka endpoint and cluster identity.

```sh
kafka-broker --diskless --listen 127.0.0.1:9092 \
  --branch-listener replay,127.0.0.1:19092,127.0.0.1:19092
```

For operators without catalog credentials, run `kbr admin serve 127.0.0.1:19091` with the PostgreSQL and Blob settings on the service host. Provision a random bearer secret of at least 32 bytes in `KBR_ADMIN_TOKEN` on both ends. The client sets `KBR_ADMIN_ADDR=127.0.0.1:19091` and uses the regular `kbr` commands. For remote access, forward the loopback port over SSH. Possession of the token grants every supported administrative operation.

```sh
kbr branch create replay --from prod --topic orders
kbr retention prod --topic orders --partition 0 --before 1000
kbr branch delete replay
kbr gc --min-age-seconds 3600
```

Retention moves a partition's earliest readable offset to a complete batch boundary. A surviving branch can still read its pinned prefix. Deletion removes the branch identity and its group state. Garbage collection removes an entire packed object only when no reachable batch uses it. GC uses a one-hour minimum object age by default, measured from catalog registration. The first sweep registers any previously unknown legacy upload under an owned generation. Retention and deletion apply immediately.

Kafka magic-2 batches can use gzip, Snappy, LZ4 or Zstandard. An object holds up to 128 batches with a 4 MiB size target. A valid batch larger than 4 MiB gets its own object. Set `KAFKA_PACK_LINGER_MS` (0–250, default 3) to control the time spent waiting for concurrent writes to fill an object. A producer that waits for each acknowledgment before sending another batch offers fewer opportunities to pack. Compressed record bytes are stored in their original form. PostgreSQL indexes each new batch's maximum timestamp. The first timestamp search over older unindexed batches backfills their maxima as it reads them.

### Scheduled retention and garbage collection

Run one supervised maintenance process for each branch and topic that needs a retention policy. Give it the same catalog and Blob settings as the diskless listener. This example enforces seven days or 1 GiB per partition, whichever removes more of the prefix.

```sh
kbr maintain prod --topic orders --retention-ms 604800000 --retention-bytes 1073741824
```

Each sweep runs on startup and then every 300 seconds by default. Set `--interval-seconds` to change it. Size counts stored Kafka batch bytes across the visible partition, including a child’s inherited prefix. Age uses the maximum record timestamp in each batch. A newer batch, or a legacy batch without an indexed timestamp, stops age-based deletion of the prefix. Both limits advance only at whole-batch boundaries. Other branches keep their own starts. After each sweep, the worker runs catalog-wide GC with a default one-hour grace period. Set `--gc-min-age-seconds` to change it. Restart the worker for a recreated branch.

The diskless broker gathers and uploads its next object while it records the preceding one. Accepted batches in each packed object publish in one manifest transaction. Root commit-time checkpoints are sealed together. Reads of adjacent batches share a Blob range request and check each batch digest. A partition fetch can have four range GETs in flight and returns batches in Kafka offset order. Set `KAFKA_BLOB_READ_CONCURRENCY` to 1 for serial reads or to a value up to 16 for more overlap on cold storage. Within one partition response the broker plans up to 64 ranges and examines up to 512 batch manifests. A consumer reading a long history receives a contiguous prefix and continues at the next offset; the advertised high watermark still covers the entire visible partition. Successful uploads populate the cache on the writing listener. `KAFKA_BLOB_CACHE_BYTES` controls the per-listener byte budget (default 64 MiB, zero disables caching).

### Parallel Blob reads

On `main`, a partition Fetch can read four Blob ranges concurrently by default. In three runs against a private Azure Blob container in Central US, a cold four-way reader returned the same 320 batches about four times faster than the serial reader in `v0.3.0-preview`. Each pair of readers fetched the same 40 objects. The probe checked offsets 0–319 and compared the complete response record bytes. The times include the HTTPS trip from the broker host to Central US.

| Cold reader | Run 1 | Run 2 | Run 3 | Median |
| --- | ---: | ---: | ---: | ---: |
| Preview release, serial | 2,005 ms | 1,893 ms | 1,941 ms | 1,941 ms |
| Four concurrent reads | 635 ms | 480 ms | 488 ms | 488 ms |

To repeat it, use the preview binary for the writer and serial reader in the [benchmark setup](faq.md#reproduce-the-comparison). Start a third broker built from `main` against the same disposable catalog and container. The script creates a fresh topic for each run, so both readers start cold for its objects.

```sh
# In a separate terminal with the same storage settings
KAFKA_BLOB_READ_CONCURRENCY=4 ./target/release/kafka-broker --diskless --listen 127.0.0.1:19103

# With the preview reader on 19101 and the writer on 19102
for run in 1 2 3; do
  python tests/interop/fetch-wake.py 127.0.0.1:19101 127.0.0.1:19102 --packed-only --compare-reader 127.0.0.1:19103
done
```

### Consumer groups in diskless mode

Set `bootstrap.servers` to the desired branch listener, keep the same `group.id`, and call `subscribe()`. The stock Java 4.4.0 acceptance test uses `enable.auto.commit=false` and `commitSync()`. The committed offset identifies the next record to read. Offset metadata and the optional leader epoch are persisted with it.

The tested configurations are `group.protocol=classic` with the Java range assignor and `group.protocol=consumer` with `group.remote.assignor=range`. The latter supports dynamic members subscribing by topic name. It uses one-second heartbeats and an eight-second session lease. PostgreSQL serializes changes to membership and positions for each branch and group. Once a member expires, the coordinator can reassign its partitions.

A current-head fork copies committed positions for its selected partitions, including commit metadata. It caps each position at the corresponding partition's fork end. Active members join the child separately. With a historical `--at` fork, each group starts with empty positions and the Kafka consumer's `auto.offset.reset` governs its first read. [Run the restart test](../tests/interop/README.md#branch-isolated-consumer-groups)

## Run the local-disk reference mode

This mode stores partitions in local segment files and does not support branches. It serves as a durability reference for the test harness. Install Rust with rustup, clone this repository, and run:

```sh
cargo build --release --locked
./target/release/kafka-broker --data-dir ./data
```

The broker listens on `127.0.0.1:9092`. For a client on another machine, set both addresses to the host and port that the client can reach:

```sh
./target/release/kafka-broker --listen "$BROKER_ENDPOINT" \
  --advertise "$BROKER_ENDPOINT" --data-dir ./data --segment-bytes 1048576
```

The listener uses plaintext. Each running broker needs an exclusive data directory. Reuse that directory on restart to recover cluster and topic IDs, record offsets, and data.

The three-voter Raft broker and its failover harness are archived in the [v0.2.0 runbook](https://github.com/manojpardeshi/kbr/blob/v0.2.0/docs/run-broker.md).

### Client configuration for the local-disk mode

These limits apply only to the local-disk mode. The diskless mode also supports idempotent producers and consumer groups.

Use Kafka Java client 4.4.0. Create topics explicitly with replication factor one. Set `enable.idempotence=false` and `acks=all` on producers. Any Kafka compression type works. On consumers, use `assign` and `seek` with `enable.auto.commit=false`. This mode supports API negotiation, topic metadata and creation, producing, fetching, and offset lookup.

Each partition stores Kafka magic-2 batches in offset-named segment files. Appends are serialized per partition. A successful acknowledged write has been synced to local disk. On startup, the broker verifies checksums, rebuilds the in-memory batch index, and discards an incomplete tail of the active segment. Corruption in a sealed segment fails recovery.

## Verify a build

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```

For the two-host durability test, set `BROKER_ENDPOINT` to a reachable address, pick a fresh topic, and use an absolute local checkpoint path. Start the broker with a 1048576-byte segment limit. On the client host with Maven and JDK 21, run:

```sh
tests/interop/run.sh write "$BROKER_ENDPOINT" "$TOPIC" "$CHECKPOINT"
```

Send SIGKILL to the test broker, restart the same binary against its original data directory, then run:

```sh
tests/interop/run.sh verify "$BROKER_ENDPOINT" "$TOPIC" "$CHECKPOINT"
```

See the [interoperability guide](../tests/interop/README.md) for stock-client acceptance workloads.

Use a fresh topic and checkpoint for each run. Record `git rev-parse HEAD` on both machines to identify the exact build and harness.

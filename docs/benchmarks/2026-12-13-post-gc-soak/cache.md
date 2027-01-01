# Reading a writable branch with a 72 KiB Blob cache

A fresh child broker at candidate `180fd808` read three inherited Kafka batches. Each batch occupied its own 32,845-byte object. With `KAFKA_BLOB_CACHE_BYTES=73728`, two ranges fit in the cache. After the third range was fetched, rereading the oldest range needed one Blob GET.

| Read sequence | Partition | Blob GET requests |
|---|---:|---:|
| First read | 0 | 1 |
| First read | 1 | 1 |
| Repeat | 0 | 0 |
| Repeat | 1 | 0 |
| First read | 2 | 1 |
| Repeat | 2 | 0 |
| Revisit oldest range | 0 | 1 |
| Repeat reloaded range | 0 | 0 |

A fresh librdkafka consumer verified the topic, partition, offset 0, key and 32 KiB value on every read. Each miss produced HTTP 206 for the expected object. Unique HEAD requests bound each observation in the emulator access log. Byte positions in the JSON refer to the uncompressed trace. [Samples](cache-samples.json) · [Azurite requests](cache-requests.log.gz)

The test used the packaged Apple Silicon candidate, PostgreSQL 17.12, Azurite 3.35.0 and librdkafka 2.16.0 in a separate disposable fixture. The same probe also passed through the [runtime review script](../../../tests/interop/runtime-review.sh) and [Ubuntu ARM64 CI](https://github.com/manojpardeshi/kbr/pull/32/checks). To reproduce in an existing disposable PostgreSQL and Azurite test fixture with a running root broker and access logging enabled, run the following with the interoperability dependencies installed:

```sh
python3 tests/interop/branch-cache.py --root 127.0.0.1:9092 --bin-dir target/release
```

The measurements count requests at the Blob service boundary. The cache limit governs retained payload ranges in the child broker. Process memory and the filesystem cache were outside this measurement.

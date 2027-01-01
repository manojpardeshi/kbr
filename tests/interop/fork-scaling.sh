#!/usr/bin/env bash
# Run the Azurite fork benchmark in an isolated fixture, preserving its evidence.
set -euo pipefail
umask 077

if (( $# < 1 )); then
  echo 'Usage: fork-scaling.sh NEW_RUN_DIRECTORY [benchmark options]' >&2
  exit 2
fi
: "${BIN_DIR:?Set BIN_DIR to the directory containing kbr and kafka-broker}"
: "${SOAK_PYTHON:?Set SOAK_PYTHON to a Python with confluent-kafka and psycopg}"
: "${SOAK_NODE_MODULES:?Set SOAK_NODE_MODULES to the Azurite and @azure/storage-blob node_modules}"
BIN_DIR=$(cd "$BIN_DIR" && pwd -P)
SOAK_NODE_MODULES=$(cd "$SOAK_NODE_MODULES" && pwd -P)
export BIN_DIR SOAK_NODE_MODULES
python_dir=$(cd "$(dirname "$SOAK_PYTHON")" && pwd -P)
export SOAK_PYTHON="$python_dir/$(basename "$SOAK_PYTHON")"
"$SOAK_PYTHON" -c 'import confluent_kafka, psycopg'

interop=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
run_dir=$1
shift
mkdir -- "$run_dir"
cp "$interop/soak/run.sh" "$run_dir/run.sh"
# The supervisor runs soak.py in the new fixture directory. Keep imports
# relative to the actual benchmark in the checkout.
ln -s "$interop/fork-scaling.py" "$run_dir/soak.py"
export KAFKA_BLOB_CACHE_BYTES=0
export SOAK_SAMPLE_SECONDS=3600
exec bash "$run_dir/run.sh" "$@"

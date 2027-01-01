#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 4 ]]; then
  echo "Usage: $0 PHASE HOST:PORT[,HOST:PORT...] TOPIC CHECKPOINT" >&2
  exit 2
fi
case $1 in
  write|verify|tls-scram|codec-write|codec-lookup|codec-audit|\
  crash-producer|crash-probe-upload|crash-probe-commit|branch-seed|branch-diverge|branch-audit|\
  groups-seed|groups-classic-commit|groups-classic-audit|groups-consumer-commit|groups-consumer-audit|\
  pit-write|pit-audit|multi-write|multi-audit|partitions-write|partitions-audit) ;;
  *) echo "Unknown phase: $1" >&2; exit 2 ;;
esac

if [[ -z ${JAVA_HOME:-} && -x /usr/libexec/java_home ]]; then
  JAVA_HOME=$(/usr/libexec/java_home -v 21)
  export JAVA_HOME
fi
if [[ -n ${JAVA_HOME:-} ]]; then
  export PATH="$JAVA_HOME/bin:$PATH"
fi

directory=$(cd -- "$(dirname -- "$0")" && pwd)
checkpoint=$4
if [[ $checkpoint != /* ]]; then
  checkpoint="$PWD/$checkpoint"
fi
if [[ -n ${KAFKA_INTEROP_BUNDLE:-} ]]; then
  exec java -Dorg.slf4j.simpleLogger.defaultLogLevel=warn \
    -cp "$KAFKA_INTEROP_BUNDLE/harness.jar:$KAFKA_INTEROP_BUNDLE/lib/*" \
    interop.KafkaInterop "$1" "$2" "$3" "$checkpoint"
fi
# Use the coordinates declared in pom.xml so Maven can skip plugin-prefix lookup.
exec mvn -q -B -f "$directory/pom.xml" \
  "-Dinterop.build.directory=${KAFKA_INTEROP_BUILD_DIR:-$directory/target}" \
  "-Dinterop.phase=$1" "-Dinterop.bootstrap=$2" \
  "-Dinterop.topic=$3" "-Dinterop.checkpoint=$checkpoint" compile org.codehaus.mojo:exec-maven-plugin:exec

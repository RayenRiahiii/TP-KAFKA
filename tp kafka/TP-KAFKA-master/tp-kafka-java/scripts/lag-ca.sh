#!/usr/bin/env sh
set -eu

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}"
: "${KAFKA_HOME:?KAFKA_HOME is not set}"

"${KAFKA_HOME}/bin/kafka-consumer-groups.sh" --bootstrap-server "${BOOTSTRAP}" --describe --group ca-1

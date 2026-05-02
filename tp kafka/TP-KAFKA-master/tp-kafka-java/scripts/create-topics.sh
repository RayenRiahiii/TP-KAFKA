#!/usr/bin/env sh
set -eu

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}"
mvn exec:java -Dexec.mainClass=tn.utm.kafka.TopicInitializer -Dexec.args="--bootstrap ${BOOTSTRAP}"

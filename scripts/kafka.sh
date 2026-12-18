#!/usr/bin/env bash
# Run a Kafka CLI tool inside the broker container.  ./scripts/kafka.sh kafka-topics --list
set -euo pipefail
cd "$(dirname "$0")/.."
tool="$1"; shift
exec docker exec -i adv-kafka "/opt/kafka/bin/$tool.sh" --bootstrap-server localhost:19092 "$@"

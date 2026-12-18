#!/usr/bin/env bash
# Start Kafka, build the Spark image, create the topics.
set -euo pipefail
cd "$(dirname "$0")/.."
docker info >/dev/null 2>&1 || { open -a Docker 2>/dev/null || true; until docker info >/dev/null 2>&1; do sleep 2; done; }
./scripts/dc.sh up -d --wait kafka
./scripts/dc.sh --profile tools build spark
./kafka/create_topics.sh

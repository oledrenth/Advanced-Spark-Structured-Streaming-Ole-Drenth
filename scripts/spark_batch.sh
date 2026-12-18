#!/usr/bin/env bash
# spark-submit any script from this repo in the Docker image.  ./scripts/spark_batch.sh scripts/inspect_sinks.py
set -euo pipefail
cd "$(dirname "$0")/.."
script="$1"; shift
exec docker compose -f kafka/docker-compose.yml run --rm -T spark /opt/spark/bin/spark-submit --master 'local[1]' \
  --driver-java-options "-Dlog4j.configurationFile=file:/app/conf/log4j2.properties" "/app/$script" "$@" \
  2> >(grep -v -E 'Container|Network' >&2)

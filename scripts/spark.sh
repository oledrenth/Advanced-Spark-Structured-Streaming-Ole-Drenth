#!/usr/bin/env bash
# Run the streaming app with spark-submit (local[2]) in a throw-away container.
#   ./scripts/spark.sh --query tumbling --mode update --sink console
set -euo pipefail
cd "$(dirname "$0")/.."
exec docker compose -f kafka/docker-compose.yml run --rm -T spark /opt/spark/bin/spark-submit \
  --master 'local[2]' \
  --driver-java-options "-Dlog4j.configurationFile=file:/app/conf/log4j2.properties" \
  /app/spark/streaming_app.py "$@" 2> >(grep -v -E 'Container|Network' >&2)

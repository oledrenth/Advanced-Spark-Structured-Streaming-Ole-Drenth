#!/usr/bin/env bash
# Run a Python script from the local .venv against Kafka on localhost:39092 (Spark in local[2] mode).
#   ./scripts/local.sh spark/streaming_app.py --query tumbling --mode update
#   ./scripts/local.sh kafka/producer.py --file data/events_dirty.json
set -euo pipefail
cd "$(dirname "$0")/.."
if [ -d .jdk/Contents/Home ]; then export JAVA_HOME="$PWD/.jdk/Contents/Home"; elif [ -d .jdk/bin ]; then export JAVA_HOME="$PWD/.jdk"; fi
[ -n "${JAVA_HOME:-}" ] && export PATH="$JAVA_HOME/bin:$PATH"
export KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-localhost:39092}"
export PYTHONPATH="$PWD"
script="$1"; shift
exec .venv/bin/python "$script" "$@"

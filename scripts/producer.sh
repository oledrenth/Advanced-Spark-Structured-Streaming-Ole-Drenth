#!/usr/bin/env bash
# Run kafka/producer.py in a throw-away container.  ./scripts/producer.sh --file data/events_dirty.json
set -euo pipefail
cd "$(dirname "$0")/.."
exec docker compose -f kafka/docker-compose.yml run --rm -T spark python3 /app/kafka/producer.py "$@" 2> >(grep -v -E 'Container|Network' >&2)

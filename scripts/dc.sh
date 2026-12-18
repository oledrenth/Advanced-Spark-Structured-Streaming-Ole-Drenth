#!/usr/bin/env bash
# docker compose with the lab's compose file.  ./scripts/dc.sh ps
set -euo pipefail
cd "$(dirname "$0")/.."
exec docker compose -f kafka/docker-compose.yml "$@"

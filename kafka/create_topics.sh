#!/usr/bin/env bash
# (Re)create the lab topics. Single partition for events_raw / events_probe so the replay order
# (and therefore how the watermark advances) is deterministic and reproducible.
#   ./kafka/create_topics.sh            # all topics
#   ./kafka/create_topics.sh events_probe
set -euo pipefail
cd "$(dirname "$0")/.."
topics=("$@")
[ ${#topics[@]} -eq 0 ] && topics=(events_raw events_probe events_invalid agg_tumbling agg_sliding agg_session)
for t in "${topics[@]}"; do
  ./scripts/kafka.sh kafka-topics --delete --topic "$t" --if-exists >/dev/null 2>&1 || true
done
sleep 2
for t in "${topics[@]}"; do
  ./scripts/kafka.sh kafka-topics --create --topic "$t" --partitions 1 --replication-factor 1
done
./scripts/kafka.sh kafka-topics --list

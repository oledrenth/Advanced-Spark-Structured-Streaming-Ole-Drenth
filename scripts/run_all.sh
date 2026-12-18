#!/usr/bin/env bash
# Reproduce everything from scratch (about 10 minutes):
#   Kafka up + topics, replay the dirty dataset, validation, all window experiments, live probes,
#   Kafka-sink read-back, file-sink read-back, analysis reports.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p results/logs
./scripts/up.sh
./scripts/producer.sh --file data/events_dirty.json --topic events_raw
{ echo '$ ./scripts/spark.sh --query validate --fresh'; ./scripts/spark.sh --query validate --fresh 2>&1 | grep -v ResolveWriteToStream; } > results/logs/01_validate.txt
./scripts/kafka.sh kafka-console-consumer --topic events_invalid --from-beginning --timeout-ms 8000 2>/dev/null > results/01_events_invalid_topic.jsonl || true
./scripts/run_windows.sh
./scripts/kafka.sh kafka-console-consumer --topic agg_sliding --from-beginning --property print.key=true \
  --property key.separator=' | ' --timeout-ms 8000 2>/dev/null > results/23_agg_sliding_topic.txt || true
./scripts/run_probe.sh 50 --query tumbling --mode update --sink batchlog --fresh --tag probe
./scripts/run_probe.sh 51 --query tumbling --mode append --sink batchlog --fresh --tag probe
./scripts/run_probe.sh 52 --query sliding  --mode update --sink batchlog --fresh --tag probe
./scripts/run_probe.sh 53 --query session  --mode append --sink batchlog --fresh --tag probe
./scripts/spark_batch.sh scripts/inspect_sinks.py 2>&1 | grep -v WARN > results/logs/60_inspect_sinks.txt
./scripts/reports.sh

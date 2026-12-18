#!/usr/bin/env bash
# Live watermark / boundary probe on topic events_probe (hand-written events in data/probe/,
# the original dataset is not touched). The query runs with a 2-second processing-time trigger
# while the 4 probe phases are produced ~10 s apart, so each phase lands in its own micro-batch:
#   phase1  exact window boundaries, a sliding-window event, a session sequence, one garbage line
#   phase2  10:30 -> watermark moves to 10:20
#   phase3  late events: 10:21 (behind max, ahead of watermark), 10:14 and 10:04 (behind watermark)
#   phase4  11:00 -> watermark 10:50, closes the earlier windows (append mode emits them now)
#   ./scripts/run_probe.sh <NN> <spark args...>
set -uo pipefail
cd "$(dirname "$0")/.."
n="$1"; shift
name="${n}_probe_$(echo "$*" | sed -E 's/--query |--mode |--sink |--fresh|--tag [^ ]+|--gap |--watermark //g; s/[^A-Za-z0-9]+/_/g; s/_+$//')"
log="results/logs/${name}.txt"
./kafka/create_topics.sh events_probe >/dev/null 2>&1
echo "\$ ./scripts/spark.sh --topic events_probe --trigger '2 seconds' --run-seconds 75 $*" > "$log"
./scripts/spark.sh --topic events_probe --trigger "2 seconds" --run-seconds 75 "$@" >> "$log" 2>&1 &
pid=$!
for _ in $(seq 1 120); do grep -q "^\[app\] started" "$log" && break; sleep 0.5; done
sleep 4
for ph in phase1_boundaries phase2_advance phase3_late phase4_flush; do
  echo ">>> $(date -u +%H:%M:%S) producing data/probe/$ph.json" >> "$log"
  ./scripts/producer.sh --file "data/probe/$ph.json" --topic events_probe --quiet >> "$log" 2>&1
  sleep 10
done
wait "$pid"
grep -v ResolveWriteToStream "$log" > "$log.tmp" && mv "$log.tmp" "$log"
echo "wrote $log"

#!/usr/bin/env bash
# Experiments A/B/C + output modes + sinks on the full dirty dataset (topic events_raw).
# Every run uses its own checkpoint (checkpoints/<query>_<mode>_<sink>[_tag]) and --fresh.
# Raw output of each run -> results/logs/<NN>_<name>.txt
#   ./scripts/run_windows.sh            (all)      ./scripts/run_windows.sh 12   (one run by number)
set -uo pipefail
cd "$(dirname "$0")/.."
mkdir -p results/logs
only="${1:-}"
run() {  # run <NN> <logname> <spark args...>
  local n="$1" log="$2"; shift 2
  [ -n "$only" ] && [ "$only" != "$n" ] && return 0
  echo ">>> [$n] $log: $*"
  { echo "\$ ./scripts/spark.sh $*"; ./scripts/spark.sh "$@" 2>&1 | grep -v ResolveWriteToStream; } > "results/logs/${n}_${log}.txt"
  grep -E '^\[app\] (QUERY REJECTED|finished)' "results/logs/${n}_${log}.txt" | cut -c1-220
}
# --- tumbling (5 min) ---
run 10 tumbling_update_console   --query tumbling --mode update   --sink console  --fresh
run 11 tumbling_complete_batchlog --query tumbling --mode complete --sink batchlog --fresh
run 12 tumbling_append_batchlog  --query tumbling --mode append   --sink batchlog --fresh
run 13 tumbling_append_json      --query tumbling --mode append   --sink json     --fresh
run 14 tumbling_append_parquet   --query tumbling --mode append   --sink parquet  --fresh
run 15 tumbling_append_nowm_ERR  --query tumbling --mode append   --sink console  --fresh --watermark none --tag nowm
run 16 tumbling_update_json_ERR  --query tumbling --mode update   --sink json     --fresh
run 17 tumbling_complete_json_ERR --query tumbling --mode complete --sink json    --fresh
# --- sliding (5 min / 1 min) ---
run 20 sliding_update_batchlog   --query sliding --mode update   --sink batchlog --fresh
run 21 sliding_complete_batchlog --query sliding --mode complete --sink batchlog --fresh
run 22 sliding_append_batchlog   --query sliding --mode append   --sink batchlog --fresh
run 23 sliding_update_kafka      --query sliding --mode update   --sink kafka    --fresh
run 24 sliding_complete_console_sensor31 --query sliding --mode complete --sink console --fresh --device sensor-31 --tag sensor31
# --- session (2 min gap) ---
run 30 session_append_batchlog   --query session --mode append   --sink batchlog --fresh
run 31 session_update_console_ERR --query session --mode update  --sink console  --fresh
run 32 session_complete_batchlog --query session --mode complete --sink batchlog --fresh
run 33 session_gap1_complete     --query session --mode complete --sink batchlog --fresh --gap "1 minute"   --tag gap1
run 34 session_gap5_complete     --query session --mode complete --sink batchlog --fresh --gap "5 minutes"  --tag gap5
run 35 session_gap10_complete    --query session --mode complete --sink batchlog --fresh --gap "10 minutes" --tag gap10
run 36 session_append_json       --query session --mode append   --sink json     --fresh
# --- watermark: same data, but replayed in micro-batches of 100 records ---
run 40 tumbling_update_trickle100 --query tumbling --mode update --sink batchlog --fresh --max-offsets-per-trigger 100 --tag trickle100
run 41 tumbling_update_trickle20  --query tumbling --mode update --sink batchlog --fresh --max-offsets-per-trigger 20  --tag trickle20
run 42 sliding_update_trickle100  --query sliding  --mode update --sink batchlog --fresh --max-offsets-per-trigger 100 --tag trickle100
run 43 session_complete_trickle100 --query session --mode complete --sink batchlog --fresh --max-offsets-per-trigger 100 --tag trickle100
run 44 tumbling_update_trickle100_nowm --query tumbling --mode update --sink batchlog --fresh --max-offsets-per-trigger 100 --watermark none --tag trickle100_nowm

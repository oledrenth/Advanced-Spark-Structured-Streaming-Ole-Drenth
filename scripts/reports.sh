#!/usr/bin/env bash
# Regenerate the analysis files results/01..04_*.txt from the raw run outputs (pure Python, no Spark).
set -euo pipefail
cd "$(dirname "$0")/.."
PY="python3 -I"; B=results/batchlog
$PY scripts/check.py validation > results/01_validation_check.txt
{
for f in tumbling_complete_batchlog tumbling_append_batchlog tumbling_update_batchlog_trickle100 tumbling_update_batchlog_trickle20 tumbling_update_batchlog_trickle100_nowm; do echo "## $f"; $PY scripts/check.py windows tumbling $B/$f.jsonl; done
for f in sliding_complete_batchlog sliding_update_batchlog sliding_append_batchlog sliding_update_batchlog_trickle100; do echo "## $f"; $PY scripts/check.py windows sliding $B/$f.jsonl; done
for f in session_complete_batchlog session_append_batchlog session_complete_batchlog_trickle100; do echo "## $f"; $PY scripts/check.py windows session $B/$f.jsonl; done
for g in 1 5 10; do echo "## session_complete_batchlog_gap$g"; $PY scripts/check.py windows session $B/session_complete_batchlog_gap$g.jsonl --gap $g; done
} > results/02_window_checks.txt
final() {  # final() <jsonl> <python filter on r>  -> rows of the last batch matching the filter
  $PY - "$1" "$2" <<'EOF'
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1])]; last = max(r["batch_id"] for r in rows)
for r in sorted(rows, key=lambda r: (r["device_id"], r["window_start"])):
    if r["batch_id"] == last and eval(sys.argv[2]):
        print(f"  spark: {r['device_id']:<10} [{r['window_start']} .. {r['window_end']})  events={r['events']}  "
              f"first={r['first_event']}  last={r['last_event']}")
EOF
}
{
echo "### Experiment A - tumbling 5 min: sensor-36 has events 7 s after a boundary (complete mode, final batch)"
$PY scripts/check.py device sensor-36
final $B/tumbling_complete_batchlog.jsonl "r['device_id']=='sensor-36'"
echo; echo "### Experiment B - sliding 5 min / 1 min: windows containing sensor-36's 11:55:07.063295 event"
final $B/sliding_complete_batchlog.jsonl "r['device_id']=='sensor-36' and r['window_start']<'2025-12-17 12:00' and r['window_end']>'2025-12-17 11:55'"
echo; echo "### Experiment C - session windows for sensor-41, gap 1 / 2 / 5 / 10 min"
$PY scripts/check.py device sensor-41
for g in gap1 "" gap5 gap10; do
  echo "  -- ${g:-gap2}:"; final "$B/session_complete_batchlog${g:+_$g}.jsonl" "r['device_id']=='sensor-41'"
done
echo; echo "### Session statistics over all devices (python reference; Spark matched it 1:1, see 02_window_checks.txt)"
$PY scripts/check.py sessions-by-gap 1 2 5 10
echo; echo "### Lateness of the replay order"
$PY scripts/check.py lateness
} > results/03_experiments_ABC.txt
$PY scripts/watermark_report.py > results/04_watermark_report.txt
ls -1 results/0*.txt

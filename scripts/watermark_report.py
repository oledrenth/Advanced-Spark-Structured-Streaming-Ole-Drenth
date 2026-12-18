"""Watermark analysis of the trickle runs (results/progress/*.json) -> stdout.
  1) dropped rows per run, 2) per-batch view of the tumbling trickle100 run,
  3) model check: which watermark does Spark use to drop late rows in batch b?
     Each micro-batch holds `per` Kafka records; predicted drops = distinct (window, device) partial
     aggregates whose window end <= threshold, compared with numRowsDroppedByWatermark.
    python3 scripts/watermark_report.py
"""
import json
import os
import sys
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(__file__))
import check  # noqa: E402

os.chdir(check.ROOT)
EPOCH = datetime(1970, 1, 1)


def summary(name):
    return list(json.load(open(f"results/progress/{name}.json"))["summary"].values())[0]


def wmp(s):
    return datetime.strptime(s[:23], "%Y-%m-%dT%H:%M:%S.%f") if s else EPOCH


evs = check.valid_events()
print("== 1. rows dropped by the watermark per run")
for name in ["tumbling_update_batchlog_trickle100", "tumbling_update_batchlog_trickle20",
             "sliding_update_batchlog_trickle100", "session_complete_batchlog_trickle100",
             "tumbling_update_batchlog_trickle100_nowm", "tumbling_update_console",
             "sliding_update_batchlog", "session_append_batchlog"]:
    b = summary(name)
    dropped = sum(x["numRowsDroppedByWatermark"] or 0 for x in b)
    print(f"{name:<42} batches={len(b):<3} input={sum(x['numInputRows'] for x in b):<5} "
          f"rows_dropped_by_watermark={dropped:<5} final_watermark={b[-1]['watermark']}")

print("\n== 2. tumbling trickle100 per batch (100 Kafka records per micro-batch)")
for x in summary("tumbling_update_batchlog_trickle100"):
    print(f"  batch {x['batchId']:>2}: in={x['numInputRows']:<4} watermark={x['watermark']} "
          f"max_event_time={x['maxEventTime']} dropped={x['numRowsDroppedByWatermark']} state_rows={x['stateRowsTotal']}")

print("\n== 3. model check: current vs previous batch's watermark as the late-row threshold")
for name, per, kind in [("tumbling_update_batchlog_trickle100", 100, "tumbling"),
                        ("tumbling_update_batchlog_trickle20", 20, "tumbling"),
                        ("sliding_update_batchlog_trickle100", 100, "sliding")]:
    b = summary(name)
    wm = [wmp(x["watermark"]) for x in b]
    obs = [x["numRowsDroppedByWatermark"] for x in b]

    def model(use_prev):
        res = []
        for i in range(len(b)):
            thr = (wm[i - 1] if i else EPOCH) if use_prev else wm[i]
            groups = set()
            for off, dev, ts, _ in evs:
                if off // per != i:
                    continue
                starts = [check.floor_to(ts, 5)] if kind == "tumbling" else \
                    [check.floor_to(ts, 1) - timedelta(minutes=k) for k in range(5)]
                groups |= {(s, dev) for s in starts if s + timedelta(minutes=5) <= thr}
            res.append(len(groups))
        return res
    cur, prev = model(False), model(True)
    print(f"{name}: observed total {sum(obs)}")
    print(f"   model 'current batch watermark'  total {sum(cur):<4} per-batch identical: {cur == obs}")
    print(f"   model 'previous batch watermark' total {sum(prev):<4} per-batch identical: {prev == obs}")
    if len(obs) <= 10:
        print(f"   observed {obs}\n   current  {cur}\n   previous {prev}")

print("\n== 4. concrete events from the tumbling trickle100 run (late-row threshold = previous batch's watermark)")
b = summary("tumbling_update_batchlog_trickle100")
wm = [wmp(x["watermark"]) for x in b]
out = [json.loads(line) for line in open("results/batchlog/tumbling_update_batchlog_trickle100.jsonl")]
emitted = {(r["batch_id"], r["device_id"], r["window_start"][:19]) for r in out}
shown, maxseen = {"dropped": 0, "late_but_accepted": 0}, None
for off, dev, ts, _ in evs:
    bid = off // 100
    thr = wm[bid - 1] if bid else EPOCH
    win = check.floor_to(ts, 5)
    kind = "dropped" if win + timedelta(minutes=5) <= thr else \
        ("late_but_accepted" if maxseen and ts < maxseen else None)
    if kind and bid >= 2 and shown[kind] < 2:
        shown[kind] += 1
        print(f"  [{kind}] offset {off} {dev} event_time={ts} window [{win.time()}..{(win + timedelta(minutes=5)).time()}) "
              f"batch {bid}, max event time seen before={maxseen}, threshold={thr}, "
              f"row for this window emitted in batch {bid}: {(bid, dev, str(win)) in emitted}")
    maxseen = ts if maxseen is None else max(maxseen, ts)

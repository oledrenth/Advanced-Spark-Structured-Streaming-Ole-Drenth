"""Independent pure-Python reference (no Spark) used to cross-check the Spark results.

    python3 scripts/check.py validation                 # reference reason counts vs the Spark file sinks
    python3 scripts/check.py windows tumbling results/batchlog/tumbling_complete_batchlog.jsonl
    python3 scripts/check.py windows sliding  <jsonl> [--window 5 --slide 1]
    python3 scripts/check.py windows session  <jsonl> [--gap 2]
    python3 scripts/check.py device sensor-31          # one device's valid events, ordered, with gaps
    python3 scripts/check.py sessions-by-gap 1 2 5 10   # session count / duration per inactivity gap
    python3 scripts/check.py lateness                   # replay order vs. a 10-minute watermark

Same validation rules as spark/streaming_app.py. For complete-mode logs the last batch per key is the
final result; for append/update logs the last row per (window, device) is used.
"""
import collections
import glob
import json
import math
import os
import re
import sys
from datetime import datetime, timedelta

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
DATA = os.path.join(ROOT, "data", "events_dirty.json")
FMT = "%Y-%m-%d %H:%M:%S.%f"


def classify_line(line):
    try:
        d = json.loads(line)
    except ValueError:
        return ["malformed_json"], None
    if not isinstance(d, dict):
        return ["malformed_json"], None
    r = []
    dev, et, t = d.get("device_id"), d.get("event_time"), d.get("temperature")
    if dev is None and d.get("meta") is not None:
        r.append("legacy_nested_format")
    if dev is None or str(dev).strip() == "":
        r.append("missing_device_id")
    if dev is not None and not re.match(r"^sensor-[0-9]+$", str(dev)):
        r.append("invalid_device_id")
    ts = None
    if et is None:
        r.append("missing_event_time")
    else:
        try:
            ts = datetime.fromisoformat(et)
        except ValueError:
            r.append("invalid_event_time")
    temp = None
    if t is None:
        r.append("missing_temperature")
    else:
        try:
            temp = float(str(t).strip())
            if math.isnan(temp):
                temp = None
        except ValueError:
            temp = None
        if temp is None:
            r.append("non_numeric_temperature")
        elif temp == -999:
            r.append("sentinel_temperature_-999")
        elif not -50 <= temp <= 60:
            r.append("temperature_out_of_range")
    return r, (dev, ts, temp)


def load():
    """[(offset, reasons, (device, ts, temp))] in file (= Kafka offset) order, blank lines skipped."""
    out, off = [], 0
    with open(DATA) as fh:
        for line in fh:
            line = line.rstrip("\r\n")
            if not line.strip():
                continue
            reasons, ev = classify_line(line)
            out.append((off, reasons, ev))
            off += 1
    return out


def valid_events():
    return [(off, ev[0], ev[1], ev[2]) for off, r, ev in load() if not r]


def floor_to(ts, minutes):
    epoch = datetime(1970, 1, 1)
    secs = (ts - epoch).total_seconds()
    return epoch + timedelta(seconds=secs - secs % (minutes * 60))


def expected_windows(kind, window=5, slide=1, gap=2):
    res = collections.Counter()
    evs = valid_events()
    if kind == "tumbling":
        for _, d, ts, _ in evs:
            s = floor_to(ts, window)
            res[(s, s + timedelta(minutes=window), d)] += 1
    elif kind == "sliding":
        for _, d, ts, _ in evs:
            last = floor_to(ts, slide)
            s = last
            while s > ts - timedelta(minutes=window):
                res[(s, s + timedelta(minutes=window), d)] += 1
                s -= timedelta(minutes=slide)
    else:
        for d, s, e, n in sessions(evs, gap):
            res[(s, e, d)] = n
    return res


def sessions(evs, gap):
    by_dev = collections.defaultdict(list)
    for _, d, ts, _ in evs:
        by_dev[d].append(ts)
    out = []
    g = timedelta(minutes=gap)
    for d, tss in by_dev.items():
        tss.sort()
        start, end, n = tss[0], tss[0] + g, 1
        for ts in tss[1:]:
            if ts < end:
                end, n = max(end, ts + g), n + 1
            else:
                out.append((d, start, end, n))
                start, end, n = ts, ts + g, 1
        out.append((d, start, end, n))
    return out


def spark_final(jsonl):
    final = {}
    rows = [json.loads(x) for x in open(jsonl)]
    last_batch = max((r["batch_id"] for r in rows), default=-1)
    complete = "_complete_" in os.path.basename(jsonl)
    for r in rows:
        if complete and r["batch_id"] != last_batch:
            continue
        k = (datetime.strptime(r["window_start"], FMT), datetime.strptime(r["window_end"], FMT), r["device_id"])
        final[k] = r["events"]
    return final


def cmd_validation():
    data = load()
    ref = collections.Counter(r[0] if r else "VALID" for _, r, _ in data)
    multi = sum(1 for _, r, _ in data if len(r) > 1)
    spark = collections.Counter()
    for f in glob.glob(os.path.join(ROOT, "results/sinks/validate/invalid/*.json")):
        for line in open(f):
            spark[json.loads(line)["rejection_reason"]] += 1
    for f in glob.glob(os.path.join(ROOT, "results/sinks/validate/valid/*.json")):
        spark["VALID"] += sum(1 for _ in open(f))
    print(f"{'reason':<28}{'python ref':>12}{'spark':>8}")
    for k in sorted(set(ref) | set(spark), key=lambda k: -ref[k]):
        print(f"{k:<28}{ref[k]:>12}{spark[k]:>8}{'' if ref[k] == spark[k] else '   <-- MISMATCH'}")
    print(f"{'TOTAL':<28}{sum(ref.values()):>12}{sum(spark.values()):>8}")
    print(f"records failing more than one rule: {multi}")
    strs = sum(1 for line in open(DATA) if re.search(r'"temperature"\s*:\s*"[-0-9.]+"', line)
               and not classify_line(line)[0])
    print(f"valid records whose temperature arrived as a quoted string (accepted, cast): {strs}")


def cmd_windows(kind, jsonl, window=5, slide=1, gap=2):
    exp = expected_windows(kind, window, slide, gap)
    got = spark_final(jsonl)
    missing = {k: v for k, v in exp.items() if k not in got}
    wrong = {k: (exp[k], got[k]) for k in exp if k in got and exp[k] != got[k]}
    extra = {k: v for k, v in got.items() if k not in exp}
    print(f"{kind}: python expects {len(exp)} (window, device) groups / {sum(exp.values())} event-assignments; "
          f"spark emitted {len(got)} groups / {sum(got.values())}")
    print(f"  identical: {len(exp) - len(missing) - len(wrong)}   different count: {len(wrong)}   "
          f"not emitted by spark: {len(missing)}   only in spark: {len(extra)}")
    for k, v in sorted(missing.items())[:12]:
        print(f"    not emitted: {k[2]:<10} [{k[0]} .. {k[1]}) expected={v}")
    for k, v in sorted(wrong.items())[:12]:
        print(f"    differs    : {k[2]:<10} [{k[0]} .. {k[1]}) expected={v[0]} spark={v[1]}")
    if missing:
        print(f"  earliest window end not emitted: {min(k[1] for k in missing)}")


def cmd_device(dev):
    evs = sorted((ts, off, t) for off, d, ts, t in valid_events() if d == dev)
    prev = None
    print(f"{dev}: {len(evs)} valid events (event-time order)")
    for ts, off, t in evs:
        gap = "" if prev is None else f"gap={(ts - prev).total_seconds() / 60:5.2f} min"
        print(f"  {ts}  offset={off:<4} temp={t:<7} {gap}")
        prev = ts


def cmd_sessions_by_gap(gaps):
    evs = valid_events()
    print(f"{'gap':>6}{'sessions':>10}{'single-event':>14}{'avg events':>12}{'avg duration (min)':>20}{'max duration':>14}")
    for g in gaps:
        ss = sessions(evs, g)
        durs = [(e - s).total_seconds() / 60 for _, s, e, _ in ss]
        print(f"{g:>5}m{len(ss):>10}{sum(1 for x in ss if x[3] == 1):>14}{sum(x[3] for x in ss) / len(ss):>12.2f}"
              f"{sum(durs) / len(durs):>20.2f}{max(durs):>14.2f}")


def cmd_lateness(delay_min=10):
    """For the replay order: how many valid events are older than (max event time seen before - delay)?
    This is the 'per-record' view; Spark only moves the watermark between micro-batches."""
    mx, late = None, []
    for off, d, ts, _ in valid_events():
        if mx and ts < mx - timedelta(minutes=delay_min):
            late.append((off, d, ts, mx))
        mx = ts if mx is None else max(mx, ts)
    print(f"valid events: {len(valid_events())}; would be behind a {delay_min}-min watermark if it advanced after "
          f"every single record: {len(late)}")
    for off, d, ts, m in late[:5]:
        print(f"  offset {off}: {d} event_time={ts}  (max seen so far {m}, watermark {m - timedelta(minutes=delay_min)})")


if __name__ == "__main__":
    a = sys.argv[1:]
    if not a:
        sys.exit(__doc__)
    if a[0] == "validation":
        cmd_validation()
    elif a[0] == "windows":
        kw = {k.lstrip("-"): int(v) for k, v in zip(a[3::2], a[4::2])}
        cmd_windows(a[1], a[2], **kw)
    elif a[0] == "device":
        cmd_device(a[1])
    elif a[0] == "sessions-by-gap":
        cmd_sessions_by_gap([int(x) for x in a[1:]])
    elif a[0] == "lateness":
        cmd_lateness()

# Answers — Advanced Spark Structured Streaming (time, state, data quality)

Every number below was observed in a real run against Kafka 3.9 + Spark 3.5.3 in Docker. The raw output is in
[`results/`](results/) and each claim links to its file. To double-check Spark, I reimplemented the same
validation and window rules in plain Python ([`scripts/check.py`](scripts/check.py)) and compared every Spark
result with it.

**Setup used throughout:** topic `events_raw` (1 partition, the 1000 lines of `data/events_dirty.json` replayed
byte-for-byte in file order) · event time = `event_time` · key = `device_id` · aggregation =
`count(*)` (+ `avg(temperature)`, first/last event) per key and window · **watermark 10 minutes** for every window type ·
session timezone UTC · `Trigger.AvailableNow` (process everything, then stop) unless stated otherwise · one checkpoint
directory per query (`checkpoints/<query>_<mode>_<sink>[_tag]`).

Code: [`spark/schema.py`](spark/schema.py) (schema + rules) and [`spark/streaming_app.py`](spark/streaming_app.py) (the app),
[`kafka/producer.py`](kafka/producer.py) (replays raw lines, no cleaning). See the README "Quick start" for how to run it.

---

## 1. Read and validate the input

### Schema

`value` is cast to a string and parsed with `from_json(value, EVENT_SCHEMA, {"mode": "PERMISSIVE",
"columnNameOfCorruptRecord": "_corrupt_record"})`:

| field | type | why |
|---|---|---|
| `device_id` | string | grouping key |
| `event_time` | string → `to_timestamp` | event timestamp, ISO-8601 without a zone → read as UTC |
| `temperature` | **string**, then `cast("double")` | a string field keeps `24.0`, `"37.53"`, `"hot"` and `-999` apart, so the reason can be precise. A `DoubleType` field would turn `"hot"` and `"37.53"` into the same null |
| `country` | string | cleaned to FR/DE/US/ES/UNKNOWN, **not required** (not part of the aggregation) |
| `meta{id,country}`, `temp` | struct, double | only parsed so the legacy nested format can be recognised |
| `_corrupt_record` | string | Spark fills it with the raw text when the line is not valid JSON |

### Validation rules (in priority order; the first failure becomes `rejection_reason`, all failures go into `all_reasons`)

`malformed_json` → `legacy_nested_format` → `missing_device_id` → `invalid_device_id` (not `sensor-<n>`) →
`missing_event_time` → `invalid_event_time` → `missing_temperature` → `non_numeric_temperature` →
`sentinel_temperature_-999` → `temperature_out_of_range` (outside −50…60 °C).

Choices I made:
- A temperature that arrives as a quoted number (`"37.53"`) is **accepted** and cast: the value is fine, only the JSON
  type is wrong. This affected 111 valid records, and the app flags them with `temperature_was_string`.
- Extra fields (`debug`) are ignored.
- A bad country never rejects a record. It becomes `UNKNOWN`.

### Result ([`results/01_validation_check.txt`](results/01_validation_check.txt), run log [`results/logs/01_validate.txt`](results/logs/01_validate.txt))

| outcome | Spark | Python reference |
|---|---:|---:|
| **valid** | **290** | 290 |
| malformed_json (`THIS_IS_NOT_JSON` ×100, truncated `{"this_is": "broken"` ×93) | 193 | 193 |
| legacy_nested_format (`{"meta": {...}, "temp": ...}`) | 123 | 123 |
| missing_temperature | 106 | 106 |
| sentinel_temperature_-999 | 100 | 100 |
| non_numeric_temperature (`"hot"`) | 97 | 97 |
| missing_device_id (`null`) | 91 | 91 |
| **total** | 1000 | 1000 |

The invalid records go to **two sinks**: Kafka topic `events_invalid` (710 messages read back:
[`results/01_events_invalid_topic.jsonl`](results/01_events_invalid_topic.jsonl)) and JSON files
([`results/sinks/validate/invalid/`](results/sinks/validate/invalid/)). The valid records go to
[`results/sinks/validate/valid/`](results/sinks/validate/valid/).
Each rejected record keeps its **original payload**, the reason(s), and its Kafka partition/offset.

**Sample of rejected data** (one per reason: [`results/01_rejected_samples.jsonl`](results/01_rejected_samples.jsonl)):

```json
{"raw_payload": "THIS_IS_NOT_JSON", "rejection_reason": "malformed_json",
 "all_reasons": ["malformed_json", "missing_device_id", "missing_event_time", "missing_temperature"],
 "kafka_partition": 0, "kafka_offset": 3}
{"raw_payload": "{\"device_id\": \"sensor-2\", \"event_time\": \"2025-12-17T11:32:07.063147\", \"temperature\": \"hot\", \"country\": \"france\"}",
 "rejection_reason": "non_numeric_temperature", "all_reasons": ["non_numeric_temperature"], "kafka_partition": 0, "kafka_offset": 9}
```

- Offset 3 is not JSON at all. `from_json` returns a row whose `_corrupt_record` holds the text and whose other fields are null, so every later rule fails too.
- Offset 9 is well-formed JSON with a valid device and timestamp, but `"hot"` cannot be cast to a number, and we can't average it.

**Does processing continue with bad data?** Yes:
- In the AvailableNow runs, the 710 bad records sit in the same micro-batch as the 290 good ones, and the query finishes normally.
- In the live probes ([`results/logs/50_…`](results/logs/50_probe_tumbling_update_batchlog.txt)), phase 1 contains a `THIS_IS_NOT_JSON` line. The batch still outputs the 9 valid events, and the next 7 micro-batches keep running.
- Nothing throws: PERMISSIVE parsing plus rules expressed as column conditions mean a bad record becomes data, not an exception.

---

## 2. Event time and the watermark

`valid.withWatermark("event_ts", "10 minutes")` comes before every `groupBy(window(...)/session_window(...), "device_id")`.
The event timestamp decides **which window** a record belongs to. The watermark (max event time seen − 10 min)
decides **when a window is final**: append mode emits it then, and its state is removed then.

### Watermark on the full dataset (single batch)

From the progress of every AvailableNow run, e.g. [`results/logs/12_tumbling_append_batchlog.txt`](results/logs/12_tumbling_append_batchlog.txt):

```
batch 0: in=1000 watermark=1970-01-01T00:00:00Z  max=2025-12-17T13:29:07.068Z state=259 dropped_by_watermark=0
batch 1: in=0    watermark=2025-12-17T13:19:07.068Z               state=31  dropped_by_watermark=0
```

- The watermark only moves **between** micro-batches. Batch 0 uses 1970-01-01, so nothing in the first batch can be late, even though the file is completely out of order.
- After batch 0, Spark runs an extra **no-data batch** with the new watermark (13:29:07 − 10 min = 13:19:07). That batch finalises and evicts the windows that end ≤ 13:19:07 (state 259 → 31 rows).

### Late events, part 1: controlled live probe (observed)

The dataset has no exact boundaries and is hard to reason about by hand. So I also wrote 15 probe lines (14 events + 1 garbage line)
([`data/probe/`](data/probe/), the original file is untouched) and sent them in 4 phases, ~10 s apart, to a running query
with a 2-second trigger ([`scripts/run_probe.sh`](scripts/run_probe.sh)).
Tumbling 5 min, update mode, [`results/logs/50_probe_tumbling_update_batchlog.txt`](results/logs/50_probe_tumbling_update_batchlog.txt):

| batch | input | watermark used | what happened |
|---|---|---|---|
| 1 | phase 1: 10 msgs (9 valid, max 10:07) | 1970 | 5 windows emitted |
| 3 | phase 2: `sensor-901 10:30:00` | 09:57 | window [10:30,10:35) emitted. Watermark becomes **10:20** |
| 5 | phase 3: `10:21:00`, `10:14:00`, `10:04:00` | **10:20** | **10:21 accepted** (20 min behind the max but ahead of the watermark) → new row [10:20,10:25) events=1. **10:14 and 10:04 dropped**: their windows end at 10:15 and 10:05, both ≤ 10:20. `numRowsDroppedByWatermark = 2` |
| 6 | phase 4: `11:00:00` | 10:20 | watermark becomes 10:50 |

Did the late events change the result?
- The 10:21 event did: it created a window that didn't exist before.
- The 10:04 event did **not**. Window [10:00,10:05) of sensor-901 stays at `events=2`, and in append mode
  ([`51_…`](results/logs/51_probe_tumbling_append_batchlog.txt)) that row had already been emitted as final in batch 4.
- In the sliding version ([`52_…`](results/logs/52_probe_sliding_update_batchlog.txt)) the same two late events give
  `numRowsDroppedByWatermark = 10`. Each event is expanded into its 5 sliding windows *before* the state store, and all 5 windows had closed.

### Late events, part 2: real dataset replayed as a stream (observed)

To see the watermark at work on the real data, I replayed the same topic with `maxOffsetsPerTrigger` (100 or 20 records
per micro-batch). That makes it behave like a stream arriving over time
([`results/04_watermark_report.txt`](results/04_watermark_report.txt)).

| run | rows dropped by watermark | (window, device) groups emitted | correct vs. reference |
|---|---:|---:|---|
| tumbling, all in one batch | 0 | 259 | 259/259 identical |
| tumbling, 100 per batch | **195** | 89 | only 83 identical, 6 undercounted, 170 missing |
| tumbling, 20 per batch | **246** | 42 | 40 identical, 2 undercounted, 217 missing |
| sliding, 100 per batch | **990** (window rows) | 441 of 1316 | 399 identical |
| session, 100 per batch | 199 | 90 of 271 | 83 identical, 7 sessions that should not exist (split because an event was dropped) |
| tumbling, 100 per batch, **no watermark** | 0 | 259 | 259/259 identical, but state grows to 259 rows and is never cleaned |

Why so much loss? The file is a random shuffle of 2 hours of event time. Batch 0 already contains an event at 13:22,
so after it the watermark jumps to 13:12. 263 of the 290 valid events are more than 10 minutes behind the maximum seen
before them (`check.py lateness`). A 10-minute watermark is far too small for **this** degree of disorder. With such
data you need a larger delay (≈2 h here), or you accept the loss.

**Observed detail: Spark 3.5 drops late rows using the *previous* batch's watermark.**
In the 100-per-batch run, batch 1's progress reports watermark 13:12:07, yet it dropped **0** rows. For example, sensor-8 at 11:46
(offset 123) was still counted. Batch 2 started dropping. I modelled both options and compared them with the per-batch
`numRowsDroppedByWatermark`. The model "late if window end ≤ watermark of the *previous* batch" reproduces every batch
exactly in all three trickle runs: `[0, 0, 25, 26, 21, 31, 17, 20, 23, 32]`. The "current watermark" model is wrong for batch 1:
it predicts 25. This matches Spark's split (since 3.4, SPARK-40925) between the watermark used to filter late input and the one used to evict state.

A concrete late event from the real data, run with 100 per batch, batch 2, threshold 13:12:07 (offsets from the report):

- `sensor-44 13:14:07.064649` (offset 212) is 15 min behind the max seen so far (13:29:07). Its window [13:10,13:15) ends after
  13:12:07, so it is **accepted** and the window is emitted/updated in batch 2.
- `sensor-39 11:46:07.064578` (offset 200), window [11:45,11:50), ends before the threshold, so it is **dropped**. It never shows up in any count.

Worked example of the general rule (delay 10 min): if the max event time seen is 12:30, the watermark is 12:20.
- An event at 12:22 still updates [12:20,12:25).
- An event at 12:17 belongs to [12:15,12:20), which ends at or before 12:20, so it is dropped.

---

## 3. Comparing the three window types

Same 290 valid events, same key and aggregation, watermark 10 min. Final results from complete mode
([`results/02_window_checks.txt`](results/02_window_checks.txt)):

| window | config | groups (window × device) | event assignments | Spark = Python reference? |
|---|---|---:|---:|---|
| tumbling | 5 min | 259 | 290 (each event once) | 259/259 identical |
| sliding | 5 min, slide 1 min | 1316 | **1450 = 290 × 5** | 1316/1316 identical |
| session | gap 2 min | 271 | 290 | 271/271 identical |

### Experiment A: tumbling, events near a boundary

The real data has no exact boundaries: every timestamp is `hh:mm:07.06…`. The closest events sit 7 s after a boundary.
**Prediction:** sensor-36 at `11:55:07.063295` → [11:55,12:00), and its `12:00:07.063886` → [12:00,12:05).
**Spark** ([`results/03_experiments_ABC.txt`](results/03_experiments_ABC.txt)): exactly those two windows, `events=1` each.
The two readings are 5 min apart and land in different windows. A 5-minute "count per device" therefore depends on where the clock boundaries fall.

**Exact boundary** (probe, [`50_…`](results/logs/50_probe_tumbling_update_batchlog.txt)): sensor-901 sent `10:00:00`, `10:04:59.999999` and `10:05:00`:

```
sensor-901 [10:00:00 .. 10:05:00)  events=2     <- 10:00:00 and 10:04:59.999999
sensor-901 [10:05:00 .. 10:10:00)  events=1     <- 10:05:00
```

Windows are **[start, end)**: the start is inclusive and the end exclusive. An event exactly on a boundary belongs to the
window that **starts** there. So each event is in exactly one tumbling window, never zero and never two.

### Experiment B: sliding, one event in several windows

**Prediction:** an event at time *t* belongs to every 1-minute-aligned window with start ≤ *t* < start + 5 min. For
sensor-36 `11:55:07` that means starts 11:51, 11:52, 11:53, 11:54, 11:55: **5 windows**.
**Spark:** exactly those 5 windows contain it ([`03_experiments_ABC.txt`](results/03_experiments_ABC.txt)). The next window
[11:56,12:01) holds only the 12:00:07 event.
Probe `sensor-902 10:02:30` → windows starting 09:58 … 10:02. Probe `sensor-901 10:00:00` (on a boundary) → starts 09:56 … 10:00.
[09:55,10:00) is excluded because its end is exclusive ([`52_…`](results/logs/52_probe_sliding_update_batchlog.txt)).

Why the same event appears in several counts: with window 5 min and slide 1 min, windows overlap, and every point in time
is covered by window/slide = 5 windows. Spark expands each row into those 5 windows before aggregating. That is why
the totals are 1450 = 290 × 5 assignments, 5× more state than tumbling, and why one late event cost 5 dropped rows in the probe.

### Experiment C: session windows

sensor-41 has the most valid events (11). Ordered by event time, the gaps are
`3, 11, 3, 4, 8, 22, 17, 6, 3, 1.0` minutes.
**Prediction with gap 2 min:** only a gap < 2 min keeps events together, so only the last two events (13:00:07.067 →
13:01:07.065, a gap of 59.998 s) merge, giving **10 sessions**. **Spark: 10 sessions** (9 × 1 event + 1 × 2 events). Each session
ends at last event + gap, e.g. `[13:00:07.067126 .. 13:03:07.065412)`.

Changing the inactivity gap (all observed, Spark and reference identical):

| gap | sessions for sensor-41 | all devices: sessions | single-event | avg events/session | avg duration | max duration |
|---|---:|---:|---:|---:|---:|---:|
| 1 min | 10 | 280 | 270 | 1.04 | 1.02 min | 2 min |
| 2 min | 10 | 271 | 252 | 1.07 | 2.07 min | 4 min |
| 5 min | 6 | 236 | 190 | 1.23 | 5.58 min | 15 min |
| 10 min | 4 | 187 | 123 | 1.55 | 12.51 min | 32 min |

A larger gap means **fewer, longer** sessions, because more of the gaps are below the threshold. With gap 10, sensor-41's events
11:57, 12:00, 12:04 and 12:12 (gaps 3/4/8) become one session [11:57:07 .. 12:22:07) with 4 events.
The 1-minute run also shows an edge case: the 59.998 s gap still merges, because the session stays open while the next event is earlier than last event + gap.
The probe confirms the split rule: sensor-903 at 10:00, 10:01:30, 10:03, 10:06, 10:07 with gap 2 gives
`[10:00 .. 10:05) events=3` and `[10:06 .. 10:09) events=2`. The 3-minute gap splits them
([`53_…`](results/logs/53_probe_session_append_batchlog.txt)).

### How the same events were grouped, and a use case for each

- **Tumbling:** sensor-36's two readings at 11:55:07 and 12:00:07 are counted in two separate fixed buckets. Use it for
  periodic reporting or billing ("events per device per 5 minutes" in a dashboard or a Parquet table, one row per bucket).
- **Sliding:** the same 11:55:07 reading counts in 5 overlapping windows, and the 12:00:07 one in the next 5. Use it for
  smoothed or rolling metrics and alerting ("more than N readings, or average temperature above X, in the last 5 minutes,
  re-evaluated every minute").
- **Session:** the groups follow the device's own activity, not the clock. sensor-41 forms 10 / 6 / 4 bursts
  depending on the gap. Use it for activity bursts: a user's visit on a website, or a machine's run between idle periods.

---

## 4. Output modes and sinks

All runs: [`scripts/run_windows.sh`](scripts/run_windows.sh) → `results/logs/1x_*, 2x_*, 3x_*`.

| window | append | update | complete |
|---|---|---|---|
| tumbling | ✅ batchlog, **JSON**, **Parquet** (228 rows, read back: [`60_inspect_sinks.txt`](results/logs/60_inspect_sinks.txt)) | ✅ **console** ([`10_…`](results/logs/10_tumbling_update_console.txt)), batchlog | ✅ batchlog (259 rows) |
| sliding | ✅ batchlog (1177 rows) | ✅ batchlog, **Kafka** topic `agg_sliding` (1316 records: [`23_agg_sliding_topic.txt`](results/23_agg_sliding_topic.txt)) | ✅ batchlog, console |
| session | ✅ batchlog, JSON (245 rows) | ❌ rejected | ✅ batchlog (271 rows) |

(`batchlog` = a `foreachBatch` sink that prints each micro-batch sorted and appends it as JSON lines with its batch id
to `results/batchlog/`. I used it so every mode can be compared row by row with the reference.)

**Rejected combinations (errors recorded):**

| query | error |
|---|---|
| tumbling, append, **no watermark** ([`15_…`](results/logs/15_tumbling_append_nowm_ERR.txt)) | `AnalysisException: Append output mode not supported when there are streaming aggregations on streaming DataFrames/DataSets without watermark` |
| tumbling, update → JSON file sink ([`16_…`](results/logs/16_tumbling_update_json_ERR.txt)) | `AnalysisException: Data source json does not support Update output mode.` |
| tumbling, complete → JSON file sink ([`17_…`](results/logs/17_tumbling_complete_json_ERR.txt)) | `AnalysisException: Data source json does not support Complete output mode.` |
| session, update ([`31_…`](results/logs/31_session_update_console_ERR.txt)) | `AnalysisException: Update output mode not supported for session window on streaming DataFrames/DataSets` |

Compatible choices: file sinks only accept append. Append on an aggregation needs a watermark. Session windows take append or complete.

**When do the results appear?** (single-batch runs)

- **update:** batch 0 already emits every group that changed: 259 tumbling, 1316 sliding. Later batches would only re-emit groups that change again.
  Results are fast but provisional, so the consumer has to upsert (e.g. keyed by window + device, as in the Kafka sink).
- **append:** batch 0 emits **0 rows**. The no-data batch 1, after the watermark moved to 13:19:07, emits the windows that
  end ≤ 13:19:07: 228 tumbling, 1177 sliding, 245 sessions. These rows are final and never change, which is what file sinks need.
  The 31 tumbling windows, 139 sliding windows and 26 sessions that end after 13:19:07 are **never emitted**, because no newer data arrives to push the
  watermark past them (e.g. every [13:15,13:20) window). The probe shows the same in real time: [10:00,10:05) was only emitted after the 10:30 event had moved the watermark to 10:20.
- **complete:** the whole result table is output in every batch (259 / 1316 / 271 rows), including windows that are still open, and is correct immediately.
  The cost: state is never removed (the watermark only affects late-row dropping here), so it only suits small results.

**Checkpoints:** each distinct query has its own directory (`checkpoints/tumbling_append_json`,
`checkpoints/validate_invalid_kafka`, …). `--fresh` deletes only that query's checkpoint and outputs, so the experiments
never share offsets or state.

**Observation, Kafka sink is at-least-once:** I ran the Kafka experiment twice with a fresh checkpoint. The topic then held
**2632** records = 1316 distinct (window, device) keys × 2 ([`results/23_agg_sliding_topic_after_two_runs.txt`](results/23_agg_sliding_topic_after_two_runs.txt)).
A new checkpoint replays everything, and the sink cannot take back what it already wrote, so downstream consumers have to deduplicate or upsert by key.
I recreated the topic for the clean sample.

---

## Reflection

- **Data quality first:** 71% of the records were unusable for the aggregation. Parsing permissively and expressing each rule as a
  column gave a precise reason per record without slowing down or crashing the valid stream, and the dead-letter topic keeps the original payload for replay.
- **Event time ≠ arrival order:** the file is completely shuffled. In one batch Spark gets everything right. Fed as a
  stream with a 10-minute watermark, it silently loses 67–85% of the counts. The watermark delay must reflect how late data *really* arrives,
  and `numRowsDroppedByWatermark` is the metric to monitor.
- **Output mode:** use update for low-latency dashboards (upserts), append for immutable files or downstream systems (final but delayed until the watermark passes),
  and complete only for small result tables.
- **Mistake I made along the way:** my first `foreachBatch` sink sorted with `orderBy()` before `collect()`. The range-partition sampling job
  re-executed the stateful plan, so every state metric was doubled (10 state rows for 5 groups, 4 dropped rows for 2 events).
  The counts themselves were right. Sorting in Python fixed it, and every run above was redone after the fix.

# Lab — Advanced Spark Structured Streaming

> **Solution by Ole Drenth** — answers, numbers and observations: [ANSWERS_ADVANCED_SPARK_STREAMING.md](ANSWERS_ADVANCED_SPARK_STREAMING.md) · raw output of every run: [results/](results/)

## Quick start

Requirements: Docker Desktop. Kafka (KRaft) runs in Docker, and Spark 3.5.3 + Python run in a Docker image built from
[`Dockerfile`](Dockerfile) (Kafka connector jars baked in). Kafka is on `localhost:39092` from the Mac and `kafka:19092` inside Docker.

```bash
./scripts/run_all.sh          # everything below in one go (~10 min) -> results/
```

Step by step:

```bash
./scripts/up.sh                                                    # start Kafka, build the Spark image, create the topics
./scripts/producer.sh --file data/events_dirty.json --topic events_raw   # replay the 1000 raw lines, unmodified

# 1. validation: invalid -> Kafka topic events_invalid + results/sinks/validate/invalid, valid -> .../valid
./scripts/spark.sh --query validate --fresh
python3 scripts/check.py validation                                # compare with the pure-Python reference

# 2-4. windows (watermark 10 min by default); --mode append|update|complete, --sink console|batchlog|json|parquet|kafka
./scripts/spark.sh --query tumbling --mode update   --sink console  --fresh
./scripts/spark.sh --query sliding  --mode complete --sink batchlog --fresh            # 5 min / 1 min
./scripts/spark.sh --query session  --mode append   --sink batchlog --fresh --gap "5 minutes" --tag gap5
./scripts/spark.sh --query tumbling --mode update   --sink batchlog --fresh --max-offsets-per-trigger 100 --tag trickle100

./scripts/run_windows.sh       # all window / output-mode / sink experiments  -> results/logs/1x-4x_*.txt
./scripts/run_probe.sh 50 --query tumbling --mode update --sink batchlog --fresh --tag probe   # live late-event probe
./scripts/reports.sh           # cross-checks + analysis -> results/01..04_*.txt

./scripts/dc.sh down           # stop Kafka when done
```

From a local `.venv` instead of Docker (Kafka still in Docker):

```bash
./scripts/local_setup.sh       # .venv with pyspark 3.5.3 + kafka-python; downloads a JDK 17 into .jdk/ if Java is missing
./scripts/local.sh kafka/producer.py --file data/events_dirty.json --topic events_raw
./scripts/local.sh spark/streaming_app.py --query tumbling --mode complete --sink batchlog --fresh
```

Layout: [`spark/schema.py`](spark/schema.py) (schema + validation rules) · [`spark/streaming_app.py`](spark/streaming_app.py)
(the app: `--help` for all options) · [`kafka/producer.py`](kafka/producer.py) · [`kafka/docker-compose.yml`](kafka/docker-compose.yml) ·
[`kafka/create_topics.sh`](kafka/create_topics.sh) · [`scripts/check.py`](scripts/check.py) (independent Python reference) ·
[`data/probe/`](data/probe/) (hand-written probe events; `data/events_dirty.json` is the original file, unmodified).
Every query has its own checkpoint in `checkpoints/` (git-ignored); `--fresh` resets only that query.

---

## Time, State, and Data Quality

In the previous lab, you connected Kafka to Spark Structured Streaming and applied basic transformations. In this lab, you will work with **structured but dirty streaming data** and explore the **core challenges of real-world stream processing**:
state, event time, windowing, watermarks, and data quality.


## Prerequisites

- Docker installed and running
- Kafka running in Docker
- Apache Spark available locally or in Docker
- Python 3.9 or later
- A Spark Kafka connector compatible with your Spark installation

## Architecture

Kafka receives JSON events. Spark Structured Streaming reads and validates them. Valid events go to the windowed aggregation queries, and invalid events go to a separate output for inspection.

## 1. Read and validate the input

Read the JSON events from Kafka and define an explicit schema. Identify the field that contains the **event timestamp** and choose a grouping key, such as a device ID, user ID, or country.

The dataset may contain malformed JSON, missing fields, incorrect types, or values that violate your validation rules. **Use the original dataset without editing it.** Handle these problems in your streaming application.

Split the records into two streams:

- **Valid events** meet the schema and the validation rules needed for the aggregation.
- **Invalid events** are written to a separate sink or Kafka topic. Keep the original payload and include a rejection reason so you can inspect failures.

Verify that the application continues processing valid events when it encounters bad data.

## 2. Use event time and configure a watermark

Use the timestamp in each valid event to assign it to a window. Configure a watermark delay, such as **10 minutes**, and use the same delay when comparing window types.

The event timestamp determines **which window** an event belongs to. The watermark tracks **how far processing has progressed in event time** and helps Spark decide when it can remove old window state.

If the dataset contains an out-of-order event, record its event timestamp, the window it belongs to, and whether it changes the result. If the dataset has no suitable late event, explain the expected behavior with a short timestamp example in your lab notes.

## 3. Compare three window types

Run all three aggregations on the same valid input. Use the same grouping key and aggregation so that the window type is the main difference. **Counting events per key** is a good starting point.

| Window type | Suggested configuration | What to investigate |
|---|---|---|
| **Tumbling** | 5-minute windows | Each event belongs to one fixed, non-overlapping interval. |
| **Sliding** | 5-minute windows with a 1-minute slide | An event can contribute to several overlapping intervals. |
| **Session** | 2-minute inactivity gap per key | Events close together form a session. A sufficiently long gap separates sessions. |

### Experiment A — Tumbling windows

Pick an event near a window boundary. Predict which window it belongs to, then check Spark’s output. Explain what happens to an event whose timestamp is exactly on the boundary.

### Experiment B — Sliding windows

Pick one event and list the windows you expect it to contribute to. Compare your prediction with the output. Explain why the same event can appear in multiple counts.

### Experiment C — Session windows

Pick a key with several events. Order those events by event time and inspect the gaps between consecutive timestamps. Predict where sessions will split. Change the inactivity gap and explain what happens to the number or duration of sessions.

If the original dataset lacks a useful boundary, overlap, or inactivity example, use a small timestamp example in your notes to explain what you would expect.

## 4. Write and inspect the results

Write the aggregation results to one or more sinks:

- **Console** for debugging and comparing the queries
- **Files** in Parquet or JSON
- **Kafka** for downstream consumers

Experiment with `append`, `update`, and `complete` where supported. Record at least one working output mode for each window type and explain when its results appear. If Spark rejects a query, output mode, or sink combination, record the error and select a compatible combination.

Use a separate checkpoint location for each distinct query so the experiments keep their progress and state independently.

## What to submit

- The Spark Structured Streaming application and instructions for running it.
- One sample of rejected data with an explanation of why it was rejected.
- One output sample for each of the three window types, with the configuration used.
- A short comparison of how the same events were grouped, with one use case for each window type.
- A brief explanation of how the watermark affected a late event, using an observed result or a worked timestamp example.

## Completion checklist

- [ ] The original input data is unmodified.
- [ ] Invalid records are isolated and the application continues processing.
- [ ] All three aggregations use event time.
- [ ] Tumbling, sliding, and session window results are compared.
- [ ] The watermark and output mode choices are explained.

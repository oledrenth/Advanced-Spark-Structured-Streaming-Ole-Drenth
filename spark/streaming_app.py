"""Advanced Spark Structured Streaming lab: validation, event time, watermarks, three window types.

Kafka (raw JSON lines) -> parse with an explicit schema -> classify every record as valid / invalid
  - invalid -> Kafka topic events_invalid + JSON files (original payload + rejection reason)
  - valid   -> event-time windowed counts per device_id (tumbling | sliding | session)

Examples (Docker: ./scripts/spark.sh ..., local .venv: ./scripts/local.sh spark/streaming_app.py ...):
  --query validate --fresh
  --query tumbling --mode update --sink console --fresh
  --query sliding  --mode append --sink batchlog --fresh
  --query session  --gap "5 minutes" --mode complete --sink batchlog --fresh --tag gap5
  --query tumbling --max-offsets-per-trigger 100 --sink batchlog --fresh --tag trickle

By default the query uses Trigger.AvailableNow: it processes everything in the topic and stops,
so every run is reproducible. --trigger "3 seconds" --run-seconds 60 runs it as a live stream.
"""
import argparse
import json
import os
import shutil
import sys
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)
os.environ["TZ"] = "UTC"
time.tzset()

from pyspark.sql import SparkSession, functions as F  # noqa: E402

from spark.schema import (COUNTRY_MAP, CORRUPT_COL, DEVICE_ID_PATTERN, EVENT_SCHEMA,  # noqa: E402
                          FROM_JSON_OPTIONS, TEMP_MAX, TEMP_MIN, TEMP_SENTINEL)

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
TS_FMT = "yyyy-MM-dd HH:mm:ss.SSSSSS"


def parse_args():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--query", required=True, choices=["validate", "tumbling", "sliding", "session"])
    p.add_argument("--topic", default="events_raw")
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:39092"))
    p.add_argument("--starting-offsets", default="earliest")
    p.add_argument("--max-offsets-per-trigger", type=int, default=0)
    p.add_argument("--mode", default="append", choices=["append", "update", "complete"])
    p.add_argument("--sink", default="console", choices=["console", "batchlog", "json", "parquet", "kafka"])
    p.add_argument("--watermark", default="10 minutes", help='delay, or "none" for no watermark')
    p.add_argument("--window", default="5 minutes")
    p.add_argument("--slide", default="1 minute")
    p.add_argument("--gap", default="2 minutes")
    p.add_argument("--trigger", default="availableNow", help='"availableNow" or e.g. "3 seconds"')
    p.add_argument("--run-seconds", type=int, default=60, help="only with a processing-time trigger")
    p.add_argument("--device", default="", help="only keep this device_id in the output (for readability)")
    p.add_argument("--tag", default="", help="suffix for the query name / checkpoint / output paths")
    p.add_argument("--fresh", action="store_true", help="delete this query's checkpoint + outputs first")
    p.add_argument("--master", default=None)
    return p.parse_args()


# ----------------------------------------------------------------------------------------------
# 1. Read + validate
# ----------------------------------------------------------------------------------------------
def classify(raw):
    """raw Kafka rows -> one row per message with status valid/invalid and the reasons."""
    parsed = (raw
              .select(F.col("value").cast("string").alias("raw_payload"),
                      F.col("partition").alias("kafka_partition"),
                      F.col("offset").alias("kafka_offset"),
                      F.col("timestamp").alias("kafka_timestamp"))
              .withColumn("j", F.from_json("raw_payload", EVENT_SCHEMA, FROM_JSON_OPTIONS)))

    temp_str = F.trim(F.col("j.temperature"))
    temp = temp_str.cast("double")
    event_ts = F.to_timestamp(F.col("j.event_time"))
    country_key = F.lower(F.trim(F.col("j.country")))
    country_map = F.create_map(*[F.lit(x) for kv in COUNTRY_MAP.items() for x in kv])

    rules = [  # (reason, condition that makes the record invalid) -- order = priority
        ("malformed_json", F.col(f"j.{CORRUPT_COL}").isNotNull() | F.col("j").isNull()),
        ("legacy_nested_format", F.col("j.device_id").isNull() & F.col("j.meta").isNotNull()),
        ("missing_device_id", F.col("j.device_id").isNull() | (F.trim(F.col("j.device_id")) == "")),
        ("invalid_device_id", ~F.coalesce(F.col("j.device_id").rlike(DEVICE_ID_PATTERN), F.lit(True))),
        ("missing_event_time", F.col("j.event_time").isNull()),
        ("invalid_event_time", F.col("j.event_time").isNotNull() & event_ts.isNull()),
        ("missing_temperature", F.col("j.temperature").isNull()),
        ("non_numeric_temperature", F.col("j.temperature").isNotNull() & temp.isNull()),
        ("sentinel_temperature_-999", temp == F.lit(TEMP_SENTINEL)),
        ("temperature_out_of_range", (temp != F.lit(TEMP_SENTINEL)) & ~temp.between(TEMP_MIN, TEMP_MAX)),
    ]
    reasons = F.filter(F.array(*[F.when(cond, F.lit(name)) for name, cond in rules]), lambda x: x.isNotNull())

    return (parsed
            .withColumn("all_reasons", reasons)
            .withColumn("status", F.when(F.size("all_reasons") == 0, "valid").otherwise("invalid"))
            .withColumn("rejection_reason", F.element_at("all_reasons", 1))
            .select("raw_payload", "kafka_partition", "kafka_offset", "kafka_timestamp", "status",
                    "rejection_reason", "all_reasons",
                    F.col("j.device_id").alias("device_id"),
                    event_ts.alias("event_ts"),
                    temp.alias("temperature"),
                    # accepted but noted: the number arrived as a JSON string ("37.53")
                    F.col("raw_payload").rlike(r'"temperature"\s*:\s*"').alias("temperature_was_string"),
                    F.coalesce(country_map[country_key], F.lit("UNKNOWN")).alias("country")))


# ----------------------------------------------------------------------------------------------
# 2 + 3. Event time, watermark, windows
# ----------------------------------------------------------------------------------------------
def windowed_counts(valid, args):
    df = valid
    if args.watermark.lower() != "none":
        df = df.withWatermark("event_ts", args.watermark)
    if args.query == "tumbling":
        w = F.window("event_ts", args.window)
    elif args.query == "sliding":
        w = F.window("event_ts", args.window, args.slide)
    else:
        w = F.session_window("event_ts", args.gap)
    agg = (df.groupBy(w.alias("w"), "device_id")
             .agg(F.count("*").alias("events"),
                  F.round(F.avg("temperature"), 2).alias("avg_temp"),
                  F.min("event_ts").alias("first_event"),
                  F.max("event_ts").alias("last_event")))
    return agg.select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                      "device_id", "events", "avg_temp", "first_event", "last_event")


# ----------------------------------------------------------------------------------------------
# 4. Sinks
# ----------------------------------------------------------------------------------------------
def as_strings(df):
    """Timestamps -> fixed-format strings (UTC) so printed/collected values are unambiguous."""
    return df.select(*[F.date_format(c, TS_FMT).alias(c) if t == "timestamp" else F.col(c)
                       for c, t in df.dtypes])


def batchlog_writer(name, path, mode):
    """foreachBatch sink: print each micro-batch sorted, and append it as JSON lines with its batch id."""
    def write(batch_df, batch_id):
        # sort in Python: an orderBy() here would run an extra sampling job that re-executes the
        # stateful plan and double-counts the state metrics in the query progress
        rows = sorted((r.asDict() for r in as_strings(batch_df).collect()),
                      key=lambda r: (r["device_id"], r["window_start"]))
        print(f"----- {name} | batch {batch_id} | {mode} | {len(rows)} rows -----", flush=True)
        for r in rows:
            print(f"  {r['device_id']:<10} [{r['window_start']} .. {r['window_end']})  "
                  f"events={r['events']:<3} avg_temp={r['avg_temp']}", flush=True)
        with open(path, "a") as fh:
            for r in rows:
                fh.write(json.dumps({"batch_id": batch_id, **r}) + "\n")
    return write


def writer(df, args, name, ckpt, mode=None):
    w = (df.writeStream.queryName(name).outputMode(mode or args.mode)
           .option("checkpointLocation", ckpt))
    return w.trigger(availableNow=True) if args.trigger == "availableNow" else w.trigger(processingTime=args.trigger)


def start_sink(df, args, name, kind, ckpt):
    if args.sink == "console":
        out = df.orderBy("window_start", "device_id") if args.mode == "complete" else df
        return (writer(out, args, name, ckpt).format("console")
                .option("truncate", "false").option("numRows", 5000).start())
    if args.sink == "batchlog":
        path = os.path.join(ROOT, "results", "batchlog", f"{name}.jsonl")
        os.makedirs(os.path.dirname(path), exist_ok=True)
        return writer(df, args, name, ckpt).foreachBatch(batchlog_writer(name, path, args.mode)).start()
    if args.sink in ("json", "parquet"):
        return (writer(df, args, name, ckpt).format(args.sink)
                .option("path", os.path.join(ROOT, "results", "sinks", name)).start())
    # kafka: key = device_id, value = the whole result row as JSON
    out = df.select(F.col("device_id").alias("key"), F.to_json(F.struct(*df.columns)).alias("value"))
    return (writer(out, args, name, ckpt).format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap).option("topic", f"agg_{kind}").start())


def file_sink(df, name, sub, fmt, args):
    ckpt = os.path.join(ROOT, "checkpoints", f"{name}_{sub}")
    return (writer(df, args, f"{name}_{sub}", ckpt, mode="append").format(fmt)
            .option("path", os.path.join(ROOT, "results", "sinks", name, sub)).start())


# ----------------------------------------------------------------------------------------------
def progress_summary(queries, name):
    out, raw = {}, {}
    for q in queries:
        batches, seen = [], set()
        raw[q.name] = []
        for p in q.recentProgress:
            if p["batchId"] in seen:   # the last progress can be reported twice
                continue
            seen.add(p["batchId"])
            raw[q.name].append(p)
            ops = p.get("stateOperators") or [{}]
            batches.append({
                "batchId": p["batchId"],
                "numInputRows": p["numInputRows"],
                "watermark": p.get("eventTime", {}).get("watermark"),
                "maxEventTime": p.get("eventTime", {}).get("max"),
                "stateRowsTotal": ops[0].get("numRowsTotal"),
                "stateRowsUpdated": ops[0].get("numRowsUpdated"),
                "numRowsDroppedByWatermark": ops[0].get("numRowsDroppedByWatermark"),
                "sinkRows": (p.get("sink") or {}).get("numOutputRows"),
            })
        out[q.name] = batches
        print(f"[progress] {q.name}", flush=True)
        for b in batches:
            print("   batch {batchId:>3}: in={numInputRows:<4} watermark={watermark} max={maxEventTime} "
                  "state={stateRowsTotal} dropped_by_watermark={numRowsDroppedByWatermark} "
                  "sink_rows={sinkRows}".format(**b), flush=True)
    path = os.path.join(ROOT, "results", "progress", f"{name}.json")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as fh:
        json.dump({"summary": out, "raw_progress": raw}, fh, indent=2)


def main():
    args = parse_args()
    name = args.query if args.query == "validate" else f"{args.query}_{args.mode}_{args.sink}"
    if args.tag:
        name += f"_{args.tag}"

    if args.fresh:
        for d in [os.path.join(ROOT, "checkpoints")]:
            for entry in (os.listdir(d) if os.path.isdir(d) else []):
                if entry == name or entry.startswith(name + "_"):
                    shutil.rmtree(os.path.join(d, entry), ignore_errors=True)
        shutil.rmtree(os.path.join(ROOT, "results", "sinks", name), ignore_errors=True)
        for f in [os.path.join(ROOT, "results", "batchlog", f"{name}.jsonl")]:
            if os.path.exists(f):
                os.remove(f)

    builder = SparkSession.builder.appName(f"adv-streaming-{name}")
    master = args.master or (None if os.getenv("SPARK_KAFKA_JARS_BAKED") else "local[2]")
    if master:
        builder = builder.master(master)
    if not os.getenv("SPARK_KAFKA_JARS_BAKED"):
        builder = builder.config("spark.jars.packages", KAFKA_PACKAGE)  # local .venv only
    log_conf = f"-Dlog4j.configurationFile=file:{os.path.join(ROOT, 'conf', 'log4j2.properties')} -Duser.timezone=UTC"
    spark = (builder
             .config("spark.driver.extraJavaOptions", log_conf)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.sql.streaming.numRecentProgressUpdates", "1000")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    print(f"[app] Spark {spark.version} master={spark.sparkContext.master} query={name} topic={args.topic} "
          f"watermark={args.watermark} window={args.window} slide={args.slide} gap={args.gap} "
          f"mode={args.mode} sink={args.sink} trigger={args.trigger}", flush=True)

    kafka_opts = {"kafka.bootstrap.servers": args.bootstrap, "subscribe": args.topic,
                  "startingOffsets": args.starting_offsets, "failOnDataLoss": "false"}
    if args.max_offsets_per_trigger:
        kafka_opts["maxOffsetsPerTrigger"] = str(args.max_offsets_per_trigger)
    raw = spark.readStream.format("kafka").options(**kafka_opts).load()
    events = classify(raw)

    try:
        if args.query == "validate":
            invalid = events.filter("status = 'invalid'").select(
                "raw_payload", "rejection_reason", "all_reasons", "kafka_partition", "kafka_offset")
            valid = events.filter("status = 'valid'").drop("raw_payload", "rejection_reason", "all_reasons")
            to_kafka = invalid.select(F.lit(None).cast("string").alias("key"),
                                      F.to_json(F.struct(*invalid.columns)).alias("value"))
            kw = (writer(to_kafka, args, "validate_invalid_kafka",
                         os.path.join(ROOT, "checkpoints", f"{name}_invalid_kafka"), mode="append")
                  .format("kafka").option("kafka.bootstrap.servers", args.bootstrap)
                  .option("topic", "events_invalid"))
            queries = [kw.start(),
                       file_sink(invalid, name, "invalid", "json", args),
                       file_sink(valid, name, "valid", "json", args)]
        else:
            valid = events.filter("status = 'valid'")
            if args.device:
                valid = valid.filter(F.col("device_id") == args.device)
            result = windowed_counts(valid, args)
            ckpt = os.path.join(ROOT, "checkpoints", name)
            queries = [start_sink(result, args, name, args.query, ckpt)]
        print(f"[app] started: {[q.name for q in queries]}", flush=True)

        if args.trigger == "availableNow":
            for q in queries:
                q.awaitTermination()
        else:
            deadline = time.time() + args.run_seconds
            for q in queries:
                q.awaitTermination(max(1, deadline - time.time()))
            for q in queries:
                q.stop()
        progress_summary(queries, name)
        print(f"[app] finished {name}", flush=True)
    except Exception as e:  # AnalysisException for unsupported mode/sink combinations etc.
        msg = str(e).strip().splitlines()
        print(f"[app] QUERY REJECTED: {type(e).__name__}: {' '.join(msg[:6])}", flush=True)
        spark.stop()
        sys.exit(2)
    spark.stop()


if __name__ == "__main__":
    main()

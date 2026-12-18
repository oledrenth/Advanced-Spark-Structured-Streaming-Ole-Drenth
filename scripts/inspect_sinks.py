"""Read the file-sink outputs back with Spark (batch) to show they are complete and readable.
    ./scripts/spark_batch.sh scripts/inspect_sinks.py     (Docker)   |   ./scripts/local.sh scripts/inspect_sinks.py
"""
import os
from pyspark.sql import SparkSession

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
spark = (SparkSession.builder.master("local[1]").appName("inspect-sinks")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
for name, fmt in [("tumbling_append_json", "json"), ("tumbling_append_parquet", "parquet"),
                  ("session_append_json", "json"), ("validate/invalid", "json"), ("validate/valid", "json")]:
    # reading the directory goes through _spark_metadata, so only committed files are seen
    df = spark.read.format(fmt).load(os.path.join(ROOT, "results", "sinks", name))
    print(f"== results/sinks/{name} ({fmt}): {df.count()} rows, files: "
          f"{len([f for f in os.listdir(os.path.join(ROOT, 'results', 'sinks', name)) if f.startswith('part-')])}")
    df.printSchema()
    df.orderBy(*df.columns[:3]).show(3, truncate=False)
spark.stop()

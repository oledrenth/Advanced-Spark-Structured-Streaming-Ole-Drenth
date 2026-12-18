"""
This file defines the expected schema of the streaming JSON events.

You will use this schema in streaming_app.py to:
- Parse raw JSON messages
- Enable event-time processing
- Detect malformed or incomplete records

What the raw data looks like (profiled from data/events_dirty.json, 1000 lines):

    {"device_id": "sensor-47", "event_time": "2025-12-17T12:31:07.062632", "temperature": 24.0, "country": "FR"}

  - event timestamp : event_time  (ISO-8601 string, no zone -> interpreted as UTC)
  - grouping key    : device_id   (sensor-1 .. sensor-50)
  - measurement     : temperature (number; but also "37.53" as a string, "hot", -999, or missing)
  - country         : free text ("France", "france", "FR", "Germnay", "Sp@in", "123", "", null)
  - extra noise     : a "debug" field on some records (ignored)
  - legacy shape    : {"meta": {"id": ..., "country": ...}, "temp": ...}  (no event_time at all)
  - broken lines    : THIS_IS_NOT_JSON and truncated {"this_is": "broken"
"""
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

# temperature is read as a STRING on purpose: Spark's JSON reader turns any JSON value into its
# text for a StringType field, so 24.0, "24.0", "hot" and -999 all survive parsing and the
# validation step can say exactly what was wrong (a DoubleType field would turn "hot" and
# "37.53" into the same null).
CORRUPT_COL = "_corrupt_record"

EVENT_SCHEMA = StructType([
    StructField("device_id", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("temperature", StringType(), True),
    StructField("country", StringType(), True),
    # legacy / nested producer format -- parsed only so it can be recognised and rejected
    StructField("meta", StructType([
        StructField("id", StringType(), True),
        StructField("country", StringType(), True),
    ]), True),
    StructField("temp", DoubleType(), True),
    # filled by from_json (PERMISSIVE mode) with the raw text when the line is not valid JSON
    StructField(CORRUPT_COL, StringType(), True),
])

FROM_JSON_OPTIONS = {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": CORRUPT_COL}

# Validation rules for the aggregation (checked in this order; the first failing rule becomes
# the rejection_reason, all failing rules are kept in all_reasons).
DEVICE_ID_PATTERN = r"^sensor-[0-9]+$"
TEMP_SENTINEL = -999.0
TEMP_MIN, TEMP_MAX = -50.0, 60.0

# country is cleaned but NOT required: the aggregation key is device_id.
COUNTRY_MAP = {
    "fr": "FR", "france": "FR",
    "de": "DE", "germany": "DE", "germnay": "DE",
    "us": "US", "usa": "US", "united states": "US",
    "es": "ES", "spain": "ES", "sp@in": "ES",
}

# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: land every delivered row, then check the drop against its manifest (B2)
# MAGIC Auto Loader picks up whatever files arrived since the last run (CSV for tables, JSON lines for runs) and appends
# MAGIC them to `erp.bronze.<object>` as received: all strings, plus `_source_file`, `_drop`, `_ingested_at`, and
# MAGIC `_rescued_data`. Then every object of drop `drop` is checked against `manifest_<object>.json` into
# MAGIC `erp.ops.recon_results`.
# MAGIC
# MAGIC Bronze never blocks or fixes anything. A file delivered twice is kept twice, and the `row_count` check WARNs;
# MAGIC `distinct_changes` (one per `_seq`) still PASSes, which shows nothing was lost or invented. Silver absorbs the
# MAGIC duplicate by applying each `(key, _seq)` once.

# COMMAND ----------

import json
import os
import uuid
from datetime import datetime, timezone
from decimal import Decimal

from pyspark.sql import functions as F

dbutils.widgets.text("drop", "0")
dbutils.widgets.text("fail_on_error", "false")
dbutils.widgets.text("job_run_id", "")  # set by the Job, so every check of one run shares one run_id
DROP = int(dbutils.widgets.get("drop"))

FILES = "/Volumes/erp/landing/files"
MANIFESTS = "/Volumes/erp/landing/manifests"
STATE = "/Volumes/erp/landing/checkpoints"
OBJECTS = ["customers", "materials", "equipment", "sales_order_header", "sales_order_items", "fx_rates", "instrument_runs"]
LANES = "lanes ARRAY<STRUCT<lane: INT, gb_output: DOUBLE, pct_q30: DOUBLE>>"

# COMMAND ----------


def ingest(obj):
    fmt = "json" if obj == "instrument_runs" else "csv"
    state = f"{STATE}/{obj}"
    reader = (spark.readStream.format("cloudFiles")
              .option("cloudFiles.format", fmt)
              .option("cloudFiles.schemaLocation", state)
              .option("header", "true"))
    if fmt == "json":
        reader = reader.option("cloudFiles.schemaHints", LANES)  # keep the nested lanes typed; the rest stay strings
    stream = (reader.load(f"{FILES}/{obj}/")
              .withColumn("_source_file", F.col("_metadata.file_path"))
              .withColumn("_drop", F.regexp_extract("_metadata.file_name", r"_(\d{2})(_resend)?\.(csv|json)$", 1).cast("int"))
              .withColumn("_ingested_at", F.current_timestamp()))
    for attempt in (1, 2):
        try:
            (stream.writeStream.option("checkpointLocation", state).option("mergeSchema", "true")
             .trigger(availableNow=True).toTable(f"erp.bronze.{obj}").awaitTermination())
            return
        except Exception as e:  # a new column stops the stream once; the restart picks up the new schema
            if attempt == 2 or "NEW_FIELDS_IN_FILE" not in str(e):
                raise
            print(f"{obj}: new column in source, restarting once")


for obj in OBJECTS:
    ingest(obj)
    print(f"{obj}: {spark.table(f'erp.bronze.{obj}').count()} rows in Bronze")

# COMMAND ----------

# MAGIC %md ## Check drop `drop` against the source's manifests

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS erp.ops.recon_results (
        run_id STRING, checked_at TIMESTAMP, drop_no INT, layer STRING, object STRING, check_name STRING,
        source_value STRING, target_value STRING, status STRING)
""")
RUN_ID, NOW = dbutils.widgets.get("job_run_id") or str(uuid.uuid4()), datetime.now(timezone.utc)
results = []


def check(obj, name, source, target, warn=False):
    status = "PASS" if source == target else "WARN" if warn else "FAIL"
    results.append((RUN_ID, NOW, DROP, "bronze", obj, name, str(source), str(target), status))


AMOUNT = "try_cast(regexp_replace(net_value, '^(.*)-$', '-$1') AS DECIMAL(18,2))"  # 125.00- -> -125.00
for obj in OBJECTS:
    path = f"{MANIFESTS}/drop_{DROP:02d}/manifest_{obj}.json"
    if not os.path.exists(path):  # a missing file is flagged by the freshness check (05_controls)
        continue
    m = json.load(open(path))
    rows = f"erp.bronze.{obj} WHERE _drop = {DROP}"
    r = spark.sql(f"SELECT count(*) AS n, count(DISTINCT _seq) AS changes FROM {rows}").first()
    check(obj, "row_count", m["row_count"], r.n, warn=True)  # duplicates WARN; distinct_changes decides
    check(obj, "distinct_changes", m["row_count"], r.changes)
    if "net_value_sum" in m:
        raw = spark.sql(f"SELECT coalesce(sum({AMOUNT}), 0) FROM {rows}").first()[0]
        once = spark.sql(f"SELECT coalesce(sum({AMOUNT}), 0) FROM (SELECT DISTINCT _seq, net_value FROM {rows})").first()[0]
        check(obj, "net_value_sum", Decimal(m["net_value_sum"]), raw, warn=True)
        check(obj, "net_value_sum_distinct_changes", Decimal(m["net_value_sum"]), once)

df = spark.createDataFrame(results, "run_id string, checked_at timestamp, drop_no int, layer string, object string, "
                                   "check_name string, source_value string, target_value string, status string")
df.write.mode("append").saveAsTable("erp.ops.recon_results")

failed = [r for r in results if r[-1] == "FAIL"]
print(f"drop {DROP:02d}: {len(results) - len(failed)} PASS, {len(failed)} FAIL")
display(df.filter("status = 'FAIL'"))
if failed and dbutils.widgets.get("fail_on_error") == "true":
    raise Exception(f"Bronze check failed for drop {DROP:02d}: {len(failed)} checks FAIL (run_id {RUN_ID})")

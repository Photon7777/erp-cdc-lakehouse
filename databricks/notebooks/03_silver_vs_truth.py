# Databricks notebook source
# MAGIC %md
# MAGIC # Silver vs the answer key, row for row (B3)
# MAGIC Each Silver table is formatted the way `truth/*.csv` is written (ISO dates, signed decimals, empty for NULL) and
# MAGIC compared in both directions with `exceptAll`, so a missing row, an extra row, a duplicate, and a wrong value all
# MAGIC show up. Target: zero differences after the last drop.

# COMMAND ----------

import uuid
from datetime import datetime, timezone

from pyspark.sql import functions as F

dbutils.widgets.text("drop", "10")
dbutils.widgets.text("fail_on_error", "false")
dbutils.widgets.text("final_drop", "10")
dbutils.widgets.text("job_run_id", "")  # set by the Job, so every check of one run shares one run_id
DROP = int(dbutils.widgets.get("drop"))
if DROP != int(dbutils.widgets.get("final_drop")):  # the answer key is the state after the last drop
    dbutils.notebook.exit(f"drop {DROP}: answer key applies after the final drop only")
TRUTH = "/Volumes/erp/landing/truth"


def iso(c):
    return f"date_format({c}, 'yyyy-MM-dd') AS {c}"


SILVER = {
    "customers_final": f"""SELECT customer_no, name, country, segment, {iso('created_on')}
                           FROM erp.silver.customers_history WHERE __END_AT IS NULL""",
    "customers_history": f"""SELECT customer_no, name, country, segment, {iso('created_on')},
                                    __START_AT AS start_seq, __END_AT AS end_seq FROM erp.silver.customers_history""",
    "materials_final": "SELECT material_no, description, product_type, model_family, list_price FROM erp.silver.materials",
    "equipment_final": f"""SELECT equipment_no, serial_no, material_no, customer_no, {iso('install_date')}, status
                           FROM erp.silver.equipment""",
    "sales_order_header_final": f"""SELECT order_no, customer_no, {iso('order_date')}, currency, order_type
                                    FROM erp.silver.sales_order_header""",
    "sales_order_items_final": """SELECT order_no, item_no, material_no, qty, net_value, rejection_reason, plant
                                  FROM erp.silver.sales_order_items""",
    "fx_rates_final": f"SELECT from_ccy, to_ccy, {iso('valid_from')}, rate FROM erp.silver.fx_rates",
    "instrument_run_lanes_final": """SELECT run_id, equipment_no, date_format(run_start, "yyyy-MM-dd'T'HH:mm:ss'Z'") AS run_start,
                                            flowcell_type, lane, gb_output, pct_q30
                                     FROM erp.silver.instrument_runs LATERAL VIEW inline(lanes) l""",
}

# COMMAND ----------


def as_text(df):
    return df.select([F.coalesce(F.col(c).cast("string"), F.lit("")).alias(c) for c in df.columns])


RUN_ID, NOW = dbutils.widgets.get("job_run_id") or str(uuid.uuid4()), datetime.now(timezone.utc)
results = []
for name, sql in SILVER.items():
    truth = as_text(spark.read.option("header", "true").csv(f"{TRUTH}/{name}.csv"))
    silver = as_text(spark.sql(sql)).toDF(*truth.columns)
    extra, missing = silver.exceptAll(truth), truth.exceptAll(silver)
    counts = {"rows": (truth.count(), silver.count()), "rows_not_in_truth": (0, extra.count()),
              "truth_rows_missing": (0, missing.count())}
    for check, (want, got) in counts.items():
        results.append((RUN_ID, NOW, DROP, "silver", name, check, str(want), str(got), "PASS" if want == got else "FAIL"))
    if counts["rows_not_in_truth"][1] or counts["truth_rows_missing"][1]:
        print(f"{name}: differences (first 10 each way)")
        display(extra.limit(10))
        display(missing.limit(10))

df = spark.createDataFrame(results, "run_id string, checked_at timestamp, drop_no int, layer string, object string, "
                                    "check_name string, source_value string, target_value string, status string")
df.write.mode("append").saveAsTable("erp.ops.recon_results")
failed = df.filter("status = 'FAIL'").count()
print(f"silver vs truth: {len(results) - failed} PASS, {failed} FAIL (run_id {RUN_ID})")
display(df)
if failed and dbutils.widgets.get("fail_on_error") == "true":
    raise Exception(f"Silver differs from the answer key: {failed} checks FAIL (run_id {RUN_ID})")

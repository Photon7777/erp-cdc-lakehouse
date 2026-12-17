# Databricks notebook source
# MAGIC %md
# MAGIC # Controls and the gate (B5)
# MAGIC - `erp.ops.freshness`: was every expected object delivered for this drop? A missing file WARNs (problem 10):
# MAGIC   the data may still arrive with the next drop, and reports should say they are stale, not stop.
# MAGIC - `erp.ops.dq_results`: data quality on Silver after this drop. Broken data (NULL keys, unreadable dates,
# MAGIC   non-positive quantities, items without an order) FAILs. Orders or instruments whose customer has not arrived yet
# MAGIC   WARN (problem 9: late-arriving reference data clears on its own).
# MAGIC - The gate: any FAIL in this Job run, in any control table, fails the run. WARNs are recorded, not blocking.
# MAGIC
# MAGIC | Status | Meaning |
# MAGIC |---|---|
# MAGIC | PASS | as expected |
# MAGIC | WARN | explained and absorbed downstream: duplicate delivery, missing file, late reference data |
# MAGIC | FAIL | data is wrong or lost: stops the Job |

# COMMAND ----------

import os
import uuid
from datetime import datetime, timezone

dbutils.widgets.text("drop", "0")
dbutils.widgets.text("job_run_id", "")
dbutils.widgets.text("fail_on_error", "false")
DROP = int(dbutils.widgets.get("drop"))
RUN_ID = dbutils.widgets.get("job_run_id") or str(uuid.uuid4())
NOW = datetime.now(timezone.utc)
OBJECTS = ["customers", "materials", "equipment", "sales_order_header", "sales_order_items", "fx_rates", "instrument_runs"]
MANIFESTS = "/Volumes/erp/landing/manifests"

# COMMAND ----------

fresh = [(RUN_ID, NOW, DROP, obj, os.path.exists(f"{MANIFESTS}/drop_{DROP:02d}/manifest_{obj}.json")) for obj in OBJECTS]
(spark.createDataFrame([(*r, "PASS" if r[-1] else "WARN") for r in fresh],
                       "run_id string, checked_at timestamp, drop_no int, object string, delivered boolean, status string")
 .write.mode("append").saveAsTable("erp.ops.freshness"))

# COMMAND ----------

CURRENT = "SELECT customer_no FROM erp.silver.customers_history WHERE __END_AT IS NULL"
DQ = [  # (object, check, failing-rows query, WARN instead of FAIL)
    ("sales_order_header", "null_key", "SELECT count(*) FROM erp.silver.sales_order_header WHERE order_no IS NULL OR customer_no IS NULL", False),
    ("sales_order_items", "null_key", "SELECT count(*) FROM erp.silver.sales_order_items WHERE order_no IS NULL OR item_no IS NULL", False),
    ("equipment", "null_key", "SELECT count(*) FROM erp.silver.equipment WHERE equipment_no IS NULL", False),
    ("sales_order_header", "invalid_order_date", "SELECT count(*) FROM erp.silver.sales_order_header WHERE order_date IS NULL", False),
    ("equipment", "installed_without_date",
     "SELECT count(*) FROM erp.silver.equipment WHERE status != 'SHIPPED' AND install_date IS NULL", False),
    ("fx_rates", "invalid_valid_from", "SELECT count(*) FROM erp.silver.fx_rates WHERE valid_from IS NULL", False),
    ("sales_order_items", "non_positive_qty", "SELECT count(*) FROM erp.silver.sales_order_items WHERE qty <= 0", False),
    ("sales_order_items", "item_without_order",
     "SELECT count(*) FROM erp.silver.sales_order_items WHERE order_no NOT IN (SELECT order_no FROM erp.silver.sales_order_header)", False),
    ("sales_order_header", "order_without_customer",
     f"SELECT count(*) FROM erp.silver.sales_order_header WHERE customer_no NOT IN ({CURRENT})", True),
    ("equipment", "instrument_without_customer",
     f"SELECT count(*) FROM erp.silver.equipment WHERE customer_no NOT IN ({CURRENT})", True),
]
dq = []
for obj, name, sql, warn in DQ:
    n = spark.sql(sql).first()[0]
    dq.append((RUN_ID, NOW, DROP, obj, name, n, "PASS" if n == 0 else "WARN" if warn else "FAIL"))
(spark.createDataFrame(dq, "run_id string, checked_at timestamp, drop_no int, object string, check_name string, "
                           "failing_rows long, status string")
 .write.mode("append").saveAsTable("erp.ops.dq_results"))

# COMMAND ----------

# MAGIC %md ## Gate: everything this Job run recorded

# COMMAND ----------

summary = spark.sql(f"""
    SELECT 'recon_results' AS control_table, layer AS area, status, count(*) AS checks FROM erp.ops.recon_results WHERE run_id = '{RUN_ID}' GROUP BY ALL
    UNION ALL SELECT 'dq_results', object, status, count(*) FROM erp.ops.dq_results WHERE run_id = '{RUN_ID}' GROUP BY ALL
    UNION ALL SELECT 'freshness', object, status, count(*) FROM erp.ops.freshness WHERE run_id = '{RUN_ID}' GROUP BY ALL
""")
display(summary.orderBy("control_table", "area", "status"))
counts = {r.status: r.n for r in summary.groupBy("status").agg({"checks": "sum"}).withColumnRenamed("sum(checks)", "n").collect()}
print(f"drop {DROP:02d}, run {RUN_ID}: {counts}")
if counts.get("FAIL") and dbutils.widgets.get("fail_on_error") == "true":
    raise Exception(f"drop {DROP:02d}: {counts['FAIL']} checks FAIL in run {RUN_ID}; see erp.ops")

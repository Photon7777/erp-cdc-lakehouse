# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: reporting tables (B4)
# MAGIC - `order_lines_usd`: one row per live order item, in USD (rate valid on the order date, problem 11), with the
# MAGIC   customer's segment as of the order date and today.
# MAGIC - `revenue_by_segment_qtr`: USD revenue by quarter and segment as of the order date. Rejected items excluded.
# MAGIC - `consumables_pull_through_qtr`: consumables revenue per active instrument, by quarter and segment, on two bases:
# MAGIC   segment as of the order date (and instruments by segment at quarter end) vs today's segment.
# MAGIC - `installed_base_by_model`: active instruments by month, model, and segment at month end.
# MAGIC - `run_output_daily`: Gb output and Q30 by day and model family, flattened from the nested lanes.
# MAGIC
# MAGIC Checks go to `erp.ops.recon_results` (layer `gold`); revenue is compared with the generator's answer key.

# COMMAND ----------

import uuid
from datetime import datetime, timezone

from pyspark.sql import functions as F

dbutils.widgets.text("drop", "10")
dbutils.widgets.text("fail_on_error", "false")
dbutils.widgets.text("final_drop", "10")
dbutils.widgets.text("job_run_id", "")  # set by the Job, so every check of one run shares one run_id
DROP = int(dbutils.widgets.get("drop"))
TRUTH = "/Volumes/erp/landing/truth"

# Customer versions with dates. The first version reaches back to 1900, so orders older than the first load, and
# orders placed before a late-arriving customer was delivered (problem 9), get the customer's first known segment.
# A version opened and closed on the same day has an empty range; the later version that day wins.
spark.sql("""
CREATE OR REPLACE TEMP VIEW customer_versions AS
WITH ts AS (SELECT DISTINCT _seq, to_date(_change_ts) AS d FROM erp.silver.customers_changes)
SELECT h.customer_no, h.segment,
       CASE WHEN row_number() OVER (PARTITION BY h.customer_no ORDER BY h.__START_AT) = 1
            THEN DATE'1900-01-01' ELSE s.d END AS valid_from,
       coalesce(e.d, DATE'9999-12-31') AS valid_to
FROM erp.silver.customers_history h
JOIN ts s ON s._seq = h.__START_AT
LEFT JOIN ts e ON e._seq = h.__END_AT
""")

spark.sql("""
CREATE OR REPLACE TEMP VIEW fx_ranges AS
SELECT from_ccy, rate, valid_from,
       coalesce(lead(valid_from) OVER (PARTITION BY from_ccy ORDER BY valid_from), DATE'9999-12-31') AS valid_to
FROM erp.silver.fx_rates WHERE to_ccy = 'USD'
""")

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE erp.gold.order_lines_usd AS
SELECT h.order_no, i.item_no, h.order_date, h.customer_no, h.order_type, h.currency,
       m.material_no, m.product_type, m.model_family, i.qty, i.net_value,
       CASE WHEN h.currency = 'USD' THEN 1 ELSE fx.rate END AS usd_rate,
       i.net_value * CASE WHEN h.currency = 'USD' THEN 1 ELSE fx.rate END AS net_value_usd,
       i.rejection_reason IS NOT NULL AS rejected,
       v.segment AS segment_as_of_order,
       c.segment AS segment_current
FROM erp.silver.sales_order_items i
JOIN erp.silver.sales_order_header h ON h.order_no = i.order_no
JOIN erp.silver.materials m ON m.material_no = i.material_no
LEFT JOIN fx_ranges fx ON fx.from_ccy = h.currency AND h.order_date >= fx.valid_from AND h.order_date < fx.valid_to
LEFT JOIN customer_versions v ON v.customer_no = h.customer_no AND h.order_date >= v.valid_from AND h.order_date < v.valid_to
LEFT JOIN erp.silver.customers_history c ON c.customer_no = h.customer_no AND c.__END_AT IS NULL
""")

spark.sql("""
CREATE OR REPLACE TABLE erp.gold.revenue_by_segment_qtr AS
SELECT concat(year(order_date), '-Q', quarter(order_date)) AS quarter,
       segment_as_of_order AS segment,
       round(sum(net_value_usd), 2) AS revenue_usd,
       round(coalesce(sum(CASE WHEN order_type = 'CR' THEN net_value_usd END), 0), 2) AS credit_memos_usd,
       count(*) AS order_lines
FROM erp.gold.order_lines_usd
WHERE NOT rejected
GROUP BY ALL
""")

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE erp.gold.consumables_pull_through_qtr AS
WITH quarters AS (
    SELECT DISTINCT CAST(date_trunc('QUARTER', order_date) AS DATE) AS q_start FROM erp.gold.order_lines_usd),
installed AS (  -- decommissioned instruments are left out: the source has no decommission date
    SELECT q.q_start, last_day(add_months(q.q_start, 2)) AS q_end, e.customer_no
    FROM quarters q JOIN erp.silver.equipment e ON e.status = 'INSTALLED' AND e.install_date <= last_day(add_months(q.q_start, 2))),
instruments AS (
    SELECT i.q_start, 'as_of_order' AS basis, v.segment, count(*) AS n FROM installed i
    JOIN customer_versions v ON v.customer_no = i.customer_no AND i.q_end >= v.valid_from AND i.q_end < v.valid_to
    GROUP BY ALL
    UNION ALL
    SELECT i.q_start, 'current', c.segment, count(*) FROM installed i
    JOIN erp.silver.customers_history c ON c.customer_no = i.customer_no AND c.__END_AT IS NULL
    GROUP BY ALL),
revenue AS (
    SELECT CAST(date_trunc('QUARTER', order_date) AS DATE) AS q_start, b.basis, b.segment, sum(net_value_usd) AS usd
    FROM erp.gold.order_lines_usd
    LATERAL VIEW stack(2, 'as_of_order', segment_as_of_order, 'current', segment_current) b AS basis, segment
    WHERE product_type = 'CONSUMABLE' AND NOT rejected
    GROUP BY ALL)
SELECT concat(year(q_start), '-Q', quarter(q_start)) AS quarter, basis, segment,
       round(coalesce(r.usd, 0), 2) AS consumables_revenue_usd,
       n AS active_instruments,
       round(coalesce(r.usd, 0) / n, 2) AS revenue_per_instrument_usd
FROM instruments i LEFT JOIN revenue r USING (q_start, basis, segment)
""")

spark.sql("""
CREATE OR REPLACE TABLE erp.gold.installed_base_by_model AS
WITH months AS (SELECT explode(sequence(DATE'2022-01-01', DATE'2026-01-01', INTERVAL 1 MONTH)) AS month)
SELECT date_format(mo.month, 'yyyy-MM') AS month, m.model_family, replace(m.description, ' Sequencer', '') AS model,
       v.segment, count(*) AS active_instruments
FROM months mo
JOIN erp.silver.equipment e ON e.status = 'INSTALLED' AND e.install_date <= last_day(mo.month)
JOIN erp.silver.materials m ON m.material_no = e.material_no
JOIN customer_versions v ON v.customer_no = e.customer_no AND last_day(mo.month) >= v.valid_from AND last_day(mo.month) < v.valid_to
GROUP BY ALL
""")

spark.sql("""
CREATE OR REPLACE TABLE erp.gold.run_output_daily AS
WITH lanes AS (
    SELECT r.run_id, r.equipment_no, to_date(r.run_start) AS run_date, l.gb_output, l.pct_q30
    FROM erp.silver.instrument_runs r LATERAL VIEW inline(r.lanes) l)
SELECT l.run_date, m.model_family, count(DISTINCT l.run_id) AS runs, count(*) AS lanes,
       round(sum(l.gb_output), 2) AS total_gb, round(avg(l.pct_q30), 2) AS avg_pct_q30
FROM lanes l
JOIN erp.silver.equipment e ON e.equipment_no = l.equipment_no
JOIN erp.silver.materials m ON m.material_no = e.material_no
GROUP BY ALL
""")

# COMMAND ----------

# MAGIC %md ## Checks

# COMMAND ----------

RUN_ID, NOW = dbutils.widgets.get("job_run_id") or str(uuid.uuid4()), datetime.now(timezone.utc)
results = []


def check(obj, name, want, got, warn=False):
    status = "PASS" if want == got else "WARN" if warn else "FAIL"
    results.append((RUN_ID, NOW, DROP, "gold", obj, name, str(want), str(got), status))


def one(sql):
    return spark.sql(sql).first()[0]


check("order_lines_usd", "rows_equal_silver_items", one("SELECT count(*) FROM erp.silver.sales_order_items"),
      one("SELECT count(*) FROM erp.gold.order_lines_usd"))
check("order_lines_usd", "missing_usd_rate", 0, one("SELECT count_if(usd_rate IS NULL) FROM erp.gold.order_lines_usd"))
# WARN, not FAIL: orders for a customer the source has not delivered yet (problem 9) have no segment until it arrives
check("order_lines_usd", "missing_segment_as_of_order", 0,
      one("SELECT count_if(segment_as_of_order IS NULL) FROM erp.gold.order_lines_usd"), warn=True)
# both bases split the same revenue; cells are rounded to cents first, so totals may differ by a cent per segment
check("consumables_pull_through_qtr", "quarters_where_bases_differ_beyond_rounding", 0, one("""
    SELECT count(*) FROM (SELECT quarter FROM erp.gold.consumables_pull_through_qtr GROUP BY quarter
    HAVING abs(sum(CASE WHEN basis = 'as_of_order' THEN consumables_revenue_usd END)
             - sum(CASE WHEN basis = 'current' THEN consumables_revenue_usd END)) > 0.02)"""))
check("consumables_pull_through_qtr", "consumables_revenue_kept", one("""
    SELECT round(sum(net_value_usd), 0) FROM erp.gold.order_lines_usd WHERE product_type = 'CONSUMABLE' AND NOT rejected"""),
      one("SELECT round(sum(consumables_revenue_usd), 0) FROM erp.gold.consumables_pull_through_qtr WHERE basis = 'current'"),
      warn=True)  # same late-customer case: revenue without a segment has no instruments to divide by
check("run_output_daily", "lanes_equal_silver", one("SELECT sum(size(lanes)) FROM erp.silver.instrument_runs"),
      one("SELECT sum(lanes) FROM erp.gold.run_output_daily"))

if DROP == int(dbutils.widgets.get("final_drop")):  # the answer key is the state after the last drop
    as_text = lambda df: df.select([F.coalesce(F.col(c).cast("string"), F.lit("")).alias(c) for c in df.columns])
    truth = as_text(spark.read.option("header", "true").csv(f"{TRUTH}/gold_revenue_by_segment_qtr.csv"))
    gold = as_text(spark.table("erp.gold.revenue_by_segment_qtr")).select(*truth.columns)
    check("revenue_by_segment_qtr", "rows", truth.count(), gold.count())
    check("revenue_by_segment_qtr", "rows_not_in_truth", 0, gold.exceptAll(truth).count())
    check("revenue_by_segment_qtr", "truth_rows_missing", 0, truth.exceptAll(gold).count())

df = spark.createDataFrame(results, "run_id string, checked_at timestamp, drop_no int, layer string, object string, "
                                    "check_name string, source_value string, target_value string, status string")
df.write.mode("append").saveAsTable("erp.ops.recon_results")
failed = df.filter("status = 'FAIL'").count()
print(f"gold: {len(results) - failed} PASS, {failed} FAIL (run_id {RUN_ID})")
display(df)
if failed and dbutils.widgets.get("fail_on_error") == "true":
    raise Exception(f"Gold checks failed: {failed} FAIL (run_id {RUN_ID})")

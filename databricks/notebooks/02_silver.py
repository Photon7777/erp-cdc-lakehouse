# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: apply one drop's changes with MERGE (B3)
# MAGIC For each object, the drop's Bronze rows are typed and cleaned, reduced to the latest change per key, and applied
# MAGIC with one `MERGE`:
# MAGIC - a change applies only if its `_seq` is higher than the stored one, so an older update that arrives late
# MAGIC   (problem 4) is ignored, and rerunning a drop changes nothing;
# MAGIC - `_op = 'D'` turns the row into a tombstone in `<object>_state` (key, `_seq`, no values). The view
# MAGIC   `erp.silver.<object>` shows live rows only, so for readers the row is deleted (problem 6, hard delete). The
# MAGIC   tombstone is what makes an old drop safe to replay: without it, an insert from before the delete would look new
# MAGIC   and bring the row back. A rejected item is an ordinary update that keeps the row;
# MAGIC - a file delivered twice (problem 5) collapses to one change per key in the dedupe step.
# MAGIC
# MAGIC Customers are not here: their history is built by the AUTO CDC pipeline (`customers_scd2`).

# COMMAND ----------

dbutils.widgets.text("drop", "0")
DROP = int(dbutils.widgets.get("drop"))


def date8(c):  # problem 2: YYYYMMDD, 00000000 = empty
    return f"to_date(nullif({c}, '00000000'), 'yyyyMMdd') AS {c}"


def money(c):  # problem 3: trailing minus, 125.00- -> -125.00
    return f"CAST(regexp_replace({c}, '^(.*)-$', '-$1') AS DECIMAL(18,2)) AS {c}"


def key10(c):  # problem 1: restore leading zeros
    return f"lpad({c}, 10, '0') AS {c}"


# object -> (key columns, typed columns)
TYPED = {
    "materials": (["material_no"],
                  ["material_no", "description", "product_type", "model_family", money("list_price")]),
    "equipment": (["equipment_no"],
                  ["equipment_no", "serial_no", "material_no", key10("customer_no"), date8("install_date"), "status"]),
    "sales_order_header": (["order_no"],
                           ["order_no", key10("customer_no"), date8("order_date"), "currency", "order_type"]),
    "sales_order_items": (["order_no", "item_no"],
                          ["order_no", "item_no", "material_no", "CAST(qty AS INT) AS qty", money("net_value"),
                           "rejection_reason", "plant"]),
    "fx_rates": (["from_ccy", "to_ccy", "valid_from"],
                 ["from_ccy", "to_ccy", date8("valid_from"), "CAST(rate AS DECIMAL(18,6)) AS rate"]),
    "instrument_runs": (["run_id"],
                        ["run_id", "equipment_no", "to_timestamp(run_start) AS run_start", "flowcell_type", "lanes"]),
}
CDC = ["_op", "CAST(_seq AS BIGINT) AS _seq", "to_timestamp(_change_ts) AS _change_ts", "_drop"]

# COMMAND ----------


def apply(obj):
    keys, cols = TYPED[obj]
    bronze, target = f"erp.bronze.{obj}", f"erp.silver.{obj}_state"
    if "plant" not in spark.table(bronze).columns:  # problem 7: the column only exists from drop 06
        cols = [c if c != "plant" else "CAST(NULL AS STRING) AS plant" for c in cols]
    changes = spark.sql(f"""
        SELECT * FROM (SELECT {', '.join(cols + CDC)} FROM {bronze} WHERE _drop = {DROP})
        QUALIFY row_number() OVER (PARTITION BY {', '.join(keys)} ORDER BY _seq DESC) = 1
    """)
    if not spark.catalog.tableExists(target):
        changes.limit(0).write.saveAsTable(target)
    changes.createOrReplaceTempView("changes")
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    m = spark.sql(f"""
        MERGE INTO {target} t USING changes s ON {on}
        WHEN MATCHED AND s._seq > t._seq THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).first()
    spark.sql(f"CREATE OR REPLACE VIEW erp.silver.{obj} AS SELECT * EXCEPT (_op) FROM {target} WHERE _op != 'D'")
    print(f"{obj}: {m.num_inserted_rows} inserted, {m.num_updated_rows} updated (deletes are updates to a tombstone)")


for obj in TYPED:
    apply(obj)

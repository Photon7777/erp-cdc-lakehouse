-- Databricks notebook source
-- Customers as SCD Type 2 with AUTO CDC (B3). Lakeflow Declarative Pipeline; target catalog erp, schema silver.
-- Each customer version is one row; __START_AT and __END_AT are the _seq values that opened and closed it.

CREATE OR REFRESH STREAMING TABLE customers_changes (
  CONSTRAINT valid_key EXPECT (customer_no IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Typed customer changes from Bronze'
AS SELECT
  lpad(customer_no, 10, '0') AS customer_no,
  name,
  country,
  segment,
  to_date(nullif(created_on, '00000000'), 'yyyyMMdd') AS created_on,
  _op,
  CAST(_seq AS BIGINT) AS _seq,
  to_timestamp(_change_ts) AS _change_ts  -- lets Gold date each version via __START_AT / __END_AT
FROM STREAM(erp.bronze.customers);

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE customers_history
COMMENT 'Customer versions (SCD Type 2); current rows have __END_AT IS NULL';

CREATE FLOW customers_history_cdc AS AUTO CDC INTO customers_history
FROM STREAM(customers_changes)
KEYS (customer_no)
APPLY AS DELETE WHEN _op = 'D'
SEQUENCE BY _seq
COLUMNS * EXCEPT (_op, _seq, _change_ts)
STORED AS SCD TYPE 2;

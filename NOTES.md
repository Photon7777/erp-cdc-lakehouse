# Build notes

Running decision log: what was decided, what broke, and why.

## Decision log

### 2026-12-16: B1, synthetic data generator
- **What I built:** `generator/make_drops.py` (standard library only) writes `drops/drop_00` (full load) to `drop_10` (daily deltas) and `truth/`, the answer key. Seed 42: 56,005 changes; final state 320 customers, 40 materials, 500 instruments, 5,010 orders, 19,431 order items, 68 FX rates, 30,000 runs (16 MB in all, under a second to generate).
- **How truth is built:** the generator simulates the source system. Every change is applied to in-memory source tables in `_seq` order, and truth is those tables at the end. File damage (unpadded keys, trailing minus, the resent file, the delayed update, the missing file) is applied only when writing files, so truth never depends on the damage.
- **Decisions:** each file gets a unique name per drop (A-part lesson: Auto Loader skips a path it has seen, even after deletion). Every delta drop carries every object, even with zero rows, so a missing file means something. `D` rows carry the key only, as replication tools usually send. Money is held as integer cents, so control totals are exact. `_change_ts` rises with `_seq`, so either can be the sequence column. The drop 08 equipment changes are not lost: they arrive inside the drop 09 file, so Silver is correct after drop 09 while freshness still flags drop 08.
- **Soft vs hard delete (problem 6):** `D` removes the item from Silver. A rejected item (`rejection_reason` set) stays in Silver, because the order line existed; Gold excludes it from revenue.
- **Tests (11 pass):** same seed gives identical bytes, another seed differs; every `*_final.csv` is rebuilt from the drop files by keeping the highest `_seq` per key and dropping deletes; "last file wins" gets exactly the 5 out-of-order items wrong; manifests match file row counts (2x only for the resent file); drop 08 has no equipment file; the 2 re-segmented customers have a closed RESEARCH and an open CLINICAL version.

### 2026-12-16: B2, Bronze with Auto Loader
- **What I built:** `databricks/sql/setup_catalog.sql` (catalog `erp`, schemas `landing`, `bronze`, `silver`, `gold`, `ops`; volumes `files`, `manifests`, `checkpoints`). `scripts/land_drop.sh N` delivers one drop: data files into one folder per object, manifests into one folder per drop. `databricks/notebooks/01_bronze.py` runs Auto Loader (`availableNow`) for all 7 objects, then checks drop N against its manifests into `erp.ops.recon_results`.
- **Bronze shape:** every source column stays a string, so `00000000`, `125.00-` and `5000` are kept exactly as sent. Added `_source_file`, `_drop` (from the file name), `_ingested_at`; `_rescued_data` comes from Auto Loader. Runs are JSON with a schema hint that keeps `lanes` as `ARRAY<STRUCT<lane, gb_output, pct_q30>>`.
- **Checks per object per drop:** `file_delivered`, `row_count`, `distinct_changes` (distinct `_seq`), and for order items `net_value_sum` raw and over distinct changes.
- **Decision, duplicate delivery (problem 5):** Bronze does not block it. Bronze's job is to keep what arrived, and the two copies are identical. `row_count` and `net_value_sum` FAIL, which is the alert; `distinct_changes` PASSes, which proves nothing was lost or invented; Silver applies each `(key, _seq)` once. Blocking would stop all later drops for a file that carries no new information.
- **Decision, schema drift (problem 7):** the ingest restarts itself once when the stream stops with `NEW_FIELDS_IN_FILE`, instead of failing the run as in the RetailIQ test.
- **Replay, drops 00 to 10, one at a time (about 2 minutes each):**
  - drops 00, 01, 02, 04, 05, 06, 07, 09, 10: 23 of 23 PASS.
  - drop 03: 2 FAIL, as designed: order items `row_count` 238 vs 476 and `net_value_sum` 11,564,062.73 vs 23,128,125.46; `distinct_changes` and its sum PASS.
  - drop 06: ran without intervention; `plant` added to Bronze. From drop 06 every row has a plant except the `D` rows (key only, 10 per drop).
  - drop 08: 1 FAIL, as designed: `equipment file_delivered`. Drop 09's equipment file carries 7 changes dated 2026-01-08 and 7 dated 2026-01-09.
  - Totals: Bronze equals the sum of all manifests for every object, except order items: 20,229 = 19,991 + 238 (the resent copy). `_rescued_data` empty and `_drop` filled for every row.

### 2026-12-16: B3, Silver
- **What I built:**
  - `databricks/notebooks/02_silver.py` applies one drop to six objects with a hand-written MERGE: type and clean (dates, trailing minus, `lpad` keys), keep the latest `_seq` per key with `QUALIFY ROW_NUMBER()`, then `MERGE ... WHEN MATCHED AND s._seq > t._seq THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *`.
  - `databricks/pipelines/customers_scd2.sql` is a Lakeflow Declarative Pipeline (`erp_customers_scd2`, serverless): a streaming table of typed changes with the expectation `valid_key` (`customer_no IS NOT NULL`, drop row), then `AUTO CDC INTO customers_history ... KEYS (customer_no) APPLY AS DELETE WHEN _op = 'D' SEQUENCE BY _seq STORED AS SCD TYPE 2`. Created through the API for now; B5 moves it into the bundle.
  - `databricks/notebooks/03_silver_vs_truth.py` formats each Silver table like the answer key and compares both directions with `exceptAll` (missing, extra, duplicate, and wrong values all count). Results go to `erp.ops.recon_results` with layer `silver`.
- **Result:** after drops 00 to 10, all 8 tables match the answer key with zero differences (24 of 24 PASS): 320 current customers, 343 customer versions, 40 materials, 500 instruments, 5,010 orders, 19,431 order items, 68 FX rates, 60,594 run lanes. The expectation dropped 0 rows.
- **Is the `_seq` guard doing anything?** A "last file wins" version built from the same Bronze rows gets exactly 5 order items wrong, the 5 out-of-order keys the generator injected.
- **Bug found by the idempotency test:** the first version physically deleted rows on `_op = 'D'`. Rerunning drop 10 changed nothing, but rerunning drops 03 and 05 after later drops inserted 1 item each: an item inserted in that drop and deleted later. Once the row is gone, the MERGE has no `_seq` to compare against, so an old insert looks new.
- **Fix: tombstones.** The MERGE table is now `<object>_state`; a `D` becomes a tombstone row (key, `_seq`, no values) that blocks any older change. The view `erp.silver.<object>` shows live rows only, so readers still see the row as deleted. After rebuilding: reruns of drops 03, 05 and 10 changed 0 rows in every table; 100 tombstones (10 deletes x 10 drops). Cost: tombstones are kept forever. At scale they would be purged after a retention window longer than any possible late delivery.
- **Plant (problem 7):** the MERGE reads `plant` only if Bronze has it, otherwise NULL, so the same code runs before and after drop 06.
- **Deviation from the plan:** USD conversion moves to Gold (B4), where it is used. Silver stays one table per source object, which is also what the answer key checks.

#### Hand-written MERGE vs AUTO CDC

| | Hand-written MERGE (order items etc.) | AUTO CDC (customers) |
|---|---|---|
| Out-of-order changes | My `_seq > t._seq` guard | Built in (`SEQUENCE BY`) |
| Deletes and replay safety | My tombstones; I found the replay bug myself | Built in: it keeps delete state, so late older changes are ignored |
| SCD Type 2 | Would need close-and-insert logic by hand | One clause: `STORED AS SCD TYPE 2` |
| Data quality | Separate checks | Expectations on the source table |
| Control | Full: any condition, any target layout, plain Delta table | Opinionated: streaming tables owned by the pipeline, `__START_AT`/`__END_AT` columns |
| Runs in | Any Job or notebook | A pipeline (Free Edition allows one) |

When I'd use each: AUTO CDC for standard CDC feeds (keys, a sequence column, deletes), especially when history is needed; it removes the class of bugs I hit. Hand-written MERGE when the apply rule is unusual (partial updates, conditional merges, merging into a table other jobs also write) or when the work can't live in a pipeline.

### 2026-12-16: B4, Gold
- **What I built:** `databricks/notebooks/04_gold.py`:
  - `order_lines_usd` (19,431 rows): every live order item with its USD value (rate valid on the order date), a `rejected` flag, and the customer's segment as of the order date and today.
  - `revenue_by_segment_qtr` (27 rows): USD revenue and credit memos by quarter and segment as of the order date; rejected items excluded.
  - `consumables_pull_through_qtr` (54 rows): consumables revenue per active instrument by quarter and segment, on two bases, `as_of_order` and `current`.
  - `installed_base_by_model` (575 rows): active instruments by month, model, and segment at month end.
  - `run_output_daily` (1,480 rows): runs, lanes, total Gb, and average Q30 by day and model family, flattened from the nested lanes with `inline`.
- **Segment as of a date:** AUTO CDC sequences versions by `_seq`, which carries no date. The pipeline's change table now keeps `_change_ts` (full refresh; Silver still matched the answer key afterwards), and Gold dates each version through `__START_AT` and `__END_AT`. Two rules, documented in the notebook: a customer's first version reaches back to 1900, so history before the first load and the late customer's early orders (problem 9) get the first known segment; and when versions open and close on the same day, the later one wins, which matches the source's order of events.
- **FX (problem 11):** rates become ranges with `lead(valid_from)`; an order uses the range containing its date; USD uses 1. Zero order lines without a rate.
- **Answer key for Gold:** the generator now also writes `truth/gold_revenue_by_segment_qtr.csv`, recording each order's segment and rate at the moment it was created and summing with exact decimals. The drop files did not change (checked byte for byte). Gold matches it: 27 of 27 rows, zero differences. This is an independent calculation (Python state at order time vs SQL over Silver), not the same code run twice.
- **A wrong check, not wrong data:** the first run FAILed "bases disagree on total" in 3 quarters, each by one cent: each segment cell is rounded before the check sums them. The check now allows the rounding (0.02), and a new check confirms the pull-through table keeps all consumables revenue (676,594,175 USD both ways).
- **What the two bases show:** in 2025-Q4, RESEARCH has 149 instruments and 30.99M USD as of the order date, but 146 and 30.51M on today's segment: the two re-segmented customers' history moves to CLINICAL. In 2026-Q1 the instrument counts agree (quarter end is after the change) but revenue still differs, because their orders from 2026-01-01 to 01-03 were placed as RESEARCH.
- **Simplification:** decommissioned instruments are left out of every quarter, because the source has no decommission date. At scale I would take the date from the status-change `_change_ts`.
- **Checks:** 9 of 9 PASS: order lines equal Silver items, no missing rate, no missing segment, both pull-through bases agree within rounding, all consumables revenue kept, lanes equal Silver, revenue rows / extra / missing vs the answer key.

### 2026-12-16: B5, controls, one Job, governance, CI
- **What I built:**
  - `05_controls.py`: `erp.ops.freshness` (was each of the 7 objects delivered for this drop), `erp.ops.dq_results` (NULL keys, unreadable dates, installed without a date, non-positive quantity, items without an order, orders and instruments without a customer), and the gate: any FAIL recorded by this Job run, in any control table, fails it.
  - One Job, `erp_pipeline`, in the Asset Bundle with the pipeline: `bronze` → `customers_scd2` and `silver` → `silver_vs_truth` and `gold` → `controls`. Parameter `drop`; every notebook gets `{{job.run_id}}`, so all checks of one run share a `run_id`. Failure email.
  - `scripts/reset.sh` (destroy the bundle, drop the four schemas, empty the volumes, recreate, upload the answer key, deploy) and `scripts/replay.sh` (land and run drop by drop).
  - `databricks/sql/governance.sql`, `.github/workflows/ci.yml`.
- **Decision, three levels instead of PASS/FAIL:** WARN means explained and absorbed downstream (duplicate delivery, missing file, late reference data); FAIL means wrong or lost data. Without it, a fail-on-any-FAIL gate stops the Job at drop 03 for a duplicate that Silver already handles, and every later day waits. Bronze `row_count` and raw `net_value_sum` WARN, because `distinct_changes` FAILs if anything was really lost or added. The freshness check moved out of Bronze into `ops.freshness`.
- **Decision, the answer key only at the final drop:** `truth/` is the state after drop 10, so the Silver comparison and the Gold revenue comparison run only when `drop` equals `final_drop`.
- **Free Edition:** one pipeline, so the hand-made pipeline from B3 was deleted before the bundle created its own.
- **The first full replay failed at drop 07.** Cause: the repo lives in `Documents`, which iCloud syncs. When the generator rewrote the drops in B4, iCloud restored 18 old copies next to the new files (`customers_07 2.csv`), byte-identical. They were landed, `_drop` came out empty for them, and `CAST('' AS INT)` stopped the stream. Fix: deleted the copies; `land_drop.sh` now ships only names the generator writes (`<object>_<NN>[_resend].csv|json`) and reports anything it skips. Same lesson as Bronze in general: whatever lands must match the contract, and a stray file must fail loudly, not quietly.
- **Full replay from a clean state:** reset, then drops 00 to 10: 11 of 11 runs succeeded, about 3 minutes each, 0 FAIL. WARNs exactly where designed: drop 03 (resend: 2), drops 05 and 06 (late customer: orders without customer 2 then 4, lines without segment 9 then 20, pull-through revenue without a segment), drop 08 (equipment not delivered). Drop 10: Silver 24 of 24 and Gold 9 of 9 against the answer key.
- **Governance:** the grants fail with `PRINCIPAL_DOES_NOT_EXIST` (no groups; creating identities is the account owner's call). The mask function works: `***` for anyone outside `erp_engineers`.
- **CI:** tests on every push; bundle validate and deploy wait for `DATABRICKS_HOST` and `DATABRICKS_TOKEN` repo secrets.

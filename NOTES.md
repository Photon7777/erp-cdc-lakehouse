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

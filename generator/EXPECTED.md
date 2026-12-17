# Injected problems and expected outcomes

All data is synthetic and SAP-style. `make_drops.py` injects these eleven problems on purpose. The exact keys and file
names for a given seed are in `truth/injected.json`. `truth/*_final.csv` is the correct end state for every Silver table;
`tests/test_truth.py` proves it can be rebuilt from the drop files.

| # | Problem | Where (seed 42) | What a naive pipeline does | Expected outcome |
|---|---|---|---|---|
| 1 | Leading zeros dropped from `customer_no` | `drop_02/sales_order_header`: `5000` instead of `0000005000` | That day's orders join to no customer, with no error | Silver pads every key with `lpad(customer_no, 10, '0')`; no orphan orders after Silver |
| 2 | `YYYYMMDD` dates, `00000000` meaning empty | every file; `install_date` of shipped instruments | `00000000` fails to parse or becomes a bogus date | Parse `YYYYMMDD`; `00000000` becomes NULL |
| 3 | Credit memo amounts with a trailing minus (`125.00-`) | `net_value` on order type `CR` | Cast to number fails (NULL) or loses the sign | Move the minus to the front, then cast; credit memos reduce revenue |
| 4 | A higher `_seq` update arrives one drop before a lower `_seq` update for the same key | 5 order items: both updates made in drop 04, the earlier one delivered in drop 05 | "Last file wins" overwrites the newer value with the older one | MERGE updates only when the incoming `_seq` is higher than the stored one; Silver keeps the drop 04 value |
| 5 | The same delta file delivered twice under a different name | `drop_03/sales_order_items/sales_order_items_03_resend.csv` | Bronze double-counts; a blind insert duplicates rows | Bronze FAILs its manifest check (2x rows). Silver absorbs it: identical `(key, _seq)` rows collapse to one |
| 6 | Hard deletes and soft deletes for order items | `_op = D` rows (key only) in every delta; rejections arrive as `U` with `rejection_reason` | Deletes are inserted as empty rows or ignored; rejected items counted as revenue | `D` removes the row from Silver. Rejected items stay in Silver with their reason (they happened) and are excluded from revenue in Gold |
| 7 | Schema drift: `plant` column added | `sales_order_items` from drop 06 | Stream stops on the unknown column, or the column is dropped | Bronze adds the column (one retry); Silver carries `plant`, NULL for items not changed since drop 06 |
| 8 | Customer re-segmentation | 2 customers move RESEARCH to CLINICAL in drop 04 | An overwrite rewrites history: all their past orders count as CLINICAL | SCD Type 2: a closed RESEARCH version and an open CLINICAL version (`truth/customers_history.csv`); Gold can report segment as of the order or current |
| 9 | Late-arriving reference data | 4 orders in drops 05 and 06 for customer `0000005001`, who first appears in drop 07 | Inner join drops the orders; or they are lost for good | Orders are kept. The orphan check flags them in drops 05 and 06 and clears in drop 07 |
| 10 | A missing drop | no `drop_08/equipment` file; its changes arrive inside the drop 09 file | Nothing notices; the data is just late | `ops.freshness` flags drop 08 equipment as missing. Silver is still correct after drop 09 |
| 11 | Orders in EUR and GBP | customers in DE, FR, NL (EUR) and GB (GBP) | Revenue adds euros, pounds and dollars together | Convert with the `fx_rates` row valid on the order date (latest `valid_from <= order_date`); `rate` is USD per one unit |

## Delivery format

- `drop_00` is the full load (as of 2025-12-31); `drop_01` to `drop_10` are daily deltas for 2026-01-01 to 2026-01-10.
- Every file has a new name (`<object>_<NN>`), so Auto Loader never skips one by name.
- Every row has `_op` (I/U/D), `_seq` (one counter across the whole source, increasing) and `_change_ts`.
  `U` rows carry the full after-image; `D` rows carry only the key.
- `manifest_<object>.json` holds the row count (and the signed `net_value` total for order items) as the source
  reports it: once, even for the resent file.
- `instrument_runs` is JSON lines with a nested `lanes` array; runs are insert-only.

## Truth files

| File | Grain |
|---|---|
| `customers_final.csv`, `materials_final.csv`, `equipment_final.csv`, `sales_order_header_final.csv`, `sales_order_items_final.csv`, `fx_rates_final.csv` | one row per key, cleaned values (ISO dates, signed decimals, padded keys) |
| `customers_history.csv` | one row per customer version; `start_seq` and `end_seq` are the `_seq` values that opened and closed it (empty `end_seq` = current) |
| `instrument_run_lanes_final.csv` | one row per run and lane |
| `gold_revenue_by_segment_qtr.csv` | USD revenue by quarter and the customer's segment when the order was placed (rate valid on the order date, rejected items excluded): the Gold answer key, computed in Python with exact decimals |

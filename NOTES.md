# Build notes

Running decision log: what was decided, what broke, and why.

## Decision log

### 2026-12-16: B1, synthetic data generator
- **What I built:** `generator/make_drops.py` (standard library only) writes `drops/drop_00` (full load) to `drop_10` (daily deltas) and `truth/`, the answer key. Seed 42: 56,005 changes; final state 320 customers, 40 materials, 500 instruments, 5,010 orders, 19,431 order items, 68 FX rates, 30,000 runs (16 MB in all, under a second to generate).
- **How truth is built:** the generator simulates the source system. Every change is applied to in-memory source tables in `_seq` order, and truth is those tables at the end. File damage (unpadded keys, trailing minus, the resent file, the delayed update, the missing file) is applied only when writing files, so truth never depends on the damage.
- **Decisions:** each file gets a unique name per drop (A-part lesson: Auto Loader skips a path it has seen, even after deletion). Every delta drop carries every object, even with zero rows, so a missing file means something. `D` rows carry the key only, as replication tools usually send. Money is held as integer cents, so control totals are exact. `_change_ts` rises with `_seq`, so either can be the sequence column. The drop 08 equipment changes are not lost: they arrive inside the drop 09 file, so Silver is correct after drop 09 while freshness still flags drop 08.
- **Soft vs hard delete (problem 6):** `D` removes the item from Silver. A rejected item (`rejection_reason` set) stays in Silver, because the order line existed; Gold excludes it from revenue.
- **Tests (11 pass):** same seed gives identical bytes, another seed differs; every `*_final.csv` is rebuilt from the drop files by keeping the highest `_seq` per key and dropping deletes; "last file wins" gets exactly the 5 out-of-order items wrong; manifests match file row counts (2x only for the resent file); drop 08 has no equipment file; the 2 re-segmented customers have a closed RESEARCH and an open CLINICAL version.

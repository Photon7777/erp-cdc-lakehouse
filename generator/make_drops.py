#!/usr/bin/env python3
"""Synthetic SAP-style change data for a fictional sequencing-instrument company.

Every value is invented. The output is deterministic: the same --seed writes the same bytes.

    python generator/make_drops.py                 # writes drops/ and truth/ at the repo root
    python generator/make_drops.py --seed 7 --out /some/dir

drops/drop_00 is the full load; drop_01 to drop_10 are daily deltas. Data files sit in one folder per object
(drops/drop_NN/<object>/<object>_NN.csv, instrument runs as JSON lines), each next to manifest_<object>.json with the
control totals the source reports. Every row carries _op (I/U/D), _seq (source-wide, increasing) and _change_ts.

truth/ is the answer key: what each Silver table must hold after every drop is applied correctly. It is the source
system's own final state, built independently of how the files were damaged. The eleven injected problems are
described in generator/EXPECTED.md; the exact keys and files go to truth/injected.json.
"""
import argparse
import csv
import json
import random
import shutil
from collections import defaultdict
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

N_DROPS = 10
LOAD_DATE = date(2025, 12, 31)  # drop_00; drop_k is LOAD_DATE + k days
HISTORY_START = date(2024, 1, 1)
PLANT_FROM_DROP = 6  # problem 7: sales_order_items gains a plant column
RESEND = (3, "sales_order_items")  # problem 5: this file is delivered twice
UNPADDED = (2, "sales_order_header")  # problem 1: customer_no loses its leading zeros in this file
MISSING = (8, "equipment")  # problem 10: no file; its changes arrive with drop 09

KEYS = {
    "customers": ["customer_no"],
    "materials": ["material_no"],
    "equipment": ["equipment_no"],
    "sales_order_header": ["order_no"],
    "sales_order_items": ["order_no", "item_no"],
    "fx_rates": ["from_ccy", "to_ccy", "valid_from"],
}
COLUMNS = {
    "customers": ["customer_no", "name", "country", "segment", "created_on"],
    "materials": ["material_no", "description", "product_type", "model_family", "list_price"],
    "equipment": ["equipment_no", "serial_no", "material_no", "customer_no", "install_date", "status"],
    "sales_order_header": ["order_no", "customer_no", "order_date", "currency", "order_type"],
    "sales_order_items": ["order_no", "item_no", "material_no", "qty", "net_value", "rejection_reason", "plant"],
    "fx_rates": ["from_ccy", "to_ccy", "valid_from", "rate"],
}
OBJECTS = list(KEYS) + ["instrument_runs"]
CDC = ["_op", "_seq", "_change_ts"]
DATES = {"created_on", "install_date", "order_date", "valid_from"}
MONEY = {"list_price", "net_value"}  # integer cents in memory

CURRENCY = {"US": "USD", "CA": "USD", "JP": "USD", "AU": "USD", "DE": "EUR", "FR": "EUR", "NL": "EUR", "GB": "GBP"}
COUNTRY_WEIGHTS = [40, 6, 5, 5, 12, 8, 6, 18]
SEGMENTS = {"CLINICAL": 45, "RESEARCH": 40, "APPLIED": 15}
PLACES = ["Northfield", "Bayview", "Cedar Ridge", "Harbor", "Summit", "Lakeside", "Riverside", "Granite", "Westbrook",
          "Pinecrest", "Oakmont", "Fairhaven", "Silverton", "Brookfield", "Highland", "Maple Grove", "Stonebridge",
          "Clearwater", "Redwood", "Elmhurst"]
KINDS = {"CLINICAL": ["Diagnostics", "Clinical Laboratories", "Medical Center", "Pathology Group"],
         "RESEARCH": ["University", "Research Institute", "Genome Center", "Cancer Research Lab"],
         "APPLIED": ["AgriGenomics", "Forensic Services", "Food Safety Labs", "Environmental Testing"]}
INSTRUMENTS = {"H2": 850_000, "H4": 1_250_000, "M1": 250_000, "M3": 400_000}  # model -> list price, USD
FLOWCELLS = {"H": {"S1": 2, "S2": 2, "S3": 4, "S4": 4}, "M": {"F1": 1, "F2": 1, "F3": 1, "F4": 1}}  # -> lanes
PLANTS = ["1000", "2000", "3100"]
REJECTIONS = ["01", "02", "05", "10"]


def sap(col, v):
    """A value the way the source system writes it."""
    if col in DATES:
        return v.strftime("%Y%m%d") if v else "00000000"
    if col in MONEY:
        return f"{abs(v) // 100}.{abs(v) % 100:02d}" + ("-" if v < 0 else "")  # problem 3: trailing minus
    return "" if v is None else str(v)


def clean(col, v):
    """A value the way a correct Silver table holds it."""
    if col in DATES:
        return v.isoformat() if v else ""
    if col in MONEY:
        return f"{'-' if v < 0 else ''}{abs(v) // 100}.{abs(v) % 100:02d}"
    return "" if v is None else str(v)


class Source:
    """The source system: current tables, every change it emits, and customer history."""

    def __init__(self):
        self.tables = {obj: {} for obj in KEYS}
        self.runs = []
        self.sent = defaultdict(list)  # (drop, object) -> change rows
        self.history, self.open = [], {}  # customer versions, SCD Type 2
        self.order_meta = {}  # order_no -> customer segment and USD rate when the order was placed
        self.seq = self.drop = self.tick = 0

    def start_drop(self, k):
        self.drop, self.tick = k, 0

    def _stamp(self):
        self.seq += 1
        self.tick += 1
        ts = datetime.combine(LOAD_DATE + timedelta(days=self.drop), datetime.min.time()) + timedelta(seconds=self.tick)
        return {"_seq": self.seq, "_change_ts": ts.isoformat() + "Z"}

    def change(self, obj, op, row, deliver_in=None):
        stamp = self._stamp()
        key = tuple(row[k] for k in KEYS[obj])
        if op == "D":
            del self.tables[obj][key]
            image = {k: row[k] for k in KEYS[obj]}  # deletes carry the key only
        else:
            image = dict(row)
            if obj == "sales_order_items" and self.drop >= PLANT_FROM_DROP:
                image["plant"] = PLANTS[int(image["order_no"]) % len(PLANTS)]
            self.tables[obj][key] = image
        if obj == "customers":
            if key in self.open:
                self.open.pop(key)["end_seq"] = stamp["_seq"]
            if op != "D":
                self.open[key] = {**image, "start_seq": stamp["_seq"], "end_seq": None}
                self.history.append(self.open[key])
        drop = self.drop if deliver_in is None else deliver_in
        self.sent[(drop, obj)].append({**image, "_op": op, **stamp})
        return image

    def run(self, run):
        self.runs.append(run)
        self.sent[(self.drop, "instrument_runs")].append({**run, "_op": "I", **self._stamp()})


def generate(seed):
    rng = random.Random(seed)
    src = Source()
    fx = {"EUR": [], "GBP": []}
    level = {"EUR": 1.08, "GBP": 1.27}
    customers, owned, unit_price = {}, defaultdict(list), {}
    counters = {"customer": 4700, "equipment": 10_000_000, "order": 100_000, "run": 0}

    def rand_day(lo, hi):
        return lo + timedelta(days=rng.randint(0, (hi - lo).days))

    def add_rate(ccy, day):
        level[ccy] *= 1 + rng.gauss(0, 0.01)
        rate = f"{level[ccy]:.6f}"
        src.change("fx_rates", "I", {"from_ccy": ccy, "to_ccy": "USD", "valid_from": day, "rate": rate})
        fx[ccy].append((day, rate))

    def rate_on(ccy, day):  # USD per one unit of ccy, valid on day
        return "1" if ccy == "USD" else [r for d, r in fx[ccy] if d <= day][-1]

    def new_customer(created, segment=None, country=None):
        counters["customer"] += 1
        seg = segment or rng.choices(list(SEGMENTS), list(SEGMENTS.values()))[0]
        return {"customer_no": f"{counters['customer']:010d}",
                "name": f"{rng.choice(PLACES)} {rng.choice(KINDS[seg])}",
                "country": country or rng.choices(list(CURRENCY), COUNTRY_WEIGHTS)[0],
                "segment": seg, "created_on": created}

    def add_equipment(cust_no, day, installed):
        counters["equipment"] += 1
        model = rng.choices(list(INSTRUMENTS), [3, 2, 3, 2])[0]
        row = {"equipment_no": f"{counters['equipment']:018d}",
               "serial_no": f"{model}-{counters['equipment'] - 10_000_000:06d}",
               "material_no": materials[f"{model} Sequencer"]["material_no"], "customer_no": cust_no,
               "install_date": day if installed else None, "status": "INSTALLED" if installed else "SHIPPED"}
        owned[cust_no].append(model[0])
        return row

    def make_order(cust, day, order_type=None):
        counters["order"] += 1
        order_no = f"{counters['order']:010d}"
        otype = order_type or ("CR" if rng.random() < 0.03 else "OR")
        ccy = CURRENCY[cust["country"]]
        src.change("sales_order_header", "I", {"order_no": order_no, "customer_no": cust["customer_no"],
                                               "order_date": day, "currency": ccy, "order_type": otype})
        src.order_meta[order_no] = {"segment": cust["segment"], "rate": rate_on(ccy, day)}
        families = sorted(set(owned[cust["customer_no"]])) or ["H", "M"]
        for i in range(rng.randint(1, 2) if otype == "CR" else rng.randint(1, 7)):
            fam = rng.choice(families)
            kind = rng.choices(["CONSUMABLE", "SERVICE", "INSTRUMENT"], [85, 12, 0 if otype == "CR" else 3])[0]
            mat = rng.choice([m for m in materials.values() if m["model_family"] == fam and m["product_type"] == kind])
            qty = rng.randint(1, 20 if kind == "CONSUMABLE" else 2)
            unit = round(mat["list_price"] * rng.uniform(0.8, 1.0) / float(rate_on(ccy, day))) * (-1 if otype == "CR" else 1)
            item = {"order_no": order_no, "item_no": f"{(i + 1) * 10:06d}", "material_no": mat["material_no"],
                    "qty": qty, "net_value": qty * unit, "rejection_reason": None}
            unit_price[(order_no, item["item_no"])] = unit
            src.change("sales_order_items", "I", item)
        return order_no

    def order_customers(n):
        pool = [c for c in customers.values() if c["customer_no"] not in dormant]
        weights = [len(owned[c["customer_no"]]) + 0.3 for c in pool]
        return rng.choices(pool, weights, k=n)

    def new_run(eq, day):
        fam = eq["serial_no"][0]
        flowcell = rng.choice(sorted(FLOWCELLS[fam]))
        scale = 900 if fam == "H" else 70
        start = datetime.combine(day, datetime.min.time()) + timedelta(minutes=rng.randint(0, 24 * 60 - 1))
        return {"run_id": None, "equipment_no": eq["equipment_no"], "run_start": start.isoformat() + "Z",
                "flowcell_type": f"{fam}-{flowcell}",
                "lanes": [{"lane": n + 1, "gb_output": round(rng.uniform(0.6, 1.4) * scale, 2),
                           "pct_q30": round(rng.uniform(85, 96), 1)} for n in range(FLOWCELLS[fam][flowcell])]}

    def emit_runs(runs):
        for run in sorted(runs, key=lambda r: r["run_start"]):
            counters["run"] += 1
            src.run({**run, "run_id": f"RUN{counters['run']:08d}"})

    # ---------------- drop_00: full load ----------------
    src.start_drop(0)
    d = HISTORY_START
    while d <= date(2025, 12, 1):  # monthly rates for the history
        for ccy in fx:
            add_rate(ccy, d)
        d = (d.replace(day=28) + timedelta(days=4)).replace(day=1)

    materials = {}
    def add_material(desc, ptype, fam, price_usd):
        materials[desc] = src.change("materials", "I", {
            "material_no": f"{20_000_000 + len(materials) + 1:018d}", "description": desc, "product_type": ptype,
            "model_family": fam, "list_price": int(price_usd * 100)})
    for model, price in INSTRUMENTS.items():
        add_material(f"{model} Sequencer", "INSTRUMENT", model[0], price)
    for fam, scale in [("H", 1.0), ("M", 0.35)]:
        names = ([f"{fam} Flow Cell {fc}" for fc in FLOWCELLS[fam]]
                 + [f"{fam} Reagent Kit {c} cycles" for c in (100, 200, 300, 500)]
                 + [f"{fam} {kit} Kit {v}" for kit in ("Library Prep", "Index", "Buffer") for v in "12"])
        for name in names:
            add_material(name, "CONSUMABLE", fam, round(rng.uniform(800, 12_000) * scale, 2))
    for model in INSTRUMENTS:
        add_material(f"{model} Service Contract", "SERVICE", model[0], INSTRUMENTS[model] * 0.09)
    for fam in "HM":
        add_material(f"{fam}-series Installation", "SERVICE", fam, 15_000 if fam == "H" else 6_000)
        add_material(f"{fam}-series Training", "SERVICE", fam, 8_000 if fam == "H" else 4_000)

    for _ in range(300):
        c = src.change("customers", "I", new_customer(rand_day(date(2015, 1, 1), date(2023, 12, 31))))
        customers[c["customer_no"]] = c
    dormant = set(rng.sample(sorted(customers), 3))  # never order, never own equipment; one is deleted in drop_09

    active = sorted(set(customers) - dormant)
    for _ in range(480):
        status = rng.choices(["INSTALLED", "SHIPPED", "DECOMMISSIONED"], [92, 6, 2])[0]
        eq = add_equipment(rng.choice(active), rand_day(date(2022, 1, 1), date(2025, 12, 15)), status != "SHIPPED")
        eq["status"] = status
        src.change("equipment", "I", eq)

    for day in sorted(rand_day(HISTORY_START, LOAD_DATE - timedelta(days=1)) for _ in range(4500)):
        make_order(order_customers(1)[0], day)

    ran = [e for e in src.tables["equipment"].values() if e["install_date"]]
    runs = []
    for _ in range(27_000):
        eq = rng.choice(ran)
        runs.append(new_run(eq, rand_day(max(eq["install_date"], HISTORY_START), LOAD_DATE - timedelta(days=1))))
    emit_runs(runs)

    # ---------------- drop_01 .. drop_10: daily deltas ----------------
    reseg = sorted(c for c in active if customers[c]["segment"] == "RESEARCH" and owned[c])[:2]  # problem 8
    late = new_customer(LOAD_DATE + timedelta(days=5), segment="CLINICAL", country="US")  # problem 9
    protected = set()  # out-of-order keys stay untouched after drop_04
    inj = {"unpadded_file": f"drop_{UNPADDED[0]:02d}/{UNPADDED[1]}", "resend_file": f"drop_{RESEND[0]:02d}/{RESEND[1]}",
           "plant_from_drop": PLANT_FROM_DROP, "missing_file": f"drop_{MISSING[0]:02d}/{MISSING[1]}",
           "resegmented_customers": reseg, "late_customer": late["customer_no"], "late_customer_orders": [],
           "out_of_order_items": [], "deleted_customer": sorted(dormant)[0]}

    for k in range(1, N_DROPS + 1):
        src.start_drop(k)
        day = LOAD_DATE + timedelta(days=k)
        for ccy in fx:
            add_rate(ccy, day)

        for _ in range(2):
            c = src.change("customers", "I", new_customer(day))
            customers[c["customer_no"]] = c
        for no in rng.sample(sorted(set(customers) - dormant - set(reseg)), 2):
            name = customers[no]["name"]
            while name == customers[no]["name"]:
                name = f"{rng.choice(PLACES)} {rng.choice(KINDS[customers[no]['segment']])}"
            customers[no] = src.change("customers", "U", {**customers[no], "name": name})
        if k == 4:
            for no in reseg:
                customers[no] = src.change("customers", "U", {**customers[no], "segment": "CLINICAL"})
        if k == 7:
            customers[late["customer_no"]] = src.change("customers", "I", late)
        if k == 9:
            src.change("customers", "D", customers.pop(inj["deleted_customer"]))
        if k == 3:
            for mat in rng.sample(sorted(materials), 2):
                materials[mat] = src.change("materials", "U", {**materials[mat],
                                                               "list_price": round(materials[mat]["list_price"] * 1.05)})

        deliver = MISSING[0] + 1 if k == MISSING[0] else None
        equipment = src.tables["equipment"]
        for _ in range(2):
            src.change("equipment", "I", add_equipment(rng.choice(active), None, False), deliver)
        for key in rng.sample(sorted(e for e in equipment if equipment[e]["status"] == "SHIPPED"), 4):
            src.change("equipment", "U", {**equipment[key], "status": "INSTALLED", "install_date": day}, deliver)
        key = rng.choice(sorted(e for e in equipment if equipment[e]["status"] == "INSTALLED"))
        src.change("equipment", "U", {**equipment[key], "status": "DECOMMISSIONED"}, deliver)

        buyers = order_customers(50) + [customers[no] for no in reseg if k in (5, 7, 9)]
        for cust in buyers:
            make_order(cust, day)
        if k in (5, 6):  # orders for a customer the customers file has not delivered yet
            inj["late_customer_orders"] += [make_order(late, day, "OR") for _ in range(2)]

        items = src.tables["sales_order_items"]
        picked = rng.sample(sorted(set(items) - protected), 50)
        for key in picked[:30]:
            qty = max(1, items[key]["qty"] + rng.choice([-2, -1, 1, 2, 5]))
            src.change("sales_order_items", "U", {**items[key], "qty": qty, "net_value": qty * unit_price[key]})
        for key in picked[30:35]:
            src.change("sales_order_items", "U", {**items[key], "rejection_reason": rng.choice(REJECTIONS)})
        for key in picked[35:45]:
            src.change("sales_order_items", "D", items[key])
        if k == 4:  # problem 4: the lower _seq update is delivered one drop after the higher one
            for key in picked[45:]:
                first = {**items[key], "qty": items[key]["qty"] + 1}
                second = {**items[key], "qty": items[key]["qty"] + 3}
                for row, when in [(first, k + 1), (second, None)]:
                    src.change("sales_order_items", "U", {**row, "net_value": row["qty"] * unit_price[key]}, when)
                protected.add(key)
                inj["out_of_order_items"].append("|".join(key))

        installed = sorted((e for e in equipment.values() if e["status"] == "INSTALLED"), key=lambda e: e["equipment_no"])
        emit_runs([new_run(rng.choice(installed), day) for _ in range(300)])

    return src, inj


def write(src, inj, out):
    drops, truth = out / "drops", out / "truth"
    for d in (drops, truth):
        shutil.rmtree(d, ignore_errors=True)

    def write_csv(path, header, rows):
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "w", newline="") as f:
            w = csv.writer(f, lineterminator="\n")
            w.writerow(header)
            w.writerows(rows)

    for k in range(N_DROPS + 1):
        folder = drops / f"drop_{k:02d}"
        for obj in OBJECTS:
            if (k, obj) == MISSING:
                continue
            rows = src.sent[(k, obj)]
            path = folder / obj / f"{obj}_{k:02d}"
            if obj == "instrument_runs":
                path.parent.mkdir(parents=True, exist_ok=True)
                path.with_suffix(".json").write_text("".join(json.dumps(r) + "\n" for r in rows))
            else:
                cols = [c for c in COLUMNS[obj] if c != "plant" or k >= PLANT_FROM_DROP] + CDC

                def cell(r, c):
                    if c in CDC:
                        return str(r[c])
                    v = sap(c, r[c]) if c in r else ""
                    return v.lstrip("0") if (k, obj) == UNPADDED and c == "customer_no" else v

                lines = [[cell(r, c) for c in cols] for r in rows]
                write_csv(path.with_suffix(".csv"), cols, lines)
                if (k, obj) == RESEND:
                    write_csv(path.parent / f"{path.name}_resend.csv", cols, lines)
            manifest = {"object": obj, "drop": k, "row_count": len(rows)}
            if obj == "sales_order_items":
                manifest["net_value_sum"] = clean("net_value", sum(r.get("net_value", 0) for r in rows))
            (folder / f"manifest_{obj}.json").write_text(json.dumps(manifest, indent=2) + "\n")

    for obj, cols in COLUMNS.items():
        rows = sorted(src.tables[obj].values(), key=lambda r: [clean(c, r[c]) for c in KEYS[obj]])
        write_csv(truth / f"{obj}_final.csv", cols, [[clean(c, r.get(c)) for c in cols] for r in rows])
    hist_cols = COLUMNS["customers"] + ["start_seq", "end_seq"]
    write_csv(truth / "customers_history.csv", hist_cols,
              [[clean(c, v[c]) for c in hist_cols] for v in sorted(src.history, key=lambda v: (v["customer_no"], v["start_seq"]))])
    lane_cols = ["run_id", "equipment_no", "run_start", "flowcell_type", "lane", "gb_output", "pct_q30"]
    write_csv(truth / "instrument_run_lanes_final.csv", lane_cols,
              [[r["run_id"], r["equipment_no"], r["run_start"], r["flowcell_type"], ln["lane"], ln["gb_output"], ln["pct_q30"]]
               for r in src.runs for ln in r["lanes"]])
    (truth / "injected.json").write_text(json.dumps(inj, indent=2) + "\n")

    # Gold answer key: USD revenue by quarter and the customer's segment when the order was placed; rejected items excluded
    rev = defaultdict(lambda: [Decimal(0), Decimal(0), 0])
    for (order_no, _), item in src.tables["sales_order_items"].items():
        if item["rejection_reason"]:
            continue
        head, meta = src.tables["sales_order_header"][(order_no,)], src.order_meta[order_no]
        usd = Decimal(item["net_value"]) / 100 * Decimal(meta["rate"])
        d = head["order_date"]
        cell = rev[(f"{d.year}-Q{(d.month - 1) // 3 + 1}", meta["segment"])]
        cell[0] += usd
        cell[1] += usd if head["order_type"] == "CR" else 0
        cell[2] += 1
    cents = Decimal("0.01")
    write_csv(truth / "gold_revenue_by_segment_qtr.csv", ["quarter", "segment", "revenue_usd", "credit_memos_usd", "order_lines"],
              [[q, seg, a.quantize(cents, ROUND_HALF_UP), b.quantize(cents, ROUND_HALF_UP), n] for (q, seg), (a, b, n) in sorted(rev.items())])


def main(seed=42, out=Path(__file__).resolve().parent.parent):
    src, inj = generate(seed)
    write(src, inj, Path(out))
    return src


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--out", type=Path, default=Path(__file__).resolve().parent.parent)
    a = p.parse_args()
    s = main(a.seed, a.out)
    print(f"seed {a.seed}: {s.seq} changes over {N_DROPS + 1} drops; "
          + ", ".join(f"{o} {len(t)}" for o, t in s.tables.items()) + f", instrument_runs {len(s.runs)}")

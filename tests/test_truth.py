"""The generator is deterministic, and its answer key can be rebuilt from the drop files alone."""
import csv
import hashlib
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "generator"))
import make_drops as g  # noqa: E402


@pytest.fixture(scope="module")
def out(tmp_path_factory):
    path = tmp_path_factory.mktemp("seed42")
    g.main(42, path)
    return path


def digest(root):
    h = hashlib.sha256()
    for f in sorted(p for p in root.rglob("*") if p.is_file()):
        h.update(str(f.relative_to(root)).encode() + f.read_bytes())
    return h.hexdigest()


def test_same_seed_same_bytes(out, tmp_path):
    g.main(42, tmp_path)
    assert digest(tmp_path) == digest(out)


def test_different_seed_different_bytes(out, tmp_path):
    g.main(7, tmp_path)
    assert digest(tmp_path) != digest(out)


def normalize(row):
    """What Silver must do to a source value (problems 1, 2, 3)."""
    for c, v in row.items():
        if c in g.DATES:
            row[c] = "" if v in ("", "00000000") else f"{v[:4]}-{v[4:6]}-{v[6:]}"
        elif c in g.MONEY and v.endswith("-"):
            row[c] = "-" + v[:-1]
        elif c == "customer_no" and v:
            row[c] = v.zfill(10)
    return row


def replay(out, obj, last_arrival_wins=False):
    """Apply every drop: keep the highest _seq per key (or the last row read), then drop deletes."""
    latest = {}
    for f in sorted((out / "drops").glob(f"drop_*/{obj}/*.csv")):
        for r in csv.DictReader(open(f)):
            r = normalize(r)
            key = tuple(r[k] for k in g.KEYS[obj])
            if last_arrival_wins or key not in latest or int(r["_seq"]) > int(latest[key]["_seq"]):
                latest[key] = r
    return {k: [r.get(c, "") for c in g.COLUMNS[obj]] for k, r in latest.items() if r["_op"] != "D"}


def truth(out, name):
    with open(out / "truth" / f"{name}.csv") as f:
        return list(csv.reader(f))[1:]


@pytest.mark.parametrize("obj", list(g.KEYS))
def test_truth_rebuilds_from_drops(out, obj):
    assert sorted(replay(out, obj).values()) == sorted(truth(out, f"{obj}_final"))


def test_last_arrival_wins_breaks_exactly_the_out_of_order_items(out):
    right, naive = replay(out, "sales_order_items"), replay(out, "sales_order_items", last_arrival_wins=True)
    wrong = sorted("|".join(k) for k in right if right[k] != naive.get(k))
    assert wrong == sorted(json.loads((out / "truth" / "injected.json").read_text())["out_of_order_items"])


def test_manifests_and_files(out):
    drops = out / "drops"
    for m in sorted(drops.glob("drop_*/manifest_*.json")):
        man = json.loads(m.read_text())
        files = sorted((m.parent / man["object"]).glob("*"))
        rows = sum(len(f.read_text().splitlines()) - (f.suffix == ".csv") for f in files)
        assert rows == man["row_count"] * (2 if (man["drop"], man["object"]) == g.RESEND else 1), m
    assert not (drops / "drop_08" / "equipment").exists()
    assert len(list(drops.glob("drop_*/manifest_*.json"))) == 11 * 7 - 1


def test_customer_history(out):
    rows = truth(out, "customers_history")
    inj = json.loads((out / "truth" / "injected.json").read_text())
    for no in inj["resegmented_customers"]:
        segs = [(r[3], r[6] == "") for r in rows if r[0] == no and r[3] in ("RESEARCH", "CLINICAL")]
        assert ("RESEARCH", False) in segs and ("CLINICAL", True) in segs
    assert all(r[6] for r in rows if r[0] == inj["deleted_customer"])  # every version closed
    assert len({r[0] for r in rows if r[6] == ""}) == len(truth(out, "customers_final"))

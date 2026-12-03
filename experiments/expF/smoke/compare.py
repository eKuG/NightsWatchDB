#!/usr/bin/env python3
"""compare.py SQL_DIR REF_DIR: the answers of the SQL (a.jsonl, b.jsonl, c.jsonl, d.jsonl, e.jsonl or g.jsonl, f.jsonl)
against the answers metricwire computed from the request stream. Prints one line per check, exits 1 on any difference.
Run with `python3 -I`."""
import json
import os
import sys

sql, ref = sys.argv[1], sys.argv[2]
bad = 0


def load(d, n):
    p = f"{d}/{n}.jsonl"
    return [json.loads(x) for x in open(p)] if os.path.exists(p) else None


def close(x, y):
    if x is None or y is None:
        return x is None and y is None
    x, y = float(x), float(y)
    return abs(x - y) <= 1e-9 * max(1.0, abs(x), abs(y))


def report(name, ok, extra=""):
    global bad
    bad += not ok
    print(f"{name}: {'equal' if ok else 'DIFFERENT'} {extra}")


def keyed(rows, keys):
    return {tuple(r[k] for k in keys): r["v"] for r in rows}


a_s, a_r = load(sql, "a"), load(ref, "a")
fa = ("name", "kind", "temporality", "monotonic", "unit", "points", "series")
report("a list against the request stream", [tuple(r[k] for k in fa) for r in a_s] == [tuple(r[k] for k in fa) for r in a_r], f"{len(a_s)} metrics")
b = load(sql, "b")
tok = [r["series"] for r in a_r if r["name"] == "gen_ai.client.token.usage"]
report("b token series listed", bool(tok) and len(b) == min(1000, tok[0]) and len({r["id"] for r in b}) == len(b), f"{len(b)} series of {tok}")
for n, keys in (("c", ("bucket",)), ("d", ("host", "bucket")), ("e", ("model", "bucket")), ("g", ("model", "bucket"))):
    s, r = load(sql, n), load(ref, n)
    if s is None and r is None:
        continue
    ks, kr = keyed(s or [], keys), keyed(r or [], keys)
    # a cell the reference has as NULL may be absent in SQL only if it is NULL there too
    ok = ks.keys() == kr.keys() and all(close(ks[k], kr[k]) for k in ks)
    report(f"{n} answers", ok, f"{len(ks)} cells, {sum(1 for v in ks.values() if v is None)} null")
    if not ok:
        diff = [k for k in set(ks) | set(kr) if k not in ks or k not in kr or not close(ks[k], kr[k])]
        print(f"    {len(diff)} of {len(set(ks) | set(kr))} cells differ")
        for k in sorted(diff, key=str)[:3]:
            print("   ", k, "sql", ks.get(k, "absent"), "ref", kr.get(k, "absent"))
fs = {(r["trace_id"], r["span_id"]) for r in load(sql, "f")}
fr = {(r["trace_id"], r["span_id"]) for r in load(ref, "f")}
report("f exemplars", fs == fr if len(fs) < 100 else (fs <= fr and len(fs) == 100), f"{len(fs)} of {len(fr)} exemplars")
sys.exit(1 if bad else 0)

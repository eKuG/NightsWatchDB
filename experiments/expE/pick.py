#!/usr/bin/env python3
"""Applies the decision rule of the per-column variants.

  pick.py DATASET [WINDOW] [CODEC]   prints the table of each group and the winning config string

Rule: the smallest wins; within 5% of the smallest the simpler one wins; ALP only if at
least 20% smaller than the next option. Sizes: compressed bytes of the group's columns in
points.parquet (rg and page: bytes of both files).
"""
import json, sys, os

HERE = os.path.dirname(os.path.abspath(__file__))
SIMPLE = {"plain": 0, "dict": 1, "bss": 2, "delta256": 3, "delta128": 4, "alp": 5,
          "list": 0, "bin": 1, "delta": 1, "varint": 2}
GROUPS = [  # key, base value, options, columns (None = whole table)
    ("time", "dict", ["dict", "delta256", "delta128", "bss", "plain"], ["time_ns"]),
    ("start", "dict", ["dict", "delta128"], ["start_ns"]),
    ("dbl", "bss", ["bss", "alp", "plain", "dict"], ["double_value"]),
    ("int", "bss", ["bss", "delta128", "dict"], ["int_value"]),
    ("bounds", "list", ["list", "bin"], ["bounds"]),
    ("counts", "plain", ["plain", "delta", "varint"], ["bucket_counts", "positive_counts", "negative_counts"]),
    ("rg", "1048576", ["1048576", "16384"], None),
    ("page", "65536", ["65536", "4096"], None),
]


def load(ds):
    runs = []
    with open(os.path.join(HERE, "results", f"layouts-{ds}.jsonl")) as f:
        for line in f:
            j = json.loads(line)
            if j["type"] == "layout":
                runs.append(j)
    return runs


def size(run, cols):
    if cols is None:
        return run["bytes"]["total"]
    return sum(run["columns"]["points.parquet"].get(c, [0, 0])[0] for c in cols)


def find(runs, win, codec, key, val, base):
    for r in runs:
        if r["layout"] != "l2" or r["window"] != win or r["codec"] != codec:
            continue
        want = r["vary"]
        if val == base and want == "base":
            return r
        if want == f"{key}={val}" or (key == "bounds" and val == "list" and want == "base"):
            return r
    return None


def decide(opts):
    """opts: list of (name, size). Returns (winner, runner_up, margin)."""
    ranked = sorted(opts, key=lambda o: o[1])
    cand = list(ranked)
    if cand[0][0] == "alp" and len(cand) > 1 and not cand[0][1] <= 0.8 * cand[1][1]:
        cand = cand[1:]
    best = cand[0][1]
    near = [o for o in cand if o[1] <= 1.05 * best]
    win = min(near, key=lambda o: (SIMPLE.get(o[0], 9), o[1]))
    others = [o for o in ranked if o[0] != win[0]]
    ru = others[0] if others else None
    return win, ru, (ru[1] / win[1] - 1 if ru and win[1] else 0)


def main():
    ds = sys.argv[1]
    win = sys.argv[2] if len(sys.argv) > 2 else "2h"
    codec = sys.argv[3] if len(sys.argv) > 3 else "zstd3"
    runs = [r for r in load(ds) if r["check"]["ok"]]
    parts = []
    for key, base, options, cols in GROUPS:
        opts = []
        for o in options:
            r = find(runs, win, codec, key, o, base)
            if r is not None:
                opts.append((o, size(r, cols)))
        w, ru, m = decide(opts)
        print(f"{ds} {win} {codec} {key:7s} " + "  ".join(f"{o}={s}" for o, s in opts)
              + f"  -> {w[0]}" + (f" (runner-up {ru[0]} +{m*100:.1f}%)" if ru else ""))
        parts.append(f"{key}={w[0]}" if key not in ("bounds",) else f"bounds={w[0]}")
    print("BEST", ",".join(parts))


main()

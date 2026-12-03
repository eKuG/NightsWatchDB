#!/usr/bin/env python3
"""Prints the storage tables of one result directory as markdown.
usage: python3 -I storage-table.py results/run1"""
import json
import re
import sys

d = sys.argv[1]
rows = lambda n: [json.loads(x) for x in open(f"{d}/{n}")]
sizes = {r["tbl"]: r for r in rows("sizes.jsonl") if r["state"] == "after OPTIMIZE FINAL"}
before = {r["tbl"]: r for r in rows("sizes.jsonl") if r["state"] != "after OPTIMIZE FINAL"}
idx = rows("indices-after-optimize.jsonl")
cols = rows("columns-after-optimize.jsonl")
print("| Table | Rows | Parts | Bytes on disk | Data | Indexes | Marks | Primary key in memory | Bytes a point (disk) | Bytes a point (data) |")
print("|---|---|---|---|---|---|---|---|---|---|")
T = dict.fromkeys(("rows", "bytes_on_disk", "data_compressed_bytes", "indices_compressed_bytes", "marks_bytes", "primary_key_bytes", "parts"), 0)
for t, r in sizes.items():
    if not r["rows"]:
        continue
    for k in T:
        T[k] += r[k]
    print(f"| {t} | {r['rows']:,} | {r['parts']} | {r['bytes_on_disk']:,} | {r['data_compressed_bytes']:,} | {r['indices_compressed_bytes']:,} | {r['marks_bytes']:,} | {r['primary_key_bytes']:,} | {r['bytes_on_disk'] / r['rows']:.2f} | {r['data_compressed_bytes'] / r['rows']:.2f} |")
print(f"| all metric tables | {T['rows']:,} | {T['parts']} | {T['bytes_on_disk']:,} | {T['data_compressed_bytes']:,} | {T['indices_compressed_bytes']:,} | {T['marks_bytes']:,} | {T['primary_key_bytes']:,} | {T['bytes_on_disk'] / T['rows']:.2f} | {T['data_compressed_bytes'] / T['rows']:.2f} |")
print("\nBefore OPTIMIZE (after the load and the merges): ", ", ".join(f"{t} {r['bytes_on_disk']:,} B in {r['parts']} parts" for t, r in before.items() if r["rows"]))
print("\nSkipping indexes (compressed bytes, after OPTIMIZE):\n")
print("| Table | Index | Type | Bytes |\n|---|---|---|---|")
for r in idx:
    if sizes.get(r["table"], {}).get("rows"):
        print(f"| {r['table']} | {r['name']} | {r['type']} | {r['data_compressed_bytes']:,} |")
print("\nLargest columns (compressed bytes, after OPTIMIZE):\n")
print("| Table | Column | Compressed | Uncompressed |\n|---|---|---|---|")
for t in sizes:
    if not sizes[t]["rows"]:
        continue
    for r in [c for c in cols if c["table"] == t][:8]:
        print(f"| {t} | {r['column']} | {r['compressed']:,} | {r['uncompressed']:,} |")
    ex = sum(c["compressed"] for c in cols if c["table"] == t and c["column"].startswith("Exemplars."))
    print(f"| {t} | all Exemplars.* columns | {ex:,} | |")
try:
    z = open(f"{d}/zstd-reference.txt").read()
    raw = int(re.search(r"raw_bytes_with_framing (\d+)", z).group(1))
    print("\nReference, the same requests as one stream:\n")
    print("| | Bytes | Bytes a point |\n|---|---|---|")
    print(f"| raw file with 4-byte framing | {raw:,} | {raw / T['rows']:.2f} |")
    for l in (3, 19):
        m = re.search(rf"zstd_{l} (\d+) bytes", z)
        print(f"| zstd level {l} | {int(m.group(1)):,} | {int(m.group(1)) / T['rows']:.2f} |")
except FileNotFoundError:
    pass

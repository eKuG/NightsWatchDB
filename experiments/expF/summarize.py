#!/usr/bin/env python3
"""Prints the query table of one or more result directories as markdown.
usage: python3 -I summarize.py results/run1 [results/run2 ...]"""
import json
import sys

for d in sys.argv[1:]:
    print(f"\n{d}\n")
    print("| Query form | Errors | p50 ms | p95 ms | p99 ms | max ms | Results | Bytes received | Rows read (last request) |")
    print("|---|---|---|---|---|---|---|---|---|")
    for line in open(d + "/queries.jsonl"):
        r = json.loads(line)
        s = r.get("last_summary") or {}
        print(f"| {r['kind']} | {r['errors']} | {r['p50_ms']} | {r['p95_ms']} | {r['p99_ms']} | {r['max_ms']} | {r['results']} | {r['bytes']} | {s.get('read_rows', '')} |")

#!/usr/bin/env python3
"""The seven log queries on an Iceberg table through DuckDB's iceberg extension, in one long-lived process.

usage: queries.py --metadata /wh/headline/wh/.../NNNNN.gz.metadata.json --summary /data/generator-summary.json --out /out
                  [--threads 2] [--memory 4GB] [--n 200] [--warmup 20]

Writes to --out: params.json, counts.tsv, queries.sql, queries.jsonl, explain.txt, forms-compared.tsv,
page9-ties.tsv, repeat.tsv, resources.json. Every timed query fetches every column of every returned row
(fetchall: Python objects, maps as dicts); the clock covers execute() and fetchall() inside this process.
"""
import argparse
import json
import math
import os
import time

import duckdb

ap = argparse.ArgumentParser()
ap.add_argument("--metadata", required=True)
ap.add_argument("--summary", required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--threads", type=int, default=2)
ap.add_argument("--memory", default="4GB")
ap.add_argument("--n", type=int, default=200)
ap.add_argument("--warmup", type=int, default=20)
ap.add_argument("--parquet-glob", default="", help="glob of the table's current data files, for the extra read_parquet rows (not Iceberg)")
ap.add_argument("--only", default="", help="comma list of kind prefixes, for development")
args = ap.parse_args()
os.makedirs(args.out, exist_ok=True)

# The server's and ClickHouse's time range: the generator's start to 25 hours later (seconds here, the column is a timestamp).
FROM_NS, TO_NS = 1767225600000000000, 1767315600000000000
R = f"ts >= to_timestamp({FROM_NS // 10**9}) AND ts < to_timestamp({TO_NS // 10**9})"

con = duckdb.connect()
con.execute(f"SET threads = {args.threads}")
con.execute(f"SET memory_limit = '{args.memory}'")
con.execute("LOAD iceberg")  # installed at image build time
con.execute(f"CREATE VIEW logs AS SELECT * FROM iceberg_scan('{args.metadata}')")
if args.parquet_glob:
    con.execute(f"CREATE VIEW logs_pq AS SELECT * FROM read_parquet('{args.parquet_glob}', hive_partitioning = false)")
ver = con.execute("select version()").fetchone()[0]
ext = con.execute("select extension_version from duckdb_extensions() where extension_name='iceberg'").fetchone()[0]
summary = json.load(open(args.summary))["logs"]


def one(sql):
    return con.execute(sql).fetchone()[0]


def hexlit(h):
    return f"unhex('{h}')"


# parameters: the rule of querybench (busiest service among the newest 1000 logs, ties by name), ids, word, phrase
SERVICE = one(f"select service_name from (select service_name, count(*) c from (select service_name from logs where {R} order by ts desc limit 1000) group by 1) order by c desc, service_name limit 1")
IDS = [t["trace_id"] for t in summary["sample_traces"]]
WORD = summary["sample_words"][len(summary["sample_words"]) // 2]["text"]
PHRASE = summary["sample_phrase"]["text"]
W1, W2 = PHRASE.split(" ")
T9 = one(f"select epoch_us(ts) from logs where {R} order by ts desc limit 1 offset 899")
params = {"service": SERVICE, "word": WORD, "phrase": PHRASE, "trace_ids": " ".join(IDS), "from_ns": FROM_NS, "to_ns": TO_NS,
          "page9_last_row_us": T9, "duckdb": ver, "iceberg_extension": ext, "threads": args.threads, "memory_limit": args.memory}
json.dump(params, open(args.out + "/params.json", "w"))

WORD_RE = f"(^|[^a-z0-9]){WORD}($|[^a-z0-9])"
PHRASE_RE = f"(^|[^a-z0-9]){W1}[^a-z0-9]+{W2}($|[^a-z0-9])"
WORD_Q = f"regexp_matches(lower(body), '{WORD_RE}')"
WORD_ILIKE = f"body ILIKE '%{WORD}%'"
PHRASE_Q = f"regexp_matches(lower(body), '{PHRASE_RE}')"
PHRASE_ILIKE = f"body ILIKE '%{PHRASE}%'"

# ---------------------------------------------------------------- counts against the generator
rows = []


def pair(name, expected, actual):
    rows.append((name, expected, actual, "equal" if expected == actual else "DIFFERENT"))


def cnt(where):
    return one(f"select count(*) from logs where {where}")


total = one("select count(*) from logs")
pair("all records (count(*))", summary["records"], total)
pair("records inside the query time range", summary["records"], cnt(R))
rows.append(("records whose time_unix_nano was absent (filed under the observed time)", "n/a", cnt("time_absent"), "info"))
by = summary["by_service"][SERVICE]
pair(f"service {SERVICE} (time range applied)", by, cnt(f"({R}) AND service_name = '{SERVICE}'"))
pair("severity_number >= 17 (time range applied)", summary["error_records"], cnt(f"({R}) AND severity_number >= 17"))
pair("severity_text = 'ERROR' (error_records)", summary["error_records"], cnt("severity_text = 'ERROR'"))
pair("records with a trace id (with_trace_id)", summary["with_trace_id"], cnt("trace_id IS NOT NULL"))
for i, t in enumerate(summary["sample_traces"]):
    pair(f"trace {t['trace_id'][:8]}... (time range applied)", t["logs"], cnt(f"({R}) AND trace_id = {hexlit(t['trace_id'])}"))
WREC = [w["records"] for w in summary["sample_words"] if w["text"] == WORD][0]
PREC = summary["sample_phrase"]["records"]
pair(f"word '{WORD}': regexp_matches(lower(body), whole token) (time range applied)", WREC, cnt(f"({R}) AND {WORD_Q}"))
pair(f"word '{WORD}': body ILIKE '%{WORD}%' (time range applied)", WREC, cnt(f"({R}) AND {WORD_ILIKE}"))
pair(f"phrase '{PHRASE}': regexp_matches(lower(body), adjacent, any separator) (time range applied)", PREC, cnt(f"({R}) AND {PHRASE_Q}"))
pair(f"phrase '{PHRASE}': body ILIKE '%{PHRASE}%' (one space) (time range applied)", PREC, cnt(f"({R}) AND {PHRASE_ILIKE}"))
with open(args.out + "/counts.tsv", "w") as f:
    for r in rows:
        f.write("\t".join(map(str, r)) + "\n")

# ---------------------------------------------------------------- queries
SEL = "SELECT * FROM logs"
O = "ORDER BY ts DESC LIMIT 100"
QUERIES = []  # (kind, [sql, ...])
# not one of the seven: planning only (the scan is bound, so the table metadata is read, and no row is read), to show the fixed cost per query
QUERIES.append(("0_bind_only", [f"{SEL} WHERE false LIMIT 100"]))
QUERIES.append(("1_newest", [f"{SEL} WHERE {R} {O}"]))
QUERIES.append(("2_service", [f"{SEL} WHERE {R} AND service_name = '{SERVICE}' {O}"]))
QUERIES.append(("3_errors", [f"{SEL} WHERE {R} AND severity_number >= 17 {O}"]))
QUERIES.append(("4_trace", [f"{SEL} WHERE {R} AND trace_id = {hexlit(i)} {O}" for i in IDS]))
QUERIES.append(("5_word_regex", [f"{SEL} WHERE {R} AND {WORD_Q} {O}"]))
QUERIES.append(("5_word_ilike", [f"{SEL} WHERE {R} AND {WORD_ILIKE} {O}"]))
QUERIES.append(("6_phrase_regex", [f"{SEL} WHERE {R} AND {PHRASE_Q} {O}"]))
QUERIES.append(("6_phrase_ilike", [f"{SEL} WHERE {R} AND {PHRASE_ILIKE} {O}"]))
QUERIES.append(("7_page10_offset", [f"{SEL} WHERE {R} ORDER BY ts DESC LIMIT 100 OFFSET 900"]))
QUERIES.append(("7_page10_keyset", [f"{SEL} WHERE {R} AND ts < make_timestamp({T9}) {O}"]))
if args.parquet_glob:   # the same queries on the same data files read directly: NOT Iceberg, no table metadata
    QUERIES += [("pq_" + k, [q.replace("FROM logs ", "FROM logs_pq ") for q in qs]) for k, qs in list(QUERIES)]
if args.only:
    QUERIES = [q for q in QUERIES if any(q[0].startswith(p) for p in args.only.split(","))]


def pct(s, p):
    return s[max(0, min(len(s) - 1, math.ceil(p / 100 * len(s)) - 1))]


with open(args.out + "/queries.sql", "w") as f:
    for kind, qs in QUERIES:
        f.write(f"-- {kind}\n" + "".join(q + ";\n" for q in qs) + "\n")

out = open(args.out + "/queries.jsonl", "w")
for kind, qs in QUERIES:
    lat = []; nrows = 0; errs = 0
    for i in range(args.warmup + args.n):
        q = qs[i % len(qs)]
        t = time.perf_counter()
        try:
            res = con.execute(q).fetchall()
            d = (time.perf_counter() - t) * 1000
        except Exception as e:
            d = None; errs += 1; print(kind, e, flush=True)
        if i >= args.warmup and d is not None:
            lat.append(d); nrows += len(res)
    lat.sort()
    r = {"kind": kind, "count": args.n, "errors": errs, "results": nrows}
    if lat:
        r.update({"p50_ms": round(pct(lat, 50), 3), "p95_ms": round(pct(lat, 95), 3), "p99_ms": round(pct(lat, 99), 3), "max_ms": round(lat[-1], 3)})
    out.write(json.dumps(r) + "\n"); out.flush()
    print(json.dumps(r), flush=True)
out.close()

# ---------------------------------------------------------------- what each kind read: EXPLAIN ANALYZE of the first query of each kind
with open(args.out + "/explain.txt", "w") as f:
    for kind, qs in QUERIES:
        f.write(f"==== {kind}\n{qs[0]}\n")
        for _, txt in con.execute("EXPLAIN ANALYZE " + qs[0]).fetchall():
            f.write(txt + "\n")
        f.write("\n")

# ---------------------------------------------------------------- do the forms agree, are the pages exact
def ids(sql):
    return [r[0] for r in con.execute(f"select epoch_us(ts) * 1000 + ts_ns_rem from ({sql})").fetchall()]


B = f"{SEL} WHERE {R}"
with open(args.out + "/forms-compared.tsv", "w") as f:
    def same(label, a, b):
        f.write(f"{label}\t{'identical' if ids(a) == ids(b) else 'DIFFERENT'}\n")
    same("page 10: OFFSET 900 vs keyset", f"{B} ORDER BY ts DESC LIMIT 100 OFFSET 900", f"{B} AND ts < make_timestamp({T9}) {O}")
    same("word: regex vs ILIKE", f"{B} AND {WORD_Q} {O}", f"{B} AND {WORD_ILIKE} {O}")
    same("phrase: regex vs ILIKE", f"{B} AND {PHRASE_Q} {O}", f"{B} AND {PHRASE_ILIKE} {O}")
    same("newest 100 vs newest 100 ordered by ts, ts_ns_rem", f"{B} {O}", f"{B} ORDER BY ts DESC, ts_ns_rem DESC LIMIT 100")
    same("page 10 OFFSET 900 vs ordered by ts, ts_ns_rem", f"{B} ORDER BY ts DESC LIMIT 100 OFFSET 900", f"{B} ORDER BY ts DESC, ts_ns_rem DESC LIMIT 100 OFFSET 900")
with open(args.out + "/page9-ties.tsv", "w") as f:
    a, b = con.execute(f"select count(*) filter (ts > make_timestamp({T9})), count(*) filter (ts = make_timestamp({T9})) from logs where {R}").fetchone()
    f.write(f"{a}\t{b}\n")
with open(args.out + "/repeat.tsv", "w") as f:
    for label, sql in [("newest 100, run twice", f"{B} {O}"), ("page 10 OFFSET 900, run twice", f"{B} ORDER BY ts DESC LIMIT 100 OFFSET 900"),
                       ("page 10 keyset, run twice", f"{B} AND ts < make_timestamp({T9}) {O}")]:
        f.write(f"{label}\t{'identical' if ids(sql) == ids(sql) else 'DIFFERENT'}\n")


# ---------------------------------------------------------------- resources of this process's container
def cg(name):
    try:
        return open("/sys/fs/cgroup/" + name).read()
    except OSError:
        return ""


st = dict(l.split() for l in cg("cpu.stat").splitlines())
json.dump({"memory_peak_bytes": int(cg("memory.peak").strip() or 0), "cpu_user_s": int(st.get("user_usec", 0)) / 1e6, "cpu_system_s": int(st.get("system_usec", 0)) / 1e6,
           "duckdb": ver, "iceberg_extension": ext}, open(args.out + "/resources.json", "w"))

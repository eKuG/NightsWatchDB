#!/usr/bin/env python3
"""Prints the tables of experiment G from its raw results, as markdown.

usage: python3 -I summarize.py [RESULTS_DIR]     (default: results/ beside this file)

One pair of tables for each repetition (run1, run2, ...) and data set. A table is
refused, and the exit status is 1, when its columns do not belong together: another
size, number of items, number of timed requests, number of requests in flight,
other expected answers or other generated data. A run that failed before its queries
gets no numbers; one in which only a query differed keeps its load and disk rows.
"""
import json
import statistics
import sys
from pathlib import Path

ROOT = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parent / "results"
COLUMNS = [
    ("nwdb", "default", "NightsWatchDB"),
    ("greptimedb", "default", "GreptimeDB"),
    ("greptimedb", "indexed", "GreptimeDB, text index on message columns"),
    ("greptimedb", "sync", "GreptimeDB, log synced"),
    ("openobserve", "default", "OpenObserve"),
    ("openobserve", "indexed", "OpenObserve, text index on message columns"),
    ("openobserve", "sync", "OpenObserve, log synced"),
]
SETTLING = ("load", "settle", "move", "merge", "rest")
# Not stored data: OpenObserve's downloaded address databases and its result cache,
# GreptimeDB's own text logs.
NOT_DATA = {"openobserve": ("mmdb", "cache", "openobserve", "tmp"), "greptimedb": ("logs",), "nwdb": ()}

CAVEATS = """
Read with the tables:

1. One laptop, inside Docker's Linux virtual machine. Each store ran alone, as one node, in a container held to a quota of 2 CPUs and to 4 GiB; the client ran without a limit on the same machine. The machine, its load and the order of the runs are in `versions.txt`, `phases.jsonl` and `order.tsv`.
2. Each store ran with its documented single-node defaults. Everything that was changed is in the table of settings in SPEC.md. No partition, block size, cache size or schema was set for any of them, and no index except in the columns that say so.
3. The data is generated, not real, and was sent as the same OTLP requests to all three, one request at a time, compressed with gzip; GreptimeDB takes them over HTTP, the others over gRPC.
4. Load time runs until every request was acknowledged. It is not an ingest rate: the requests came one at a time, and the row of the sink shows how much of the time the client needs by itself (measured once for a set and a transport, and shown for every run). NightsWatchDB syncs its log before it acknowledges; the two others by default do not, so their acknowledgement promises less. The columns "log synced" are with that sync. Such a run ends when the load is counted, and its other cells are empty. For the metrics of OpenObserve 1.3.0 no setting that does it was found.
5. Storage work is not in the load time to the same degree: NightsWatchDB writes and merges parts while it loads, the others write their files when a buffer is full or when the harness asks for it afterwards. The CPU row for load and settling covers all of it, with the quiet waits, in which a store still uses a little. The CPU that a store uses while it starts or stops, and for the work it does by itself after a start, is in no row. OpenObserve's work after the load runs at shorter intervals than by default, so sooner than it would by itself.
6. Memory is the process's own (anonymous) memory, the largest of one sample a second, cut to whole MiB. The two others size their caches from the limit of 4 GiB, so it is what they use when given that much, not the least they need. The row with file cache is bounded by the limit and says little about need.
7. Disk is the allocated size of the data directory after the store was quiet: GreptimeDB flushed by command and with no compaction in flight, OpenObserve flushed by its request, its files in storage, merged hour by hour, and the replaced files deleted, by its own jobs at other times than by default (the settings are in SPEC.md). It includes each store's own metadata; OpenObserve's small helper stream of trace times is not merged (its size is in `merge.txt`). GreptimeDB keeps files of its write-ahead log for reuse (its purge threshold is 1 GiB); the row without write-ahead logs leaves them out, which favours it.
8. Query times are taken in the client, from sending the request to the last byte of the reply, on a store that was started again and had come to rest, with the file cache of the virtual machine warm, which the 4 GiB do not bound. A figure is the median (least to greatest) of N requests that the store had not seen before. A kind with one request repeats it N times. In brackets: the first request of the kind after the restart; the count of all rows and the kinds above it came before.
9. OpenObserve answers a repeated request from its result cache. For kinds with one request, and for PromQL, whose cache serves overlapping ranges, the second figure is with that cache off for the request. GreptimeDB keeps parts of an answer by condition (the rows of a scan, the rows that an index or a filter selects); the notes give its own count of hits. The rows of second forms (`*_sql`, `*_regex`, `*_matches_term`, `*_range`, `*_promql`) come after all others and ask for the same words, traces and ranges, which a store may by then hold in a cache.
10. Every answer was checked, in the run that was timed, against an answer computed from the requests by this project's rules for a word, a rate, a quantile and a page. The other stores were asked in SQL written to follow those rules. Their own functions (PromQL, range SQL, their text search) are in rows of their own, or marked, where they answer by slightly different rules; the notes say how far they agree, and SPEC.md why they cannot agree fully.
11. Search in span text: NightsWatchDB always builds a word index. The two others do not index these columns by default and scanned them with a regular expression for whole words (OpenObserve's function for a part of a text also finds a word inside longer ones, which is another question, and was not timed); the columns "text index on message columns" are with their index turned on, with its default options, and asked through the store's own search function. GreptimeDB's was built after the load and is asked with six searches, one for each column. It is one Bloom filter for each 10,240 rows: it skips blocks that do not hold a word, so it helps for a rare one (`search_id`, `logs_id`) and not for one in every block (`search_word`, `logs_word`). A span here holds about 90 KB of text and one filter covers most of a file; the finer filters (`granularity`) and the other index backend (`tantivy`) that its documentation offers were not tried.
12. Trace lists: NightsWatchDB keeps a row for each trace and lists traces from it. The SQL that the other two were sent finds them among the spans; OpenObserve's stream of trace times and both stores' own trace interfaces were not used. That is a difference of design, not of speed at the same work.
13. NightsWatchDB is asked over its HTTP API. Its rows `*_sql` are the like of the SQL that the others are asked.
14. Metric list: only NightsWatchDB applies the time range. Exemplars: GreptimeDB keeps none; OpenObserve knows an exemplar's own time and not its point's, so its range means something slightly different.
15. What the other two do that NightsWatchDB does not (clustering, PromQL, alerting, dashboards, users; release 0.1.0 has no access control at all) is not in any number.
16. One generated workload on one machine: a comparison of defaults, not a ranking. Raw results, every query text and the script are in `experiments/expG/`; a run also writes the stores' logs there.
"""


def lines(path):
    return [json.loads(x) for x in path.read_text().splitlines()] if path.exists() else []


class Run:
    def __init__(self, store, kind, title, d):
        self.store, self.kind, self.title, self.dir = store, kind, title, d
        failed = d / "FAILED"
        self.failed = failed.read_text().strip() if failed.exists() else ""
        self.ok = (d / "load.json").exists() and (not self.failed or self.failed.startswith("queries"))
        if not self.ok:
            return
        self.load = json.loads((d / "load.json").read_text())
        self.replay = json.loads((d / "replay.json").read_text())
        self.sink = json.loads((d / "sink-replay.json").read_text())
        self.phases = lines(d / "phases.jsonl")
        self.queries = {r["kind"]: r for r in lines(d / "queries.jsonl")}
        self.settled = not self.load["load_only"]

    def identity(self):
        """What the columns of one table must have in common."""
        summary = self.dir / "generator-summary.json"  # not in the repository, see SPEC.md
        return {"size": self.load["size"], "items": self.load["items"], "timed requests (N)": self.load["n"],
                "requests in flight": self.load["inflight"],
                "expected answers (sha256)": self.load.get("expected_sha256"),
                "request file (cksum, bytes)": self.load.get("request_file_cksum"),
                "generator's summary": summary.read_bytes() if summary.exists() else b""}

    def cpu(self, *names):
        return sum(p["cpu_us"] for p in self.phases if p["phase"] in names) / 1e6

    def own_memory(self):
        peak = 0
        for line in (self.dir / "memory.tsv").read_text().splitlines():
            _, phase, anon, _, _ = line.split("\t")
            if phase in SETTLING:
                peak = max(peak, int(anon))
        return peak

    def disk(self, *without):
        """Allocated bytes of the data directory without these directories."""
        total = 0
        for line in (self.dir / "disk.tsv").read_text().splitlines():
            kib, path = line.split("\t")
            if path == ".":
                total += int(kib)
            elif path.count("/") == 1 and path[2:] in NOT_DATA[self.store] + without:
                total -= int(kib)
        return total * 1024

    def directories(self):
        out = []
        for line in (self.dir / "disk.tsv").read_text().splitlines():
            kib, path = line.split("\t")
            if path.count("/") == 1 and int(kib) >= 100:
                out.append(f"{path[2:]} {int(kib) / 1024:.1f}")
        return ", ".join(out)


def table(head, rows):
    print("| " + " | ".join(head) + " |")
    print("|---" * len(head) + "|")
    for r in rows:
        print("| " + " | ".join(str(x) for x in r) + " |")


def spread(ms):
    return f"{statistics.median(ms):.1f} ({min(ms):.1f} to {max(ms):.1f})"


def cell(r):
    if r is None:
        return ""
    if r.get("not_expressible"):
        return "not expressible"
    if not r["answer_equal"]:
        return "no answer: see the notes" if r.get("failed") else "differs from the expected answer"
    out = spread(r["ms"]) + f" [{r['first_ms']:.1f}]"
    if r.get("cache_off_ms"):
        out += f"; result cache off: {spread(r['cache_off_ms'])}"
    if r.get("scanned"):
        out = "scanned: " + out
    return out


def requests(r):
    n = len(r.get("ms") or [])
    return f"{n} different" if r["distinct"] > 1 or n == 1 else f"1, {n} times"


def one_set(rep, name):
    """Prints the tables of a data set; returns whether they could be printed."""
    runs = [Run(s, k, t, ROOT / rep / s / name / k) for s, k, t in COLUMNS if (ROOT / rep / s / name / k).is_dir()]
    if not runs:
        return True
    print(f"\n## {name} ({rep})\n")
    for r in runs:
        if not r.ok:
            print(f"{r.title}: {'failed at: ' + r.failed if r.failed else 'the run did not end'}. No numbers.\n")
    runs = [r for r in runs if r.ok]
    if not runs:
        return True
    first = runs[0].identity()
    for r in runs[1:]:
        for what, value in r.identity().items():
            if value != first[what]:
                show = "" if isinstance(value, bytes) else f": {first[what]} and {value}"
                print(f"**No table: {runs[0].title} and {r.title} differ in {what}{show}.**")
                return False
    asked = [r for r in runs if r.queries]
    kinds = []
    for second in (False, True):
        for r in asked:
            kinds += [k for k, q in r.queries.items() if bool(q.get("second_form")) == second and k not in kinds]
    for k in kinds:
        # a second form ends after ten minutes, so its number may differ: the table says it
        counts = {len(q["ms"]) for r in asked if (q := r.queries.get(k)) and q.get("ms") and q["answer_equal"] and not q.get("second_form")}
        if len(counts) > 1:
            print(f"**No table: the columns differ in the number of timed requests of {k}: {sorted(counts)}.**")
            return False
    if first["size"] != "full":
        print("**Proof on a small set, not results.**\n")
    if any(p["other_containers"] for r in runs for p in r.phases):
        print("**Not a measurement: other containers were running.**\n")
    for r in runs:
        if r.load.get("note"):
            print(f"**{r.load['note']}.**\n")

    def row(label, f, settled=True):
        return [label] + [f(r) if r.settled or not settled else "" for r in runs]

    table([""] + [r.title for r in runs], [
        row("items", lambda r: f"{r.load['items']:,}", False),
        row("load s, every request acknowledged", lambda r: f"{r.replay['seconds']:.2f}", False),
        row("the same requests into a sink that only acknowledges, s", lambda r: f"{r.sink['seconds']:.2f}", False),
        row("s from the last acknowledgement until the store counted every item", lambda r: f"{r.load['count_s']:.1f} ({r.load['count_polls']} polls)", False),
        row("items a second, one request at a time", lambda r: f"{r.load['items'] / r.replay['seconds']:,.0f}", False),
        row("MiB of requests a second, before compression", lambda r: f"{r.replay['bytes_uncompressed'] / 2**20 / r.replay['seconds']:.1f}", False),
        row("CPU s, load", lambda r: f"{r.cpu('load'):.1f}", False),
        row("CPU s, load and settling", lambda r: f"{r.cpu(*SETTLING):.1f}"),
        row("peak of the process's own memory MiB, load and settling", lambda r: r.own_memory() >> 20),
        row("peak with file cache MiB (bounded by the limit of 4096)", lambda r: max(p["cgroup_peak_so_far"] for p in r.phases if p["phase"] in SETTLING) >> 20),
        row("kills for lack of memory", lambda r: sum(p["oom_kill"] for p in r.phases), False),
        row("background merges finished before the disk was measured", lambda r: "no: measured unmerged" if r.load.get("note") else "yes"),
        row("disk MiB, without write-ahead logs", lambda r: f"{r.disk('wal') / 2**20:.1f}"),
        row("the same, bytes an item", lambda r: f"{r.disk('wal') / r.load['items']:.1f}"),
        row("disk MiB, with write-ahead logs", lambda r: f"{r.disk() / 2**20:.1f}"),
        row("disk by directory, MiB", lambda r: r.directories()),
        row("s from start to ready, and to the right count, after the last restart", lambda r: f"{r.load['restart_ready_s']} + {r.load['restart_count_s']}"),
    ])
    if not asked:
        return True
    print("\nQueries, ms to the last byte: median (least to greatest) of the timed requests [first request of the kind after the restart]. Where the stores had different numbers of requests, these are in the order of the columns.\n")
    rows, notes = [], []
    for k in kinds:
        cells = [r.queries.get(k) for r in asked]
        asked_for = dict.fromkeys(requests(q) for q in cells if q and q.get("ms"))
        rows.append([k, " / ".join(asked_for)] + [cell(q) for q in cells])
        for r, q in zip(asked, cells):
            if q is None:
                continue
            if q.get("not_expressible"):
                notes.append(f"{k}, {r.title}: {q['not_expressible']}.")
            elif not q["answer_equal"]:
                notes.append(f"{k}, {r.title}: {q['difference']}.")
            a = q.get("agrees_with_the_reference_rule")
            if a and (a["same"] < a["of"] or a.get("largest_relative_difference")):
                worst = f", largest relative difference {a['largest_relative_difference']:.2g}" if a.get("largest_relative_difference") else ""
                notes.append(f"{k}, {r.title}: right by the store's own rule; {a['what']} as by the rule of the expected answers: {a['same']} of {a['of']}{worst}.")
            if q.get("answered_from_result_cache"):
                notes.append(f"{k}, {r.title}: {q['answered_from_result_cache']} of {len(q['ms'])} timed requests answered from its result cache.")
            counters = q.get("cache_counters") or {}
            kept = [f"`{hit[10:-2]}` {n:.0f} and {counters.get('miss' + hit[3:], 0):.0f}" for hit, n in sorted(counters.items())
                    if hit.startswith("hit") and hit.endswith('_result"}')]
            if kept:
                notes.append(f"{k}, {r.title}: hits and misses of its caches of results over the {len(q['ms']) + 1} requests: {', '.join(kept)}.")
    table(["query", "timed requests"] + [r.title for r in asked], rows)
    print("\nThe same requests with the client's work of taking the reply apart, median ms.\n")
    table(["query"] + [r.title for r in asked],
          [[k] + [f"{statistics.median(q['total_ms']):.1f}" if (q := r.queries.get(k)) and q.get("total_ms") and q["answer_equal"] else "" for r in asked] for k in kinds])
    if notes:
        print("\nNotes:\n")
        for n in notes:
            print(f"- {n}")
    return True


ok = True
for rep in sorted(p.name for p in ROOT.glob("run*") if p.is_dir()):
    for name in ["traces", "narrow", "logs", "metrics"]:
        ok = one_set(rep, name) and ok
print(CAVEATS, end="")
sys.exit(0 if ok else 1)

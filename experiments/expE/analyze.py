#!/usr/bin/env python3
"""Prints the markdown tables of the README from results/*.jsonl.  analyze.py [facts|refs|vary|final|cols|time]"""
import json, os, sys, glob

HERE = os.path.dirname(os.path.abspath(__file__))
DS = ["m1-cumulative", "m1-delta", "m1-exp", "m1-cum15"]


def rd(name):
    p = os.path.join(HERE, "results", name)
    return [json.loads(l) for l in open(p)] if os.path.exists(p) else []


def runs(ds, tag="layouts"):
    return [r for r in rd(f"{tag}-{ds}.jsonl") if r["type"] == "layout"]


def facts(ds):
    return [r for r in rd(f"layouts-{ds}.jsonl") if r["type"] == "facts"][0]


def refs(ds):
    r = rd(f"refs-{ds}.jsonl")
    return r[0] if r else None


def table(rows, head):
    print("| " + " | ".join(head) + " |")
    print("|" + "---|" * len(head))
    for r in rows:
        print("| " + " | ".join(str(x) for x in r) + " |")
    print()


def pick(rs, layout, win, codec, vary=None):
    c = [r for r in rs if r["layout"] == layout and r["window"] == win and r["codec"] == codec and r["check"]["ok"]
         and (vary is None or r["vary"] == vary)]
    return c


def main():
    what = sys.argv[1]
    if what == "facts":
        rows = []
        for d in DS:
            f = facts(d)
            p, s = f["points"], f["series"]
            rows.append([d, s["total"], f"{p['gauge']:,} / {p['sum']:,}", f"{p['histogram']:,} / {p['exp_histogram']:,}",
                         f"{f['exemplars']:,} ({f['hist_points_with_exemplars']:,} points)", f"{f['requests']:,}",
                         f"{f['wire_bytes']:,}", f"{f['hist_vs_previous']['fraction_differ']*100:.1f}%",
                         f"{f['number_vs_previous']['fraction_differ']*100:.1f}%"])
        table(rows, ["data set", "series", "gauge / sum points", "histogram / exp. hist. points", "exemplars", "requests",
                     "request bytes", "hist. points differing from previous", "number points differing from previous"])
    if what == "refs":
        rows = []
        for d in DS:
            r, f = refs(d), facts(d)
            n = f["points"]["total"]
            if not r:
                continue
            b = lambda x: f"{x/n:.3f}"
            rows.append([d, n, f"{r['raw']:,} ({b(r['raw'])})", f"{r['zstd3_stream']:,} ({b(r['zstd3_stream'])})",
                         f"{r['zstd19_stream']:,} ({b(r['zstd19_stream'])})", f"{r['zstd3_per_request']:,} ({b(r['zstd3_per_request'])})"])
        table(rows, ["data set", "points", "raw bytes (per point)", "zstd 3 one stream", "zstd 19 one stream", "zstd 3 per request"])
    if what == "final":  # layouts at the final config, plus the base and variants-run L1/L3
        tag = sys.argv[2] if len(sys.argv) > 2 else "final"
        rows = []
        for d in DS:
            n = facts(d)["points"]["total"]
            for win in ["2h", "15m"]:
                for codec in ["zstd3", "none"]:
                    for lay in ["l1", "l2", "l3"]:
                        for r in pick(runs(d, tag), lay, win, codec):
                            rows.append([d, win, codec, lay, f"{r['bytes_per_point']:.3f}", f"{r['bytes']['total']:,}",
                                         " + ".join(f"{k.split('.')[0]} {v:,}" for k, v in r['bytes']['files'].items()),
                                         f"{r['write_s']:.1f}", f"{r['read_host_s']:.2f}", f"{r['read_all_s']:.2f}"])
        table(rows, ["data set", "window", "pages", "layout", "bytes/point", "total bytes", "by file", "write s", "read 1 host s", "read all hosts s"])
    if what == "vary":  # bytes per point of the group columns for every variant
        d = sys.argv[2]
        rs = runs(d)
        for win in ["2h", "15m"]:
            for codec in ["zstd3", "none"]:
                n = rs[0]["points"]
                print(f"### {d}, {win}, pages {codec}: compressed bytes per point of the whole points table and of the varied column(s)\n")
                rows = []
                cols = {"time": ["time_ns"], "start": ["start_ns"], "dbl": ["double_value"], "int": ["int_value"], "bounds": ["bounds"],
                        "counts": ["bucket_counts", "positive_counts", "negative_counts"]}
                for r in pick(rs, "l2", win, codec):
                    k = r["vary"].split("=")[0]
                    c = cols.get(k)
                    pc = r["columns"]["points.parquet"]
                    rows.append([r["vary"], f"{r['bytes_per_point']:.3f}", f"{r['bytes']['files']['points.parquet']/n:.3f}",
                                 f"{sum(pc[x][0] for x in c)/n:.4f}" if c else "", f"{sum(pc[x][1] for x in c)/n:.3f}" if c else "",
                                 f"{r['write_s']:.1f}", f"{r['read_host_s']:.2f}", f"{r['read_all_s']:.2f}"])
                table(rows, ["variant", "total B/pt", "points file B/pt", "varied col B/pt (compressed)", "uncompressed", "write s", "read host s", "read all s"])
    if what == "cols":  # by-column table of one run
        d, lay, win, codec, tag = sys.argv[2:7]
        r = pick(runs(d, tag), lay, win, codec)[0]
        n = r["points"]
        rows = []
        for f, cs in r["columns"].items():
            for c, (a, b) in sorted(cs.items(), key=lambda x: -x[1][0]):
                rows.append([f, c, f"{a:,}", f"{a/n:.4f}", f"{b:,}", r["encodings"][f][c]])
        table(rows, ["file", "column", "compressed bytes", "B/pt", "uncompressed bytes", "encodings in file"])
        print("footer and page-index overhead:", r["footer_overhead"])

    if what == "propscheck":
        a = {(j["window"], j["codec"], j["layout"]): j["bytes"]["total"] for j in runs("m1-cumulative", "final")}
        for j in runs("m1-cumulative", "props"):
            if j["layout"] == "l2":
                print("standalone", j["window"], j["codec"], j["bytes"]["total"], "configurable", a[(j["window"], j["codec"], "l2")], "check ok", j["check"]["ok"])

    if what == "main":
        rows = []
        for d in DS:
            n = facts(d)["points"]["total"]
            r = refs(d)
            g = lambda tag, lay, win="2h", codec="zstd3": pick(runs(d, tag), lay, win, codec)[0]["bytes"]["total"]
            l2 = g("final", "l2")
            best = l2
            if d == "m1-delta":
                best = min(l2, g("best", "l2"))
            f = lambda x: f"{x/n:.3f}"
            rows.append([d, f(r["raw"]), f(r["zstd3_stream"]), f(r["zstd19_stream"]), f(r["zstd3_per_request"]), f(g("final", "l1")), f(best),
                         f(g("final", "l3")), f(g("l3eq", "l3")),
                         f"{best:,}", f"{best/r['zstd3_stream']:.2f}", f"{best/r['zstd19_stream']:.2f}", f"{g('final','l3')/best-1:+.1%} / {g('l3eq','l3')/best-1:+.1%}"])
        table(rows, ["data set", "raw", "zstd 3 stream", "zstd 19 stream", "zstd 3 per request", "L1", "best L2", "L3 as written", "L3 pages in points",
                     "best L2 bytes", "L2 / zstd3 stream", "L2 / zstd19 stream", "L3 vs L2 (as written / pages in points)"])
    if what == "window":
        rows = []
        for d in DS:
            a = pick(runs(d, "final"), "l2", "2h", "zstd3")[0]["bytes"]["total"]
            b = pick(runs(d, "timeplain"), "l2", "15m", "zstd3")[0]["bytes"]["total"]
            b0 = pick(runs(d, "final"), "l2", "15m", "zstd3")[0]["bytes"]["total"]
            rows.append([d, f"{a:,}", f"{b0:,}", f"{b:,}", f"{b/a-1:+.1%}"])
        table(rows, ["data set", "2 h, time dict (L2 total)", "15 min, time dict", "15 min, time plain", "15 min (best) vs 2 h"])


main()

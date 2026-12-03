#!/usr/bin/env python3
"""Stand-in data and independent answers for the smoke run. NOT a generator for results.

  fixture.py write TEMPORALITY OUTFILE   OTLP JSON, one request per line, for the Collector's otlpjsonfile receiver
  fixture.py counts                      JSON: points per ClickHouse table that the fixture holds
  fixture.py check TEMPORALITY DIR       compares the SQL answers saved in DIR with answers computed here from the
                                         meaning in the design (section D): last, rate with resets, explicit quantile,
                                         exemplars. Prints one line per check, exits 1 if any differs.

The data is deterministic: 2 hosts, 3 models, 120 points a series, one every 60 s. Under cumulative temporality a
counter and a histogram reset once (host h2 at point 80, model m-c at point 100).
Only the Python standard library is used. Run with `python3 -I`.
"""
import json
import sys

T0 = 1767225600          # 2026-01-01T00:00:00Z
STEP = 60
N = 120
HOSTS = ["h1", "h2"]
MODELS = ["m-a", "m-b", "m-c"]
DUR_BOUNDS = [0.01, 0.02, 0.04, 0.08, 0.16, 0.32, 0.64, 1.28, 2.56, 5.12, 10.24, 20.48, 40.96, 81.92]
TOK_BOUNDS = [1, 4, 16, 64, 256, 1024, 4096, 16384, 65536, 262144, 1048576, 4194304, 16777216, 67108864]
GAUGE, COUNTER, TOKEN, DUR = "system.memory.usage", "system.network.io", "gen_ai.client.token.usage", "gen_ai.client.operation.duration"
HOST_RESET = ("h2", 80)
MODEL_RESET = ("m-c", 100)


def t(k):
    return T0 + STEP * k


def net_inc(h, d, k):
    return 100 * (h + 1) * (1 + k % 4) + (7 if d == "transmit" else 0)


def hist_inc(mi, si, k, nb):
    return [(k * 7 + i * 3 + mi * 5 + si * 11) % 6 for i in range(nb + 1)]


def series_counter(delta):
    """[(host, direction, [(time, start, value)])]"""
    out = []
    for h, host in enumerate(HOSTS):
        for d in ("receive", "transmit"):
            pts, cum, start = [], 0, T0
            for k in range(N):
                inc = net_inc(h, d, k)
                if delta:
                    pts.append((t(k), t(k) - STEP, inc))
                    continue
                if (host, k) == HOST_RESET:
                    cum = 0   # the counter restarts, its start stays
                cum += inc
                pts.append((t(k), start, cum))
            out.append((host, d, pts))
    return out


def series_hist(name, delta):
    """[(model, extra attrs, bounds, [(time, start, counts, exemplar)])]; exemplar = (value, trace_id, span_id)"""
    bounds = DUR_BOUNDS if name == DUR else TOK_BOUNDS
    types = [None] if name == DUR else ["input", "output"]
    out = []
    for mi, m in enumerate(MODELS):
        for si, ty in enumerate(types):
            pts, cum, start = [], [0] * (len(bounds) + 1), T0
            for k in range(N):
                inc = hist_inc(mi, si, k, len(bounds))
                ex = (bounds[(k + mi) % len(bounds)] * 0.9, "%02x%02x%04x" % (mi, si, k) + "ab" * 12, "%02x%02x%04x" % (mi, si, k) + "cd" * 4)
                if delta:
                    pts.append((t(k), t(k) - STEP, inc, ex))
                    continue
                if (m, k) == MODEL_RESET:
                    cum, start = [0] * len(cum), t(k) - 30   # a restart with a new start before its time: a new chain
                cum = [a + b for a, b in zip(cum, inc)]
                pts.append((t(k), start, list(cum), ex))
            out.append((m, ty, bounds, pts))
    return out


def attrs(d):
    return [{"key": k, "value": {"stringValue": v}} for k, v in d.items() if v is not None]


def req(resource, name, unit, body):
    return {"resourceMetrics": [{"resource": {"attributes": attrs(resource)},
            "scopeMetrics": [{"scope": {"name": "fixture"}, "metrics": [dict(name=name, unit=unit, **body)]}]}]}


def write(temp, path):
    delta = temp == "delta"
    tmp = 1 if delta else 2
    lines = []
    for h, host in enumerate(HOSTS):
        for state in ("used", "free"):
            pts = [{"timeUnixNano": str(t(k) * 10**9), "asInt": str(1000000 * (h + 1) + 1000 * k + (5 if state == "free" else 0))} for k in range(N)]
            lines.append(req({"service.name": "hostgen", "host.name": host}, GAUGE, "By", {"gauge": {"dataPoints": [dict(p, attributes=attrs({"state": state})) for p in pts]}}))
    for host, d, pts in series_counter(delta):
        dps = [{"timeUnixNano": str(tt * 10**9), "startTimeUnixNano": str(ss * 10**9), "asInt": str(v), "attributes": attrs({"device": "eth0", "direction": d})} for tt, ss, v in pts]
        lines.append(req({"service.name": "hostgen", "host.name": host}, COUNTER, "By", {"sum": {"dataPoints": dps, "aggregationTemporality": tmp, "isMonotonic": True}}))
    for name, unit in ((DUR, "s"), (TOKEN, "{token}")):
        for m, ty, bounds, pts in series_hist(name, delta):
            dps = []
            for tt, ss, counts, ex in pts:
                a = {"gen_ai.operation.name": "chat", "gen_ai.request.model": m, "gen_ai.response.model": m + "-001", "gen_ai.token.type": ty}
                dps.append({"timeUnixNano": str(tt * 10**9), "startTimeUnixNano": str(ss * 10**9), "count": str(sum(counts)), "sum": float(sum(counts)),
                            "bucketCounts": [str(c) for c in counts], "explicitBounds": bounds, "attributes": attrs(a),
                            "exemplars": [{"timeUnixNano": str(tt * 10**9), "asDouble": ex[0], "traceId": ex[1], "spanId": ex[2]}]})
            lines.append(req({"service.name": "llmgen"}, name, unit, {"histogram": {"dataPoints": dps, "aggregationTemporality": tmp}}))
    with open(path, "w") as f:
        for r in lines:
            f.write(json.dumps(r, separators=(",", ":")) + "\n")


def counts():
    ns = len(HOSTS) * 2 * N
    return {"gauge": {GAUGE: ns}, "sum": {COUNTER: ns},
            "histogram": {DUR: len(MODELS) * N, TOKEN: len(MODELS) * 2 * N}}


# ---- answers from the meaning in the design -------------------------------------------------------------------

LB = max(STEP, 600)   # look back of a cumulative increase, rate or quantile


def fell(v, prev):
    if isinstance(v, list):
        return sum(v) < sum(prev) or any(x < y for x, y in zip(v, prev))
    return v < prev


def increase(pts, read_from, frm):
    """pts [(time, start, value)] in time order, value a number or a list of bucket counts -> [(time, amount)].
    Chains per start (a start of 0 or after the time is 0); a reset adds the whole point (read API, R20 to R22)."""
    chains, out = {}, []
    for tt, ss, v in pts:
        key = ss if ss <= tt else 0
        prev = chains.get(key)
        if prev is None:
            amt = v if (tt > frm and 0 < key < tt and key >= read_from) else ([0] * len(v) if isinstance(v, list) else 0)
        else:
            amt = v if fell(v, prev) else sub(v, prev)
        chains[key] = v
        out.append((tt, amt))
    return out


def sub(a, b):
    return [x - y for x, y in zip(a, b)] if isinstance(a, list) else a - b


def quantile(bounds, counts, q):
    total = sum(counts)
    if total == 0:
        return None
    rank, run = q * total, 0
    for i, c in enumerate(counts):
        if c > 0 and run + c >= rank:
            frac = (rank - run) / c
            if i == len(bounds):
                return bounds[-1]
            if i == 0:
                return bounds[0] * frac if bounds[0] > 0 else bounds[0]
            return bounds[i - 1] + (bounds[i] - bounds[i - 1]) * frac
        run += c
    return None


def window(end, secs):
    return end - secs, end     # (from, to]: the last `secs` seconds, to = the last point


def expect(temp):
    delta = temp == "delta"
    end = t(N - 1)
    r = {}
    # c: last of the gauge, sum over series of each series' last point in the bucket
    f, to = window(end, 3600)
    c = {}
    for h, host in enumerate(HOSTS):
        for state in ("used", "free"):
            for k in range(N):
                if f < t(k) <= to:
                    c[(t(k) - f - 1) // STEP] = c.get((t(k) - f - 1) // STEP, 0) + 1000000 * (h + 1) + 1000 * k + (5 if state == "free" else 0)
    r["c"] = c
    # d: rate by host
    d = {}
    for host, _, pts in series_counter(delta):
        if delta:
            incs = [(tt, v) for tt, _, v in pts]
        else:
            incs = increase([p for p in pts if f - LB < p[0] <= to], f - LB, f)
        for tt, a in incs:
            if f < tt <= to:
                key = (host, (tt - f - 1) // STEP)
                d[key] = d.get(key, 0) + a / STEP
    r["d"] = d
    # e: 0.99 quantile of the duration histogram by model
    cells = {}
    for m, _, bounds, pts in series_hist(DUR, delta):
        if delta:
            incs = [(tt, c_) for tt, _, c_, _ in pts if f < tt <= to]
        else:
            incs = [(tt, a) for tt, a in increase([(tt, ss, c_) for tt, ss, c_, _ in pts if f - LB < tt <= to], f - LB, f) if f < tt <= to]
        for tt, a in incs:
            key = (m, (tt - f - 1) // STEP)
            cells[key] = a if key not in cells else [x + y for x, y in zip(cells[key], a)]
    r["e"] = {k: quantile(DUR_BOUNDS, v, 0.99) for k, v in cells.items()}
    # f: exemplars of the last five minutes
    f5, to5 = window(end, 300)
    ex = set()
    for m, _, _, pts in series_hist(DUR, delta):
        for tt, _, _, e in pts:
            if f5 < tt <= to5:
                ex.add((e[1], e[2]))
    r["f"] = ex
    return r


def check(temp, d):
    exp = expect(temp)
    bad = 0

    def rows(name):
        return [json.loads(x) for x in open(f"{d}/{name}.jsonl")]

    def report(name, ok, extra=""):
        nonlocal bad
        bad += not ok
        print(f"{name}: {'ok' if ok else 'DIFFERENT'} {extra}")

    got = {int(x["bucket"]): float(x["v"]) for x in rows("c")}
    report("c last", got == {k: float(v) for k, v in exp["c"].items()}, f"{len(got)} buckets")
    got = {(x["host"], int(x["bucket"])): float(x["v"]) for x in rows("d")}
    ok = got.keys() == exp["d"].keys() and all(abs(got[k] - exp["d"][k]) < 1e-9 for k in got)
    resets = sum(1 for k, v in got.items() if k[0] == HOST_RESET[0] and v > 0)
    report("d rate", ok, f"{len(got)} cells")
    got = {(x["model"], int(x["bucket"])): x["v"] for x in rows("e")}
    ok = got.keys() == exp["e"].keys() and all((got[k] is None and exp["e"][k] is None) or (got[k] is not None and exp["e"][k] is not None and abs(float(got[k]) - exp["e"][k]) < 1e-9) for k in got)
    report("e quantile", ok, f"{len(got)} cells")
    got = {(x["trace_id"], x["span_id"]) for x in rows("f")}
    report("f exemplars", got == exp["f"], f"{len(got)} exemplars")
    return bad


if __name__ == "__main__":
    cmd = sys.argv[1]
    if cmd == "write":
        write(sys.argv[2], sys.argv[3])
    elif cmd == "counts":
        print(json.dumps(counts()))
    elif cmd == "check":
        sys.exit(1 if check(sys.argv[2], sys.argv[3]) else 0)

# Measured results

These are the results of the experiments that tested the design before the
engine was written. They are not benchmarks of a finished product.

## How they were run

- Docker Desktop on an Apple M4 Pro (linux/arm64 virtual machine).
- Each system ran alone in a container limited to 2 CPUs and 4 GB.
- Data came from `bench/tracegen` with seed 1: 8.02 GB of agent traces
  (91,419 spans, 5,014 traces, 93% repeated text, text sliced from public
  agent-trajectory datasets) and 10,000,039 small spans without text.
- The baseline is ClickHouse 26.10.12.13 loaded through the OpenTelemetry
  Collector 0.165.0 with the ClickHouse exporter's own schema, unchanged.
- Every comparison first checked that both sides returned the same answer.

## Limits

- Warm caches and a virtualised local disk. The cache-dropping step did not
  produce truly cold reads on this machine. Object storage will be slower.
- The NightsWatchDB side was experiment code timed in-process, one query at a
  time, with files and metadata already open. ClickHouse is a complete server
  parsing and planning SQL. Part of every sub-millisecond gap is that.
- ClickHouse ran the exporter's schema as shipped. A schema tuned for this
  workload would close much of the gap on trace-level filters and aggregates.
- One synthetic dataset. Its repetition matches what was measured on public
  agent traces; real workloads vary, and with content capture turned off there
  is no text at all.

## Results

| Experiment | Question | Result |
|---|---|---|
| [Language](../../experiments/bakeoff/results/RESULTS.md) | Would Go have performed like Rust on this data? | Write path a tie; selective reads 3.5 to 5 times faster in Rust, mostly from its Parquet library. |
| [A: layout and text store](../../experiments/expA/results/RESULTS.md) | Does the chosen layout hold up, and how should large text be stored? | All three pass marks met. Storing each distinct message once was the best of four stores: 8 GB became 62 MB. |
| [B: text index](../../experiments/expB/results/RESULTS.md) | What does our own index cost, and what should it index? | Index distinct messages: 24 MB, built in 2 CPU-seconds, identical answers to a brute-force scan on 90 queries. |
| [C: ingest](../../experiments/expC/results/RESULTS.md) | What does each ingest door cost? | OTLP door about 1 CPU-second per GB in 57 MB. Own OTel-Arrow receiver interoperates with the Collector and sends a fifth of the bytes, at much higher receiver cost. |

Each experiment directory holds its specification (`SPEC.md`), the code, the
scripts that produced the numbers, and the raw output.

## Reproducing

Requires Docker, Go and about 20 GB of free disk.

```sh
cd bench/corpusprep && go build && ./corpusprep fetch && ./corpusprep extract
cd ../../experiments/expA && ./official-d2.sh prep && ./official-d2.sh measure
```

The other experiments have an `official.sh` (or `run.sh`) of the same kind.
All generated data stays in Docker volumes.

## Benchmarks of the server

`scripts/bench.sh` measures the server image the same way after every
checkpoint, so runs can be set beside each other. See `scripts/README.md` for
usage.

**Method.** One run is one dataset on one resource profile. The server runs
alone in a container; the generator (`bench/tracegen`) and the query tool
(`bench/querybench`) run in their own containers on the same Docker network and
are not limited. The datasets use the definitions of experiment A: `d1` is
`--bytes 8GB --seed 1` (text-heavy) and `d2` is `--no-content --spans 10000000
--seed 1` (spans only). The load goes through the OTLP gRPC door with gzip. The
run then records storage, a clean restart (`docker stop`, then start), a crash
restart (`kill -9` right after a further small batch), and the latency of the
HTTP API, warm, on the restarted server.

**Profiles.** `small` is 2 CPUs and 4 GB for the server, as in the
experiments. `standard` is 8 CPUs and 12 GB.

**What the numbers mean.**

- *Ingest:* spans and bytes sent, wall time of the load (the generator makes the
  data while it sends, so this is a floor for the server, not its ceiling),
  spans and MB per second. Encoded bytes are the protobuf before compression;
  wire bytes are what the server's network interface received, headers
  included. Server CPU seconds and peak memory come from the container's cgroup
  (`cpu.stat`, `memory.peak`); if the files are missing the script falls back
  to `docker stats`, which has no CPU seconds and no peak, and says so.
- *Storage:* bytes on the data volume from `du`, split into `parts/` (the
  stored data), `wal/` (the log, which is kept after a flush) and `manifest/`,
  measured after a clean stop. Bytes per span are given for the whole volume
  and for `parts/` alone.
- *Restart:* milliseconds from the start of the server process to the first
  answer of `/healthz`. After a crash this includes replaying the log.
- *Queries:* open a trace by id (ids drawn with a fixed seed), list the newest
  50 traces, the same with a `service`, a `model` and an `error=true` filter,
  token totals over the whole range and over one hour, and eight searches of
  message text over the whole range, newest 20 spans each (a word, a common
  word, AND, OR, NOT, a phrase, a prefix, a word that is nowhere), and, in a
  second phase after annotations were written, opening annotated traces and
  listing by annotation. Count, errors, p50, p95,
  p99 and max in milliseconds (nearest rank) and bytes received. One request at
  a time unless a concurrency is set. The peak memory of the query phase is the
  peak since the last start of the server, so it includes the log replay.

**Caveats.**

- Docker on a laptop is for comparing one commit with another on the same
  machine, with nothing else running. Publishable numbers need real Linux
  hardware.
- The earlier experiment numbers above were experiment code timed in-process,
  with files already open. A server measured over HTTP pays for connections,
  request parsing and JSON, so the two are not directly comparable.
- The server has no call that returns a span count; the harness sums the
  counts of the token endpoint over the whole range instead.
- Warm caches only: the page cache of the Docker VM is not dropped.

### Results at checkpoint 4

Run on 2026-11-25 with the `small` profile (2 CPUs, 4 GB) on an Apple M4 Pro
under Docker Desktop, nothing else running, commit `dade925` (tag
`checkpoint-04`). The files written by each run are in [server/](server/).

**Text-heavy data (`d1`): 8.0 GB of agent traces, 91,419 spans, 5,034 traces.**

| | |
|---|---|
| Sent (protobuf before compression) | 8,018 MB |
| Stored, all part files | 62.1 MB, 129 times smaller |
| Left in the log after the last flush | 15.4 MB |
| Server CPU for the whole load | 19.8 s, or 2.5 CPU-seconds per GB |
| Server peak memory during the load | 846 MiB |
| Restart after a clean stop / after `kill -9` | 92 ms / 122 ms |

| Query | p50 ms | p99 ms |
|---|---|---|
| Open a trace (2.3 MB of JSON on average) | 1.6 | 59 |
| List the newest 50 traces | 0.48 | 0.64 |
| List 50 for one service | 1.08 | 1.20 |
| List 50 for one model | 0.76 | 0.95 |
| List 50 with an error | 0.62 | 0.73 |
| Token totals, whole range | 5.5 | 5.7 |
| Token totals, one hour | 0.78 | 0.87 |

**Span-only data (`d2`): 10,000,039 spans, 545,163 traces, no message text.**

| | |
|---|---|
| Sent (protobuf before compression) | 3,622 MB |
| Stored, all part files | 560 MB, 56 bytes per span, in 125 parts |
| Left in the log after the last flush | 134 MB |
| Server CPU for the whole load | 37.3 s, or 3.7 CPU-seconds per million spans |
| Server peak memory during the load | 1,218 MiB |
| Restart after a clean stop / after `kill -9` | 160 ms / 203 ms |

| Query | p50 ms | p99 ms |
|---|---|---|
| Open a trace | 0.89 | 1.19 |
| List the newest 50 traces | 0.76 | 0.83 |
| List 50 for one service | 0.95 | 1.12 |
| List 50 for one model | 0.84 | 1.15 |
| List 50 with an error | 0.79 | 0.93 |
| Token totals, whole range | 379 | 386 |
| Token totals, one hour | 21.8 | 22.6 |

**What the first run found.** The same span-only dataset was first run on the
commit before (`484516a`, while other work was using the machine). Listing
took 6.6 seconds at the median, and the harness needed 31 minutes to page
through the traces. The list query read every trace summary in the range and
asked every part about every trace. It now reads newest first and stops when
the answer cannot change. The responses have the same sizes before and after.

| Query, span-only data | p50 before, ms | p50 after, ms |
|---|---|---|
| List the newest 50 traces | 6,620 | 0.76 |
| List 50 for one service | 6,044 | 0.95 |
| List 50 for one model | 5,206 | 0.84 |
| List 50 with an error | 4,348 | 0.79 |
| Open a trace | 2.1 | 0.89 |
| Server memory after the query phase | 1,715 MiB | 104 MiB |

**Beside the earlier numbers.** The datasets and the profile are the ones of
experiment A, so the server can be set beside that experiment and beside the
ClickHouse baseline measured then. They are not one run: the baseline was
ClickHouse server loaded through the OpenTelemetry Collector's exporter with
the exporter's own table (`ORDER BY (ServiceName, SpanName,
toDateTime(Timestamp))`, one partition per day), measured on another day
through its own pipeline. A schema tuned for these queries would beat it.

The harness also runs the experiment's three queries with the experiment's
parameters (`exp_list1`, `exp_list2`, `exp_agg` in the result files of
2026-11-26: the most frequent root service and request model, and the middle
half of the time range), so these rows compare the same thing:

| | Server now | Experiment code | ClickHouse baseline |
|---|---|---|---|
| 8 GB of text, stored | 62.1 MB | 62.0 MB + 3.9 MB span tables | 495.8 MB |
| 8 GB of text, newest 50 traces with an error and one model, p50 | 1.4 ms | 0.34 ms | 586 ms |
| 8 GB of text, token totals of chat spans by model, p50 | 3.4 ms | 1.4 ms | 420 ms |
| 10M spans, stored | 560 MB | 385 MB | 469 MB |
| 10M spans, open a trace, p50 | 0.9 ms | 0.59 ms | 11.5 ms |
| 10M spans, newest 50 traces of one service, p50 | 0.92 ms | 7.0 ms | 4.9 ms |
| 10M spans, newest 50 traces with an error and one model, p50 | 0.99 ms | 8.8 ms | 773 ms |
| 10M spans, token totals of chat spans by model, p50 | 196 ms | 86 ms | 272 ms |

What still differs between the columns:

- The server is measured over HTTP from another container and returns whole
  trace summaries as JSON. The experiment code was timed in-process with files
  open and returned fewer fields.
- The baseline was measured on 2026-11-24 after `OPTIMIZE FINAL`, through its
  own client. The server has no compaction, so it answers from 105 and 125
  parts.
- The server's data holds the small extra batch the harness sends before its
  crash restart (750 and 2,464 spans), so the time window moves by a hair.
- The server counts a trace as having an error when a span has an `error.type`
  or an error status; the experiment used `error.type` alone. The generator
  sets both together, so the answers are the same on this data.
- The other list and token rows in the result files (`list_newest_50`,
  `tokens_range` and so on) are the harness's own queries over the whole
  range. They are not the experiment's queries and are not compared with it.
  An earlier version of this page did compare them; that was a mistake.

**Where the server is behind.**

- Span-only data takes 560 MB, more than the experiment (385 MB) and more
  than the baseline (469 MB). It is in 125 small parts that are never merged;
  compaction is checkpoint 6. Until that is built and measured, this is a
  deficit, not a promise.
- Token totals on the span-only data take 196 ms for the experiment's query,
  ahead of the baseline (272 ms) and behind the experiment code (86 ms). The
  query reads five columns of every part on one thread.
- Opening a large trace has a long tail: 59 ms at the 99th percentile on the
  text-heavy data, where a trace is megabytes of JSON.
- Peak memory during a load is 0.8 to 1.2 GB with the default buffer sizes.
- The log keeps up to one file of already-flushed records on disk.
- Full-text search is not in the server yet, so it is not measured.

### Results at checkpoint 6

Run on 2026-11-26 with the `small` profile (2 CPUs, 4 GB) on the same machine,
nothing else running, commit `a30eb0f`. Since checkpoint 4 the server has
gained the text index and search (checkpoint 5) and compaction, retention,
log rotation and new column encodings (checkpoint 6). Compaction ran during
the load with a quiet period of 5 seconds, and storage was measured once every
window had settled into one part. The files are in [server/](server/).

**Text-heavy data (`d1`): 8.0 GB of agent traces, 91,419 spans, 5,034 traces.**

| | Checkpoint 4 | Now |
|---|---|---|
| Stored, all part files | 62.1 MB, no text index | 87.8 MB with the text index, 91 times smaller than what was sent |
| Parts | 105 | 61, one per window |
| Left in the log after the last flush | 15.4 MB | 4 KB |
| Server CPU for the whole load | 19.8 s, 2.5 CPU-seconds per GB | 25.0 s, 3.1 CPU-seconds per GB |
| Server peak memory during the load | 846 MiB | 919 MiB |
| Restart after a clean stop / after `kill -9` | 92 ms / 122 ms | 82 ms / 123 ms |

Of the 8.0 GB sent, 7,964 MB is text that went to the piece store; 306 MB of
it is distinct, and it is stored in 47.5 MB. The rest of the 87.8 MB is the
span tables, the text index and the lists of rows per piece.

| Query | p50 ms | p99 ms |
|---|---|---|
| Open a trace (2.3 MB of JSON on average) | 1.5 | 54 |
| List the newest 50 traces | 0.45 | 0.58 |
| List 50 for one service | 0.74 | 0.84 |
| List 50 for one model | 0.56 | 0.68 |
| List 50 with an error | 0.51 | 0.63 |
| Token totals, whole range | 3.4 | 3.9 |
| Token totals, one hour | 0.53 | 0.58 |
| Search: `traceback` | 0.27 | 0.38 |
| Search: `error` | 0.27 | 0.33 |
| Search: `error timeout` (AND) | 0.30 | 0.37 |
| Search: `timeout OR retry` | 0.24 | 0.35 |
| Search: `error -import` | 0.57 | 0.68 |
| Search: `"not found"` (phrase) | 1.50 | 1.75 |
| Search: `config*` (prefix) | 0.27 | 0.37 |
| Search: a word that is nowhere | 0.18 | 0.22 |

Every search asks for the newest 20 matching spans of the whole range, and
all but the last find matches. A search stops once the parts it has read fill
the limit and no older part can change the answer, so these are times for
words that occur often. A rare word must look into every part.

**Span-only data (`d2`): 10,000,039 spans, 545,163 traces, no message text.**

| | Checkpoint 4 | Now |
|---|---|---|
| Stored, all part files | 560 MB, 56 bytes per span | 431 MB, 43 bytes per span |
| Parts | 125 | 95, one per window |
| Left in the log after the last flush | 134 MB | 4 KB |
| Server CPU for the whole load | 37.3 s, 3.7 CPU-seconds per million spans | 47.7 s, 4.8 CPU-seconds per million spans |
| Server peak memory during the load | 1,218 MiB | 1,148 MiB |
| Restart after a clean stop / after `kill -9` | 160 ms / 203 ms | 135 ms / 140 ms |

| Query | p50 ms | p99 ms |
|---|---|---|
| Open a trace | 0.56 | 0.89 |
| List the newest 50 traces | 0.71 | 0.83 |
| List 50 for one service | 0.90 | 1.05 |
| List 50 for one model | 0.78 | 0.91 |
| List 50 with an error | 0.74 | 0.88 |
| Token totals, whole range | 296 | 313 |
| Token totals, one hour | 16.1 | 17.0 |

**What made the span-only data smaller.** Not merging. The checkpoint 4 text
above blames the many small parts, and that was wrong: the merges of this run
rewrote 143.2 MB of parts into 142.8 MB. The 129 MB came from choosing an
encoding per column (deltas for values that are sorted or nearly so, bytes
split by position for ids, no dictionary where values do not repeat). What
merging changes is the number of parts a query opens and the sharing of text
across flushes: on the text-heavy data the merges rewrote 73.0 MB into 65.6 MB.

**Beside the earlier numbers.** The same three columns as at checkpoint 4,
with the same reservations: the baseline is the Collector exporter's schema as
shipped, measured on another day through its own client, and the experiment
code was timed in-process.

| | Server now | Experiment code | ClickHouse baseline |
|---|---|---|---|
| 8 GB of text, stored with a text index | 87.8 MB | 62.0 MB + 3.9 MB span tables + 24 MB index | 495.8 MB + 119 MB index |
| 8 GB of text, newest 50 traces with an error and one model, p50 | 0.93 ms | 0.34 ms | 586 ms |
| 8 GB of text, token totals of chat spans by model, p50 | 2.2 ms | 1.4 ms | 420 ms |
| 10M spans, stored | 431 MB | 385 MB | 469 MB |
| 10M spans, open a trace, p50 | 0.56 ms | 0.59 ms | 11.5 ms |
| 10M spans, newest 50 traces of one service, p50 | 0.79 ms | 7.0 ms | 4.9 ms |
| 10M spans, newest 50 traces with an error and one model, p50 | 0.84 ms | 8.8 ms | 773 ms |
| 10M spans, token totals of chat spans by model, p50 | 154 ms | 86 ms | 272 ms |

The experiment's 385 MB is not a like-for-like target, and the checkpoint 4
text should not have treated it as one: its span table kept a fixed set of
columns and only a count of a span's other attributes. The server keeps every
attribute, the resource, the scope, events and links, as sent. The baseline
keeps them too, so 469 MB is the fair comparison, and the server is now under
it. The search rows are not set beside experiment B or the baseline's text
index: the queries are not the same ones.

**Where the server is behind, or pays more than before.**

- Token totals over ten million spans take 154 ms for the experiment's query,
  ahead of the baseline and behind the experiment code (86 ms). The query
  reads five columns of every part on one thread.
- Opening a large trace still has a long tail: 54 ms at the 99th percentile on
  the text-heavy data.
- Loading costs more CPU than at checkpoint 4: 3.1 instead of 2.5 CPU-seconds
  per GB of text (the text is indexed as it is written, and merged), and 4.8
  instead of 3.7 per million spans (parts are merged while the load runs).
- Peak memory during a load is still 0.9 to 1.1 GB with the default buffers.
- A phrase costs several times a word, because its candidates are confirmed
  against the text.
- Search was measured with eight fixed queries on one dataset. That shows the
  order of magnitude and nothing about rare words over many parts, large
  result sets or concurrent searches.

### Results at checkpoint 7

Run on 2026-11-28 with the `small` profile (2 CPUs, 4 GB) on the same machine,
nothing else running, commit `dc59a28`. Checkpoint 7 adds scores and
annotations. The harness now runs in two phases: first every query of the
earlier checkpoints, unchanged, so the numbers compare; then it writes
annotations through the HTTP API (a `quality` score on 10% of the traces and a
`human` label on another 1%, 500 per request, one request at a time), waits
until they are in parts, and times the queries that use them. The files are in
[server/](server/).

**Span-only data (`d2`): 10,000,039 spans, 545,163 traces; 59,967 annotations.**

| Annotations | |
|---|---|
| Written | 59,967 in 1.5 s: 39,900 a second, each request answered after its log sync (12.5 ms at the median for 500) |
| In parts after | 29 s (the flush interval is 30 s) |
| On disk | 1.74 MB in 95 annotation parts, one per window: 29 bytes an annotation |
| Span data | unchanged: 431 MB, 43 bytes per span |

| Query | p50 ms | p99 ms |
|---|---|---|
| Open an annotated trace | 0.67 | 1.06 |
| List the newest 50 traces with a `quality` score (one trace in ten has one) | 1.82 | 2.21 |
| List 50 with the label `human` = `down` (one trace in a hundred) | 3.75 | 5.18 |
| List 50 with `quality` at least 0.999 (one trace in ten thousand, whole range) | 236 | 246 |
| List the newest 50 traces, no filter, annotations present | 1.21 | 1.36 |

| The queries of earlier checkpoints | Checkpoint 6 | Now |
|---|---|---|
| Open a trace, p50 | 0.56 ms | 0.55 ms |
| List the newest 50 traces, p50 | 0.71 ms | 0.70 ms |
| List 50 for one service / one model / with an error, p50 | 0.90 / 0.78 / 0.74 ms | 0.89 / 0.76 / 0.72 ms |
| Token totals, whole range / one hour, p50 | 296 / 16.1 ms | 295 / 16.3 ms |
| Server CPU for the load | 47.7 s | 45.1 s |
| Server peak memory during the load | 1,148 MiB | 1,158 MiB |
| Restart after a clean stop / after `kill -9` | 135 / 140 ms | 142 / 135 ms |

**Text-heavy data (`d1`): 8.0 GB of agent traces, 91,419 spans, 5,034 traces;
553 annotations.** The dataset has few traces, so the annotation figures say
little; the queries of earlier checkpoints are what matters here.

| | Checkpoint 6 | Now |
|---|---|---|
| Stored, all part files | 87.8 MB | 87.8 MB |
| Open a trace, p50 / p99 | 1.5 / 54 ms | 1.7 / 60 ms |
| List the newest 50 traces, p50 | 0.45 ms | 0.44 ms |
| Token totals, whole range, p50 | 3.4 ms | 3.7 ms |
| Search: a word / AND / OR / NOT / prefix, p50 | 0.27 / 0.30 / 0.24 / 0.57 / 0.27 ms | 0.27 / 0.30 / 0.24 / 0.57 / 0.27 ms |
| Search: a phrase, p50 | 1.50 ms | 1.73 ms |
| Server CPU for the load | 25.0 s | 25.0 s |

**What the numbers say.**

- An annotation costs 29 bytes on disk when a window holds thousands of them.
  A part with a handful (the text-heavy set has nine a window) is mostly its
  footer: 47 bytes each there.
- A filter that many traces match answers in about a millisecond: the listing
  stops as soon as it has fifty. A filter that almost none match has to look
  at every trace in the range: 236 ms over 545,163 traces. The annotations
  themselves are scanned once per window; the time goes into reading every
  trace summary. Driving such a query from the annotations instead is not
  built.
- Listing traces costs 0.5 ms more per 50 once annotations exist, because
  each listed trace's annotations are looked up. On a database without
  annotations nothing is looked up and the time is what it was. A first run
  of this benchmark showed the listing a third slower even without
  annotations; that is what led to the fix.
- Annotations do not change what the span data takes, what a load costs, or
  how long a restart takes.
- **A phrase search is 15% slower than at checkpoint 6, and it is not fully
  explained.** The first run of this checkpoint measured 2.44 ms against 1.50.
  Running the checkpoint 6 code on the same day gave 1.54 ms, so the code was
  slower, not the machine, and running the benchmark at five commits in
  between placed the change at the engine's annotation commit, which does not
  touch the search code. A profile put all of the extra time inside the
  decompression of the text blocks a phrase is confirmed against: the same
  blocks, the same calls and the same machine code, slower. Page faults,
  allocator settings, thread wake-ups and code placement were each measured
  and ruled out; the virtual machine offers no hardware counters to go
  further. What the investigation did find is that the reader made a new
  decompression context and megabyte buffers for every block. Reusing them
  for a whole read brought the phrase search to 1.73 ms. The remaining 0.2 ms
  is open.
- **A second number moved without its code changing.** On the span-only data
  the search `error -import` (which finds nothing there, but builds the list
  of all rows of every part to subtract from) took 3.1 ms at checkpoint 6 and
  before the reader change above, and 5.3 ms after it, in two runs, although
  that dataset has no text and the changed code does not run. Like the phrase
  search it is a loop that moves a lot of memory. Until the cause is found,
  a difference of this size in such a query, between two builds, cannot be
  told from an effect of how the build lays out memory, on this machine.

**What this run does not show.** Annotating old traces across many windows
writes one small part per window and flush before merging catches up; the run
writes its annotations within two seconds, so they land in one flush. Many
writers at once, annotations with comments, and traces with thousands of
annotations were not measured.

### Results at checkpoint 8

Run on 2026-12-02 with the `small` profile (2 CPUs, 4 GB) on the same machine,
nothing else running, commit `4d067b2`. Checkpoint 8 adds logs: the same door,
parts of their own, and `GET /api/v1/logs`. Three runs are reported: a new
dataset `l1` for logs, and `d1` and `d2` again to show what the shared code
did to traces. The files are in [server/](server/).

`l1` is `tracegen --no-content --spans 30000 --seed 1 --window 24h
--logs-per-span 2 --service-logs 5000000`: 30,194 spans with two logs each
that carry their trace and span ids, and 5,000,000 plain service logs, over 24
hours, sent with gzip in 2,531 requests. The harness runs its log queries after
the trace queries, newest first, limit 100, over the whole range, 200 per kind
after 20 warm-up, one request at a time, on the restarted server.

**Logs (`l1`): 5,060,388 records, 697.6 MB of OTLP requests before compression.**

| Ingest | |
|---|---|
| Records sent / rejected | 5,060,388 / 0, and the server holds 5,060,388 |
| Records a second over the whole load | 173,248 (the 30,194 spans share the wall time of 29.209 s) |
| Server peak memory during the load | 889.0 MiB |
| Server peak memory after the log queries (since the last start) | 65.5 MiB |
| Clean restart / after `kill -9` | 107.5 ms / 108.8 ms |

| Storage | Bytes | Bytes a record | Against the log parts |
|---|---|---|---|
| Requests on the wire, uncompressed protobuf | 697.6 MB | 137.9 | parts are 4.12 times smaller |
| Requests, zstd level 3, whole stream | 115.7 MB | 22.9 | parts are 1.46 times larger |
| Requests, zstd level 19, whole stream | 85.7 MB | 16.9 | parts are 1.98 times larger |
| Requests, zstd level 3, each request on its own | 119.6 MB | 23.6 | parts are 1.42 times larger |
| Requests, gzip level 6, whole stream | 116.7 MB | 23.1 | parts are 1.45 times larger |
| **Log parts of the server** (99 parts) | **169.5 MB** | **33.5** | |

The four compressed rows were measured once, outside the server, on the same
generated stream. A breakdown of a log part by file was not measured.

| Log query (newest 100 unless said) | Before the listing was reworked, p50 ms | p50 ms | p99 ms |
|---|---|---|---|
| The newest 100 logs | 3.758 | 0.454 | 0.615 |
| The newest 100 of one service | 3.772 | 0.452 | 0.584 |
| The newest 100 with severity ERROR or above | 39.152 | 1.638 | 1.824 |
| The logs of one trace | 70.759 | 4.026 | 5.536 |
| A word (`get`) | 47.182 | 9.701 | 10.12 |
| A phrase (`"mistral large"`) | 88.529 | 9.658 | 10.4 |
| The tenth page of 100, paged with the cursor | 14.989 | 1.183 | 1.574 |

"Before" is the first run of this dataset, commit `ebccf57`, the same machine
and method. It found log queries slow because a page sized and read each
candidate row on its own; rows are now sized in one pass and read in one pass
per part. The result sizes are the same in both runs (20,000 records over the
200 requests, 12,400 for the trace query). The first run peaked at 126.0 MiB
after the log queries, against 65.5 MiB now. Both are one run each.

**Traces beside checkpoint 7 (commit `dc59a28`).** The checkpoint changed
shared code (the part writer, the merge policy, the search functions), so `d1`
and `d2` were run again with the same method.

| | `d1` checkpoint 7 | `d1` now | `d2` checkpoint 7 | `d2` now |
|---|---|---|---|---|
| Spans a second during the load | 960 | 984 | 38,990 | 39,670 |
| Server CPU for the load | 25.04 s | 24.57 s | 45.09 s, 4.51 per million spans | 47.03 s, 4.70 per million spans |
| Server peak memory during the load | 901.8 MiB | 930.2 MiB | 1,158.4 MiB | 1,141.1 MiB |
| Volume, bytes | 88,073,284 | 88,073,326 | 431,495,903 | 431,488,917 |
| Parts after the restart | 61 | 61 | 95 | 95 |
| Restart after a clean stop / after `kill -9` | 77.4 / 163.6 ms | 82.6 / 125.3 ms | 142.3 / 135.1 ms | 128.6 / 136.2 ms |

The volume is the same to within 7 KB on both. The ingest rate is 2.5% higher
on `d1` and 1.7% higher on `d2`, the CPU per million spans on `d2` is 4.2%
higher, and the peak memory differs by 3.1% and 1.5% in opposite directions:
none of that is more than what two runs of the same code differ by.

Of the 25 query rows of each dataset (the queries of checkpoints 4 to 7 and the
annotation queries, p50), 24 on `d1` and 22 on `d2` are within 10% of
checkpoint 7, and 20 and 21 within 5%: the listings, the token totals, the
searches (except one) and opening a trace on `d1` did not move beyond
run-to-run noise. The ones that moved by more than 10% are these, with both
figures:

| Row | Checkpoint 7 p50 | Now p50 |
|---|---|---|
| `d2` search `error -import` (`search_not`) | 5.295 ms | 3.117 ms (41% lower) |
| `d2` open a trace | 0.546 ms | 0.662 ms (21% higher) |
| `d2` list 50 traces with a `quality` score | 1.819 ms | 1.453 ms (20% lower) |
| `d1` write of annotations, 500 a request | 2.002 ms | 3.295 ms (65% higher; two requests only) |

One run each cannot tell a change from noise here, with one exception that has
a reason in the working notes. `search_not` is the row of checkpoint 7 that moved
without its code changing: 3.075 ms at checkpoint 6, 5.295 ms at checkpoint 7,
3.117 ms now. The checkpoint 7 text already said that a difference of this
size in a loop that moves a lot of memory cannot be told from how a build lays
out memory; this run is consistent with that and does not explain it. The
`d2` open of a trace was 0.559 ms at checkpoint 6, 0.546 at checkpoint 7 and
0.662 now, with the 99th percentile at 0.954 ms against 0.868; it may be a
real 0.1 ms and it may be the machine, and a single run does not say which.
The listing with a score is faster than before, and no change was made to it
that explains this; one run cannot say whether it is noise. The annotation write on `d1` is the median of
two requests. Opening a trace on `d1` is 1.598 ms at the median and 55.1 ms at
the 99th percentile (1.723 and 59.9 at checkpoint 7). The phrase search on
`d1` is 1.585 ms: 8% under checkpoint 7 (1.726) and 5% over checkpoint 6
(1.504), so the 15% that checkpoint 7 reported has gone; its cause was never
found and nothing here explains the change either way.

**What the numbers say.**

- Log ingest is 173,248 records a second here, with the spans of the run
  included and the generator making the data while it sends, so this is a floor
  for the server. A load takes about 890 MiB of memory at its peak, like the
  trace loads.
- **The store is larger than the compressed requests.** The log parts hold
  33.5 bytes a record against 22.9 for the whole request stream compressed
  with zstd at level 3: 1.46 times as much. This is the fair comparison to
  make, because a compressed copy is what a plain archive of the requests
  would cost, and the server pays more than that. It holds more than an archive
  does: a text index over bodies and long values, an index from trace id to
  rows, and columns that can be read one at a time. It is 4.12 times smaller
  than what was received, which is not a comparison with anything but the wire
  format. How the 169.5 MB divides between those parts of a log part was not
  measured, so this page cannot say which of them is worth shrinking.
- **The slow log queries are slow for known reasons.** The listing of one
  trace's logs takes 4.0 ms because it probes the trace index of every part
  in the range, 99 parts here, and each probe is a read. A word or a phrase
  takes 9.7 ms because a search collects every matching row of a part before
  taking the newest 100, and confirms every candidate piece of a phrase
  against its text before it takes them; the engine README lists both in its
  limits. Confirming the newest candidates first and stopping when the page
  is full would remove the second cost and is not built. Listing newest first, by service, or with a severity
  filter does not search and takes 0.5 to 1.6 ms.
- **Memory of a search.** A text query holds 4 bytes for each row that
  matches in the part it is searching and peaks at about 8 to 12 bytes a match
  while it collects them: up to 40 MB held and 80 to 120 MB at the peak for a
  part at the cap of 10 million rows. The log parts of `l1` have about 51,000
  rows each, so this benchmark did not come near it, and searches of common
  words that run at the same time add up. The memory measured after the log
  queries, 65.5 MiB, says nothing about the worst case.

**What this run does not show.**

- **The baselines below are one data set and one machine.** See "Baselines
  for logs" for what they do and do not show.
- **The logs are synthetic.** About 200 message templates with variable fields,
  five services, two logs for each span carrying trace ids, and five million
  plain service logs over 24 hours. They repeat more than real logs do, so the
  bytes a record may well be lower here than on real logs.
- One run of each dataset, on a laptop. Concurrent queries, searches for rare
  words over many parts, large result sets and logs with large bodies were not
  measured.

#### Baselines for logs

The same `l1` data was loaded into two other systems on the same machine on
the same day, each limited to 2 CPUs and 4 GB, and the same seven queries were
run. The runs were not interleaved with the server's. Each baseline was run
twice from fresh volumes; the figures below are the second run, and the two
agree to within 3% on load and storage and within 15% on query medians.

| | Server | ClickHouse | Iceberg + DuckDB |
|---|---|---|---|
| Records a second over the load | 173,248 | 218,083, with the Collector in the path | bulk-loaded by a script, not an ingest rate |
| Peak memory during the load | 889.0 MiB | 2,214 MiB | not comparable (the script used 7,763 MiB) |
| Stored bytes a record | 33.5 | 20.63 (11.8 data, 8.8 indexes) | 17.47 (no index) |
| Requests, zstd level 3, one stream | 22.9 bytes a record, as a reference | same | same |
| Newest 100, p50 ms | 0.454 | 2.378 | 5.582 |
| Newest 100 of one service, p50 ms | 0.452 | 2.769 | 5.612 |
| Severity ERROR or above, p50 ms | 1.638 | 4.752 | 13.474 |
| One trace, p50 ms | 4.026 | 4.652 | 35.519 |
| A word, p50 ms | 9.701 | 18.439 | 374.014 |
| A phrase, p50 ms | 9.658 | 20.334 | 374.602 |
| Tenth page of 100, p50 ms | 1.183 | 5.040 | 17.169 |

Storage: the server is the largest of the three, 1.6 times ClickHouse, 1.9
times Iceberg and 1.46 times the zstd stream. Queries: the server has the
lowest median on all seven; ClickHouse is 1.2 to 6.1 times slower and Iceberg
with DuckDB 8.2 to 38.8 times slower.

What differs between the runs:

- ClickHouse 26.11.7.10 was loaded through the Collector (contrib 0.166.0) and
  its ClickHouse exporter, which created the `otel_logs` table with a
  full-text index. The table is the exporter's as shipped; a tuned one (another
  sort key, fewer indexes) would do better on time and size. The Collector's
  CPU, 13.5 s, is not in the ClickHouse figures, so rate, wall time and CPU
  are not like for like. The server was fed directly.
- The Iceberg table was written with PyIceberg and queried with DuckDB in one
  process. The loader and the layout are this project's own, because no
  standard OTLP path into Iceberg exists, so the load is a bulk conversion of a
  file and not an ingest rate. DuckDB was timed inside its process, with no
  network hop and no JSON encoding; the server and ClickHouse were timed over
  the network. Iceberg has no index: a word or a phrase is a scan of the body
  column, and it grows with the data.
- ClickHouse's 20.63 bytes a record include 8.8 of indexes; its data columns
  alone are 11.8. The Iceberg figure has no index at all.
- The ClickHouse word figure, 18.4 ms, is the form that answers through the
  full-text index. For this word the plain `ILIKE` form was faster, 13.1 ms at
  the median, which makes ClickHouse 1.35 times slower than the server on that
  query and not 1.9 times. The results file gives every form.
- The tenth page is the keyset form on ClickHouse and Iceberg, as on the
  server's cursor. Rows with the same timestamp make the order inside a page
  not fixed on ClickHouse; the ClickHouse results file has the details.
- One small synthetic data set, one machine, one client at a time.

**Cassandra, logs.** Through the Collector's Cassandra exporter, a test of
26,008 log records left 3,004 rows. The exporter's table has the key (span id,
severity number) and no time. The 20,000 records without a span id were
refused by Cassandra (an empty partition key), while the Collector counted
them as sent; the records that share a span id and a severity overwrote each
other. Of the seven queries, none can be answered as specified on that table.
No timing was taken.

**MongoDB** was not measured: there is no standard OTLP path into it and no
shipped schema for telemetry, so any number would measure a schema invented
for the test, not MongoDB as people run it.

Files in `experiments/expD/`: [SPEC.md](../../experiments/expD/SPEC.md),
[SPEC-iceberg.md](../../experiments/expD/SPEC-iceberg.md),
[results/RESULTS.md](../../experiments/expD/results/RESULTS.md),
[results/RESULTS-iceberg.md](../../experiments/expD/results/RESULTS-iceberg.md),
[results/RESULTS-cassandra-logs.md](../../experiments/expD/results/RESULTS-cassandra-logs.md),
[official-l1.sh](../../experiments/expD/official-l1.sh),
[official-l1-iceberg.sh](../../experiments/expD/official-l1-iceberg.sh).


### Results at checkpoint 9

Run on 2026-12-04 with the `small` profile (2 CPUs, 4 GB) on the same machine, nothing else
running, commit `25ab4c2`. Checkpoint 9 adds metrics: the same door, parts of their own, and the routes
`/api/v1/metrics`, `/series`, `/query` and `/exemplars`. One new dataset, `m1`,
is reported. The files are in [server/](server/): `20261204T110626Z-25ab4c2baa-m1-small.md` and `.json`. One run, on an Apple M4 Pro with Docker 29.9.3.

`m1` is `tracegen --no-content --traces 20000 --seed 1 --window 24h --metrics
--metrics-interval 60s --metrics-temporality cumulative --host-metrics 200`:
the spans of 20,000 traces, and the metrics of 200 simulated hosts and of the
GenAI client histograms of those traces, exported every 60 s for 24 hours with
cumulative temporality: **10,024 series, 14,434,560 points (3,456,000 gauge,
10,944,000 sum and 34,560 histogram), 65,619 exemplars, and 1,079,065,935
bytes of OTLP requests** before compression, 74.8 bytes a point. There are six
metric names: `system.cpu.time`, `system.memory.usage`, `system.network.io`,
`system.filesystem.usage`, `gen_ai.client.token.usage` and
`gen_ai.client.operation.duration`. Each host exports at a phase of its own
inside the minute, with a few milliseconds of jitter, so the times of different
hosts do not line up; the cumulative start times are boot times. The gzip
load sends the spans and the metrics in one run and they share its wall time.
The harness runs its metric queries after the trace and log queries, one
request at a time, on the restarted server, over HTTP. Ranges are drawn with a
fixed seed: the listings cover the whole window, the last value, the rate and
the quantile a random hour at a 60 s step (60 buckets), and the exemplars a
random 5 minutes. The six queries are written out in
[METRICS_QUERIES.md](../../bench/querybench/METRICS_QUERIES.md), as the
contract that the ClickHouse side follows.

**Metrics (`m1`): 14,434,560 points, 1,079,065,935 bytes of OTLP requests.**

| Ingest | |
|---|---|
| Points sent / rejected | 14,434,560 / 0, and the server holds 14,434,560, which agrees with the generator (10,024 series, 65,619 exemplars, 7,236 requests) |
| Points a second over the whole load | 136,188 (the 365,207 spans of the run share the wall time of 105.99 s; 10.2 MB of uncompressed protobuf a second; server CPU 22.55 s for the whole load, 1.56 CPU seconds per million points, spans included) |
| Server peak memory during the load | 627.6 MiB |
| Server peak memory after the metric queries (since the last start) | 37.8 MiB |
| Clean restart / after `kill -9` | 86.1 ms / 88.7 ms |

| Storage | Bytes | Bytes a point | Against the metric parts |
|---|---|---|---|
| Requests on the wire, uncompressed protobuf | 1,079,065,935 | 74.8 | parts are 26.13 times smaller |
| Requests, zstd level 3, whole stream | 100,397,045 | 6.96 | parts are 0.41 of it |
| Requests, zstd level 19, whole stream | 72,786,893 | 5.04 | parts are 0.57 of it |
| ClickHouse, the Collector exporter's tables, after `OPTIMIZE` | 111,530,553 | 7.73 | parts are 0.37 of it; ClickHouse holds 2.70 times as much |
| **Metric parts of the server** (13 parts) | **41,300,114** | **2.86** | |

The zstd rows were measured once, outside the server, on the generated request
stream, with the framing of the generator's file (a 4-byte length before each
request); the ClickHouse row is its data directory of the five metric tables.
A breakdown of a metric part by file was not measured. The zstd level 3 figure for each request on its own was not measured on this data set.

| Metric query | p50 ms | p99 ms |
|---|---|---|
| List the streams | 0.16 | 0.258 |
| List the series of `gen_ai.client.token.usage` | 2.344 | 2.565 |
| Last value of `system.memory.usage`, all hosts, one hour at 60 s | 6.464 | 10.173 |
| Rate of `system.network.io` by host, `cloud.region=us-east-1`, one hour at 60 s | 6.04 | 6.418 |
| 0.99 quantile of `gen_ai.client.operation.duration` by model, one hour at 60 s | 1.298 | 1.56 |
| Exemplars of `gen_ai.client.operation.duration`, 5 minutes | 0.59 | 0.942 |

200 requests of each kind after 20 warm-up, one at a time, against the restarted server, over the 24 hours of the data set; no errors. p95 was not recorded for the metric queries. There is no earlier run: metrics are new at this checkpoint.

**Traces and logs beside checkpoint 8 (commit `4d067b2`).** The checkpoint
changed shared code (the part writer, the merge policy, the manifest, the
door), so `d1`, `d2` and `l1` were run again with the same method at commit
`25ab4c2`: one run each, and `d1` a second time. The files are in
[server/](server/), named `20261204T11…-25ab4c2baa-<data set>-small`.

| | `d1` checkpoint 8 | `d1` now (two runs) | `d2` checkpoint 8 | `d2` now | `l1` checkpoint 8 | `l1` now |
|---|---|---|---|---|---|---|
| Spans a second during the load | 984 | 942, 962 | 39,670 | 40,741 | 1,034 | 965 |
| Log records a second (the spans share the time) | | | | | 173,248 | 161,741 |
| Server CPU per million spans | 268.76 s | 282.11 s, 277.08 s | 4.70 s | 4.59 s | 355.70 s | 357.36 s |
| Server peak memory during the load | 930.2 MiB | 909.6, 888.7 MiB | 1,141.1 MiB | 1,129.5 MiB | 889.0 MiB | 899.2 MiB |
| Volume, bytes | 88,073,326 | 88,073,310 (both) | 431,488,917 | 431,488,469 | 174,100,637 | 174,100,614 |
| Clean restart to `/healthz` | 82.6 ms | 78.0, 78.2 ms | 128.6 ms | 129.4 ms | 107.5 ms | 110.3 ms |
| Crash restart to `/healthz` | 125.3 ms | 129.7, 123.1 ms | 136.2 ms | 137.4 ms | 108.8 ms | 100.8 ms |

Storage is the same to within 500 bytes on all three, and the log store is
still 33.5 bytes a record. The load of `l1` was 7% slower in spans and in log
records a second, with the same CPU per span; `d1` was 2% to 4% slower and
`d2` 3% faster. One run each does not say whether the `l1` difference is the
code or the day.

Of the 82 query rows (25 on `d1`, 25 on `d2`, 32 on `l1`), these moved by
more than 10% at the median. Faster: `open_trace` on `d2` (0.662 to 0.547 ms),
and on `l1` `list_newest_50` (0.753 to 0.670), `exp_agg` (1.641 to 1.449) and
`open_trace_annotated` (0.344 to 0.302). Slower: `search_phrase` on `d1`,
1.585 to 1.817 ms in the first run (15%) and 1.714 in the second (8%), and
`exp_list1` on `d1` in the second run only (0.733 to 0.822; 0.743 in the
first). `annotate_post_500` is five requests and moved both ways (1.411 to
2.267 ms on `l1`, 3.295 to 1.865 and 2.014 on `d1`). The seven log queries are
within 10% (the largest move is `logs_errors`, 1.638 to 1.796 ms). The phrase
search on `d1` has now been 1.50, 1.73, 1.59 and 1.71 to 1.82 ms at
checkpoints 6 to 9; this checkpoint did not change the search code, and the
cause of the movement is still not found.

**What the numbers say.**

- Ingest is 136,188 points a second on 2 CPUs, with the 365,207 spans of the run
  sharing the same wall time. The server used 1.56 CPU seconds
  per million points over the whole load, spans included. The peak memory in
  the load is 627.6 MiB, against 889.0 MiB for the log load; after the restart
  and the metric queries the peak is 37.8 MiB.
- **The store is smaller than the compressed requests.** The metric parts hold
  2.86 bytes a point: 0.41 of the zstd level 3 stream (6.96), 0.57 of the zstd
  level 19 stream (5.04) and 0.37 of ClickHouse's 7.73, which holds 2.70 times
  as much. This is on generated data whose series repeat their times exactly,
  so real data from several senders may compress less. The experiment that
  chose the layout measured 2.88 bytes a point with its own writer; the parts
  of the server, at 2.86, match it.
- **The slowest of the six queries is the last value**, with a median of 6.464
  ms and a 99th percentile of 10.173 ms; the rate by host follows at 6.04 ms
  (6.418 ms at the 99th percentile). The listings, the quantile and the
  exemplars are under 2.4 ms at the median. A query reads the whole 2-hour
  window of each part it touches and every series of its stream, and there is
  no label index, so a filter on an attribute costs the same as none. The
  99th percentiles are all within 1.62 times their medians.

**What this run does not show.**

- **The data is synthetic.** Six metric names, 200 hosts with a fixed set of
  series each, and the GenAI client histograms. Every series of a host's metric
  family is stamped with one time per export, so neighbouring series repeat
  their times exactly; several SDKs on one host would not, and the bytes a point
  may well be higher on real data. The series set is fixed for the whole 24 hours, and no attribute has an unbounded set of values.
- **Cumulative only.** `m1` is cumulative with explicit-bounds histograms. Delta
  and exponential-histogram data were measured for storage in the experiment
  that chose the layout, outside the server, and not in a server run. The
  exponential quantile is tested by the engine's tests and by the ClickHouse
  side only on a small separate data set.
- **The queries are one hour at a 60 s step.** Longer ranges, finer steps,
  `by` on high-cardinality keys, filters that match few series, and series
  counts far above 10,024 were not measured. A query reads whole 2-hour
  windows and every series of its stream, so a range of 5 minutes reads up to
  24 times the points it needs; the exemplar query, a 5-minute range, is the
  one that shows it.
- **Late data and retention were not part of the run.** The 316 bytes rewritten
  per byte of late data arriving every 90 s was measured by a test of the
  engine, not by this benchmark (decision 22 of the [design](../DESIGN.md)).
- One run on a laptop. Concurrent queries, summary points (which cannot be
  queried) and large exemplar sets were not measured.

#### Baseline for metrics

The same `m1` data was loaded into ClickHouse on the same machine, limited to 2
CPUs and 4 GB, through the Collector's ClickHouse exporter (Collector contrib
0.166.0, ClickHouse 26.11.7.10) into the five `otel_metrics_*` tables the
exporter creates, unchanged, and the six queries were written as SQL against
those tables, to the contract in
[METRICS_QUERIES.md](../../bench/querybench/METRICS_QUERIES.md). The results are
in [RESULTS.md](../../experiments/expF/results/run1/RESULTS.md) (counts, storage, answers) and [RESULTS.md](../../experiments/expF/results/run2/RESULTS.md) (the timed run) and the method
in [SPEC.md](../../experiments/expF/SPEC.md).

| | Server | ClickHouse |
|---|---|---|
| Points loaded | 14,434,560 | 14,434,560 (3,456,000 gauge, 10,944,000 sum, 34,560 histogram), 65,619 exemplars, 10,024 series, 0 rejected |
| Points a second over the load | 136,188 (the spans of the run share the time) | 246,366, with the Collector in the path (58.59 s to all points in ClickHouse; ClickHouse CPU 88.51 s, 6.13 CPU seconds per million points; the Collector another 70.04 s, 4.85 per million) |
| Peak memory during the load | 627.6 MiB | 3,649 MiB (the Collector 2,138 MiB); 2,056 MiB after the queries |
| Stored bytes a point | 2.86 | 7.73 (gauge 8.06, sum 7.50, histogram 45.31; skip indexes 24.6 KB of 111.5 MB) |
| Requests, zstd level 3, one stream | 6.96 bytes a point, as a reference | same |
| List the streams, p50 ms | 0.16 | 2,370.35 (reads all 14,434,560 rows) |
| List the series, p50 ms | 2.344 | 7.505 |
| Last value, p50 ms | 6.464 | 21.112 |
| Rate by host, p50 ms | 6.04 | 23.327 |
| 0.99 quantile by model, p50 ms | 1.298 | 8.642 |
| Exemplars, p50 ms | 0.59 | 3.54 |

Storage: the server holds 2.86 bytes a point against ClickHouse's 7.73 (0.37 of it) and 6.96 for the zstd level 3 stream (0.41 of it). Queries: The server has the lower median on all six queries: 3.2 times lower on the series list (2.344 ms against 7.505), 3.3 on the last value (6.464 against 21.112), 3.9 on the rate (6.04 against 23.327), 6.7 on the quantile (1.298 against 8.642) and 6.0 on the exemplars (0.59 against 3.54). The list of the streams (0.16 ms against 2,370.35) is not comparable in kind: ClickHouse scans all 14,434,560 rows for it because the exporter's tables have no table of metric names, and one would fix that. ClickHouse loaded faster, 246,366 points a second against 136,188, but the two rates are not the same measurement: the server answers a request only after it is in the log and synced, the generator sent one request at a time and the spans of the run shared the time, and the server used 11% of its two CPUs during the load (22.55 CPU seconds in 105.99 s), so its rate is set by round trips and not by its CPU; the Collector batches, and ClickHouse's acknowledgement is not the same promise. Per million points the server used 1.56 CPU seconds, spans included, and ClickHouse 6.13 plus 4.85 in the Collector; the peak memory in the load was 627.6 MiB for the server and 3,649 MiB for ClickHouse plus 2,138 MiB for the Collector. The limits: the ClickHouse tables are the exporter's as shipped and a tuned schema would differ; one run each, on generated data; ClickHouse was loaded through the Collector and the server directly; the server's answers were not compared cell by cell with the reference; the two systems were measured in separate runs on the same machine on 2026-12-04.

What was checked, and what differs between the runs:

- **Correctness.** All six query kinds returned the same values on ClickHouse
  as a reference computed independently from the decoded request stream, over
  ranges drawn with the benchmark's contract, and the counts of points,
  exemplars and series equal those of the generator. The server's answers were
  checked by the benchmark's own checks (each reply must hold a number where one is expected, and the counts must agree with the generator) and by the end-to-end run against expected counts and counter increases; they were not compared cell by cell with the reference that the ClickHouse answers were compared with.
- **ClickHouse keeps whole seconds.** Its tables hold the point, start and
  exemplar times as `DateTime`, whole seconds. All 14,434,560 point times carry
  a sub-second part, and 1,153,440 distinct nanosecond times become 80,641
  distinct seconds. The effect on answers: the last value, the quantile and the
  exemplars are unchanged, and 120 of the 2,280 cells of the rate query (38
  hosts and 60 buckets) differ from a reference that uses the true nanosecond
  times, because points just after a whole-second edge land in the earlier
  bucket; they equal a reference that uses whole seconds. A store that keeps
  nanoseconds, as the server does, pays for the digits ClickHouse drops, and
  that is part of the storage figure.
- **The table is the exporter's as shipped.** Its sort key is `(ServiceName,
  MetricName, toStartOfHour(TimeUnix), cityHash64(Attributes), TimeUnix)`, and
  the hash of the point attributes is not a series key: 2,400 gauge series have
  12 distinct hash values, because the resource attributes (the hosts) are not
  in it. A tuned table, with a sort key of the series, would do better on size
  and on the queries that filter or group by host. The exporter also adds seven
  skip indexes to each table; they are 24.6 KB in all here.
- **The Collector is in ClickHouse's path.** The server was fed directly; the
  Collector's CPU and memory are not in the ClickHouse load figures, so the
  rate, the wall time and the CPU are not like for like.
- **The exponential-histogram quantile** was proved only on a small separate
  data set (`exp-mini`), as `m1` holds no exponential histograms.
- **Latencies.** The first official run of the ClickHouse side was on a busy
  machine: its counts, storage and answers are valid, and every latency, rate,
  CPU and memory figure it took is marked in its results file as not quotable.
  The timed run on an idle machine was done on 2026-12-04 (nothing else in Docker, 2 CPUs and 4 GB for ClickHouse, the same data set and flags); the latency, load, CPU and memory figures above are from it. Its storage is 111,617,435 bytes, 7.73 bytes a point, as in the first run, and its answers are the same as the first run's.
- One small synthetic data set, one machine, one client at a time.

Files in `experiments/expF/`: [SPEC.md](../../experiments/expF/SPEC.md),
[results/run1/RESULTS.md](../../experiments/expF/results/run1/RESULTS.md),
[results/run2/RESULTS.md](../../experiments/expF/results/run2/RESULTS.md),
[official-m1.sh](../../experiments/expF/official-m1.sh). The queries of the
server's benchmark: [METRICS_QUERIES.md](../../bench/querybench/METRICS_QUERIES.md).

### Results at checkpoint 10

Run on 2026-12-06 with the `small` profile (2 CPUs, 4 GB) on the same machine
as checkpoint 9 (Apple M4 Pro, Docker 29.9.3), nothing else running, commit
`ee4dc31`, tree clean. Checkpoint 10 adds SQL and a PostgreSQL-compatible
endpoint. It reworked the metric read path, the span search's handling of
copies of a span, and the log read path (so that the SQL scans could share
them), and the server binary now links the SQL library. No new dataset is
reported. `d1`, `l1`, `m1` and `d2` were run with the same method as at
checkpoint 9; `d2` and `m1` were run twice (reasons below). The files are in
[server/](server/), named `20261206T21…-ee4dc31bca-<data set>-small`. The
second `m1` run was given the zstd sizes of the same request stream that
checkpoint 9 measured (`BENCH_METRICS_ZSTD3_BYTES` and
`BENCH_METRICS_ZSTD19_BYTES`), so its file has those rows; the first has them
as "not measured".

**Binary, build and image.** Built with `cargo build --release --locked -p
nightswatchdb` in the pinned Rust image, 4 CPUs and 8 GB, a new empty target
volume each time, the registry volume already filled (so no download time is
in the figures). One build each; the wall time includes starting the
container.

| | With SQL (the default) | `--no-default-features` | Difference |
|---|---|---|---|
| Release binary | 120,678,144 bytes (115.1 MiB) | 15,295,520 bytes (14.6 MiB) | 105,382,624 bytes; 7.9 times as large |
| Clean build, wall time | 234 s | 47 s | 187 s; 5.0 times as long |
| Container image (`docker image inspect`, uncompressed) | 292,696,665 bytes (279.1 MiB) | not built | about 187.3 MB by subtracting the binary difference; not measured |

The image is the one `scripts/bench.sh` built, on the Debian slim base. There
is no earlier measurement of the binary or the image in these documents, so
the growth is given against a build without the feature, not against
checkpoint 9.

**Traces, logs and metrics beside checkpoint 9 (commit `25ab4c2`).** The noise
bar is the one earlier checkpoints used: a p50 within 10% is treated as noise,
and a change beyond it was run a second time.

| | `d2` checkpoint 9 | `d2` now (two runs) | Change |
|---|---|---|---|
| Spans a second during the load | 40,741 | 37,116; 37,142 | -8.9%; -8.8% |
| Server CPU per million spans | 4.59 s | 4.86; 4.87 s | +5.9%; +6.1% |
| Server peak memory during the load | 1,129.5 MiB | 1,166.8; 1,150.9 MiB | +3.3%; +1.9% |
| Wait until settled / CPU in it | 34 s / 1.41 s | 33 s / 1.43 s; 34 s / 1.42 s | -3% / +1%; 0% / +1% |
| Volume, bytes (parts) | 431,488,469 (95) | 431,488,469 (95), both | 0 |
| Clean restart / after `kill -9` | 129.4 / 137.4 ms | 132.0 / 138.9; 143.0 / 149.3 ms | +2.0% / +1.1%; +10.5% / +8.7% |
| Peak memory after queries / after annotations | 580.0 / 617.3 MiB | 580.7 / 603.2; 581.4 / 622.1 MiB | +0.1% / -2.3%; +0.3% / +0.8% |
| Annotations a second | 38,908 | 35,659; 35,738 | -8.4%; -8.1% |
| `open_trace` p50 / p99 | 0.547 / 0.823 ms | 0.597 / 0.960; 0.690 / 0.980 ms | +9.1% / +16.6%; +26.1% / +19.1% |

| | `l1` checkpoint 9 | `l1` now | Change | `m1` checkpoint 9 | `m1` now (two runs) | Change |
|---|---|---|---|---|---|---|
| Spans a second during the load | 965 | 983 | +1.9% | 3,446 | 3,502; 3,500 | +1.6%; +1.6% |
| Log records / metric points a second | 161,741 | 164,667 | +1.8% | 136,188 | 138,395; 138,316 | +1.6%; +1.6% |
| Server CPU per million spans (`l1`) / per million points, whole load (`m1`) | 357.36 s | 355.37 s | -0.6% | 1.56 s | 1.56; 1.57 s | 0%; +0.6% |
| Server peak memory during the load | 899.2 MiB | 886.6 MiB | -1.4% | 627.6 MiB | 628.5; 629.4 MiB | +0.1%; +0.3% |
| Wait until settled | 40 s | 40 s | 0 | 36 s | 37 s; 36 s | +3%; 0 |
| Volume, bytes | 174,100,614 | 174,100,614 | 0 | 59,266,553 | 59,266,553 (both) | 0 |
| Stored bytes a record (`l1`) / a point (`m1`) | 33.5 | 33.5 | 0 | 2.86 | 2.86 (both) | 0 |
| Clean restart / after `kill -9` | 110.3 / 100.8 ms | 122.4 / 115.4 ms | +11.0% / +14.5% | 86.1 / 88.7 ms | 88.1 / 89.7; 89.4 / 93.4 ms | +2.3% / +1.1%; +3.8% / +5.3% |
| Peak memory after the queries (since the last start) | 31.9 MiB | 33.6 MiB | +5.4% | 25.7 MiB | 27.2; 28.1 MiB | +6.0%; +9.7% |

| | `d1` checkpoint 9 (two runs) | `d1` now | Change |
|---|---|---|---|
| Spans a second during the load | 942; 962 | 981 | +4.1%; +2.0% |
| Server CPU per million spans | 282.11; 277.08 s | 272.59 s | -3.4%; -1.6% |
| Server peak memory during the load | 909.6; 888.7 MiB | 897.2 MiB | -1.4%; +1.0% |
| Volume, bytes (parts) | 88,073,310 (61), both | 88,073,310 (61) | 0 |
| Clean restart / after `kill -9` | 78.0 / 129.7; 78.2 / 123.1 ms | 91.6 / 140.5 ms | +17.4% / +8.3%; +17.1% / +14.1% |
| Peak memory after queries / after annotations | 191.9 / 225.7; 191.5 / 235.0 MiB | 193.8 / 227.7 MiB | +1.0% / +0.9%; +1.2% / -3.1% |

What moved beyond the noise bar:

- **The `d2` load is slower, and it reproduced.** Both runs ingest 8.8% to
  8.9% fewer spans a second than checkpoint 9 (37,116 and 37,142 against
  40,741), with 6% more server CPU for each million spans, and annotations are
  written 8% slower. Checkpoint 8 was 1.7% faster than checkpoint 7 on this
  data set and checkpoint 9 2.7% faster than checkpoint 8, so this is outside
  the spread seen between runs of the same code. `d1`, `l1` and `m1`, which
  go through the same write path, did not slow down (`d1` and `l1` were 2% to
  4% faster, `m1` 1.6% faster). The file list of the checkpoint's diff shows
  no change to the engine's ingest, flush or merge code, to the segment
  writers or to the OTLP decoder; what every run does go through and what
  changed is the server binary (the SQL listener and its runtime, started with
  the server). The checkpoint 9 code was then run again on the same day, twice
  (`20261206T214801Z` and `20261206T220117Z`, commit `88c2e0bcd5`): 37,269 and
  37,334 spans a second, 36,075 and 35,673 annotations a second, `open_trace`
  0.691 and 0.625 ms. That is within 0.6% of checkpoint 10's two runs, so the
  difference from the figure recorded for checkpoint 9 is the day (the state
  of the machine), not the code. What remains between the two on the same day
  is server CPU for each million spans, 4.71 and 4.73 s against 4.86 and 4.87
  (3% more at checkpoint 10), and its cause was not looked for.
- **Restart is a little slower.** The clean restart to `/healthz` is 2% to 17%
  longer on all six runs (the largest, `d1`, is 13.6 ms more: 91.6 against
  78.0 ms), and the restart after `kill -9` 1% to 15% longer. All of it is
  under 15 ms. A server that now also opens the SQL listener is a candidate;
  it was not tested (a build with the feature off would show it).
- **`open_trace` on `d2`** is 0.597 ms and 0.690 ms against 0.547 (9% and 26%
  higher, the 99th percentile 17% and 19% higher). It has been 0.559, 0.546,
  0.662 and 0.547 ms at checkpoints 6 to 9, so part of this is the movement
  that this row has always had, but the second run is outside it. The span
  search's handling of copies was reworked in this checkpoint; the listings
  and searches that use it did not move (below). Not explained.
- **`open_trace` on `m1` is 17% to 18% faster** in both runs (0.765 ms to
  0.636 and 0.628). Nothing in the checkpoint explains it; checkpoint 9 may
  have been a high run (the other trace listings of `m1` are within 2%).

Not moved beyond noise: the metric read path. Of the six metric queries (`m1`),
the first run had `metrics_series` 17.8% higher (2.344 to 2.761 ms); the
second run had it at 2.402 ms (+2.5%), so that was noise. The other five are
within 5% of checkpoint 9 at the median in both runs (`metrics_last` 6.464 to
6.281 and 6.339 ms, `metrics_rate` 6.04 to 5.994 and 5.885, `metrics_quantile`
1.298 to 1.355 and 1.293, `metrics_exemplars` 0.59 to 0.602 and 0.578,
`metrics_list` 0.16 to 0.163 and 0.163). The log queries of `l1` are within 8%
of checkpoint 9 except `logs_errors` (1.796 to 1.591 ms, 11% faster; its 99th
percentile is 20% lower). The eight search kinds are within 10% on `d1`, `d2`,
`l1` and `m1`, `search_phrase` on `d1` included (1.817 and 1.714 ms at
checkpoint 9, 1.660 now). On `d2` the listings and searches are within 3% of
checkpoint 9 at the median in both runs, and so are `tokens_range`,
`tokens_hour` and `exp_agg`. Bytes on disk are the same to the byte on `d1`,
`d2`, `l1` and `m1` (the part writer did not change), and so are the numbers
of parts, merges and bytes merged.

Other rows that moved more than 10% and are not a trend: `annotate_post_500`
is five requests on `l1` and moved down (2.267 to 1.094 ms); on `d1` it is
1.865 and 2.014 ms at checkpoint 9 against 1.705 now; on `d2`, 120 requests,
12.839 against 14.118 and 13.955 ms (+10.0% and +8.7%, the same slowdown as
the annotation rate above). On `m1`, `open_trace_annotated` and
`open_trace_after` were 14% higher in the first run and 5% lower and 3% higher
in the second; `list_annotation_label_50` was 1% higher in the first run and
19% higher in the second (3.931 to 3.987 and 4.669 ms); `exp_list1` on `d1`
is 11% under the second checkpoint 9 run and 2% under the first.

#### SQL latencies

The benchmark script has no SQL. These numbers were taken by hand: one run of a
hand-made procedure, not the benchmark script. The server image that the `d2`
run built (a release build, no debug), limited to 2 CPUs and 4 GB, on a
private Docker network with no published port and a fresh volume, was loaded
with the `d2` definition (10,000,039 spans, `--no-content --seed 1`) plus
metrics (`--metrics --metrics-interval 60s --host-metrics 20`: 1,474,560
points in 1,024 series), by the same generator with gzip as the script uses,
and left until the buffer was flushed and compaction had settled (the same
poll as the script: no merge, no window with more than one part, nothing
buffered, twice in a row). Each statement was then sent from a
`postgres:17-alpine` container on that network with `psql` 17, in one session
for that statement, under `\timing on` with the output going to `/dev/null`,
21 times; the first run is dropped and the median and the slowest of the other
20 are given. Connection set-up is not in the numbers; the time is the one
`psql` measures, from sending the statement to the end of the reply, including
the transfer of the rows, with nothing else running. The row counts come from
a separate run of each statement. The cache is warm. `count(*)` on `spans`
returned 10,000,039.

| | Statement | Rows returned | Median ms | Slowest of 20, ms | The HTTP API, `d2` p50 (two runs) |
|---|---|---|---|---|---|
| 1 | `select count(*) from spans` | 1 (10,000,039) | 22.974 | 25.235 | |
| 2 | `select trace_id, root_service, root_name, span_count, start_time from traces order by start_time desc limit 50` | 50 | 161.228 | 165.532 | list the newest 50 traces: 0.705, 0.692 ms |
| 3 | `select * from spans where trace_id = '<id>'` (a trace of 66 spans) | 66 | 1.910 | 2.493 | open a trace: 0.597, 0.690 ms |
| 4 | `select service_name, count(*), avg(end_ns - start_ns) from spans group by service_name` (all 10,000,039 spans) | 12 | 99.055 | 112.650 | |
| 5 | the same, with `start_time` in one hour (2026-01-01 12:00 to 13:00 UTC; 427,730 spans) | 12 | 9.119 | 12.182 | |
| 6 | `select count(*) from spans where <that hour> and attr(attrs, 'gen_ai.provider.name') = '<one provider>'` | 1 (74,118) | 326.948 | 332.476 | |
| 7 | `select date_bin('1 minute', p.time, timestamp '1970-01-01') as t, avg(coalesce(p.double_value, p.int_value)) from metric_points p join metric_series s on s.series_id = p.series_id where s.name = 'system.network.io' group by t order by t` (120 series, 172,800 points, the whole 24 hours) | 1,440 | 566.814 | 580.390 | |
| 8 | `select * from spans limit 200` | 200 | 7.529 | 8.415 | |

No statement was refused by a limit (memory, deadline) and none returned an
error. `metric_points` has no `value` column (it has `int_value` and
`double_value`), so statement 7 reads whichever is set.

What this shows. A statement that reaches the storage through a key or a time
range is fast: the spans of one trace in 1.9 ms (about three times the HTTP
open of a trace, which returns the same spans; `select *` also carries every
column through the wire), one hour of spans grouped in 9 ms, 200 spans in 7.5
ms. A statement that reads everything costs by the size of the table: the
aggregate over all 10 million spans takes 99 ms (it reads two columns), the
JSON filter on `attrs` over one hour 327 ms (it parses the attributes of
427,730 rows), and the metric series statement 567 ms for 172,800 points joined
with 1,024 series. **The newest 50 traces by SQL take 161 ms, about 230 times
the HTTP listing of the same 50 traces (0.7 ms).** This is consistent with the
documented limit that only a time range and `trace_id` on spans reach the
storage, so that `order by start_time desc limit 50` over `traces` has to read
and sort all 545,063 summaries, while the HTTP route uses the engine's listing.
It was not profiled. A client that browses the `traces` table sends this
statement.

Memory. The server's own cgroup peak since its start, read after the load and
the 21 runs of each of the eight statements, is 1,240,457,216 bytes (1,183.0
MiB); it was 1,226,719,232 (1,169.9 MiB) before the SQL statements, so the load
set that peak and SQL added 13 MiB on top of it. To see what SQL alone needs the
server was restarted (peak 59,490,304 bytes, 56.7 MiB, at start) and each of
the eight statements was run once: the peak after them is 289,906,688 bytes
(276.5 MiB). The default limits are 256 MiB for the operators of one statement
and 64 MiB of scan state.

What this does not show: one connection and one client, warm cache; joins of
two large tables; many statements at once; a sort over a large selection of
`spans` (the limits refuse it, as the checkpoint notes say); one laptop in
Docker, so the figures compare the statements with each other and with the
HTTP API on the same machine and are not product numbers.

### Results at checkpoint 11

Run on 2026-12-09 and 2026-12-10 with the `small` profile (2 CPUs, 4 GB) on the
same machine as checkpoint 10 (Apple M4 Pro, Docker). Checkpoint 11 adds the
OpenTelemetry Arrow (OTAP) door on the OTLP port. The question here is what the
Arrow door costs or saves against the OTLP door when the same Collector
(0.166.0) sends the same data. The method is `scripts/bench-doors.sh`
(`scripts/README.md`); files are in [server/](server/), named
`20261209T…-93c2a1b19a-dirty-<data set>-small-doors`. **The tree had uncommitted
changes** (the Arrow door and its tests were not committed; the image was built
from the working tree), so the commit `93c2a1b19a` in the names does not
identify the server that was measured, which is why `dirty` is in them.

**Method.** One run is one data set through one door: a new server container
(2 CPUs, 4 GB), one Collector in front of it with a single exporter, and
`bench/tracegen` feeding the Collector over OTLP gRPC without compression at a
fixed rate (below). For the OTLP door the exporter is `otlp` with its default
gzip; for the Arrow door it is `otelarrow` with `arrow.disable_downgrade: true`
and the defaults for compression, streams and stream lifetime. Both have the
same `batch` processor (512 items, 32 for `d1`; 200 ms) and a sending queue
that blocks instead of dropping. The doors were measured in separate runs, never
fanned out together, three runs each, alternating the door that went first
(OTLP, Arrow, Arrow, OTLP, OTLP, Arrow). A run counts only if the server stored
every item sent and the Collector reported no failed item and no retry; the
server's `duplicate_spans_dropped` and `last_error` and its `arrow_` counters
were read too. All 27 runs below counted, and the Arrow runs show no refused,
unavailable or partly stored batch.

- *Wire bytes:* `rx_bytes` of the server's network interface before the load and
  after everything was stored. This includes HTTP/2 and TCP framing and the few
  API requests of the script. The Collector's own `otelcol_exporter_sent_wire`
  exists only for the Arrow exporter; it was 0.4% to 1.9% under the interface
  figure on every Arrow run (the framing), so it is not used.
- *Server CPU:* container cgroup `cpu.stat` from before the load until the
  server stored everything (compaction runs on its own while data arrives, as
  in the other results). What compaction then used until it settled is in the
  second table. *Peak memory:* `memory.peak` at the same moment, a fresh
  container each run. *Collector CPU:* the Collector's own
  `otelcol_process_cpu_seconds`.
- *Wall:* from the start of the generator until the server held everything. The
  generator is rate limited, so wall time is mostly the rate; the part that
  belongs to the door is the drain after the last send.

**Data sets (size `small` is the server profile; the data are those of
checkpoint 4 onwards).**

| Data set | Items | What it is | Rate |
|---|---|---|---|
| `d1` | 91,419 spans | 8.02 GB of OTLP, 87.7 KB a span; agent traces, text-heavy (93% of the text repeated) | 600 spans a second |
| `d2` | 10,000,039 spans | 3.62 GB, 362 bytes a span; no text, many small attributes | 25,000 spans a second |
| `l1` | 30,194 spans, 5,060,388 log records | 10.9 MB of spans and 697.6 MB of log requests, about 138 bytes a record; short messages | 100,000 items a second per signal |
| `m1` | 365,207 spans, 14,434,560 metric points | 132.3 MB of spans and 1,079.0 MB of metric requests, about 75 bytes a point; cumulative sums and 34,560 histogram points, 10,024 series | 60,000 items a second per signal |

The rates are below what the server takes (checkpoint 10: `d2` 37,000 spans a
second, `l1` 165,000 records, `m1` 138,000 points); see the unthrottled pilot
below for why they are fixed. Median of 3 runs, with the range in brackets:

| Data set | Door | Items stored | Wire bytes to the server | Server CPU s | Server peak memory MiB | Collector CPU s | Wall s |
|---|---|---|---|---|---|---|---|
| `d1` | OTLP gzip | 91,419 | 1,410,710,522 (1,410,709,669 to 1,410,712,772) | 26.87 (26.80 to 27.20) | 1,019.6 (1,018.7 to 1,059.0) | 49.43 (49.34 to 49.62) | 153.0 (153.0 to 153.0) |
| `d1` | Arrow | 91,419 | 80,294,868 (80,206,658 to 80,300,644) | 17.88 (17.56 to 17.89) | 1,401.5 (1,328.2 to 1,434.9) | 24.10 (23.38 to 24.21) | 153.9 (153.9 to 154.0) |
| | Arrow / OTLP | | 0.06 | 0.67 | 1.37 | 0.49 | 1.01 |
| `d2` | OTLP gzip | 10,000,039 | 474,514,448 (474,512,171 to 474,531,595) | 59.76 (58.54 to 61.84) | 1,161.1 (1,141.1 to 1,161.9) | 64.27 (62.92 to 65.48) | 400.8 (400.8 to 401.1) |
| `d2` | Arrow | 10,000,039 | 372,681,625 (372,653,578 to 372,742,423) | 56.04 (54.15 to 56.52) | 1,171.1 (1,169.9 to 1,175.0) | 88.95 (88.44 to 89.45) | 402.0 (401.7 to 402.1) |
| | Arrow / OTLP | | 0.79 | 0.94 | 1.01 | 1.38 | 1.00 |
| `l1` | OTLP gzip | 5,090,582 | 127,357,940 (127,357,807 to 127,358,244) | 13.12 (13.05 to 13.26) | 868.8 (867.9 to 878.3) | 10.58 (10.16 to 10.71) | 51.1 (51.1 to 51.2) |
| `l1` | Arrow | 5,090,582 | 104,137,183 (104,134,973 to 104,153,896) | 15.22 (15.21 to 15.68) | 843.4 (838.2 to 908.3) | 16.42 (16.35 to 16.83) | 52.1 (52.1 to 52.2) |
| | Arrow / OTLP | | 0.82 | 1.16 | 0.97 | 1.55 | 1.02 |
| `m1` | OTLP gzip | 14,799,767 | 181,525,508 (181,524,139 to 181,526,792) | 32.50 (32.39 to 33.25) | 802.2 (785.7 to 823.6) | 34.64 (34.46 to 34.97) | 241.2 (241.1 to 241.2) |
| `m1` | Arrow | 14,799,767 | 118,958,557 (118,955,218 to 118,960,876) | 42.34 (42.24 to 42.43) | 869.6 (857.4 to 872.7) | 46.61 (45.96 to 47.10) | 241.9 (241.9 to 242.0) |
| | Arrow / OTLP | | 0.66 | 1.30 | 1.08 | 1.35 | 1.00 |

Items are what the server stored: spans, log records and metric points.

| Data set | Server CPU s settling, OTLP / Arrow | Drain after the last send, s, OTLP / Arrow | Volume after settling, bytes, OTLP / Arrow |
|---|---|---|---|
| `d1` | 0.51 / 0.50 | 0.4 / 1.3 | 87,939,552 / 88,607,384 |
| `d2` | 0.84 / 0.92 | 0.6 / 1.7 | 432,165,066 / 433,853,656 |
| `l1` | 1.80 / 2.85 | 0.3 / 1.3 | 174,611,124 / 176,685,105 |
| `m1` | 0.82 / 1.03 | 0.4 / 1.1 | 59,238,148 / 59,315,558 |

Medians of the three runs; the volume is the median run's `du` while the server
ran, so it holds the log not yet folded into parts, and the three runs of a door
differ by up to 0.2%. The Arrow volume is larger in every data set, by 77,410
to 2,073,981 bytes (0.1% to 1.2%); not looked into.

**`d2` with zstd on the OTLP exporter** (three runs, `--otlp-compression zstd`,
same rate): wire 457,695,011 bytes (457,693,448 to 457,703,125), server CPU
60.01 s (59.45 to 60.21), peak memory 1,151.2 MiB, Collector CPU 59.66 s
(58.73 to 60.11), wall 400.8 s. Against OTLP with gzip: 3.5% fewer bytes, server
CPU 0.4% more (inside the range of the gzip runs), Collector CPU 7.2% less.
Arrow sends 18.6% fewer bytes than OTLP with zstd (0.81 of them) and 21.5% fewer
than with gzip. Only `d2` was run with zstd.

**What the numbers say.**

- Bytes: Arrow sent 6% of the OTLP bytes on `d1` (80.3 MB against 1,410.7 MB:
  Arrow keeps string dictionaries across the batches of a stream, gzip sees one
  request at a time; the cause was not isolated), 66% on `m1`, 79% on `d2`, 82% on `l1`. The saving is
  large only where text repeats across requests; on short logs and small spans
  gzip already does most of it.
- Server CPU: the expectation was that Arrow costs more at the receiver. It did
  on `m1` (1.30 times) and `l1` (1.16 times), was 6% lower on `d2` (a small
  difference, but the ranges do not overlap: 54.15 to 56.52 s against 58.54 to
  61.84 s) and 33% lower on `d1`, where the OTLP door spends its
  time inflating 1.41 GB of gzip. Counting the settling CPU the ratios are 0.67,
  0.94, 1.21 and 1.30.
- Server peak memory: 1.37 times on `d1` (1,401.5 against 1,019.6 MiB; the
  three Arrow runs were 1,328 to 1,435 MiB; the cause was not looked into), and within 8% on the other three.
- Collector CPU: Arrow cost the sender more on `d2`, `l1` and `m1` (1.38, 1.55
  and 1.35 times) and half as much on `d1` (0.49: gzip of 8 GB of text costs
  more than Arrow encoding).
- Time to drain after the last send was 1.1 to 1.7 s on Arrow and 0.3 to 0.6 s
  on OTLP; both are small beside the rate-limited send.

**Unthrottled pilot, not kept as files.** Before the rates were fixed, `l1` was
run without a rate limit, three runs per door with the final configuration. The
OTLP door was refused ten times in every run with `Unavailable` ("536870647
bytes are buffered, the limit is 536870912", the server's in-flight byte limit),
and the exporter waited out its back-off, so the runs took 16.7, 19.1 and
21.7 s against 11.5 to 11.7 s for Arrow, which was not refused; everything was
stored in all six. Server CPU for the load was 10.25 to 12.30 s (OTLP) and
11.05 to 11.08 s (Arrow). That measures back-pressure and the exporters'
back-off, not the doors, so the results above use a fixed rate.

**Runs not counted.** (1) Two smoke runs and some manual runs while the
Collector configuration was fixed. (2) A first `l1` attempt without a rate
limit and with the Collector's default queue: 4,698,582 of 5,090,582 items were
stored and nothing changed for 180 s (the Collector's full queue is the likely
place the rest went; not confirmed); it was stopped after its first runs. (3) The `otelarrow` exporter with the queue size set to
1,000 sent 30,000 spans in 44 s against under one second with the default queue
size and a blocking queue; the size was removed from both configurations. No run
of the final configuration was left out.

**Weaknesses.**

- One machine, a Docker virtual machine; three runs per cell. The runs of a cell
  are close to each other (CPU within 4% of the median), but a different
  machine or Collector version will give different CPU figures.
- Nothing else was running in Docker during any counted run (`docker stats`
  before each run is in the `-machine.txt` file next to each result, and lists
  only the run's own containers). Three other containers (an idle application
  server, its database and its helper, each under 2% CPU) were present when the
  work began and were gone before the first counted run. The host itself was
  not idle, which cannot be seen from the containers.
- The rates are chosen, and CPU a second depends on them (an idle gap is not
  free). They were set under what both doors can take, so CPU seconds for the
  whole load are comparable; they are not the doors' limits.
- The Collector had 4 CPUs and 6 GB and was not a limit. The `otelarrow`
  exporter batches on its own as well as behind the `batch` processor ("double
  batching" in the Collector's log); that is its default and is in the
  configuration a user would have, but it means the Arrow side has two batching
  steps and the OTLP side one.
- Wire bytes include protocol framing and are one machine's HTTP/2 behaviour.
  Server peak memory is the container's peak since it started (it includes
  start-up). The Arrow door was measured with the Collector's own encoder, as
  the comparison script does; another sender would give other byte counts.
- The data are synthetic. Text repeated across requests is what makes `d1`
  small on the wire, and how much repeats in real agent traces varies.
- Compaction CPU is measured apart (the second table) and not in the first
  table's server CPU; in the first table it runs concurrently with the load.

**Reproducing.**

```sh
BENCH_CORPUS_DIR=<corpus> scripts/bench-doors.sh --dataset d1 --runs 3 --rate 600 --out docs/benchmarks/server
BENCH_CORPUS_DIR=<corpus> scripts/bench-doors.sh --dataset d2 --runs 3 --rate 25000 --out docs/benchmarks/server
scripts/bench-doors.sh --dataset l1 --runs 3 --rate 100000 --out docs/benchmarks/server
scripts/bench-doors.sh --dataset m1 --runs 3 --rate 60000 --out docs/benchmarks/server
BENCH_CORPUS_DIR=<corpus> scripts/bench-doors.sh --dataset d2 --runs 3 --rate 25000 --doors otlp --otlp-compression zstd --out docs/benchmarks/server
```

### Comparison with GreptimeDB and OpenObserve

On 2026-12-30 release 0.1.0 was measured beside GreptimeDB 1.3.3 and OpenObserve 1.3.0,
on the data of `d1`, `d2`, `l1` and `m1`, one signal at a time and twice. This was done
with a harness of its own, `experiments/expG`, which also asks this database in SQL.
What a reader decides by, and where this database is behind, is in the
[README](../../README.md#compared-with-greptimedb-and-openobserve); every table is in
[RESULTS.md](../../experiments/expG/results/RESULTS.md) and the method in
[SPEC.md](../../experiments/expG/SPEC.md). Its figures and those above are not
comparable: the client, the number of requests, and what is counted as memory and as
disk differ.

# Experiment D result: ClickHouse baseline for logs (dataset l1)

Two runs on 2026-12-02, each from fresh volumes, with `official-l1.sh`
(`run1` and `run2`; the headline is `run2`). Docker Desktop 29.9.3 on an Apple
M4 Pro (14 CPUs, 16 GB in the VM), linux/arm64. ClickHouse
`26.11.7.10` (`sha256:307d2af270723594bc712088f1dc752c57701966d3d161e3ef64816db9b7ea3e`,
container limited to 2 CPUs and 4 GB) loaded through `otelcol-contrib`
`0.166.0` (`sha256:3e18fe04181de50bdd72e23ad4a4d6214b54351e63d496f1c58127cc4541ad7f`,
not limited), with the exporter's own `otel_logs` table, unchanged. Method and
every choice: [SPEC.md](../SPEC.md). Raw files: `run1/`, `run2/` (and
`smoke-20000-service-logs/`, the 20,000-log run that checked the pipeline).
`docker ps` showed no other container before either run
(`run*/docker-ps-before.txt`).

## Where ClickHouse is ahead, and where it is not

Ahead:

- **Stored bytes.** 20.6 bytes a record for the active parts of `otel_logs`,
  indexes included, against 33.5 for the server's log parts: ClickHouse is
  1.6 times smaller. It is also 0.9 times the zstd level 3 reference
  (22.9 bytes a record for the whole request stream), that is, 10% smaller
  than the compressed input.
- **Ingest rate over the load.** 218,083 records a second against 173,248
  (see below: the two numbers measure different paths).

Behind the server:

- **All seven queries at the median.** ClickHouse 2.4 to 20.3 ms, the server
  0.45 to 9.7 ms. The ratio is 5.2 times for the newest 100, 6.1 for one
  service, 2.9 for severity, 1.2 for one trace, 1.9 for a word, 2.1 for a
  phrase, 4.3 for the tenth page.
- **CPU.** ClickHouse used 24.8 CPU-seconds for the load (4.90 per million
  records) and the Collector 13.5 more; the server used 10.74 for the whole
  load (2.12 per million log records, spans included in both).
- **Peak memory during the load.** 2,214 MiB against 889 MiB.
- **Work after the load.** ClickHouse spent 9.6 CPU-seconds on background
  merges before it went idle and 4.1 on `OPTIMIZE FINAL`; the server's
  compaction cost 2.90.

## Headline table

Server: `docs/benchmarks/server/20261202T131827Z-4d067b2d4f-l1-small.md`
(commit `4d067b2d4f`, same machine, same day, not interleaved). ClickHouse:
`run2`, `run1` in brackets. Same data: 5,060,388 log records, 697.6 MB of
OTLP requests before compression, 0 rejected on both sides.

| | ClickHouse run 2 (run 1) | Server | zstd reference |
|---|---|---|---|
| Records a second over the load | 218,083 (221,403) | 173,248 | |
| Wall time of the load | 23.20 s (22.86 s) | 29.209 s | |
| Generator's own time | 19.86 s (19.66 s) | not recorded separately | |
| Container CPU for the load, user + system | 24.80 s (24.43 s) | 10.74 s | |
| Container CPU per million log records | 4.90 s (4.83 s) | 2.12 s | |
| CPU of the Collector, not in the line above | 13.48 s (13.38 s) | none in the path | |
| Background work after the load | 9.55 s merges + 4.08 s OPTIMIZE FINAL | 2.90 s compaction | |
| Peak memory during the load | 2,214 MiB (2,154) | 889.0 MiB | |
| Peak memory since the restart, after the queries | 1,285 MiB (1,263) | 65.5 MiB | |
| Stored bytes of the log parts | 104,413,943 (104,434,196) | 169,485,452 | 115.7 MB |
| Bytes per record | 20.63 (20.64) | 33.5 | 22.9 |
| Parts | 2 (2) | 99 | |
| Bytes per record before OPTIMIZE FINAL | 21.29 in 9 parts (21.29 in 7) | | |
| p50 / p99 ms, newest 100 | 2.378 / 2.961 (2.369 / 3.033) | 0.454 / 0.615 | |
| p50 / p99 ms, newest 100 of one service | 2.769 / 3.419 (2.676 / 3.121) | 0.452 / 0.584 | |
| p50 / p99 ms, severity >= 17 | 4.752 / 5.312 (5.524 / 6.980) | 1.638 / 1.824 | |
| p50 / p99 ms, one trace | 4.652 / 13.682 (4.713 / 16.297) | 4.026 / 5.536 | |
| p50 / p99 ms, a word (`get`) | 18.439 / 51.298 (18.441 / 51.229) | 9.701 / 10.12 | |
| p50 / p99 ms, a phrase (`mistral large`) | 20.334 / 56.852 (19.617 / 60.267) | 9.658 / 10.4 | |
| p50 / p99 ms, tenth page of 100 | 5.040 / 21.124 (5.537 / 11.724) | 1.183 / 1.574 | |

Which form is the headline of each query, and why (details in the next
tables): kinds 1 to 3, the form ordered by the table's sort key prefix,
because it was faster in both runs with identical rows; 4, the only form;
5 and 6, the form that uses the table's full-text index and answers by
token (the naive `ILIKE` form is in the next table); 7, the keyset form,
because its median was lower in both runs (but see the note on ties).

How much the two runs differ: load wall time 1.5%, records a second 1.5%,
container CPU 1.5%, stored bytes 0.02%, peak memory 2.8%. Query medians
differ by up to 1.4 ms (the plain-order service form, 4.57 and 3.19 ms; the
plain newest-100 form 2.66 and 3.33 ms), and by up to 15% for the headline
forms (severity 5.52 and 4.75 ms; tenth page 5.54 and 5.04 ms). p99 of the word,
phrase and tenth-page queries is bimodal in ClickHouse (a fraction of requests
take 2.5 to 3 times the median) and moves more between runs.

What each number includes:

- Server rate and wall time: generator to server directly, spans and logs
  together (30,194 spans share the wall time). ClickHouse: generator to
  Collector (batching in the exporter) to ClickHouse, until both tables hold
  every record and span; from the start of the generator container (about 1 s
  before its first request) to the last poll, 1 s resolution. The logs alone
  were complete 0.5 s earlier.
- Server CPU: the server container. ClickHouse CPU: the ClickHouse container.
  The Collector's CPU is shown beside it and is not in the server's path.
- Peak memory: `memory.peak` of the container cgroup for both, which counts
  page cache.
- Stored bytes: server `log_bytes` (parts of the logs); ClickHouse
  `system.parts.bytes_on_disk` of the active parts of `otel_logs`, which
  includes the eight full-text indexes (44.5 MB, 8.8 bytes a record) and
  marks. Data columns alone: 59.7 MB (11.8 bytes a record). Whole data
  directory of the container, for reference: 498 MB (98.4 bytes a record),
  because it also holds inactive parts not yet removed after the merges, the
  traces table (2.5 MB) and ClickHouse's own `system.*` log tables; the table
  directory alone was 489 MB for the same reason. `du` is not a storage
  figure for this system; the active parts are.

## Count comparisons (run 2; run 1 identical)

`counts.tsv`: the query's own predicate under `count()`, against the
generator's summary.

| What | Generator | ClickHouse | |
|---|---|---|---|
| All records | 5,060,388 | 5,060,388 | equal |
| Records inside the query time range | 5,060,388 | 5,060,388 | equal |
| `ServiceName = 'sales-copilot'` | 6,640 | 6,640 | equal |
| `SeverityNumber >= 17` (`error_records`) | 203,641 | 203,641 | equal |
| `SeverityText = 'ERROR'` | 203,641 | 203,641 | equal |
| `TraceId != ''` (`with_trace_id`) | 60,388 | 60,388 | equal |
| Trace `e0cb9be7...` | 4 | 4 | equal |
| Trace `1f5800d2...` | 248 | 248 | equal |
| Trace `09a75512...` | 6 | 6 | equal |
| Trace `0205d7fe...` | 102 | 102 | equal |
| Trace `1fb58cfa...` | 224 | 224 | equal |
| Word `get`: `hasToken(lower(Body), 'get')` | 2,596 | 2,596 | equal |
| Word `get`: `hasAllTokens(lower(Body), 'get')` | 2,596 | 2,596 | equal |
| Word `get`: `Body ILIKE '%get%'` | 2,596 | 2,596 | equal |
| Phrase `mistral large`: `hasPhrase(lower(Body), ...)` | 1,722 | 1,722 | equal |
| Phrase: `hasAllTokens` and `match` (adjacent, any separator) | 1,722 | 1,722 | equal |
| Phrase: `hasAllTokens` and `position(Body, 'mistral large')` (one space) | 1,722 | 0 | different |
| Phrase: `Body ILIKE '%mistral large%'` | 1,722 | 0 | different |

The differences are explained by the data: the generator's phrase counts two
words next to each other "whatever non-alphanumeric characters separate them",
and in this data the two words of `mistral large` are separated by a hyphen,
not a space (`mistral-large-latest` is a model name in the generator, `bench/tracegen/gen.go`). A substring search for the phrase
with a space finds nothing. The `ILIKE` form therefore returns 0 results in
every one of the 200 requests (the table below shows 0 results and 0 bytes).
`hasPhrase` and the token-plus-`match` form follow the generator's rule and
agree with it. The word is a whole token everywhere it occurs here, so the
substring form and the token form return the same set (checked on the 100
returned rows as well: `forms-compared.tsv`); on other data `ILIKE '%get%'`
would also match `target` or `gets`. ClickHouse's `splitByNonAlpha` splits on
non-alphanumeric ASCII characters and `lower()` folds ASCII case, which is the
generator's rule for this data (bodies hold only lowercase letters, digits,
spaces and `/ - .`).

## Queries: every form that was timed

200 requests per form after 20 warm-up, one at a time, on the restarted
ClickHouse, HTTP, `SELECT *`, `LIMIT 100`, whole range. Rows received are
summed over the 200 requests (20,000 = 100 a request). `run2`; `run1` is in
`run1/queries.jsonl` and moves as described above.

| Form | p50 ms | p95 ms | p99 ms | max ms | Rows | Bytes |
|---|---|---|---|---|---|---|
| 1 newest, `ORDER BY Timestamp DESC` | 3.328 | 3.667 | 3.957 | 4.004 | 20000 | 10944400 |
| **1 newest, `ORDER BY toStartOfFiveMinutes(Timestamp) DESC, Timestamp DESC`** | 2.378 | 2.659 | 2.961 | 3.097 | 20000 | 10944400 |
| 2 service, plain order | 3.192 | 4.269 | 4.549 | 4.701 | 20000 | 10944400 |
| **2 service, sort-key order** | 2.769 | 3.175 | 3.419 | 3.663 | 20000 | 10944400 |
| 3 severity, plain order | 5.467 | 5.944 | 6.315 | 6.359 | 20000 | 11305600 |
| **3 severity, sort-key order** | 4.752 | 5.114 | 5.312 | 5.690 | 20000 | 11305600 |
| **4 one trace** (five ids in turn) | 4.652 | 5.486 | 13.682 | 48.713 | 12400 | 6725040 |
| **5 word, `hasToken(lower(Body), 'get')`** | 18.439 | 48.590 | 51.298 | 52.740 | 20000 | 11028800 |
| 5 word, naive `Body ILIKE '%get%'` | 13.071 | 37.137 | 39.864 | 48.966 | 20000 | 11028800 |
| **6 phrase, `hasPhrase(lower(Body), 'mistral large')`** | 20.334 | 53.350 | 56.852 | 70.624 | 20000 | 11043600 |
| 6 phrase, `hasAllTokens` and `match` | 20.155 | 20.780 | 21.199 | 21.369 | 20000 | 11043600 |
| 6 phrase, naive `Body ILIKE '%mistral large%'` (wrong: 0 rows) | 1.486 | 1.618 | 1.721 | 2.238 | 0 | 0 |
| 7 tenth page, `OFFSET 900`, plain order | 5.366 | 5.817 | 5.974 | 6.079 | 20000 | 11352800 |
| 7 tenth page, `OFFSET 900`, sort-key order | 5.268 | 5.821 | 17.569 | 22.163 | 20000 | 11352800 |
| **7 tenth page, keyset** | 5.040 | 16.766 | 21.124 | 21.759 | 20000 | 11352600 |

Bold: the headline form. Bytes received for the same kinds on the server:
11,033,600 (newest, service), 11,105,600 (severity), 6,768,120 (trace),
11,132,000 (word), 11,155,800 (phrase), 10,852,200 (tenth page); the answers
are the same size to within 3% because both return the whole record. The
word returns 100 rows in 18 ms because `get` occurs in 2,596 records
spread over the whole day: the full-text index keeps 348 of 635 granules, so
ClickHouse still reads the timestamps and rows of about half the table (rows read by the last request, `last_summary` in `queries.jsonl`: 2.8
million for the index form, 0.3 million for the `ILIKE` form; the count varies
from request to request for the top-100 queries). The naive form is faster than the index form
for this word, and the headline uses the index form because it is the form that
answers by token and the one a schema with this index is meant for; the
phrase's naive form is not a candidate because it is wrong here.

Ties. The sort key `Timestamp` is not unique: records of a burst share one
millisecond. At the boundary of page 9 the last row has 896 newer rows and 5
rows with the same timestamp (`page9-ties.tsv`), so the 900th row is one of
five equal ones. Consequences, all measured: `OFFSET 900` run twice returned
different rows (`repeat.tsv`: the order among equal timestamps is not fixed),
the keyset form `Timestamp < T` returns different rows from `OFFSET 900` (it
skips the equal-timestamp rows that fell after row 900 and the page begins one
row later) and also differed between two runs of itself, while the first page
was identical twice. The newest-100 forms returned identical rows to each
other. Whether the server's order within equal timestamps is fixed was not tested here. A SQL page that is exact
needs a unique tie-breaker in the key and in the filter; none was added, so
the ClickHouse figures are for the common forms.

## What this comparison does and does not show

- The Collector is in ClickHouse's ingest path and not in the server's. The
  server was fed directly by the generator. The ingest rate, the wall time
  and the CPU are not like for like: the ClickHouse figures are a
  generator-to-Collector-to-ClickHouse pipeline in which the Collector
  decompresses gzip, converts and batches the records, and uses 13.5 CPU-seconds
  that are not in ClickHouse's 24.8. The Collector was not limited, the
  server and ClickHouse were limited to 2 CPUs. The generator took 19.9 s on
  its own in the ClickHouse run (it is blocked by the pipeline, so this is a
  ceiling on what it could send, not the cost of sending); the server run's
  generator time is not recorded separately.
- The schema is the exporter's, as shipped in this version: sorted by
  `(toStartOfFiveMinutes(Timestamp), ServiceName, Timestamp)`, partitioned by
  day, eight full-text indexes (the body, the trace id, and the keys and values
  of three attribute maps), every column `ZSTD(3)`. A schema tuned for these
  seven queries would do better on query time and on storage. The obvious
  tunings: sort by `(Timestamp)` or `(ServiceName, Timestamp)` so that the
  newest-first queries read in order and stop (the exporter's own key is a
  five-minute bucket first); drop the six attribute-map indexes and the trace
  id index when they are not searched (44.5 MB of the 104.4 MB is index; the
  body index is 30.7 MB of it); a projection ordered by severity for kind 3 or
  a per-trace lookup structure; a phrase index with token positions
  (`support_phrase_search`, experimental in this version and off); a smaller
  `index_granularity`; a unique tie-breaker column for exact paging. The
  full-text index is enabled by default in this version (the exporter
  created it with no setting from us), so the word and phrase queries had one;
  on an older ClickHouse the exporter's body index is a token bloom filter
  with different cost. None of these was applied.
- OPTIMIZE FINAL was run (as experiment A did) before the queries and the
  storage figure; its cost is reported apart. Without it ClickHouse held 9
  parts and 21.29 bytes a record.
- The server's run and ClickHouse's runs are on the same machine on the same
  day but were not interleaved. Docker Desktop's VM and the host may differ
  between runs; the two ClickHouse runs agree to within the percentages above.
- The query client is a Go program using `net/http`, as querybench is; ClickHouse
  returns JSONEachRow and the server a JSON object. The ClickHouse server
  parses and plans SQL on every request; the server's API is a fixed endpoint.
  The tenth page on the server is reached by following nine cursors (the
  timed request is the tenth); on ClickHouse the timed request is the
  OFFSET or keyset query directly.
- ClickHouse was restarted cleanly before the queries; the server's queries
  follow a clean restart and a `kill -9` restart. On this machine and a
  virtualised disk, cold and warm reads were not separable in experiment A
  and are not separated here.
- The word and phrase come from a synthetic body vocabulary; the word `get`
  is spread over half of the granules and the phrase over about one fifth of
  them. A rare word would favour the index; a very common word would not.
- Synthetic logs, one laptop in Docker, one data set, one client at a time. No
  concurrency, no retention, no restart under load.
- ClickHouse held the load in 4 GB with the as-shipped settings, with no
  setting changed, no rejected records and no Collector warnings or errors
  (`collector-metrics-after-load.txt`: 5,060,388 accepted, 5,060,388 sent, 0
  refused, 0 send failures, 0 enqueue failures).

## Files

`run*/load.json` (load, CPU, memory, settle, sizes of directories),
`sizes.jsonl` (before and after OPTIMIZE FINAL), `indices*.jsonl`,
`columns-*.jsonl` (bytes per column and index), `ddl-otel_logs.sql` (the table
as the exporter created it), `counts.tsv`, `forms-compared.tsv`,
`page9-ties.tsv`, `repeat.tsv`, `params.json` and `params-check.txt` (equal to
the server's), `queries.sql` (the exact SQL), `queries.jsonl` (timings),
`explain.txt` (index use), `generator-summary.json`,
`collector-metrics-after-load.txt`, `collector.log`, `versions.txt`.
Table of all forms: `python3 -I ../summarize.py run1 run2`.

# NightsWatchDB

A self-hosted database for OpenTelemetry data, built first for LLM and agent
traces. One binary, written in Rust, storing data on a local disk or an object
store.

> **Status.** A small project with one maintainer. The newest release, 0.1.0, has
> none of the first three points below (the promise about stored data, tokens and
> TLS, the check of the free disk space): they are on the main branch and come
> with the next release.
>
> What holds on the main branch, and what shows it:
>
> - **Stored data stays readable from 0.1.0 on.** A test opens small directories
>   that 0.1.0 wrote ([Compatibility](#compatibility)).
> - **Tokens and TLS** on all three ports, checked with a Collector, `curl` and
>   `psql`. Without credentials the server starts on loopback addresses only,
>   unless it is told to serve everybody.
> - **Too little disk space stops ingest and not the server**, checked on a small
>   disk. If another program fills the disk faster than the server notices, it
>   still ends ([A full disk](#a-full-disk)).
> - **A backup and restore procedure**, whose commands a script runs.
> - The [CI workflow](.github/workflows/ci.yml) runs the tests and end-to-end
>   checks on every push: of these points, of `kill -9`, bucket mode, the entity
>   graph, profiles and renamed names.
>
> What does not hold:
>
> - A `read` token reads everything, prompts included, and its holder may be able
>   to end the server with a SQL statement: SQL runs in the server's process.
> - One writer for a data directory or a bucket, and no second copy of the log:
>   with a bucket too, a lost disk takes what came after the last flush.
> - A backup needs a stopped server.
> - There is no PromQL.
>
> The rest is under [Known limits](#known-limits).

It runs as one process. It takes traces, logs, metrics and profiles over OTLP
gRPC, the first three also over OpenTelemetry Arrow (the Collector's `otelarrow`
exporter), and answers over HTTP: open a trace, list traces, token totals and
full-text search of message text, attach scores and annotations to traces
afterwards, list and search logs, query metrics (last, min, max, avg, sum, count,
increase, rate and quantile over time buckets, grouped by up to three attributes)
with their exemplars, who calls whom, and flame graphs of profiles. A second
listener speaks the PostgreSQL wire protocol, read-only, so `psql`, DBeaver and
Grafana can run SQL over all of it. Parts are merged in the background, and old
data is removed if `--retention` is set. What each checkpoint of the build added,
up to checkpoint 15, is in [docs/CHECKPOINTS.md](docs/CHECKPOINTS.md); the limits
it lists are those of each checkpoint's time.

## Why another database

Agent traces do not look like the traces existing stores were designed for.
Every model call re-sends the system prompt, the tool definitions and the whole
conversation so far. On public agent traces, 92 to 97% of the text in a call is
an exact repeat of an earlier call in the same trace. A span is tens of
kilobytes, a trace is megabytes, and almost all of it is repetition.

NightsWatchDB is built around that shape:

- **A trace's spans are stored next to each other**, in time-windowed immutable
  segments, with a small trace index and a one-row-per-trace summary. Opening a
  trace is one lookup and one contiguous read.
- **Each distinct message is stored once.** Large text is kept out of the span
  rows and split into pieces; spans hold references. Listing and aggregating
  never touch the text.
- **Its own text index, over distinct messages** instead of over spans, so the
  index is small and a phrase is checked once however many spans repeat it.
- **OTLP and OTel-Arrow at the door**, with its own receivers, on one gRPC port. An OTel-Arrow batch is translated at the door into ordinary OTLP requests, so both protocols take the same path to the log.
- **Renamed names found by each other.** A table of the semantic-convention renames is read at query time, so `http.method` and `http.request.method`, or a metric stored under its old name, answer a request that uses the other. Stored data is not rewritten. Details and limits: [docs/CHECKPOINTS.md](docs/CHECKPOINTS.md), checkpoint 12.
- **SQL from any PostgreSQL client.** A read-only endpoint over the wire
  protocol, with the stored data as seven tables.
- **One process and nothing beside it.** No coordinator, queue or second
  database to operate.

## What the experiments measured

Before any engine code, four experiments tested the design on 8 GB of
agent-trace data and on 10 million small spans. Each system ran alone in a
container with 2 CPUs and 4 GB. ClickHouse was loaded through the
OpenTelemetry Collector with the exporter's own schema, unchanged, as the
baseline.

| | NightsWatchDB design | ClickHouse baseline |
|---|---|---|
| 8 GB of agent-trace text, stored | 62 MB text + 4 MB span tables | 496 MB |
| ... with a text index | + 24 MB | + 119 MB index and a second copy of the text |
| Open a trace (10M spans), median | 0.6 ms | 11.5 ms |
| List newest 50 traces for a service | 7.0 ms | 4.9 ms |
| List with a trace-level filter | 8.8 ms | 773 ms |
| Aggregate tokens by model | 86 ms | 272 ms |
| Word search, median | 0.004 to 0.5 ms | 1.2 to 3.0 ms with its text index |

Every query returned identical results on both sides.

**Read these numbers with care.** They come from Docker on a laptop with warm
caches. The NightsWatchDB side was experiment code timed in-process with files
already open; ClickHouse is a complete server parsing SQL. ClickHouse ran the
exporter's schema as shipped, and a schema tuned for this workload would close
much of the list and aggregate gap. The numbers were good enough to commit to
the design, and they are not a product benchmark. Full results, method and
caveats are in [docs/benchmarks](docs/benchmarks/README.md).

## Repository layout

| Path | What it is |
|---|---|
| `crates/` | The database: storage crates, the engine, OTLP decoding, SQL, the server |
| `scripts/` | Test, end-to-end and benchmark scripts |
| `bench/tracegen` | Deterministic generator of agent-shaped OTLP traces, and of logs and metrics beside them; a topology profile and a profiles mode, each with a truth file of what it sent |
| `bench/corpusprep` | Fetches public agent-trajectory datasets used as text |
| `experiments/` | The experiments that tested the design and the comparisons with other stores, with their specs and raw results |
| `docs/DESIGN.md` | The design and the reasoning behind each choice |
| `docs/BACKUP.md` | How to back up a server and restore it |
| `docs/CHECKPOINTS.md` | How it was built, checkpoint by checkpoint, up to checkpoint 15 |
| `docs/benchmarks/` | Measured results |
| `CHANGELOG.md` | What changes from one release to the next, and what an existing deployment notices |

## What the server measures today

At checkpoint 10, on a laptop in Docker with 2 CPUs and 4 GB. Method, caveats
and every number: [docs/benchmarks](docs/benchmarks/README.md). The 10M-span
rows were run twice and show both figures where they differ; the text rows
were run once. The ClickHouse column is the earlier run.

| | NightsWatchDB server | ClickHouse baseline (earlier run) |
|---|---|---|
| 8 GB of agent-trace text, stored with a text index | 88 MB | 496 MB + 119 MB index |
| ... newest 50 traces with an error and one model, median | 0.9 ms | 586 ms |
| ... token totals of chat spans by model, median | 2.3 ms | 420 ms |
| ... search for a word, newest 20 spans, median | 0.3 ms | not measured on this run |
| ... search for a phrase, median | 1.7 ms | not measured on this run |
| 10M spans without text, stored | 431 MB | 469 MB |
| ... open a trace, median | 0.6 to 0.7 ms (two runs; the checkpoint 9 code gave the same on that day, 0.5 earlier) | 11.5 ms |
| ... newest 50 traces of one service, median | 0.8 ms | 4.9 ms |
| ... newest 50 traces with an error and one model, median | 0.8 ms | 773 ms |
| ... token totals of chat spans by model, median | 154 to 155 ms (two runs) | 272 ms |
| ... write 60,000 scores over HTTP | 35,700 a second (the checkpoint 9 code gave 35,700 to 36,100 on that day, 38,900 earlier), 29 bytes each on disk | not measured |
| ... newest 50 traces that have a score (one in ten does), median | 1.5 ms | not measured |
| ... newest 50 traces with a rare score value (one in ten thousand), median | 230 to 237 ms (two runs) | not measured |
| ... SQL, spans and mean length by service over all 10M spans, median | 99 ms | not measured |
| ... SQL, the spans of one trace by `trace_id`, median | 1.9 ms | not measured |
| ... SQL, the newest 50 traces from `traces` ordered by time, median | 161 ms (0.7 ms over HTTP) | not measured |

The list and token queries and their parameters are the same on both sides.
The runs are not: the baseline used the Collector exporter's schema as shipped
and was measured on another day, and the server is measured over HTTP. A
schema tuned for these queries would do much better than the baseline here.
The SQL rows were timed by hand with `psql` (`\timing`, 20 runs after one
discarded, one session per statement, the same 2 CPU and 4 GB limit, 1.5
million metric points loaded beside the spans); the benchmark script has no SQL.

Logs, on 5.06 million generated log records (697.6 MB of OTLP requests, 30,000
spans beside them), the same machine and profile. Two other systems were
measured on the same data, the same machine and the same 2 CPU and 4 GB limit:
ClickHouse, loaded through the Collector's ClickHouse exporter into the table
the exporter creates, and an Iceberg table queried with DuckDB in one process.
Results: [ClickHouse](experiments/expD/results/RESULTS.md) and
[Iceberg](experiments/expD/results/RESULTS-iceberg.md). The logs are synthetic
and repeat more than real ones do.

| | NightsWatchDB server | ClickHouse | Iceberg + DuckDB |
|---|---|---|---|
| Load 5.06 million logs, records a second (the spans share the time) | 173,000 | 218,000, with the Collector in the path | bulk-loaded by a script, not an ingest rate |
| ... peak memory during the load | 889 MiB | 2,214 MiB | not comparable (the script used 7,763 MiB) |
| ... stored, bytes a record | 33.5 (4.12 times smaller than the requests) | 20.63 (11.8 data, 8.8 indexes) | 17.47 (no index) |
| ... the same requests compressed with zstd level 3 as one stream | 22.9 bytes a record (the server's store is 1.46 times larger) | same | same |
| ... newest 100 logs, median | 0.45 ms | 2.38 ms | 5.58 ms |
| ... newest 100 logs of one service, median | 0.45 ms | 2.77 ms | 5.61 ms |
| ... newest 100 errors, median | 1.6 ms | 4.75 ms | 13.5 ms |
| ... the logs of one trace, median | 4.0 ms | 4.65 ms | 35.5 ms |
| ... search for a word, newest 100, median | 9.7 ms | 18.4 ms with its text index, 13.1 ms with a plain `ILIKE` | 374 ms |
| ... search for a phrase, median | 9.7 ms | 20.3 ms | 375 ms |
| ... tenth page of 100, median | 1.2 ms | 5.04 ms | 17.2 ms |

On storage the server is the largest of the three: 33.5 bytes a record against
20.63 for ClickHouse and 17.47 for Iceberg, and 10.6 bytes a record (46%) more
than the requests compressed as one zstd level 3 stream. On queries it has the
lowest median of the three on all seven. The comparison has limits. The
ClickHouse table is the exporter's as shipped, and a tuned one would differ.
ClickHouse was loaded through the Collector, the server directly. The Iceberg
loader and layout are this project's own, because there is no standard OTLP
path into Iceberg. DuckDB was timed in its own process with no network hop,
while the server and ClickHouse were timed over the network. Iceberg has no
index, so a search is a scan that grows with the data. It is one small
synthetic data set. The server's side was measured again at checkpoint 10: 164,667
records a second, 887 MiB at the peak of the load, the same 33.5 bytes a record,
and medians of 0.46, 0.46, 1.6, 3.9, 9.1, 9.3 and 1.2 ms for the seven queries, all within
12% of the figures above (the other systems were not run again).

Metrics, on 14.4 million generated points (10,024 series, 65,619 exemplars,
1,079 MB of OTLP requests: 200 simulated hosts and the GenAI histograms of
20,000 traces, exported every 60 s for 24 hours, cumulative), the same machine
and profile. ClickHouse was loaded through the Collector's ClickHouse exporter
into the tables the exporter creates. All six query kinds returned the same
answers on ClickHouse as a reference computed from the points; its tables keep
times in whole seconds, so 120 of 2,280 cells of the rate query differ from a
reference that uses the true nanosecond times (they equal one that uses whole
seconds). Its exponential-histogram quantile was checked only on a small
separate data set. Results: [ClickHouse](experiments/expF/results/run1/RESULTS.md);
the six queries: [METRICS_QUERIES.md](bench/querybench/METRICS_QUERIES.md). The
metrics are synthetic and neighbouring series repeat their times exactly, which
real data from several SDKs on one host would not.

| | NightsWatchDB server | ClickHouse |
|---|---|---|
| Stored, bytes a point | 2.86 | 7.73 (gauge 8.06, sum 7.50, histogram 45.31) |
| ... the same requests compressed with zstd level 3 as one stream | 6.96 bytes a point | same |
| Load 14.4 million points, points a second | 136,000 (the spans share the time) | 246,000, with the Collector in the path |
| ... list the streams, median | 0.16 ms | 2,400 ms |
| ... list the series of one stream, median | 2.3 ms | 7.5 ms |
| ... last value over one hour at 60 s, median | 6.5 ms | 21 ms |
| ... rate by host over one hour at 60 s, median | 6.0 ms | 23 ms |
| ... 0.99 quantile by model over one hour at 60 s, median | 1.3 ms | 8.6 ms |
| ... exemplars of 5 minutes, median | 0.59 ms | 3.5 ms |

The server's parts are smaller than both: 2.86 bytes a point, 0.37 of ClickHouse's 7.73 and 0.41 of the zstd level 3 stream (6.96), on generated data whose series repeat their times exactly. Its answers to the six queries were checked by the benchmark's own checks and the end-to-end run, not cell by cell against the reference used for ClickHouse. On queries it has the lower median on all six: 3.2 to 6.7 times lower on the five that compare, and the list of the streams is not comparable in kind, because ClickHouse scans every row for it. ClickHouse loaded faster, 246,000 points a second against 136,000, but the two rates are not the same measurement: the server answers a request only after it is in the log and synced, the generator sent one request at a time with the spans sharing the time, and the server used 11% of its two CPUs, so its rate is set by round trips and not by its CPU. The comparison has limits. The ClickHouse tables are the exporter's as shipped, and a tuned schema would differ. ClickHouse was loaded through the Collector, the server directly. It is one run each on generated data, measured separately on the same machine.
The server's side was measured again at checkpoint 10 (two runs): 138,000 points a second, 2.86 bytes a point, and medians of 0.16, 2.4 to 2.8, 6.3, 5.9 to 6.0, 1.3 and 0.58 to 0.60 ms for the six queries, within 5% of the figures above except the series list in one run (the other systems were not run again).

Not measured: Cassandra for logs. The Collector's Cassandra exporter kept
3,004 of 26,008 records in a small test, because its table key has no time and
records without a span id are refused ([results](experiments/expD/results/RESULTS-cassandra-logs.md)).
MongoDB was not measured either: there is no standard OTLP path into it and no
shipped schema for telemetry, so any number would measure a schema invented for
the test, not MongoDB as people run it.

Where it is behind: token totals over many spans run on one thread, a filter
that almost no trace matches reads every trace in the range, opening a very
large trace has a slow tail (55 ms at the 99th percentile), and a load peaks
at about 1 GB of memory. For logs: the store is the largest of the three
systems measured (33.5 bytes a record against 20.63 for ClickHouse and 17.47
for Iceberg, and 1.46 times a plain zstd level 3 stream at 22.9), a log search
takes about 10 ms because it collects every match of a part before taking the
newest 100, and the logs of one trace probe every part in the range. A phrase search on traces has moved between checkpoints without its code
changing: 1.50 ms at checkpoint 6, 1.73 at 7, 1.59 at 8, 1.71 to 1.82 at 9 and
1.66 at 10, and the cause is still not found. At checkpoint 10 the load of 10M
spans ran at 37,100 spans a second against the 40,700 recorded for checkpoint 9;
the checkpoint 9 code run again on the same day gave 37,300, so that is the
machine on the day and not the code. On the same day checkpoint 10 takes 3%
more server CPU for each million spans, not explained. A restart takes
2% to 17% (up to 14 ms) longer than the recorded figures. SQL reads what its filters cannot narrow in
full: the newest 50 traces by SQL take 161 ms against 0.7 ms over HTTP.
For metrics: there is no label index, so a filter or a `by` reads every series
of the stream in the time range, and a query reads the whole 2-hour window of
each part it touches. There is no PromQL, Prometheus API or remote write (metrics are
queried through SQL), and `rate` does not extrapolate, so it is not Prometheus
`rate()`. Summary points are stored and listed, and cannot be queried over
HTTP; SQL reads them. A metrics request larger than
about 5.95 MiB decompressed is refused at the default memory pool, because
decoding costs up to 42 times the request. Open files grow with live parts (3
for a metric part, 8 for a log part, 9 for a span part), so the server raises
its soft file limit to the hard limit at start-up; readers that open files on
demand are left for a later checkpoint. Data that arrives later and more slowly
than the compaction quiet period rewrites its whole 2-hour window each time:
316 bytes rewritten per byte of late data arriving every 90 s, against 1.5 when
it arrives every 30 s. Cumulative increase, rate and quantile look back the
larger of one step and 10 minutes for the previous point.

## Compared with GreptimeDB and OpenObserve

On 2026-12-30 the same generated OTLP requests were loaded into release 0.1.0 of
this database, GreptimeDB 1.3.3 and OpenObserve 1.3.0 (its open source edition), the
newest stable releases of the two on that day. Each store ran alone, as one node held to
2 CPUs and 4 GiB, with its documented single-node defaults except for the
[settings that SPEC.md lists](experiments/expG/SPEC.md#settings). Two of those bear on
the figures most directly: GreptimeDB was told to keep every resource attribute of a
metric as a label, which is more than the queries need (a narrower header exists), and
OpenObserve was kept from merging files during the load. Then each store was started
again and asked the same questions, this database over its HTTP API and the other two in
SQL, and every answer was checked against one computed from the requests (by the store's
own rule where its text search or PromQL follows another one). All of it was done twice.

In the tables `a / b` is the first and the second run:

- **Load** is the time until every request was acknowledged, sent one at a time, so it
  is not an ingest rate. This database syncs its log before it acknowledges and the
  other two by default do not, so a row has them with that sync.
- **CPU** is for the load and the storage work after it. The harness started that work
  sooner in OpenObserve than it starts by itself.
- **Memory** is the peak of the process's own (anonymous) memory, without the file
  cache. The other two size their caches from the limit, so this is what they use when
  given 4 GiB, not the least they need.
- **Disk** is the data directory without write-ahead logs once that work was done. That
  favours GreptimeDB, which keeps log files for reuse: with them its directory has
  1742.2 / 1735.3, 1981.1 / 1979.1, 290.2 / 290.2 and 545.8 / 545.4 MiB for the four
  data sets, in the order of the tables.
- **Query times** are medians.

**Traces with long message text**, 91,419 spans of about 90 KB. By default the other two
have no text index on message columns. The harness had them scan with a regular
expression that follows this database's rule for a word. OpenObserve's own substring
search also finds a word inside longer ones, and it was not timed here. The last two
columns are with their text index turned on and asked through the store's own search
function, so in the searches they differ from the scan in more than the index.
GreptimeDB's index was built after the load, so it is not in the load time, and each of
its searches is six searches, one for each column, joined with `UNION`.

| | NightsWatchDB 0.1.0 | GreptimeDB 1.3.3 | OpenObserve 1.3.0 | GreptimeDB, text index | OpenObserve, text index |
|---|---|---|---|---|---|
| Load, s | 93.15 / 94.36 | 100.93 / 113.72* | 103.68 / 105.51 | 99.01 / 101.80 | 108.74 / 108.82 |
| ... with the log synced | always | 103.85 / 105.77 | 106.72 / 106.38 | not run | not run |
| CPU, s | 24.4 / 24.8 | 32.2 / 38.0* | 51.4 / 53.4 | 65.5 / 68.1 | 139.9 / 140.8 |
| Memory, MiB | 444 / 444 | 947 / 956* | 2313 / 2583 | 1010 / 917 | 3146 / 3567 |
| Disk, MiB | 84.7 / 84.7 | 193.4 / 194.8 | 823.7 / 823.7 | 193.7 / 198.3 | 898.9 / 911.2 |
| Open a trace, ms | 1.7 / 1.7 | 4.8 / 6.1* | 10.1 / 9.7 | 4.8 / 5.0 | 10.1 / 10.6 |
| Newest 50 traces of a service, ms | 0.7 / 0.7 | 10.7 / 14.5* | 5.5 / 5.3 | 11.0 / 11.0 | 5.2 / 5.4 |
| Token totals by model, ms | 3.3 / 3.2 | 11.1 / 14.5* | 6.1 / 5.8 | 11.1 / 11.2 | 6.0 / 6.4 |
| Search for a word, ms | 0.5 / 0.4 | 807.7 / 853.5* | 707.8 / 709.3 | 3083.6 / 3460.2 | 2.8 / 3.2 |
| Search for a phrase, ms | 9.8 / 10.0 | 1066.4 / 1139.0* | 6757.4 / 6735.0 | 4644.5 / 4765.4 | 1482.6 / 1535.8 |
| Search for a rare id, ms | 0.3 / 0.3 | 1058.6 / 1106.3* | 7330.8 / 7352.6 | 195.7 / 207.5 | 4.4 / 4.6 |

\* The host was busier during this run of GreptimeDB; its first figure is the fairer one.
Disk has no mark: it differs by 1.4 MiB between the runs. The load of the traces alone,
repeated later the same day, took 101.85 s (see below).

**Narrow spans**, 10,000,039 of them without message text.

| | NightsWatchDB 0.1.0 | GreptimeDB 1.3.3 | OpenObserve 1.3.0 |
|---|---|---|---|
| Load, s | 268.12 / 247.81 | 134.05 / 154.29* | 202.90 / 198.71 |
| ... with the log synced | always | 221.12 / 221.78 | 213.91 / 212.92 |
| CPU, s | 51.0 / 48.1 | 144.1 / 164.9* | 243.1 / 241.3 |
| Memory, MiB | 510 / 519 | 1037 / 1151* | 1168 / 1116 |
| Disk, MiB | 413.3 / 413.3 | 445.0 / 445.0 | 891.0 / 891.0 |
| Open a trace, ms | 0.6 / 0.6 | 7.1 / 8.1* | 10.5 / 10.5 |
| Newest 50 traces of a service, ms | 0.5 / 0.5 | 38.8 / 44.0* | 8.4 / 8.5 |
| Newest 50 traces with an error and one model, ms | 1.1 / 1.2 | 230.2 / 262.3* | 158.7 / 153.9 |
| Token totals by model, ms | 277.0 / 290.6 | 319.8 / 340.7* | 100.9 / 99.9 |

\* The host was busier during this run of GreptimeDB; its first figure is the fairer one.
Disk has no mark: it is the same in both runs.

**Logs**, 5,060,388 records. All three have a text index on log bodies by default.

| | NightsWatchDB 0.1.0 | GreptimeDB 1.3.3 | OpenObserve 1.3.0 |
|---|---|---|---|
| Load, s | 32.29 / 32.79 | 22.78 / 23.98* | 16.90 / 16.89 |
| ... with the log synced | always | 23.06 / 23.34 | 17.94 / 17.98 |
| CPU, s | 12.8 / 12.9 | 35.1 / 36.8* | 32.1 / 29.3 |
| Memory, MiB | 429 / 432 | 1258 / 1239* | 770 / 817 |
| Disk, MiB | 163.7 / 163.7 | 96.1 / 96.1 | 112.9 / 112.8 |
| Newest 100, ms | 0.5 / 0.5 | 9.8 / 11.8* | 0.5 / 0.6 from its result cache, 2.9 / 3.0 without |
| Newest 100 of a service, ms | 5.8 / 5.7 | 4.5 / 5.2* | 4.6 / 4.6 |
| Newest 100 errors, ms | 1.6 / 1.6 | 30.3 / 35.1* | 0.6 / 0.5 from its result cache, 3.9 / 3.9 without |
| Search for a word, ms | 8.9 / 8.9 | 18.3 / 19.5* | 5.5 / 5.7 |
| Search for a phrase, ms | 13.5 / 13.6 | 253.9 / 253.4* | 12.2 / 12.3 |
| Search for a rare id, ms | 1.9 / 1.9 | 13.7 / 15.7* | 7.5 / 7.8 |

\* The host was busier during this run of GreptimeDB; its first figure is the fairer one.
Disk has no mark: it is the same in both runs.

**Metrics**, 14,434,560 points. The PromQL rows ask the same question through the
other two's Prometheus-compatible API. A PromQL rate follows a slightly different rule.

| | NightsWatchDB 0.1.0 | GreptimeDB 1.3.3 | OpenObserve 1.3.0 |
|---|---|---|---|
| Load, s | 97.39 / 98.71 | 47.41 / 46.80 | 32.01 / 31.86 |
| ... with the log synced | always | 48.42 / 49.11 | no setting found |
| CPU, s | 27.2 / 27.7 | 50.8 / 50.4 | 52.7 / 54.3* |
| Memory, MiB | 416 / 406 | 743 / 688 | 1398 / 1293 |
| Disk, MiB | 39.6 / 39.6 | 95.7 / 95.3 | 225.4 / 225.4 |
| Series of a metric, ms | 2.3 / 2.3 | 0.9 / 0.9 | 2.9 / 3.8* |
| Last value over an hour, ms | 5.8 / 5.8 | 42.9 / 43.8 | 27.5 / 32.1* |
| ... in PromQL | has no PromQL | 8.8 / 8.8 | 3.7 / 4.6* |
| Rate by host over an hour, ms | 7.1 / 7.5 | 9.8 / 10.7 | 8.1 / 9.7* |
| ... in PromQL | has no PromQL | 10.1 / 9.9 | 2.0 / 2.8* |
| 0.99 quantile by model over an hour, ms | 0.9 / 1.0 | 7.0 / 6.8 | 8.6 / 10.1* |
| ... in PromQL | has no PromQL | 5.6 / 5.9 | 1.4 / 2.1* |

\* The host was busier while OpenObserve settled after the load and answered the queries
the second time; its first figure is the fairer one.

### Where this database is behind or does not answer

- **Loading narrow spans, logs and metrics** takes the longest of the three: 268.12 /
  247.81 s for the spans, where GreptimeDB takes 134.05 / 154.29\*, and 32.29 / 32.79 s
  for the logs and 97.39 / 98.71 s for the metrics, where OpenObserve takes 16.90 /
  16.89 and 32.01 / 31.86. The sync of the log explains a part of it for the spans:
  with their logs synced too the other two take 221.12 / 221.78 and 213.91 / 212.92 s
  there. For logs, and for metrics in GreptimeDB, it adds at most a few seconds to their
  load; for OpenObserve's metrics there is no such run.
- **Counting all metric points**, which the harness asks once after the load and once
  after the restart, takes 3.2 / 3.2 s and 2.22 / 2.23 s, against 0.4 / 0.3 and 0.34 /
  0.34 s in GreptimeDB and 0.6 / 0.4 and 0.2 / 0.24\* s in OpenObserve.
- **Logs take more disk** than in both others: 163.7 / 163.7 MiB against 96.1 / 96.1 in
  GreptimeDB and 112.9 / 112.8 in OpenObserve.
- **On most of these questions SQL is far slower than the HTTP API**, and slower than
  the SQL of the other two. A search of message text takes 43 to 47 seconds, because
  SQL does not use the word index and reads every message. Every logs query takes about
  4 seconds, and the metrics queries take 62.1 to 343.1 ms. Opening the largest trace in
  SQL ends with an error: it needs more than the limit of 64 MiB of state.

  | Median ms | HTTP API | SQL | GreptimeDB, SQL | OpenObserve, SQL |
  |---|---|---|---|---|
  | Message text: a word | 0.5 / 0.4 | 42871.8 / 43276.7 | 807.7 / 853.5* | 707.8 / 709.3 |
  | Message text: a phrase | 9.8 / 10.0 | 43865.3 / 44241.1 | 1066.4 / 1139.0* | 6757.4 / 6735.0 |
  | Message text: a rare id | 0.3 / 0.3 | 46887.1 / 46314.5 | 1058.6 / 1106.3* | 7330.8 / 7352.6 |
  | Traces with long text: open one, the largest among them | 1.7 / 1.7 | no answer | 4.8 / 6.1* | 10.1 / 9.7 |
  | Narrow spans: newest 50 traces of a service | 0.5 / 0.5 | 176.4 / 173.8 | 38.8 / 44.0* | 8.4 / 8.5 |
  | Narrow spans: token totals by model | 277.0 / 290.6 | 102.2 / 95.2 | 319.8 / 340.7* | 100.9 / 99.9 |
  | Logs: newest 100 | 0.5 / 0.5 | 3920.1 / 3860.1 | 9.8 / 11.8* | 0.5 / 0.6 from its result cache, 2.9 / 3.0 without |
  | Logs: a word | 8.9 / 8.9 | 4035.8 / 4085.8 | 18.3 / 19.5* | 5.5 / 5.7 |
  | Metrics: last value over an hour | 5.8 / 5.8 | 325.5 / 318.4 | 42.9 / 43.8 | 27.5 / 32.1* |
  | Metrics: rate by host over an hour | 7.1 / 7.5 | 324.5 / 343.1 | 9.8 / 10.7 | 8.1 / 9.7* |

- **Token totals over many spans**: 277.0 / 290.6 ms for the ten million narrow spans,
  against 100.9 / 99.9 in OpenObserve.
- **Some queries of logs**: OpenObserve finds a word in 5.5 / 5.7 ms and a phrase in
  12.2 / 12.3, this database in 8.9 / 8.9 and 13.5 / 13.6. Both others list the newest
  records of a service faster. OpenObserve repeats the newest 100 errors from its result
  cache in 0.6 / 0.5, where this database takes 1.6 / 1.6.
- **The greatest times of logs queries**: a word takes up to 31.8 / 31.2 ms and a phrase
  up to 22.3 / 22.3, against 10.3 / 10.3 and 14.4 / 14.5 in OpenObserve and 200.5 /
  214.8\* and 269.5 / 272.9\* in GreptimeDB. The newest records of a service take up to
  18.2 / 18.5, against 10.7 / 12.8\* in GreptimeDB and 7.0 / 6.6 in OpenObserve, and the
  logs of one trace up to 5.3 / 5.2, against 4.0 / 5.1\* and 4.8 / 4.7.
- **Some queries of metrics**: GreptimeDB lists the series of a metric in 0.9 / 0.9 ms,
  this database in 2.3 / 2.3. OpenObserve answers the last value and the rate faster
  through PromQL (3.7 / 4.6\* and 2.0 / 2.8\* ms) than this database through its API
  (5.8 / 5.8 and 7.1 / 7.5).
- **The largest trace**: the slowest of the 50 traces that were opened took 161.3 /
  166.4 ms, against 38.9 / 58.5\* in GreptimeDB and 422.4 / 400.9 in OpenObserve.
- **What no number shows**: this database has no PromQL, no clustering, no dashboards,
  no alerting and no users. Each of these is in at least one of the other two. Release
  0.1.0 has no authentication either.

**Read these numbers with care.** They come from one laptop (arm64) inside Docker's
Linux virtual machine, with 2 CPUs and 4 GiB for each store, generated data, one node and
one request at a time. They compare defaults for one workload and are not a ranking. Only
release 0.1.0 of this database was measured, not the current tree.

- The client ran on the same machine without a limit and is most of the load time of the
  traces: the same requests into a sink that only acknowledges take 75.20 s over HTTP,
  which GreptimeDB got, and 75.93 s over gRPC, which this database and OpenObserve got.
- Queries ran with a warm file cache, which the 4 GiB do not bound.
- Some differences are of design and not of speed at the same work. This database always
  builds a word index over message text, and it keeps a row for each trace and lists
  traces from it. The SQL that the other two were sent finds traces among the spans.
  Their own trace interfaces were not used, nor the stream of trace times that
  OpenObserve keeps, so the rows that list or open traces say nothing
  about those.
- The default text index of GreptimeDB is a Bloom filter for each 10,240 rows. With spans
  of about 90 KB one filter covers most of a file, so it helps only for a rare word. The
  finer filters (`granularity`) and the other index backend (`tantivy`) that its
  documentation offers were not tried and could change its figures.
- Most runs were on battery power. The host was busier while GreptimeDB's default sets
  of traces, narrow spans and logs ran the second time, and while OpenObserve settled
  and answered the queries of metrics the second time: these are the figures with \*.
  GreptimeDB's load of the traces, repeated alone later the same day on mains power,
  with a load average of 2.6 at its start, took 101.85 s. That repeat is not in the
  tables; [its files](experiments/expG/results/repeat/greptimedb-traces-default) are
  kept.

All tables, with the least and the greatest query times, are in
[RESULTS.md](experiments/expG/results/RESULTS.md); the method, every setting, the state of
the machine and the sources for what is said here about the other two are in
[SPEC.md](experiments/expG/SPEC.md).

## Installing

Releases, from 0.1.0 on, come as binaries and as a container image.

**Binaries** are on the
[releases page](https://github.com/eKuG/NightsWatchDB/releases) for Linux
x86_64 (`x86_64-unknown-linux-gnu`), Linux arm64 (`aarch64-unknown-linux-gnu`)
and macOS on Apple silicon (`aarch64-apple-darwin`). The Linux binaries are
built on Ubuntu 22.04 and need glibc 2.35 or newer.

```sh
base=https://github.com/eKuG/NightsWatchDB/releases/download/v0.1.0
name=nightswatchdb-0.1.0-x86_64-unknown-linux-gnu   # or the one for your system
curl -fLO "$base/$name.tar.gz" -fLO "$base/SHA256SUMS"
sha256sum -c --ignore-missing SHA256SUMS            # macOS: shasum -a 256 -c --ignore-missing SHA256SUMS
tar -xzf "$name.tar.gz"
"./$name/nightswatchdb" --data-dir ./data
```

The macOS binary is not notarised. If a browser downloaded it and macOS refuses
to start it, run `xattr -d com.apple.quarantine` on the file.

**The image** is for `linux/amd64` and `linux/arm64`:

```sh
docker run -d --name nwdb \
  -e NWDB_NO_AUTH=1 \
  -v nwdb-data:/var/lib/nightswatchdb \
  -p 127.0.0.1:4317:4317 -p 127.0.0.1:4320:4320 -p 127.0.0.1:4322:4322 \
  ghcr.io/ekug/nightswatchdb:0.1.0
```

4317 takes OTLP, 4320 is the HTTP API and 4322 is SQL. The data is in the
volume. 0.1.0 has no tokens and no TLS and does not look at `NWDB_NO_AUTH`. An
image built from this tree does not start without it or credentials (see
[Tokens and TLS](#tokens-and-tls)).

**From source**, see below.

## Running it

Open, for this machine only:

```sh
docker build -t nightswatchdb .
docker run -d --name nwdb \
  -e NWDB_NO_AUTH=1 \
  -v nwdb-data:/var/lib/nightswatchdb \
  -p 127.0.0.1:4317:4317 -p 127.0.0.1:4320:4320 -p 127.0.0.1:4322:4322 \
  nightswatchdb
```

`NWDB_NO_AUTH=1` lets the server serve everybody who can reach its ports, and
`-p 127.0.0.1:...` makes that this machine. Other containers on the same Docker
network reach the three ports directly, whatever `-p` says. The server in the
container cannot see how its ports are published, so without the variable and
without credentials it does not start. The binary listens on `127.0.0.1` by
default and needs neither. For other machines, see
[Tokens and TLS](#tokens-and-tls).

Send traces, logs, metrics and profiles to `127.0.0.1:4317` with any OTLP gRPC exporter (all four go to the same port), then:

```sh
curl 'http://127.0.0.1:4320/api/v1/traces?limit=10'
curl  http://127.0.0.1:4320/api/v1/traces/<trace id>
curl  http://127.0.0.1:4320/api/v1/tokens
curl 'http://127.0.0.1:4320/api/v1/search?q=%22rate+limit%22+-retry*'
curl -H 'Content-Type: application/json' http://127.0.0.1:4320/api/v1/annotations \
  -d '{"annotations":[{"trace_id":"<trace id>","name":"quality","value":0.2,"label":"bad"}]}'
curl 'http://127.0.0.1:4320/api/v1/traces?annotation=quality&annotation_max=0.5'
curl 'http://127.0.0.1:4320/api/v1/logs?limit=10'
curl 'http://127.0.0.1:4320/api/v1/logs?severity_min=ERROR&trace_id=<trace id>'
curl 'http://127.0.0.1:4320/api/v1/logs?q=timeout'
curl  http://127.0.0.1:4320/api/v1/metrics
curl 'http://127.0.0.1:4320/api/v1/metrics/series?name=system.cpu.time'
curl 'http://127.0.0.1:4320/api/v1/metrics/query?name=system.cpu.time&fn=rate&by=state'
curl 'http://127.0.0.1:4320/api/v1/metrics/query?name=gen_ai.client.operation.duration&fn=quantile&q=0.99'
curl 'http://127.0.0.1:4320/api/v1/metrics/exemplars?name=gen_ai.client.operation.duration'
curl 'http://127.0.0.1:4320/api/v1/metrics/query?name=db.client.connection.count&fn=last'
curl 'http://127.0.0.1:4320/api/v1/graph'
curl 'http://127.0.0.1:4320/api/v1/entities?type=database'
curl 'http://127.0.0.1:4320/api/v1/profiles/types'
curl 'http://127.0.0.1:4320/api/v1/profiles/flamegraph?type=cpu'
```

### Tokens and TLS

A client shows who it is with a token. A token may write (`ingest`), read
(`read`) or do both. With a certificate all three ports serve requests inside TLS
only (the SQL port also takes a cancel request in clear, which carries no data).
This example runs the image built above for other machines, with one token
for a Collector and one for a person who reads. It needs `openssl`. If the open
server is still running, stop it first: `docker stop nwdb && docker rm nwdb`.

First two tokens, and the credentials file with a name, the rights and the token
on each line. Everything is in a directory that other users of this machine
cannot enter. The directory `server` in it is what the container sees; the server
runs there as a user of its own, so the files in it have to be readable by
others.

```sh
mkdir -m 700 ~/nwdb && cd ~/nwdb && mkdir server
openssl rand -hex 32 > collector.token
openssl rand -hex 32 > reader.token
{
  echo "collector ingest $(cat collector.token)"
  echo "reader read $(cat reader.token)"
} > server/credentials
```

A comment in this file goes on a line of its own. A `#` right behind a token
becomes part of the token, without an error, and the client is then refused.

Then a certificate for the names and addresses that clients use, here
`nwdb.example.com`. If you have one, copy it with its chain to
`server/server.crt` and its key to `server/server.key`. Otherwise make an
authority of your own and a certificate from it:

```sh
cat > openssl.cnf <<'EOF'
[req]
distinguished_name = name
[name]
[authority]
basicConstraints = critical,CA:TRUE
keyUsage = critical,keyCertSign
[server]
basicConstraints = critical,CA:FALSE
extendedKeyUsage = serverAuth
subjectAltName = DNS:nwdb.example.com,DNS:localhost,IP:127.0.0.1
EOF
openssl req -x509 -newkey rsa:2048 -nodes -days 365 -config openssl.cnf \
  -extensions authority -subj "/CN=nwdb authority" -keyout ca.key -out ca.crt
openssl req -newkey rsa:2048 -nodes -config openssl.cnf \
  -subj "/CN=nwdb.example.com" -keyout server/server.key -out server.csr
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -set_serial 1 -days 365 \
  -extfile openssl.cnf -extensions server -out server/server.crt
```

The server. The directory is mounted and not the files, because only then does
the container see a file that is replaced later:

```sh
chmod 755 server && chmod 644 server/*
docker run -d --name nwdb \
  -v nwdb-data:/var/lib/nightswatchdb -v "$PWD/server":/access:ro \
  -e NWDB_AUTH_FILE=/access/credentials \
  -e NWDB_TLS_CERT=/access/server.crt -e NWDB_TLS_KEY=/access/server.key \
  -e NWDB_API_ALLOWED_HOSTS=nwdb.example.com \
  -p 4317:4317 -p 4320:4320 -p 4322:4322 \
  nightswatchdb
docker logs nwdb
```

The log says `authentication on (2 credentials: collector, reader), TLS on`. It
also warns that other users can read the credentials and the key: the server
cannot see that the directory above them keeps the others out.

**Look for that line after every start.** A variable that is set and empty counts
as not set, so a template that leaves `NWDB_TLS_CERT` and `NWDB_TLS_KEY` empty
starts a server whose line ends in `TLS off`, and `NWDB_NO_AUTH=1` with an empty
`NWDB_TOKEN` starts one that says `authentication off` and serves everybody.

Each client needs `ca.crt` and its token. For a Collector, this is the exporter
only; its configuration also needs a receiver and a pipeline that names the
exporter:

```yaml
exporters:
  otlp:
    endpoint: nwdb.example.com:4317
    headers:
      authorization: "Bearer ${env:COLLECTOR_TOKEN}"
    tls:
      ca_file: /etc/otelcol/ca.crt
```

The Collector 0.166.0 warns that the name `otlp` is deprecated and to use
`otlp_grpc` instead. The name here is the one that `scripts/access-check.sh` runs.

The HTTP API, with the token in a file so that it is not in the list of
processes, and SQL, where the token is the password and the user name is not
used:

```sh
echo "Authorization: Bearer $(cat reader.token)" > reader.header
curl --cacert ca.crt -H @reader.header 'https://nwdb.example.com:4320/api/v1/traces?limit=10'
PGPASSWORD="$(cat reader.token)" psql \
  "host=nwdb.example.com port=4322 user=any dbname=nwdb sslmode=verify-full sslrootcert=ca.crt" \
  -c 'select count(*) from spans'
```

To try the last two on the same machine, use `localhost` in place of
`nwdb.example.com`: the certificate has that name too.

- **One token without a file.** `-e NWDB_TOKEN` passes a single token that may do
  everything from your environment to the container. Everybody who may use Docker
  can read it there with `docker inspect`. With credentials and without a
  certificate the server starts too, and warns that tokens and data can be read on
  the network: that is for a proxy in front that ends TLS.
- **To change a token**, write a new file beside the old one that has the new token
  on a line of its own, and rename it over the old one (`mv`). **Wait until `docker
  logs nwdb` shows a new line `read the credentials file again`**: it reads the files
  every 30 s, so that is at most about 31 s after the container sees the new file.
  Only then change the clients, and then take the old line out in the same way. A
  client that is changed too early sends a token that the server does not know yet,
  and that can cost data (next point).
- **A refused token can cost data.** The Collector's `otlp` exporter drops what it
  sends with a wrong token at once. Its `otelarrow` exporter keeps the data and
  tries again without a pause.
- **A certificate and its key are replaced in the same way.** Every new file, the
  credentials too, must be readable by the user 10001 of the container before it is
  renamed (`chmod 644`, as above): OpenSSL writes a new key that only its owner can
  read. If the server cannot read a file, it says `cannot be read` once and goes on
  with what it read before, the old pair for a key, and the next start ends with
  exit code 2.
- **Emptying or deleting the credentials file takes no token away.** What was read
  before stays in use, without a time limit. To shut everybody out, put a file with
  one new token in its place, or restart the server: without a credential in the
  file it does not start.
- **A `read` token reads everything that is stored**, prompts included, and its
  holder may be able to end the server with a SQL statement. `--pg-addr ''` after
  the name of the image turns SQL off. `/api/v1/stats` needs such a token too, so
  whatever watches the server can read everything; only `/healthz` needs none.

The rules, what a refused client sees, how long a removed token lives on, the
limits and what is not protected are in the
[server README](crates/server/README.md#security-read-this-first).
`scripts/access-check.sh` runs a credentials file, a certificate and client
settings like these with a Collector, `curl` and `psql`. It publishes the OTLP port
and the API on the loopback address, reaches the API by address and not by a name,
and runs `psql` inside the Docker network.

### Keeping the data in a bucket

With `--object-store` the manifest and a copy of every part are kept in an
object store, and the disk holds the write-ahead log and the most recent parts
(`--local-bytes`, 20 GiB by default). Older parts are read from the bucket
through a memory cache (`--store-cache-bytes`, 256 MiB by default). If a container
`nwdb` from the examples above is still there, remove it first (`docker stop nwdb
&& docker rm nwdb`).

```sh
docker run -d --name nwdb \
  -e NWDB_NO_AUTH=1 \
  -e AZURE_STORAGE_ACCOUNT_NAME=<account> -e AZURE_STORAGE_ACCOUNT_KEY=<key> \
  -v nwdb-bucket-data:/var/lib/nightswatchdb \
  -p 127.0.0.1:4317:4317 -p 127.0.0.1:4320:4320 -p 127.0.0.1:4322:4322 \
  nightswatchdb --object-store az://<container>/<prefix>
```

The volume is a new one on purpose: a data directory that holds a local database
(`nwdb-data` above) is refused in bucket mode. The process then ends with exit code
1, and its last line has the words `corrupt data` and `so it belongs to a database
in local mode`; nothing is damaged, and nothing in it was changed. The storage
container must exist. `s3://` and `gs://` URLs take the provider's usual
environment variables. The limits that matter when choosing it:

- **The log is local.** What was acknowledged after the last flush (every 30
  seconds or 256 MiB by default) is only on the node's disk. Losing the disk
  loses it.
- **One writer.** A start from an empty disk on a bucket that another process
  owns is refused unless `--take-over` is given; the older process then stops at
  its next commit. A replaced node needs `--discard-local-log`.
- **Tested on the Azure emulator only.** S3 and Google Cloud Storage compile
  and have not been run; real Azure has not been run either.
- A part that left the disk is read from the bucket from then on, and a window
  with such a part is no longer merged. A start from an empty disk makes 10
  requests for each span part.

The details, the refusals and the measurements are in
[docs/CHECKPOINTS.md](docs/CHECKPOINTS.md), checkpoint 13, and the flags in the
[server README](crates/server/README.md).

### A full disk

The server does not take new data while the file system of its data directory is
short of space, and goes on answering queries. A request is refused while less is
free than a floor, 1 GiB by default, and twice the bytes that are accepted and in
no part yet, so that what was accepted can still be written out. Calculated from
the default limits, a full buffer of 512 MiB needs 2 GiB free. With less than
that, down to the floor, the server still takes data, in smaller steps: when it
refuses a request for what is buffered it flushes at once, which makes more and
smaller parts. Nothing is removed to make room, and old data is removed only if
`--retention` is set.

`--min-free-bytes` (`NWDB_MIN_FREE_BYTES`) sets another floor, and `0` turns the
check off. A floor far below the default is not safe. When there is space again
the server takes data without a restart. Why a low floor is not safe, what a
sender sees, the numbers to watch and what the floor does not cover are in the
[server README](crates/server/README.md#a-full-disk).

### Backup and restore

A backup is a copy of the data directory of a stopped server, and in bucket mode
of the bucket's prefix as well. The commands for a server on a host and for a
container with a volume are in [docs/BACKUP.md](docs/BACKUP.md), with what a start
on a damaged copy refuses and what it does not notice. A copy of a running server
is not supported yet.

### Sending with OpenTelemetry Arrow

The same port serves the OpenTelemetry Arrow streaming methods. A Collector
with the `otelarrow` exporter sends to it with this configuration, which is the
core of the one the comparison script uses (`scripts/compare-doors/collector-otelarrow.yaml`;
that file also sets queue and retry options):

```yaml
exporters:
  otelarrow:
    endpoint: 127.0.0.1:4317
    tls:
      insecure: true
    arrow:
      disable_downgrade: true
```

That is for the open server. For one with tokens and TLS the exporter takes
`headers` and `tls: ca_file` as the `otlp` exporter does in
[Tokens and TLS](#tokens-and-tls), in place of `insecure: true`
(`scripts/access-check/collector.yaml` has both).

`disable_downgrade` keeps the exporter from falling back to plain OTLP if the
Arrow service is not there; leave it out if you want that fallback. Compression
and the number of streams stay at the exporter's defaults. This is the
Collector's `otelarrow` exporter, which sends columnar batches over long-lived
streams; the receiver decodes each batch and writes it as OTLP again. The
measured comparison of bytes on the wire and CPU is in
[docs/benchmarks](docs/benchmarks/README.md). In that measurement, on text-heavy
traces Arrow sent a small fraction of the bytes (0.06 of OTLP with gzip) and
used less CPU at both the server (0.67) and the Collector (0.49). On small
rows it sent 18 to 34% fewer bytes for more CPU at the Collector and, for logs
and metric points, at the server (1.16 and 1.30 times). The Collector's encoder drops or changes some data
before it sends (empty attributes, metric metadata, zero histogram sums, and
resources whose identity strings collide), so data that came through it reads
back equal to the same data sent through OTLP by the same Collector, not to the
original. The details and the limits are in
[docs/CHECKPOINTS.md](docs/CHECKPOINTS.md), checkpoint 11.

A log listing and every metric route show the last hour unless `from` is given, and a search with `q` covers flushed logs only. A metric query names one stream: if a name has several (two kinds or units), the reply says which parameters tell them apart.

The examples with `NWDB_NO_AUTH=1` publish the ports on the loopback address on
purpose: that server serves everybody who can reach it. The API answers requests
addressed to an IP address or to
`localhost`; to reach it by another name, list the name in
`--api-allowed-hosts`. Configuration, the API and the limits are described in
the [server README](crates/server/README.md).

The SQL library costs size. At checkpoint 10 the release binary was 115.1 MiB
(120,678,144 bytes) and the image 279.1 MiB; `cargo build --release
--no-default-features -p nightswatchdb` builds a server without it, 14.6 MiB at
that checkpoint. A clean release build took 234 s with SQL and 47 s without, on 4
CPUs.

### Who calls whom

Two read routes answer from the traces that start in a time range: which
entities were seen (service, host, Kubernetes objects, database, messaging
destination, external peer, model, agent, tool) and the edges between them
(`calls`, `publishes`, `consumes`, `runs`, `uses`, `invokes`, `on`).
`/api/v1/graph` returns both, and with `root`, `depth` and `direction` it walks
outward from one entity. `/api/v1/entities` returns the entities, with a `type`
and a `q` filter. An edge has a count, the errors, the sum and the greatest of
the durations, and up to three example trace ids.

```sh
curl 'http://127.0.0.1:4320/api/v1/graph?from=1766224800000000000&to=1766228400000000000'
# {"from_ns":1766224800000000000,"to_ns":1766228400000000000,
#  "covered_from_ns":1766224800000000000,"complete":true,"truncated":false,
#  "entities":[{"id":"5f0c...e1","type":"service","name":"checkout", ...}, ...],
#  "edges":[{"src":"5f0c...e1","dst":"a91b...07","type":"calls","calls":1200,
#    "errors":3,"duration_sum_ns":2400000000,"duration_max_ns":90000000,
#    "examples":["4bf92f3577b34da6a3ce929d0e0e4736"]}, ...],
#  "counts":{"traces":5400,"spans":61000, ...}}
```

Nothing is stored for it, and no data needs converting: the answer is derived
from the spans already stored, so an existing data directory or bucket works as
it is. Measured on 2 CPUs, a range of 1 million spans takes 0.75 s and one of 20
million takes 15 s. The limits:

- The work grows with the spans of the range. A query is cut by a span cap
  (`--graph-max-spans`), and then `covered_from_ns` says where the covered range
  starts. One graph query runs at a time; a second gets a 503. A query stops
  after 30 s.
- A trace counts in the range where it started, and is taken whole.
- There are no latency percentiles and no `step` answer, and no SQL tables for
  entities and edges. Span links are not read, so a call through a queue is two
  edges that meet at the destination.
- Entity events and the resources of logs and metrics are not read. The checks
  ran against the load generator and hand-made traces, not against traces from
  real instrumentation libraries.

The full reference is the "Entity graph" section of the
[server README](crates/server/README.md); the rules are in
[docs/CHECKPOINTS.md](docs/CHECKPOINTS.md), checkpoint 14.

### Profiles

The server accepts the development version of OTLP profiles. The protocol is
still changing upstream. A Collector sends them with
`--feature-gates=service.profilesSupport`. To try it without a profiler, the
load generator sends a small fixed world of profiles, whose data starts at
`2026-01-01T00:00:00Z`:

```sh
(cd bench/tracegen && go build -o tracegen . && ./tracegen --profiles --otlp-endpoint 127.0.0.1:4317)
curl 'http://127.0.0.1:4320/api/v1/profiles/types?from=1767225000000000000&to=1767229200000000000'
curl 'http://127.0.0.1:4320/api/v1/profiles/flamegraph?from=1767225000000000000&to=1767229200000000000&type=cpu'
```

`types` lists what the range holds. `flamegraph` builds one tree of a sample
type, and with `service`, `trace_id` and `span_id` it narrows to a service or to
the samples of one request. Without `from` and `to` both cover the last hour.
The limits:

- Values that cannot be added are refused with the reason: mixed units or
  periods, or snapshots such as heap profiles over more than one time (narrow
  the range, or `agg=sum`).
- A request that is sent again doubles its values. There is no pprof import or
  export and no symbol lookup.
- Two queries run at a time, a query stops after 30 s, and a reply is at most
  64 MiB.

Measured with the server on 2 CPUs: a sample takes about 13.8 bytes on disk,
four senders loaded 570,000 samples a second without reaching the server's
limit, and a flame graph over 8 hours (4 million rows) takes 0.13 s. The data
was generated and has only 85 distinct stacks, so real data will differ.

The full reference is the "Profiles" section of the
[server README](crates/server/README.md); the rules are in
[docs/CHECKPOINTS.md](docs/CHECKPOINTS.md), checkpoint 15.

## SQL

The server listens for PostgreSQL clients on `127.0.0.1:4322` (`--pg-addr`;
an empty value turns it off). Any user and database name are accepted. A server
with credentials asks for a password, which is a token with the right `read` (see
[Tokens and TLS](#tokens-and-tls)); one without asks for none:

```sh
psql -h 127.0.0.1 -p 4322 -U any -d nwdb -c 'select count(*) from spans'
```

Seven tables hold the data:

| Table | One row for |
|---|---|
| `spans` | a span (a span sent twice is one row) |
| `traces` | a trace: its summary, as the trace list shows it |
| `logs` | a log record |
| `metric_series` | a metric series: name, kind, unit, resource, attributes |
| `metric_points` | a metric point, joined to its series on `series_id` |
| `annotations` | an annotation (a score, a label or a comment on a trace or span) |
| `profile_samples` | a profile sample, with the frames of its stack as lists |

```sql
-- the newest traces
select trace_id, root_service, root_name, span_count, start_time
from traces order by start_time desc limit 20;

-- spans and their mean length by service
select service_name, count(*) as spans, avg(end_ns - start_ns) / 1e6 as mean_ms
from spans group by service_name order by spans desc;

-- the functions with the most CPU time of their own
select function, sum(value) as self from profile_samples
where sample_type = 'cpu' group by function order by self desc limit 20;

-- spans of one model, by an attribute
select name, start_time from spans
where attr(attrs, 'gen_ai.request.model') = 'gpt-4o'
order by start_time desc limit 10;
```

DBeaver and CloudBeaver show the table tree and run statements, and Grafana's
PostgreSQL data source works. A filter on time, and `trace_id = '...'` on
spans, are passed to the storage, which reads only what they need; any other
filter reads every row of the table.

**Whoever may use this endpoint can read everything stored, can load the server
with statements, and may be able to end the server process.** Without credentials
that is everybody who can reach the address, which is on loopback by default; with
them it is every holder of a `read` token. Give those to people and programs you
trust, or turn the endpoint off. The
endpoint is read-only: nothing can be written through it. Limits, differences from the HTTP API and known gaps are in
[the SQL README](crates/sql/README.md).

## Compatibility

Stored data stays readable. Every release opens a data directory or a bucket that
any earlier release back to 0.1.0 wrote, with no flag for it and no migration
step, answers what the earlier release answered and goes on writing to it.

The repository keeps what the published image of 0.1.0 wrote: two small data
directories and two small buckets, with the answers it gave over HTTP and SQL. In
the ordinary test run every build opens copies of them, compares the answers,
writes new data, merges it with the old where the parts are on the local disk,
starts again, compares once more and expires all of it. Together they hold spans,
logs, metric points, profiles and annotations. One data directory has every kind
of metric point and of attribute value, the other three have a sum and a gauge,
and two of the four never received a profile. Two also hold records that were only
in the log when the server died. Each release adds its own.
[What release 0.1.0 wrote](crates/server/tests/fixtures/compat/0.1.0/README.md)
is the full list.

Not yet in that test, so nothing shows it:

- a log of more than one file (a file ends at 256 MiB) and a Parquet file of more
  than one row group;
- a large directory: these are small, and say nothing about the time a large one
  takes to open;
- a real cloud bucket: both buckets are directories behind `file://`;
- a big-endian machine;
- the stored fields of a profile that no answer shows, such as the address of a
  frame, the range of its mapping and the schema URLs (the page named above lists
  them all), so a wrong reading of them would not be noticed.

Not promised:

- Before 1.0, a minor release may change flags and the HTTP and SQL interfaces. The
  [changelog](CHANGELOG.md) says what an existing deployment notices.
- Going back to an older release: it may refuse what a newer one wrote.
- Data directories of the development tags before 0.1.0.

## Known limits

Besides the four points of the status block at the top:

- Retention is off by default, so the disk fills unless `--retention` is set.
- Data that the server refuses is lost unless the sender keeps it and sends it
  again.
- A log record or a profile sample that is sent twice is stored twice.
- No check uses a real workload: the data is generated or made by hand, but for
  two profile requests that were captured from a Collector.
- Before 1.0 a minor release may change flags and the HTTP and SQL interfaces.
- Older releases get no fixes, and no response time is promised.

The limits of tokens and TLS are in the
[server README](crates/server/README.md#known-limits-of-access), those of bucket
mode under [Keeping the data in a bucket](#keeping-the-data-in-a-bucket), and
those of a backup in [docs/BACKUP.md](docs/BACKUP.md).

## Building and testing

The engine is developed and tested in Docker so results match a Linux
deployment. See [scripts](scripts/README.md):

```sh
scripts/test.sh    # format check, lints, every test, in a Linux container
scripts/e2e.sh     # build the image, load traces, kill -9, check the data
scripts/bench.sh   # measure a dataset on a fixed resource profile
scripts/graph-check.sh   # check the graph routes against the generator's truth file
scripts/profiles-check.sh   # check profiles against the generator's truth file
scripts/access-check.sh   # check tokens and TLS with a Collector, curl and psql
scripts/backup-check.sh   # run the commands of docs/BACKUP.md and compare the answers
scripts/disk-full-check.sh   # fill the disk of a server and check what it still takes and keeps
scripts/compat-fixture.sh X.Y.Z IMAGE   # for a new release: keep what its image writes
```

## Security

[SECURITY.md](SECURITY.md) says how to report a vulnerability and what counts as
one.

## Licence

Apache License 2.0. See [LICENSE](LICENSE).

The benchmark text comes from public datasets that are downloaded by
`bench/corpusprep` and are not redistributed here; their licences and required
attribution are listed in [bench/corpusprep/README.md](bench/corpusprep/README.md).

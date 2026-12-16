# Design

This document states what NightsWatchDB is, the choices that shape it, and why
each was made. Where a choice was tested, the experiment is named; the
measurements are in [benchmarks](benchmarks/README.md).

## Scope

A self-hosted database for OpenTelemetry traces, logs and metrics, tuned for
LLM and agent traces. It is an analytical, append-only store with two access
patterns that ordinary analytical stores serve badly: fetching one whole trace,
and searching text.

Metrics are stored as sent, delta and cumulative alike, and read through four
HTTP routes of their own and through SQL. All signals can be queried with SQL
over a read-only PostgreSQL-compatible endpoint. Out of scope for now: PromQL, the Prometheus API and
remote write, multi-node clustering, multi-statement transactions.

## The data it is built for

- A span of an agent trace carries tens of kilobytes of text; a trace carries
  megabytes; long agent runs reach hundreds of megabytes.
- 92 to 97% of that text repeats earlier spans of the same trace, because each
  model call re-sends its whole context. System prompts and tool definitions
  also repeat across traces.
- Spans of a trace arrive over minutes to hours.
- Scores, annotations and feedback are attached to spans long after they were
  written.
- Instrumentation conventions for this data are still changing.

## Architecture

```mermaid
flowchart LR
  S[Senders: OTLP, OTel-Arrow] --> D[Ingest doors: OTel-Arrow batches become OTLP requests]
  D -->|append, fsync, then ack| W[Write-ahead log]
  D --> B[Memory buffer]
  B -->|flush| P[Immutable parts]
  P --> M[Manifest]
  C[Compactor] <--> P
  Q[Product queries] --> B
  Q --> P
  PG[PostgreSQL clients] -->|wire protocol, read-only| SQL[nwdb-sql, optional]
  SQL -->|six scans of a snapshot| Q
```

**Write path.** A request is decoded once, appended to the write-ahead log,
and acknowledged after the log is synced. Its spans go into a memory buffer
that is already queryable. When the buffer reaches its byte budget it is
written out as immutable parts, the manifest is advanced, and the log is
trimmed. A compactor merges parts in the background.

**Read path.** A reader takes a snapshot: one manifest version plus the
current buffer. Files never change after they are written, so readers and
writers do not wait for each other and there are no row locks.

**OTel-Arrow** is translated at the door. A stream of Arrow batches is decoded
by `nwdb-otap`, which keeps the stream's dictionaries between messages and
writes each batch as one or more ordinary OTLP export requests. Each request is
stored as an `Export` request is: the same decoder, the same record in the log.
A batch is answered after all its requests are durable. Nothing after the door
knows which protocol a record came in on.

**Logs** take the same path. A log record is decoded once, logged, and goes to
a buffer of its own that is queryable at once; a flush writes it as log parts
in the same manifest edit as the spans, and the compactor merges them. Search
reads parts only, so a log can be listed as soon as it is acknowledged and
searched after the next flush.

**Metrics** take the same path as well. A metrics request is decoded once into
one row per data point, each with its series id, logged, and goes to a buffer
of its own that is queryable at once. A flush writes one metric part per
2-hour window, by the point's own time, in the same manifest edit as the other
parts; the compactor merges the metric parts of a window newest first, and
retention removes them with the rest. Every read keeps one copy of each
(series, time), wherever the copies are.

**Two query paths.** The product's own queries (open a trace, list traces,
aggregate, search) run on a small purpose-built executor. Ad-hoc SQL runs on an
embedded SQL engine (`nwdb-sql`, on DataFusion) that sees the storage only as
six tables returning Arrow batches: the engine offers one scan for each, over
one snapshot for each statement, and a PostgreSQL wire front end serves the
engine to clients. The SQL layer is read-only and never in the write path. If
it changes or is removed, the product queries are unaffected: the server builds
without it.

## On-disk layout

```
<data dir>/
  wal/                       write-ahead log files
  manifest/                  numbered manifest files, never overwritten
  parts/<part id>/           one immutable part
    spans.parquet            span rows; a trace's spans are adjacent
    traces.idx               trace id -> row range, for one-lookup trace open
    summary.parquet          one row per trace, in start-time order
    pieces.blk, pieces.idx   large text, each distinct piece stored once
    text.*                   inverted index over the distinct pieces
  parts/<part id>/           a log part holds these instead
    logs.parquet             log rows, ordered by time
    logs.idx                 trace id -> rows, for the newest logs of a trace
    pieces.*, text.*         as in a span part
  parts/<part id>/           a metric part holds these instead
    series.parquet           one row per series, by stream, then series id
    points.parquet           one row per point, in series order, then by time
    metrics.idx              stream directory: each stream's series and point ranges
```

A span part covers one time window (15 minutes by trace start); a log part
covers one window by the record's own time; a metric part covers 2 hours by
the point's own time. Annotation parts are not shown. Retention removes whole
windows.

## Decisions

| # | Decision | Why |
|---|---|---|
| 1 | Immutable, time-windowed parts; a trace's spans kept together; a trace index and a per-trace summary | Fastest trace open, cheap trace-level filters, no sort needed at write time. Tested against a service-sorted layout, a trace-id-sorted layout and ClickHouse (experiment A). |
| 2 | Parquet for span columns; purpose-built files for large text | Parquet is an open specification that other tools can read. Large values fit it badly. |
| 3 | Large text stored out of line, split into pieces, each distinct piece stored once per time window | Smallest of four stores tested, least memory to build, fast single-span reads (experiment A). Sharing within a window captures nearly all the repetition, so no global index is needed. |
| 4 | Our own inverted index, one document per distinct piece, no word positions | A fifth the size and a seventeenth of the build cost of indexing spans; phrase search stays fast because a piece is verified once (experiment B). |
| 5 | Attribute names stored as sent; a few dozen important fields also copied into typed columns at ingest; older and newer names mapped from a table generated from the OpenTelemetry semantic conventions | Conventions change. Raw data is never lost, common queries stay fast. |
| 6 | Scores, annotations and deletes as append-only overlay files merged at read time | Keeps files immutable; no transactions needed. Built for scores and annotations as annotation parts beside the span parts of a time window; deleting trace data is not built yet. |
| 7 | Atomic batch commit, snapshot reads, duplicate-safe ingest; no multi-statement transactions | Telemetry is append-only. |
| 8 | Manifest as numbered files written with create-if-absent | The one primitive that behaves the same on a local disk and on every object store. |
| 9 | Every buffer sized by bytes, never by rows | Rows range from 1 KB to megabytes. A row-based batch was killed for memory in testing. |
| 10 | Rust | The embedded SQL engine exists only there. Write-path speed was a tie with Go in a direct comparison; selective reads were several times faster with the Rust Parquet library. |
| 11 | Own receivers for OTLP and OTel-Arrow, both on the one gRPC port: the OTel-Arrow door serves the three streaming methods of the protocol and is built on the same HTTP/2 front end as the OTLP door, with no gRPC library | Both interoperate with the OpenTelemetry Collector (experiment C measured the protocol; checkpoint 11 runs the real `otelarrow` exporter against the door). Experiment C expected about a fifth of the bytes on text-heavy traces and more CPU at the receiver; measured through a Collector at checkpoint 11 (median of 3 runs, 2 CPUs, against the OTLP exporter on gzip): about a seventeenth of the bytes on text-heavy traces (0.06), 18 to 34% fewer on small rows, and server CPU of 0.67 on text-heavy traces, 0.94 on small spans, 1.16 on logs and 1.30 on metric points. Costs: server peak memory 1.37 times on text-heavy traces (cause not investigated), and sender CPU 1.35 to 1.55 times on small rows (0.49 on text-heavy traces). The door has to charge a budget before it holds bytes, and a gRPC library reads a message before the handler can: the same reason the OTLP door has none. Cost: the framing of a stream is this project's own code to keep right. |
| 12 | No external runtime services | One process with a disk or a bucket. |
| 13 | One repository; crates in layers that depend only downward | A change across storage and index is one commit. A crate can move to its own repository when something outside needs it. |
| 14 | A log record is filed by its own time, by `time_unix_nano` or else the observed time, and by nothing else. Rows are ordered by `(time_ns, arrival, seq)`; a listing pages newest first by a cursor that is that key | A log is not a part of a trace: it can arrive long after its trace and outlive or predate it. Filing it by the trace's window would make its part depend on spans, and retention would have to retry. With its own time, a part's window depends on nothing a retention pass can change, and the key is unique and the same after a flush, merge or restart. |
| 15 | A log part is a third kind of part: its rows in Parquet, a trace index of its own, and the piece store and text index in the formats of span parts | The body and long attributes have the shape of span text, so the same code stores and searches them. A trace's logs need only a lookup of the newest rows of one trace id, not a summary. |
| 16 | A trace's logs are a listing with a trace id, not part of the trace view | The trace view is one contiguous read of spans in one window. Logs of a trace lie in windows of their own time. |
| 17 | Retried log records are not de-duplicated | A log record has no identity, so a copy cannot be told from a second record that says the same. A span has one (trace and span id). |
| 18 | A metric series is identified by a 16-byte id computed once, at decode. Bytes 4 to 15 are the high 96 bits of XXH3-128 over a canonical identity: the resource attributes, the scope's name, version and attributes, the metric name, unit, kind, temporality and monotonic flag, and the point attributes, each attribute taken in a canonical form (the ascending, minimal protobuf encoding of its decoded key and value) and each list sorted by those bytes; an attribute with an empty key or an unset value is left out. Bytes 0 to 3 are the high 32 bits of XXH3-64 of the resource attributes alone. Description, metadata, schema URLs and dropped counts are not identity | Attributes arrive in any order, so a hash of the bytes as sent would split one series in two; sorted, the order does not matter (a test pins eleven ids). The 4-byte prefix only clusters: ids compare bytewise, so inside a metric the series of one resource sit next to each other and share their export times. In experiment E that order, with `time_ns` then byte-stream-split (decision 20), cut the bytes a point by 26.1% (3.893 to 2.878), by 35.6% on delta sums and by 27.2% on 15-second exports, nearly all of it in `time_ns`. Identity rests on the 96 bits alone: about 6e-12 chance of any collision among 10^9 series, and two resources that share a prefix are still told apart. A 64-bit resource half and a 64-bit rest was rejected: two resources colliding in their half (about n²/2^65, near 3% at 10^9 resources) would merge every metric they have in common. Canonical form, not the bytes as received, because one attribute has more than one valid encoding (a Collector writes the value before the key, most SDKs the key before the value) and the same series would get two ids by two routes; the empty-key and unset-value attributes are left out because the OTel-Arrow encoder drops them before the data reaches any receiver. Cost: the id is frozen once stored; changing how it is built splits every stored series. Ids moved at checkpoint 11 for series that arrived with the value written first and for series with an empty-key or unset-value attribute; decoding 100,000 points of 3 attributes took 6% longer in a debug build. |
| 19 | One points table for every kind of point, with a typed nullable column for each field, and a series table beside it: `series.parquet` has one row per series, sorted by stream (metric name, kind, temporality, monotonic flag, unit) and then series id; `points.parquet` has one row per point, in the order of the series rows and then by time. A point carries no series id: a series row holds `first_point` and `points`. Exemplars stay on their point as received. `metrics.idx` lists the streams of the part | One request mixes kinds, and a write-ahead log record holds batches of one table. A column a point's kind does not use is a run of nulls: the seven exponential-histogram columns cost 8 to 10 KB each over 14.4 million points that have none (experiment E). A 16-byte random id on every point would not compress; once per series row it is 0.14 bytes a point. Sorting by stream keeps one metric contiguous, so a query reads one range of each file and a listing reads only the directory. Measured against a wide table, one row per point with identity as dictionaries (within 1% of the size at 2 hours), and against one row per series with the points in lists. The lists first came out 14 to 21% smaller, but only because "65,536 rows a page" then meant 65,536 series, about 120 times the values of the other layout's pages; with pages counted in points they are 0.6 to 1.3% larger. Two tables were kept because a series listing or an attribute filter reads only the small series table. |
| 20 | Parquet settings chosen per column for the metric tables: `time_ns` byte-stream-split with no dictionary; `start_ns` a dictionary that falls back to byte-stream-split, not PLAIN; int, double, sum, min and max byte-stream-split; bucket counts as PLAIN lists; bounds as a list with a dictionary; zstd 3 pages (6 for attributes); row groups of at most 1,048,576 rows, also closed by bytes (64 MiB, a point counted as 64 bytes and 8 per list element); pages of 65,536 rows; a 4 MiB dictionary page limit | Each column took the smallest measured encoding, the simpler one within 5% (experiment E: generated host and LLM metrics, 24 hours, 14.4 million points). In series order the time jumps back at every series, so delta encoding of `time_ns` was 4.1 times the size of a dictionary; with one resource's series adjacent, byte-stream-split takes 0.317 bytes a point against 0.591 for a dictionary and 0.517 for PLAIN. A dictionary that overflows costs 6% with the byte-stream-split fallback and 32% with PLAIN. Doubles in PLAIN were 13% larger, ints in delta 24.8% larger, ALP 2.9 times larger; row groups of 16,384 rows 137% larger, pages of 4,096 rows 34%. Result: 2.88 bytes a point (cumulative), 2.68 (delta) and 2.72 (15-second exports), against 6.91 for zstd-3 of the same request stream and 5.02 for zstd-19 (0.42 and 0.57 of them), and 7.73 for ClickHouse with the Collector exporter's own tables, which keep whole seconds only: 1,153,440 distinct times became 80,641 (experiment F). Caveats: the generator stamps all series of a host's family with one time per export, so neighbouring series repeat their times exactly; one scraper does the same per scrape, several SDKs on one host would not. With doubles rounded to two decimals PLAIN beats byte-stream-split by 8%, and delta sums prefer a dictionary on doubles (byte-stream-split is 38.6% larger on that column). These are the experiment's files; parts written by the server are measured by the benchmark, which found 2.86 bytes a point (cumulative, `m1`). |
| 21 | A metric part covers a fixed 2-hour window, by the point's own time (`METRIC_WINDOW_NS`, a constant, not an option) | Every part repeats the series row of each series in it. With exports every 60 s a 15-minute window stored 25.6% more bytes in all (15.4% on delta sums): its series tables took 19 MB of 75 MB, against 2.6 MB of 56 MB at 2 hours (experiment E). With exports every 15 s, 15 minutes was 5.7% smaller; one width serves both, so such data pays that. Costs: a query reads the whole window of each part it touches, up to 24 times the points of a 5-minute range, and retention removes 2 hours at a time. |
| 22 | A metric point's identity is `(series_id, time_ns)`. Of equal keys the first copy in snapshot order is kept, at flush, at merge and at every read. Snapshot order is parts by part id, then the frozen buffer, then the active buffer, each in arrival order. So the metric parts of a window are merged newest first, and the output gets an id above every live part, which keeps the read order | A retried request would otherwise double every sum, count and increase. Keeping the first differs from keeping the last only for unequal copies, which only a misconfigured sender makes. A flush gives its parts ids above every live part and keeps the first copy in arrival order; a merge keeps its earliest input's copy and takes the place of the newest parts. So the copy a read keeps does not change when points move into parts or parts are merged; a model walk over flushes, merges, restarts, crashes and retention checks every answer against a model that keeps every copy. Cost: a merge can only take the newest parts of a window. A quiet window of more than 32 parts is rewritten about parts / 32 times. Late data that arrives less often than the quiet period rewrites the whole window each time, the window's size over the late part's size per byte: with incompressible points, a late part every 30 s (within the quiet period) rewrote 1.5 bytes per byte flushed, a late part every 90 s rewrote 316 bytes per byte (266 MB for 844 KB). Nothing starves: a window fed steadily held at most 9 parts, and the policy's simulation of 4,096 flushes into one window stays under 7 bytes rewritten per byte and 25 parts. |
| 23 | Read semantics of the metric routes. Ranges are (from, to], with buckets (from + i·step, min(from + (i+1)·step, to)] aligned to `from`. The whole amount of a point goes to the bucket of its time. A cumulative stream is read as chains, one per (series, start); a value below its predecessor is a reset and counts in full (for histograms: a count or bucket below, other bounds, a higher scale or another zero threshold). A point with the no-recorded-value flag is never counted and never a predecessor; its chain goes on. Cumulative `increase`, `rate` and `quantile` read back max(step, 10 minutes) for predecessors. A stream is found by the 2-hour windows the read range touches, in parts and buffer alike. Quantiles come from bucket counts, exponential ones at the lowest scale. Refused: queries of summary points, and any function not allowed for the stream's kind and temporality (`rate` of a gauge, `sum` of a cumulative sum, `last` of a delta sum) | These follow the OpenTelemetry data model where it has a rule: a point covers (start, time], a new start is a reset, the flag means no value. (from, to] puts a point exported at a bucket's end into that bucket, not the next. Chains per (series, start) keep two writers on one series from looking like resets. Nothing is split in proportion over a point's interval, so the buckets of a range add up to the total of the range. The look-back keeps totals independent of the step: a counter exported every 60 s, read over (1030, 1270], summed to 240 at step 60 and 180 at step 15 with one step of look-back, because the point at 1060 lost its predecessor; with 10 minutes it is 240 at every step (`the_total_increase_over_a_range_does_not_depend_on_the_step`). Resolving a stream by window makes the same request find the same streams before and after a flush or a merge. Costs: no extrapolation, so `rate` is not Prometheus `rate()`; a sender slower than every 10 minutes, read with a shorter step, still loses its first amount; a step that is not a multiple of the export interval makes values alternate between buckets. |
| 24 | Memory of metrics is bounded by rules: the door charges a metrics request 43 times its decompressed size plus 96 KiB and refuses one whose charge passes the decoding pool; a query holds at most 64 MiB of state, checked after every point; series and exemplar reads share one chunk (8,192 series rows and 8,192 points) among all the parts in range; a merge sizes its reads by the bytes it measured per row of each stream | A point is a few bytes on the wire and hundreds in memory. 42 is the smallest round factor that keeps the worst decode measured at 0.85 of its bound or less: 4,097 points of 11 bytes that hold only a time, 34.4 bytes a request byte beyond the fixed part. One more is for the decompressed request that a compressed message also holds; the worst door measurement is 0.84 of the charge. 96 KiB because a request of one point already peaks near 90 KB in the 37-column builder. Traces and logs over the pool run alone; a metrics request is refused instead, and at the default 256 MiB pool the largest accepted is 6,240,398 bytes, about 5.95 MiB. A query checked after every point passes its budget by at most what one point adds; over it is a 400, never growth. The shared chunk keeps a series read at 11.2 MB over 4 parts and 11.4 MB over 48. A merge's reads follow measured bytes, not rows or a row group's average, because points of 160 or 640 buckets can share a row group with number points; at a 256 KiB chunk no merge peak is more than 10% above that of one input, from 1 to 16 inputs. The buffer counts 216 bytes per column of every batch on top of Arrow's estimate; a metric batch needs 202 to 209. Cost: a sender with more points than about 5.95 MiB of request sends several requests. |
| 25 | SQL is for ad-hoc reads, on an embedded engine (DataFusion, pinned to one exact version) that sees storage only through a table interface; the engine crate has no SQL library in it and offers one scan for each of six tables (spans, traces, logs, metric series, metric points, annotations). A statement takes one snapshot. A scan returns Arrow batches with the columns asked for; a time range is a hint, and SQL filters again whatever a scan returns | The product queries stay as they are and SQL cannot slow or break them. A hint that may be wide cannot make an answer wrong, so a table that ignores hints is correct and only slower. Each scan follows the rule the product already has for its kind (a span: the copy that arrived first, as the trace view shows it; a metric point: the first copy per series and time; an annotation: the newest of its identity, with no pruning by time because a newer record replaces an older one whatever its time; a trace: the list's summary, which counts copies until a merge). A scan is blocking and bounded by a state limit and a stop flag. DataFusion's table and plan interfaces changed in each of four releases, so the adapter is small and the version is exact. Cost: for spans, SQL and the trace list can differ until a merge (the README of `nwdb-sql` lists the differences). |
| 26 | One crate, `nwdb-sql`, holds the SQL library and the wire front end. The server library does not link it: the binary composes the endpoint, behind the Cargo feature `sql`, on by default | A spike measured the cost of the dependency: the release binary and the container image grow considerably, the dependency tree doubles in packages, and one test binary that links it is about 0.5 GB. Measured on the finished checkpoint (one clean build each, 4 CPUs and 8 GB): the release binary is 120,678,144 bytes with the feature and 15,295,520 without (7.9 times as large), a clean release build takes 234 s against 47 s, and the container image is 292,696,665 bytes (279.1 MiB). The server has 44 test binaries; had the library linked the SQL crate each would have carried it. With the feature off the server has no SQL library in its tree. The wire front end needs the planner's types, which is why it is in the same crate. The tests of the crate are one binary for the same reason. |
| 27 | The endpoint listens on `127.0.0.1:4322` by default, set by `--pg-addr` or `NWDB_PG_ADDR`; empty turns it off | 5432 is PostgreSQL's own port, and a server that finds it taken by a local PostgreSQL would fail to start. Loopback by default is the stance of the other two listeners. |
| 28 | Trust authentication and no TLS: any user and database are accepted, and a request for TLS is answered with a refusal | Same stance as the HTTP API and the OTLP door. Whoever can reach the address can read everything and can load the server with statements, which the documentation says first. Because one statement can still end the whole process (see the open items), the endpoint is for trusted clients on a trusted network. |
| 29 | The endpoint is read-only, enforced in three layers: the parsed statement is sorted before planning, every plan is checked with the library's own options, and the session has no disk manager and no file tables. The library's plain entry point is never called | The library accepts `CREATE TABLE` on its plain entry point and compiles in file formats that can read local files. There is no write path from SQL to the log, and a read cannot reach a file. Every form was tried by a test (DDL, DML, `COPY`, paths and URLs as table names, file-reading functions, engine options, several statements). |
| 30 | Each running statement runs on a thread of the crate's own, with a large stack and a runtime of its own; parsing and cutting a text run on a few planning threads with larger stacks. The caller is answered at its deadline or cancel at once, and the statement's slot is released when its thread really ends | The library has no statement timeout and cannot stop a call that has begun. Statements that recursed on a runtime's thread ended the process in three examinations. A slot held until the thread ends keeps the number of threads fixed however many statements are abandoned. Cost: a call that cannot be interrupted keeps its slot and its CPU until it returns. |
| 31 | A statement is bounded by what recurses or grows, not by its length: levels, relations and weight measured on the parsed tree with every reference to a CTE expanded, in one walk; tokens that open a level, set operations and wildcards counted before and around it; the nodes, depth and weight of the logical plan counted before it is optimized; scans per statement; sizes of the values the functions and the `||` operator can build; the nesting of a type (at most 32 levels) and the grouping sets of a GROUP BY (at most 4,096), both counted on the text before anything is built from it. Every operator of a running statement also looks at the stop signal and the deadline before each batch | Two fix rounds that bounded the spelling (levels of brackets, tables in one FROM, the text's length) were followed by examinations that found deeper shapes that ended the process or kept every thread busy: a chain of CTEs, derived tables nested, a CTE read twice by the next. The bounds were then set from measurement on the stacks the crate owns: with the bounds lifted and each shape doubled, no shape ended the process, and time bound before the stack did. Each bound is a quarter or less of the largest size that ran. A last examination then found four inputs inside every bound that ended the process or held a slot for ever: a type nested by `[]` suffixes (a stack overflow), `GROUP BY CUBE` of 30 columns (2^30 grouping sets), text doubled with `||` (an operator, which the function caps did not cover) and a cross join of two series of 10^8 rows under `count(*)` (a batch with no columns is never charged, and the stop signal was looked at only between polls). Each got its own bound, or the per-batch stop check. Bounds on the shapes that are known do not close the class (see the open items). Cost: a very large generated statement is refused; the slowest accepted take about 2 s to plan in a debug build. |
| 32 | No spilling to disk. A statement's memory pool is fixed (256 MiB by default); over it, a sort, join or aggregate fails, with a message that says to add a `LIMIT` or a `WHERE` | A temporary file is a write the endpoint otherwise never makes, and it would need a place, a limit and a cleanup. Nothing then grows past its limit and nothing is left on disk. Cost: DBeaver and CloudBeaver sort the whole spans table from a column header and fail on a large one. |
| 33 | Rewrites of a statement run in two classes. Rewrites that could change what a statement means (dropping `COLLATE`, a scalar subquery made one row, a condition hoisted out of a subquery, `ARRAY(subquery)`) run only when every table the statement reads is a catalog table. Everything else gets the rewrites that keep its meaning: names, types and operators written the PostgreSQL way, functions in `FROM`, output names. A few `psql` statements the library cannot plan are replaced by canned ones, matched on tokens | Clients introspect with PostgreSQL's own catalog statements, which need these rewrites to run. An examination showed the same rewrites giving a wrong answer to ordinary statements, in ways no test of the catalog would see. A statement over stored data that the library cannot plan gets the library's error or "not supported", never another answer. Cost: some statements that PostgreSQL accepts are refused (a correlated scalar subquery with an outer condition inside, `ARRAY(subquery)`). |
| 34 | An OTel-Arrow batch is translated at the door into one or more ordinary OTLP export requests, which take the `Export` path with its tags and record format. There is no second ingest path, and the engine, log, replay and part formats are unchanged | A log record must decode on its own at replay, and OTAP messages depend on the state of their stream. The rows already keep attributes, resource, scope and body as OTLP bytes, so a direct path would write OTLP bytes anyway. After the door, equality with the OTLP door holds by construction, and the comparison of the doors only has to cover the decoder. A direct path to the engine was judged to save about 10 to 20% and to add a second producer of rows. A batch becomes several requests of about 4 MiB (`arrow_request_bytes`) and is answered when all are durable, because one batch of 1,000 to 1,500 large spans is larger than the OTLP message limit and refusing it would lose data (a permanent status makes the exporter drop it). Cost: the receiver does the Arrow decode, an OTLP encode and an OTLP decode, so it uses more CPU than the OTLP door for the same data; what the door buys is bytes on the wire. Measured at checkpoint 11 (see decision 11): the receiver used less CPU than the OTLP door on text-heavy traces and small spans and more on logs and metric points, with the cost on small rows moving to the sender. |
| 35 | The decoder is our own crate, `nwdb-otap`: bytes in, OTLP bytes out, with no network code, async runtime, gRPC or protobuf library; the protobuf message, the stream framing (messages, schema and dictionary bookkeeping) and CBOR are parsed by the crate itself with a bound on every length, column data is decoded with the `arrow-ipc` library's record batch decoder, and dictionaries are kept as chunks | The published Rust crate for the protocol is before 1.0 with breaking releases every week, uses a different Arrow version from ours and brings a second DataFusion into the tree. The public Arrow IPC readers cannot keep dictionaries as chunks: a delta batch is concatenated into a new array each time, which is the cost experiment C measured (a receiver that copied its dictionaries as they grew took 36.1 CPU s and 2,296 MB against 5.6 s and 246 MB for OTLP on 8 GB of text). Own framing lets the door state what a message will hold before it decodes it. Tested against the reference implementation (Go, pinned version): 40 fixtures that must match byte for byte, with two stated exceptions, and a random corpus compared message by message. Cost: every variant of the protocol is our code to keep right, and the written specification has errors, so the reference code is the authority. |
| 36 | A batch gets a status only as the exporter can use it: `OK` when all its requests are durable, `UNAVAILABLE` for the engine being full or a charge not free, and a permanent `INVALID_ARGUMENT` or `RESOURCE_EXHAUSTED` only when nothing of the batch was stored and it is the first message of the stream. Any other fault ends the stream with no status for that batch | The exporter drops a batch on a permanent status and sends again every batch that has none on a new stream, where it is the first message. A fault on a later message may lie in the state the stream built from earlier ones, so a permanent status there would drop data a clean stream could take. A permanent status after part of a batch was stored did occur before the fix (request 1 of 17 stored, request 2 over the pool). Everything that makes a batch too large is decided from its plan before the first request is stored. The store's back-pressure in the middle of a batch is waited out (the door offers the request again every 50 ms for up to `budget_wait`) and not answered, because a status after a partial store makes the exporter send the stored part again: before this, six Arrow runs under load counted 385 to 1,781 duplicate spans against none over OTLP. Cost: a batch re-sent after a failure part-way is stored again in the cases the server README lists; spans and points de-duplicate, log records are stored twice. |
| 37 | The door charges before it works, from the decoder's own numbers: `measure` (headers only) before decoding, `held_bytes` against the dictionary pool, and the requests counted from `plan` (number, total, largest) before any is built; a stream never waits for a pool while holding part of it | A wire size says little about memory: 190 bytes that declare 1,000,000 rows held 32 MB, 16 such streams held 465 MB, and a 2,721-byte message made a 512 MB request. The decoder states an upper bound it can be tested against: on the reference streams `measure` is 0.6 to 5.6 times the peak, 2.2 at the median (it was 105 and 778 before the fix), built from constants measured on the vectors really built per row (44 bytes for spans and logs, 69 for metrics, 26 for attributes). Taking everything in one wait removes the hold-and-wait in which two streams each held what the other needed. Cost: `measure` is above the real peak, so some batches wait that would have fitted; it is an upper bound only with 64 KiB of allowance for each message. |
| 38 | When all stream places (`max_arrow_streams`) or the dictionary pool are taken, the stream that has owed no status for the longest is asked to end cleanly and the newcomer waits its turn, up to `budget_wait`, first come first served. There is no per-stream dictionary cap: one stream may hold the whole pool | A client that holds every place with an empty message a minute, or four streams with 64 MiB of dictionaries, kept all other clients out, and the exporter retries `UNAVAILABLE` for ever. An honest first message can carry about 130 MB of dictionary values (1,500 spans of 88 KB), so a cap below that refuses it permanently. A stream asked to end finishes the batches it has and sends the statuses owed, then ends with `UNAVAILABLE`, and the exporter opens a new one. A stream that has not read a whole message yet is chosen last, and for half of `budget_wait` after it got its place it is not asked at all, so a client that reopens at once cannot evict a newcomer before its first message is stored; a stream that finds nobody to ask keeps its turn and looks again every 50 ms. Cost: a busy client can lose its stream to a newcomer and pays a reconnect and a re-send of what it has no status for. |
| 39 | The OTLP one batch may become is capped (`arrow_batch_bytes`, 256 MiB) and checked from the plan before anything is stored; a first message over it is refused permanently with a status that says to lower the exporter's batch size | As first built, the door bounded one request and not the sum: 2,034 bytes became 268 MB in the log in about 0.75 s and the work could not be interrupted, and a repeated resource of 256 KiB made `requests(1)` write 1,885 times the OTLP length. 256 MiB is four of the OTLP door's largest messages and above what the exporter's default batches (1,000 to 1,500 items) make for spans of 88 KB (88 to 130 MB). Between two requests the batch looks at shutdown and at a gone sender. Cost: a sender whose batch becomes more than 256 MiB of OTLP must send smaller batches. |
| 40 | Stored data is never rewritten for a rename: attribute keys and metric names stay as sent, and names that mean the same are matched at read time (`attr()` in SQL, the metric routes) | A fleet moves to a new name over days, and the parts, the log and the series ids already hold the old one. Rewriting would break immutable parts and split series ids that are frozen once stored (decision 18). Matching at read time costs nothing in storage and can be turned off (`semconv=off` on the routes, `attr_exact` in SQL). Cost: the table is consulted on every lookup that misses the name asked, and a range that holds points under both names is answered from one of them (decision 43). |
| 41 | A rename is directed, and can be one-way: a lookup of a new name may read its old names, and a lookup of an old name reads the new name only when the rename is two-way. A rename is one-way when its new name has two or more accepted old names, or when a line of the overrides file says so. The list of a name is the name, its later names through two-way renames, then its earlier names nearest first | Many renames go from a specific name to a generic one. `db.cassandra.keyspace` read as `db.namespace` would find every database's namespace, and `net.host.name` read as `server.address` would find the remote host of client spans. Two old names of one new name are not each other's names. The nearest-first order lets a reader that takes the first name with a value take the newest. Found by an independent examination of the table; fixed with a test for each. Cost: one-way was decided by a rule and hand-written lines, so a rename to a wider name with a single earlier name and no line is followed both ways (the candidates looked at are listed in the checkpoint). |
| 42 | Only what upstream marks as a plain rename is in the table. Every other pair is left out and listed in the generated file with its reason (conditional on named metrics, template, unconfirmed, conflict, superseded, reused, unit, instrument, override), and a hand-written overrides file of four kinds of line (`+`, `-`, `>`, `=`), each with its reason, sits on top. A line that changes nothing is an error | A wrong match is worse than a missing one: it answers a question with another quantity. The examinations found renames that upstream made for some metrics only (`state`), merges of two metrics into one, a name given a new meaning, a unit that changed and a typo in the schema file, none of which are renames. A left-out pair is a decision that can be read and reversed with one line. At v1.46.0: 157 attribute renames (27 one-way) and 60 metric renames in, 75 and 46 left out. Cost: names that are the same upstream but not marked as a plain rename (units that changed, for example the HTTP duration metrics) are not found by each other until a line is added by hand. |
| 43 | A metric is read under one name only, and streams stored under two names are never added together. A name counts when it has at least one point in the range asked, whatever the filters. The name asked counts: its reply is as without the table. It does not: if exactly one other name counts it is read and the reply says so (`name`, `name_asked`); if none, the reply is the name asked's own; if more than one, a 400 that names them. One request reads one snapshot | A sum of the two names double counts a series sent under both, and a unit or a meaning may differ. A fallback that answers from part of what was asked would be wrong without saying so, hence the 400. The first rule counted a name by its stream in the two-hour window and gave an empty answer in the hours around a move to the new name, and an answer that was given from memory and refused after the flush (a part lists a series without a point in the range), so the rule is by points in range, read by `metric_has_point` from buffer and parts alike. Several reads of one request on several snapshots answered from one of two names stored together in 32 of 60 replies under writes. Cost: up to three small extra reads when the name asked has no point in range. |
| 44 | The table is generated at a pinned upstream tag by a Go program and checked in; the build never fetches. The same tag and overrides give the same bytes, and the generator fails on input it does not know | A build that fetched the conventions could change what is matched, and what is promoted at ingest, between two builds. A pinned, checked-in table shows its changes as a diff. The generator has one dependency, a YAML parser, and it is not part of the Rust build. Failing on an unknown kind of change or shape of `deprecated` means an upstream change in form cannot be read as no change. The GenAI conventions moved to their own repository at 1.46 and publish no machine-readable renames, so three renames made there are added by hand with the changelog quoted. Cost: a newer tag is a regeneration and a look at the diff. |
| 45 | Ingest promotion is the only place where the table affects what is written. The promoted span columns name only their current key in the code and take their older names from the table, and a test pins every list by hand. Stored parts and promoted columns are not rewritten or backfilled | A regenerated table that would change what a column holds must fail a test first, not change the data silently. At v1.46.0 the lists are exactly the ones the decoder had by hand before (the provider from `gen_ai.system`, the token counts from `gen_ai.usage.prompt_tokens` and `gen_ai.usage.completion_tokens`). The first design would have equated `enduser.id` with `user.id` and written it into the user id column for good, which no later read could undo; it is not a name of `user.id`. Cost: rows written before a name was in a list keep what they had. |
| 46 | Values are not translated | A rename of a key can change its values (`db.system` to `db.system.name`, `aws_sqs` to `aws.sqs`; `ip_tcp` to `tcp`; `publish` to `send`). The value changes are not renames of names, and a wrong translation would change data. The names match and the values stay as sent; the keys are listed in the checkpoint. Cost: a filter on a value finds the spelling that was stored. |

## Crate layers

A crate may depend only on crates in lower layers.

| Layer | Crates |
|---|---|
| 5 | `nightswatchdb` (the binary) |
| 4 | `nwdb-sql` (the only crate that uses the SQL library; holds the wire front end; optional) |
| 3 | `nwdb-engine`, `nwdb-otlp`, `nwdb-otap` |
| 2 | `nwdb-manifest`, later: summaries, entity graph |
| 1 | `nwdb-wal`, `nwdb-segment`, `nwdb-payload`, `nwdb-textindex` |
| 0 | `nwdb-core`, `nwdb-semconv` |

Crates are added when their feature is built. Metrics added none: the metric
tables are in `nwdb-core`, the decoder and the series id in `nwdb-otlp`, the
part and its merge in `nwdb-segment`, the buffer, flush, merges and reads in
`nwdb-engine`, and the door and the routes in the binary.
SQL added `nwdb-sql`: the six scans are in `nwdb-engine`, and the endpoint is
composed by the binary. OTel-Arrow added `nwdb-otap`, the decoder, and its door
is in the binary's server module beside the OTLP door.
Semantic conventions added `nwdb-semconv`: static tables and lookups with no
dependencies; `nwdb-otlp`, `nwdb-sql` and the binary use it.

## Open items

- The summary is ordered by time only, so "newest traces for one service" is
  slower than it should be.
- The OTel-Arrow door decodes a batch to OTLP and decodes that again, so it
  uses more CPU than the OTLP door for the same data (decision 34); a direct
  path to the engine is not built. Its dictionaries are kept as chunks and
  counted in a pool of their own (decisions 35 and 37).
- The reference OTel-Arrow encoder drops or changes some data before it reaches
  any receiver, and can merge resources whose identity strings collide
  (`open-telemetry/otel-arrow#5081`); the receiver cannot restore it.
- A zstd window above 8 MiB on an OTel-Arrow stream is refused and the exporter
  retries.
- The object-store backend is designed and not yet built.
- Profiles are planned as a later signal.
- Metrics have no label index: an attribute filter or a `by` reads the series
  rows of the stream in each part of the range.
- No PromQL, no Prometheus API and no remote write; metrics are read through
  their own four routes and through SQL.
- No rollups: a long range reads raw points, and a query reads the whole
  2-hour window of each part it touches.
- No cap on series: a sender with unbounded attribute values makes a series
  per value, and each costs a series row (16 bytes of id alone) in every part
  of its window.
- Open files grow with live parts: about 3 per metric part, 8 per log part and
  9 per span part; one sender for 30 days with everything kept needs about
  1,100 for metrics and 49,000 for logs and spans. The server raises its soft
  limit to the hard limit at start-up. Keeping part files closed until they
  are read is not built.
- Late metric data that arrives less often than the compaction quiet period
  rewrites its whole 2-hour window each time (decision 22).
- A metric query's carry map is not pruned: every series it groups stays in it
  to the end of the query, about 176 bytes plus its state, so about 380,000
  series seen in one query reach the 64 MiB budget.
- A buffered metric row costs about 200 bytes of heap in the 37-column builder,
  about 400 at its peak just after the builder's buffers double (1.65 MB for
  4,097 points of 11 bytes). That is what sets the door factor of 43.
- Summary points are stored as sent and cannot be queried over HTTP; SQL reads
  them.
- The SQL endpoint has no authentication and no TLS, and one statement can
  still take much memory or keep a slot for minutes (decisions 28 and 31; the
  list is in the README of `nwdb-sql`).
- A client that can reach the SQL port may be able to end the server process,
  and ingest ends with it. Four rounds of examination each found an input that
  did, and the last found four more within every bound of the one before. The
  SQL library allocates outside any limit the crate can set, and an allocation
  failure or a stack overflow ends the whole process, so bounds on known shapes
  do not close the class. The endpoint is for trusted clients on a trusted
  network (loopback by default; `--pg-addr ''` turns it off and
  `--no-default-features` builds a server without it). The containment that
  would close the class is a process boundary: SQL in a process of its own with
  its own memory limit. It is not built.
- Names that mean the same: the table is fixed at one upstream tag (v1.46.0). A
  range that holds points under both names of a metric is answered from the
  name asked only. Metric renames whose unit or instrument changed or is not
  known, renames that hold only for some metrics, and values are not followed
  (decisions 41 to 46). A rename to a wider name that has one earlier name and
  no line in the overrides file is followed both ways.

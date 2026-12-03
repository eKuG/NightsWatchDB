# Experiment F: a ClickHouse baseline for metrics

Experiment D measured logs in ClickHouse through the OpenTelemetry Collector's
ClickHouse exporter, with the exporter's own schema. This one does the same for
metrics: the data set `m1` of the metrics benchmark (the generator's metrics
mode, 200 hosts and the GenAI histograms over 24 h at 60 s) and the six metric
query kinds, so that the database this repository builds can be compared with
what a ClickHouse user gets without tuning. The method, the file layout and the
honesty rules are experiment D's. Every choice is written down here, including
the ones that could favour either side.

Status: phase 1. The harness is built and was proved end to end on small
stand-in data (`results/smoke-*`, never to be quoted as results). The real runs
wait for the generator's metrics mode; the flags of `m1`, the generator
summary's field names and the metric and attribute names marked "to confirm"
below are filled in then.

Run it: `SOURCE=generator GEN_FLAGS='...' GEN_EXPR_gauge='...' ... ./official-m1.sh run1`
(needs Docker and `python3`), or the smoke run
`SOURCE=standin CLIENT_ARGS='-n 30 -warmup 5' ./official-m1.sh smoke-cumulative`
(about 2 minutes; `TEMPORALITY=delta` for the delta forms of the queries).

## What is measured

- Data: the `m1` data set from the generator image built from the branch that
  has the metrics mode (flags to be filled in). Points are sent in OTLP gRPC,
  gzip, to the Collector. If the generator also sends spans (the GenAI
  histograms' exemplars point at them), the Collector has a traces pipeline
  into ClickHouse as well and only metrics are reported.
- Load: wall time, points a second, ClickHouse CPU seconds and peak memory,
  the Collector's CPU seconds and peak memory (reported beside, never added),
  rejected, refused or dropped points (the Collector's own counters).
- Storage: per table, bytes of the active parts, split into data
  (`data_compressed_bytes`), skipping indexes (`secondary_indices_compressed_bytes`)
  and marks, from `system.parts`; per index from `system.data_skipping_indices`;
  per column from `system.parts_columns` (the `Exemplars.*` columns are the
  ones the database keeps apart); `du -sb` of each table directory and of the
  whole data directory. The total over the five tables is the headline, next to
  the zstd reference of the request stream (phase 2).
- Count: rows of each table against the points the generator reports sent of
  each kind (gauge, sum, histogram, exponential histogram, summary), and the
  total against the Collector's counters.
- Six query kinds, 20 warm-up and 200 timed requests, one at a time, on the
  restarted server: p50, p95, p99, max, rows and bytes received.
- Correctness of the SQL: on the stand-in fixture the answers of kinds c to f
  are compared with answers computed outside SQL from the meaning in the
  design (`smoke/fixture.py`, 4 checks per temporality).

## Versions

| | Tag | Digest (multi-architecture index) |
|---|---|---|
| ClickHouse server | `clickhouse/clickhouse-server:26.11.7.10` | `sha256:307d2af270723594bc712088f1dc752c57701966d3d161e3ef64816db9b7ea3e` |
| Collector | `otel/opentelemetry-collector-contrib:0.166.0` | `sha256:3e18fe04181de50bdd72e23ad4a4d6214b54351e63d496f1c58127cc4541ad7f` |
| Helper (cgroup read of the Collector) | `alpine:3.24.3` | already on the machine |
| Generator | to be built from the branch with the metrics mode (commit recorded in the results) | |
| Query client | built from `clickhouse-metrics/chclient` (a copy of experiment D's, same base images) | |

The same pair as experiment D, chosen on purpose: the log and metric baselines
are then taken from one ClickHouse and one exporter.

## How it is run

Experiment D's, with these changes only:

- Names are `nwdb-expf-*` (network, volume, containers, images).
- ClickHouse: `--cpus 2 --memory 4g --memory-swap 4g`, `--ulimit nofile=262144:262144`,
  `CLICKHOUSE_SKIP_USER_SETUP=1`, no server setting changed. The Collector is
  not limited (it is the loader).
- Collector: `clickhouse-metrics/collector.yaml`. OTLP gRPC in, the ClickHouse
  exporter out, for metrics and traces. The exporter creates its own tables
  (`create_schema` default true). Only these differ from the exporter's
  defaults: `sending_queue.block_on_overflow: true` (the default drops data when
  the queue is full and the generator waits for each answer) and
  `sending_queue.batch` with `sizer: items`, `min_size: 5000`, `max_size: 10000`,
  `flush_timeout: 200ms` (the exporter README recommends batching inside the
  exporter and inserts of at least 5000 rows). For metrics an item is a data
  point; the exporter splits a batch by metric type, so each table gets its own
  inserts and some are smaller than 5000 rows when one type is rare. The rest is
  the default: `compress: lz4`, `async_insert: true`, `ttl: 0`, `timeout: 5s`,
  10 consumers, queue of 1000 requests, retry 5 s to 30 s for 300 s. No batch
  processor.
- Load clock: from the start of the generator until, polled once a second,
  `count()` of each table (all rows of the table) equals the points sent of that
  kind. The Collector is stopped then (a stop flushes its queue), so its CPU
  covers the load only.
- CPU, peak memory, settling (no merge for 10 polls), `OPTIMIZE TABLE ... FINAL`
  on each table (as experiment D and A), restart with a clean stop, the query
  phase through ClickHouse's HTTP interface with Go `net/http`, one connection,
  `FORMAT JSONEachRow`: all as in experiment D. Headline storage is after
  OPTIMIZE, with the figure before it beside.
- Result files: small text files under `results/RUN/`; the Collector's log and
  the query lists are kept; the data stays in the volume.

## What the exporter creates (read from ClickHouse 26.11.7.10 with Collector 0.166.0)

Five tables in database `otel`, named by the exporter: `otel_metrics_gauge`,
`otel_metrics_sum`, `otel_metrics_histogram`, `otel_metrics_exponential_histogram`,
`otel_metrics_summary` (and `otel_traces`, `otel_traces_trace_id_ts` with its
materialised view, for the traces pipeline). The DDL as the server printed it is
saved in each run (`ddl-*.sql`, `keys.tsv`). All five tables are the same shape:

- Engine MergeTree, `PARTITION BY toDate(TimeUnix)`, `ORDER BY (ServiceName,
  MetricName, toStartOfHour(TimeUnix), cityHash64(Attributes), TimeUnix)`,
  `index_granularity = 8192`, `ttl_only_drop_parts = 1`.
- Seven skipping indexes: `bloom_filter(0.01)` on the keys and on the values of
  `ResourceAttributes`, `ScopeAttributes` and `Attributes` (six indexes), and a
  `minmax` on `TimeUnix`.
- Columns (codec ZSTD(3); `Delta(4), ZSTD(3)` on the two times): resource and scope
  columns, `ServiceName`, `MetricName`, `MetricDescription`, `MetricUnit`,
  `Attributes Map(LowCardinality(String), String)`, `StartTimeUnix` and `TimeUnix`
  as **DateTime (whole seconds)**, then per kind: gauge `Value Float64`, `Flags`;
  sum the same plus `AggregationTemporality Int32` and `IsMonotonic Bool`;
  histogram `Count`, `Sum`, `BucketCounts Array(UInt64)`, `ExplicitBounds
  Array(Float64)`, `Flags`, `Min`, `Max`, `AggregationTemporality`; exponential
  histogram `Count`, `Sum`, `Scale`, `ZeroCount`, `PositiveOffset`, `PositiveBucketCounts`,
  `NegativeOffset`, `NegativeBucketCounts`, and the same tail; summary `Count`,
  `Sum`, `ValueAtQuantiles.Quantile/Value`, `Flags`.
- Exemplars are stored as five parallel arrays in each of gauge, sum, histogram
  and exponential histogram: `Exemplars.FilteredAttributes`, `.TimeUnix`
  (DateTime), `.Value`, `.SpanId`, `.TraceId`.

Facts that matter for the comparison, each checked in the smoke run:

1. Times are whole seconds. The generator's points are on a 60 s grid, so no
   point is lost to rounding; two points of one series within one second would
   be indistinguishable. Exemplar times are seconds too.
2. There is no series identity. A series is, in the design, the resource, the
   scope and the point attributes. The table's key holds `cityHash64(Attributes)`
   only, so points of different hosts that share point attributes (the host name
   is a resource attribute) interleave inside one key range and are told apart by
   a hash computed at query time over `ResourceAttributes`, `ScopeName` and
   `Attributes`.
3. Maps are written in the order of a Go map, which is not stable, so the same
   attribute set can be stored in two key orders. The queries therefore hash
   `mapSort(...)` of the maps. The exporter's own key `cityHash64(Attributes)`
   is not sorted that way, so equal series can have two key hashes (the smoke
   data did not show it; the run counts it, see `series-hash-check`, phase 2).
4. No deduplication: a point sent twice is stored twice. The generator sends
   each point once.

No schema change is made for the headline. A tuned variant (a series-id column
in the key, `DateTime64` times, `Delta`/`DoubleDelta`/`Gorilla` codecs on
values, no map indexes) may be added later as a labelled extra if it is cheap.

## The six queries

The SQL is in `clickhouse-metrics/queries.sh`, one function per kind, with the
way each differs from the design in a comment above it; the exact text of each
run is in `results/RUN/queries.sql`. The window of c, d, e, f and the series
list is the last hour (the exemplars: the last 5 minutes) of the data of the
metric, to = last point + 1 s; the list covers all the data. Step 60 s, quantile
0.99, limit 100. All use `otel.*` tables; the series key is
`cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes))`.
Metric names to confirm against the generator: gauge `system.memory.usage`,
counter `system.network.io`, `gen_ai.client.token.usage`,
`gen_ai.client.operation.duration`; group keys `host.name`,
`gen_ai.request.model`.

Where the SQL cannot mean the same as the design:

- Whole seconds in, whole seconds out.
- No null buckets: a bucket with no point is a missing row, not a null.
- `incompatible` is not counted: a cell whose points have different bounds is
  NULL and nothing more.
- Series ids are 64-bit hashes, so "ordered by series id" is a different order
  and no `after` cursor exists. `limit` counts rows (the design's list counts
  names). There is no `truncated` flag.
- Exact distinct series (`uniqExact`) over the range, where the design reports
  the most series in one part.
- No 64 MiB state budget; ClickHouse's own memory limit (4 GB) applies.
- A point with the no-recorded-value flag is skipped (as the design), but
  that skipped point does not break the chain of its series for the cumulative
  rules (the design does break it).
- Sums over many series run in doubles, as the design's values do.

Per kind:

a. **List** (`a_list`): the five tables unioned, grouped by name, kind,
   temporality, monotonic, unit, with `count()` and `uniqExact(series)`. One form:
   no leading key column is bound, so only the daily partitions prune.
b. **Series of the token histogram** (`b_series_plain`, `b_series_pk`):
   `GROUP BY` the series hash, `ORDER BY` it, 100 rows with resource, scope name,
   attributes. The `pk` form adds bounds on `toStartOfHour(TimeUnix)`, which the
   sort key can use (a bound on `TimeUnix` alone cannot reach the third key
   column; the `minmax` index and the partition still apply to the plain form).
c. **`last` of a gauge** (`c_last_*`): per series and bucket `argMax(Value,
   TimeUnix)`, then summed per bucket (the design's group value is the sum of
   the series' lasts, with no look-back). Plain and `pk`.
d. **`rate` of a cumulative counter by host** (`d_rate_*`): the design's reset
   rule is implemented, not skipped: window functions over the series ordered by
   time give the predecessor; a point is a reset when `start != 0` and `start`
   differs from the predecessor's, or the value fell, and then adds its whole
   value; otherwise it adds the difference; the first point read adds its value
   only if its start is not 0 and not before `from - step`, else it is the
   baseline. Points from `from - step` serve as predecessors only. The increase is
   summed per host and bucket and divided by the bucket width. For delta data the
   form is the sum of the values per bucket (`TEMPORALITY=delta`). The host is the
   point attribute `host.name`, else the resource attribute.
e. **0.99 quantile of the duration histogram by model** (`e_quantile_*`): per
   point the increase of every bucket count by the same rule as d (a reset when
   the start changed, the total `Count` fell or the bounds changed; for delta the
   counts as they are), added per (model, bucket) with `sumForEach`; rank =
   q x total, the first bucket with a count above 0 whose running total reaches the
   rank, linear interpolation inside it, bucket 0 from 0 when its bound is
   positive, the overflow bucket returns the highest bound, total 0 gives NULL.
   The text of the design says "the reset rules above" for histograms without
   naming the value that must not fall; the total count is used. The exponential
   histogram quantile is not one of the six kinds and is not written.
f. **Exemplars of 5 minutes** (`f_exemplars_*`): `ARRAY JOIN` over the five
   exemplar arrays, points whose time is in range, ordered by series then point
   time (then exemplar time and trace id, which the design leaves open), 100
   rows. Plain and `pk` as b.

Headline rule (as experiment D): the faster of the two forms of a kind, if the
two answers are identical (the script compares the whole answer of both,
`forms-compared.tsv`); the plain form is always reported beside.

## Choices that could favour one side

- The server is fed directly by the generator; ClickHouse through the
  Collector. Rates, CPU and wall time are not like for like. The Collector's CPU
  and memory are shown beside ClickHouse's, never added.
- The exporter's schema is built for generic metrics with seven skipping indexes
  per table, and stores times in seconds. Tuned for these queries it would do
  better; this run says what a user gets with the exporter as shipped.
- ClickHouse is measured after `OPTIMIZE FINAL` on every table, the server
  after its own background compaction. ClickHouse's merge and OPTIMIZE CPU are
  reported separately.
- The SQL holds the design's counter and histogram rules by hand with window
  functions; the database has them built in. A ClickHouse user would more
  likely write the simpler `max - min` per bucket, which is faster and wrong on
  resets. This baseline uses the right form on purpose; the simpler one may be
  timed as a labelled extra.
- Result sizes: JSONEachRow rows against the server's one JSON object. Bytes
  received are comparable, not identical in structure.
- The server's answers cover only the points of the window that parts hold; so
  does ClickHouse. Neither side's query warms the other's cache: the server
  under test is restarted before its queries, ClickHouse too.
- `memory.peak` counts page cache of the cgroup on both systems.
- Synthetic data, one machine, one data set, no concurrency.
- Stand-in runs are only for proving the steps. They hold about 2,700 points.
  Their numbers (including the query times) say nothing.

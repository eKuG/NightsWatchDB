# Experiment F: a ClickHouse baseline for metrics

Experiment D measured logs in ClickHouse through the OpenTelemetry Collector's
ClickHouse exporter, with the exporter's own schema. This one does the same for
metrics: the data set `m1` of the metrics benchmark (the generator's metrics
mode, 200 hosts and the GenAI histograms over 24 h at 60 s) and the six metric
query kinds, so that the database this repository builds can be compared with
what a ClickHouse user gets without tuning. The method, the file layout and the
honesty rules are experiment D's. Every choice is written down here, including
the ones that could favour either side.

Status: the real data set has been run twice: `results/run1` (counts and storage valid, rates, CPU and latencies taken
on a busy machine and marked as such) and `results/run2`, the timed run on an idle machine, whose latencies, load rate,
CPU and memory are the ones to quote. The harness was first
proved on small stand-in data (`results/smoke-*`, never to be quoted as results) and the exponential-histogram
quantile on a small `--metrics-exp-hist` load (`results/exp-mini`, also not a result).

Run it (needs Docker and `python3`; about 45 minutes with the `zstd -19` reference):

    SOURCE=generator GEN_FLAGS='--no-content --traces 20000 --seed 1 --window 24h --metrics --metrics-interval 60s \
      --metrics-temporality cumulative --host-metrics 200' ./official-m1.sh run1

For the exponential-histogram variant add `--metrics-exp-hist` to the flags (the script then runs kind g in place of e).
Smoke run: `SOURCE=standin ./official-m1.sh smoke-cumulative` (about 2 minutes;
`TEMPORALITY=delta` for the delta forms of the queries).

## What is measured

- Data: the `m1` data set from the generator image built from this checkout
  (`docker build -t nwdb-expf-tracegen bench/tracegen`): `--no-content --traces 20000
  --seed 1 --window 24h --metrics --metrics-interval 60s --metrics-temporality cumulative
  --host-metrics 200`. Points are sent in OTLP gRPC, gzip, to the Collector, and the same
  requests are written to a volume with `--metrics-out-file` for the references. The generator
  also sends the 20,000 traces' spans (the exemplars point at them); the Collector has a traces
  pipeline into ClickHouse so that it does not refuse them. Only the metric tables are reported
  for storage, and the load time is shared with the spans.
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
  kind (all five tables together, and the spans). The Collector keeps running
  through the settle, as in experiment D, and is stopped after it (a stop flushes
  its queue); its CPU is reported for the load, for the settle and through both.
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

The SQL is in `clickhouse-metrics/queries.sh` (and `queries-exp.sh`), one function per kind, with the way each differs from the read
API (`cp9-read-api.md`, which replaced section D of the design) in a comment above it; the exact text of each run is in
`results/RUN/queries.sql`. The range is (from, to] and the buckets are (from + i x step, from + (i+1) x step], as the API (R6);
cumulative increases follow chains per (series, start) with the reset test of R20 to R22. The window of c, d, e, f and the series
list is the last hour (the exemplars: the last 5 minutes) of the data of the metric, to = the last stored second, from = to - 1 h;
the list covers all the data. Step 60 s, quantile 0.99, limit 100. All use `otel.*` tables; the series key is
`cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes))`. Metric names: gauge `system.memory.usage`, counter
`system.network.io`, `gen_ai.client.token.usage`, `gen_ai.client.operation.duration`; group keys `host.name` (a resource attribute)
and `gen_ai.request.model`.

Where the SQL cannot mean the same as the API:

- Whole seconds in, whole seconds out. A point is placed by the second its time falls in, so a point whose true time is just
  after a bucket edge on a whole second is stored on the edge and goes to the earlier bucket (an (a, b] bucket holds the edge
  second). `results/RUN/whole-second-effect.txt` counts the cells that differ from the same query on the true nanosecond times.
- No null buckets: a bucket with no point is a missing row, not a null. N = 0 gives NULL where the API gives "NaN".
- `incompatible` is not listed: a cell whose points have different bounds is NULL and nothing more.
- Series ids are 64-bit hashes, so "ordered by series id" is a different order and no `after` cursor exists. `limit` counts rows (the
  API's list counts names). There is no `truncated` flag.
- Exact distinct series (`uniqExact`) over the range; the API reports the most series in one part and counts whole parts.
- No 64 MiB state budget and no 100-group limit: ClickHouse's own memory limit (4 GB) applies. The API's limit of 100 listed groups
  would refuse kind d on 200 hosts; the SQL returns all 200.
- Values are doubles; the API takes integer differences in i128.
- The exporter does not store the exponential histogram's zero threshold, so a change of it cannot be a reset or an incompatible cell
  here; and negative buckets and points of one cell with different scales are not handled (see g).
- Group key text of non-string attribute values is not the API's text.

Per kind:

a. **List** (`a_list`): the five tables unioned, grouped by name, kind, temporality, monotonic, unit, with `count()` and
   `uniqExact(series)`. One form: no leading key column is bound, so only the daily partitions prune.
b. **Series of the token histogram** (`b_series_*`): `GROUP BY` the series hash, `ORDER BY` it, 100 rows with resource, scope name,
   attributes. The `pk` form adds bounds on `toStartOfHour(TimeUnix)`, which the sort key can use in principle.
c. **`last` of a gauge** (`c_last_*`): per series and bucket `argMax(Value, TimeUnix)`, then summed per bucket (R10; a series whose
   latest point is flagged adds nothing).
d. **`rate` of a cumulative counter by host** (`d_rate_*`): the API's rules, not skipped: window functions over the chain (series and
   start) ordered by time give the predecessor; a point whose value fell adds its whole value, otherwise the difference; the first point
   of a chain adds itself only if its time is after `from`, 0 < start < time and start >= `from` - max(step, 600 s), else it is the baseline. Points
   in (`from` - max(step, 600 s), `from`] serve as predecessors only; flagged and non-finite points are not points. Increases are summed per host and
   bucket and divided by the bucket width. Delta data: the sum of the values per bucket (`TEMPORALITY=delta`).
e. **0.99 quantile of the duration histogram by model** (`e_quantile_*`): per point the increase of every bucket count by the same rule
   (a point is a reset when its count fell, any bucket count fell or its bounds changed), added per (model, bucket) with `sumForEach`;
   rank = q x N, the first bucket with a count above 0 whose running total reaches the rank, linear interpolation inside it, bucket 0
   from 0 when its bound is positive, the overflow bucket returns the last bound.
g. **0.99 quantile when the duration metric is an exponential histogram** (`g_*`, with `--metrics-exp-hist`; not part of the six kinds
   until that variant is run): the same chains; the increases of positive buckets are aligned by absolute index (offset + position) and
   added per index with `ARRAY JOIN` and `GROUP BY`; the zero bucket ranks first; bucket j of scale s gives 2^((j + frac) x 2^-s). A scale
   change inside a chain is treated as a reset (the API resets on a rise and brings a lower scale down); points of one cell with
   different scales give NULL (the API brings them to the lowest scale).
f. **Exemplars of 5 minutes** (`f_exemplars_*`): `ARRAY JOIN` over the five exemplar arrays, points whose time is in range, ordered by
   series, point time, then stored order, 100 rows.

Headline rule (as experiment D): the faster of the two forms of a kind, if the two answers are identical (the script compares the whole
answer of both, `forms-compared.tsv`); the plain form is always reported beside. On `run1` the primary-key form selected the same granules
as the plain form (the table's primary key already prunes on `MetricName`; see `explain.txt`), so the two are the same query to ClickHouse.

Correctness of the SQL on the real data: the script decodes the request stream itself (`tools/metricwire`, standard library only) and
computes the answers of a, c, d, e (or g) and f from it with the same rules, on the same whole seconds; `smoke/compare.py` compares the
two (`reference-check.txt`). The same rules on true nanosecond times give `whole-second-effect.txt`.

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

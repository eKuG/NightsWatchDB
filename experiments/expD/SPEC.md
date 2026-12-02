# Experiment D: a ClickHouse baseline for logs

The earlier ClickHouse baseline (experiment A) covered traces. This one covers
logs: the data set `l1` and the seven log queries that the server was measured
on at checkpoint 8, loaded into ClickHouse through the OpenTelemetry Collector
with the ClickHouse exporter's own schema, unchanged. The aim is a comparison a
ClickHouse user would accept as fair, so every choice is written down here,
including the ones that could favour either side.

Run it: `./official-l1.sh run1` (needs Docker and `python3`; about 5 minutes a
run; set `SERVICE_LOGS=20000` for a smoke run). Raw output: `results/run1/`,
`results/run2/`. Findings: `results/RESULTS.md`.

## What is measured

Same as the server's run (`scripts/bench.sh`, dataset `l1`, profile `small`):

- Data: `tracegen --no-content --spans 30000 --seed 1 --window 24h
  --logs-per-span 2 --service-logs 5000000`, gzip, from the generator image
  built from this checkout (`docker build -t nwdb-tracegen:expd bench/tracegen`).
  5,060,388 log records and 30,194 spans. The spans are sent too, because the
  server stored them; the Collector has a traces pipeline into ClickHouse as
  well and only logs are reported.
- Load: wall time, records a second, ClickHouse CPU seconds and peak memory,
  rejected or dropped records.
- Storage: bytes of the active parts of `otel_logs`, per record, parts, indexes.
- Seven query kinds, newest 100 first, over the whole time range, 20 warm-up
  and 200 timed requests, one at a time, on the restarted server: p50, p95,
  p99, max, bytes received.
- Correctness: every query's predicate under `count()` against the counts the
  generator reports.

## Versions

| | Tag | Digest (multi-architecture index) |
|---|---|---|
| ClickHouse server | `clickhouse/clickhouse-server:26.11.7.10` | `sha256:307d2af270723594bc712088f1dc752c57701966d3d161e3ef64816db9b7ea3e` |
| Collector | `otel/opentelemetry-collector-contrib:0.166.0` | `sha256:3e18fe04181de50bdd72e23ad4a4d6214b54351e63d496f1c58127cc4541ad7f` |
| Helper (cgroup read of the Collector) | `alpine:3.24.3` | already on the machine |
| Generator | built from `bench/tracegen` at `ea34a8d` (Go 1.25 on bookworm, base digests in its Dockerfile) | |
| Query client | built from `experiments/expD/clickhouse-logs/chclient` (same base images) | |

ClickHouse 26.11 was the newest stable series on the day (26.10 was the
previous one, 26.8 is the long-term release). The newest tag on the registry
was 26.11.7.10; the upstream release 26.11.8.18 was published hours earlier
and had no image yet. The Collector 0.166.0 was the newest release. The
earlier trace baseline used ClickHouse 26.10.12.13 and Collector 0.165.0; a
newer pair is used here because it is the "current" one. The exporter's
trace and log tables are not the same thing, and this log table (below) uses
ClickHouse's full-text index, which the exporter enables for the server
version it connects to; the trace baseline's numbers are not reused here.

Host: Docker Desktop 29.9.3 on an Apple M4 Pro, 14 CPUs and 16 GB in the VM,
linux/arm64; the same machine and VM as the server's checkpoint 8 run, on the
same day, not interleaved.

## How it is run

- One network `nwdb-expd-net`, one volume `nwdb-expd-data`. Containers
  `nwdb-expd-clickhouse`, `nwdb-expd-collector`, `nwdb-expd-tracegen`, and the
  query client. All are removed at the end (`KEEP=1` leaves them).
- ClickHouse: `--cpus 2 --memory 4g --memory-swap 4g` (the server's profile
  `small`, with swap off as in `bench.sh`), `--ulimit nofile=262144:262144`
  (the image's recommendation), and `CLICKHOUSE_SKIP_USER_SETUP=1` so that the
  Collector in another container can log in as the passwordless `default` user
  on the private network. No server setting is changed: the memory limit
  needed none (ClickHouse sizes itself from the cgroup limit, 90% by default).
- Collector: not limited. It is the loader, as the generator is for the
  server. Config: `clickhouse-logs/collector.yaml`. The exporter creates its
  own schema (`create_schema` default true) and the schema is not touched. Only
  these differ from the exporter's defaults, each for a reason in the file:
  `sending_queue.block_on_overflow: true` (the default drops data when the
  queue is full, and the generator is synchronous, so blocking is the
  lossless choice) and `sending_queue.batch` enabled with `sizer: items`,
  `min_size: 5000`, `max_size: 10000`, `flush_timeout: 200ms` (the exporter
  README recommends batching inside the exporter and inserts of at least 5000
  rows, and says the batch processor can lose data). Everything else is the
  default: `compress: lz4`, `async_insert: true`, `ttl: 0`, `timeout: 5s`,
  10 consumers, queue of 1000 requests, retry 5 s to 30 s for 300 s.
- The generator sends 2000 log records a request; with a batch minimum of 5000
  items, each insert holds 6000 to 10000 rows.
- Load clock: from the `docker run` of the generator (about 1 s before its
  first request) until `count()` of `otel_logs` equals the generator's
  `records` and `count()` of `otel_traces` equals its `spans`, polled once a
  second. The time at which the logs alone were complete is recorded too. The
  generator's own elapsed time is recorded separately.
- CPU and memory: `cpu.stat` (user and system microseconds) and `memory.peak`
  of the ClickHouse container's cgroup, read from inside the container exactly
  as `bench.sh` reads the server's. CPU is the difference between before the
  first request and the end of the load. `memory.peak` is the peak since the
  container started; it includes page cache charged to the cgroup, as the
  server's figure does. The Collector's CPU is read from the cgroup of the
  Docker VM and reported separately, never added to ClickHouse's.
- Settling: after the load, wait until `system.merges` has been empty for 10
  polls (seconds) in a row; the time and the CPU spent are recorded. Then
  `OPTIMIZE TABLE otel.otel_logs FINAL`, as experiment A did (its `load.sh`
  ran it on every load), and wait until no merge is running. Storage is read
  at both points; the headline is after OPTIMIZE, as in experiment A, and
  compares with the server's compacted parts (one part per window). The
  OPTIMIZE time and CPU are recorded and are not part of the load figures.
- Storage: `system.parts` (active parts of `otel_logs`): `bytes_on_disk`,
  `data_compressed_bytes`, `data_uncompressed_bytes`,
  `secondary_indices_compressed_bytes`, parts; per index from
  `system.data_skipping_indices`; per column from `system.parts_columns`;
  `du -sb` of the table directory and of the whole data directory of the
  container (which also holds the `system.*` log tables and the traces table).
- Restart: `docker restart` (clean stop, 60 s grace) after settling, so that
  the queries run on a restarted server with empty caches, as the server's
  queries run after its restarts. The server's second restart is a `kill -9`
  after another small batch; ClickHouse gets the clean stop only.
- Queries: through ClickHouse's HTTP interface (port 8123) from a client
  container on the same Docker network, `POST` with the SQL as the body,
  `FORMAT JSONEachRow`, one request at a time on one keep-alive connection,
  20 warm-up and 200 timed per kind. The clock runs from sending the request
  to reading the last byte (as `bench/querybench` does, which is also Go
  `net/http`). The client is `clickhouse-logs/chclient/main.go` (stdlib only);
  expA's shell client times `clickhouse-client` over the native protocol and
  could not be pointed at HTTP. Bytes received are the response bodies, not
  compressed (ClickHouse's HTTP compression is off by default and the client
  does not ask for it).

## Parameters

The same as the server's run: the service is the most frequent among the
newest 1000 logs, ties by name (querybench's rule, evaluated on ClickHouse's
data), the five trace ids, the word (middle of the three sample words) and the
phrase are from the generator summary. The script compares them with the values
in the server's result file (`sales-copilot`; five ids; `get`; `mistral large`)
and writes `params-check.txt`. The time range is the generator's start to 25
hours later, as querybench's default.

## The seven queries

Every query is `SELECT *` (all columns of the row; the eight `MATERIALIZED`
Kubernetes columns are not returned by `*`, they are derived from
`ResourceAttributes`, which is returned), `ORDER BY Timestamp DESC LIMIT 100`,
with the time range predicate `R` =
`Timestamp >= fromUnixTimestamp64Nano(toInt64(1767225600000000000)) AND
Timestamp < fromUnixTimestamp64Nano(toInt64(1767315600000000000))`. The exact
text is in `results/run*/queries.sql`.

1. newest 100: `WHERE R`.
2. one service: `AND ServiceName = '<service>'`.
3. severity: `AND SeverityNumber >= 17`.
4. one trace: `AND TraceId = '<id>'`, cycling through the five ids.
5. a word: `AND hasToken(lower(Body), '<word>')`. The exporter's body index in
   this version is `INDEX idx_lower_body lower(Body) TYPE text(tokenizer =
   'splitByNonAlpha')`, a full-text index, not the token bloom filter of older
   exporter versions. It is used only when the query repeats `lower(Body)` and
   uses one of `hasToken`, `hasAllTokens`, `hasAnyTokens`, `hasPhrase`.
6. a phrase: `AND hasPhrase(lower(Body), '<phrase>')`: the tokens consecutive
   and in order, whatever separates them. A second spelling,
   `hasAllTokens(lower(Body), [w1, w2]) AND match(Body, '(^|[^[:alnum:]])w1[^[:alnum:]]+w2($|[^[:alnum:]])')`,
   is timed too. (The index in this version stores no token positions
   (`support_phrase_search` is experimental and off), so the index narrows the
   candidates and ClickHouse checks the rows.)
7. the tenth page: `LIMIT 100 OFFSET 900` (common form), and a keyset form
   `AND Timestamp < <timestamp of the 900th row>` with `LIMIT 100`.

Extra forms, timed and reported next to the headline form:

- Naive forms for 5 and 6: `Body ILIKE '%<word>%'` and `Body ILIKE '%<phrase>%'`.
- Kinds 1, 2, 3, 7 with `ORDER BY toStartOfFiveMinutes(Timestamp) DESC,
  Timestamp DESC`, which follows the table's sort key `(toStartOfFiveMinutes(
  Timestamp), ServiceName, Timestamp)` and gives the same order. The headline
  for these is the faster of the two forms of each kind, stated per row.

Headline rule: for 1 to 3, the faster of the plain and the primary-key-ordered
form (identical results, checked); for 4, the only form; for 5 and 6, the form
that uses the index and gives the right answer (the naive form is reported; for
the phrase it is also wrong on this data); for 7, the faster of OFFSET and
keyset.

## Choices that could favour one side

- The server is fed directly by the generator; ClickHouse is fed through the
  Collector. Ingest rates, CPU and wall time are not like for like. ClickHouse's
  CPU is the ClickHouse container only; the Collector's CPU is shown beside it.
- The schema is the exporter's, built for generic log search with many indexes
  (eight full-text indexes, seven of which are on attribute maps and the trace
  id, and one on the body). Tuned for these seven queries it would do better.
- ClickHouse is measured after `OPTIMIZE FINAL`, as experiment A. The server
  compacts in the background by its own policy; both end as one part per day or
  window, but ClickHouse's extra merge CPU is reported separately.
- The server's request path includes gzip decompression; so does ClickHouse's
  (the Collector decompresses, ClickHouse receives lz4).
- Response format: ClickHouse returns JSONEachRow (one JSON object per row,
  nested maps), the server returns one JSON object with a `logs` array. Bytes
  received are comparable but not identical in structure.
- The server's `logs_page10` follows nine cursors in a row and times the
  tenth; ClickHouse's OFFSET form is one request and the keyset form is one
  request with the boundary known in advance (taken from a query run before the
  timing). Both are one request of the timed kind; the server's cursor walk
  costs nine more requests that are not timed.
- The sort key (timestamp) is not unique: records of a burst share a
  millisecond. The server orders deterministically within ties; the SQL form
  does not, so the page boundary can fall inside a group of equal timestamps.
  The script measures this (`page9-ties.tsv`, `repeat.tsv`, `forms-compared.tsv`).
- `memory.peak` counts page cache of the cgroup on both systems.
- Synthetic logs, one machine, one data set, no concurrency.

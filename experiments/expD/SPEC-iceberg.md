# Experiment D, second baseline: Apache Iceberg and DuckDB for logs

[SPEC.md](SPEC.md) describes the ClickHouse baseline for the same data set. This one stores the
same log records as an Apache Iceberg table (Parquet data files) and answers the same seven
queries with DuckDB. Iceberg is a table format, not a server, and no OpenTelemetry Collector
exporter writes it, so the loader and the table layout are ours. The comparison is informative for
stored bytes against a columnar lake format and for what scan-style queries cost; it cannot show
ingest, durability per request, concurrency, or how a search index behaves. Every choice that could
favour one side is written down below, as in SPEC.md and experiment A.

Run it: `./official-l1-iceberg.sh iceberg-run1` (needs Docker and `python3`; about 12 minutes a
run; `SERVICE_LOGS=20000` for a smoke run). Raw output: `results/iceberg-run1/`,
`results/iceberg-run2/`. Findings: `results/RESULTS-iceberg.md`.

## What is measured

- Data: the same generator run as the server's and ClickHouse's runs (`tracegen --no-content
  --spans 30000 --seed 1 --window 24h --logs-per-span 2 --service-logs 5000000`), but written to a
  file instead of sent: `--logs-out-file` (length-prefixed `ExportLogsServiceRequest` messages) and
  `--out-file` (the spans, not used), into a Docker volume. The script compares the generator's
  summary with the parameters of the server's run (`params-check.txt`).
- Load: wall time, CPU seconds and peak memory of the loader container, read from its cgroup.
  This is "bulk conversion by a Python loader". It is not an ingest rate: no server accepts
  requests, nothing is durable per request, and the input is a file already in memory-friendly
  order. It must not be compared with the server's 173,248 records a second or ClickHouse's
  218,083.
- Storage: bytes of the table directory split into data files (`*.parquet`) and metadata
  (manifests, manifest lists, `*.metadata.json`; the catalog file counted apart), per record,
  files, row groups, and Parquet's compressed size of each column from the file footers.
- Seven query kinds, newest 100 first, whole range, 20 warm-up and 200 timed, one at a time,
  in one DuckDB process: p50, p95, p99, max, rows returned.
- Correctness: `count(*)` under each query's predicate against the generator's figures.
- What each kind read: `EXPLAIN ANALYZE` of the first query of each kind (files and row groups
  scanned, data read).

## Versions

| | Version | Digest |
|---|---|---|
| Python base image | `python:3.13-slim-bookworm` | `sha256:f0fa218d5b06f9b9235024fa061cde2cb141f726de52134471053d2d9b5324a3` (multi-architecture index) |
| PyIceberg (loader) | 0.12.0 (released 2026-09-01), with `pyiceberg-core` 0.10.1 | pinned in `iceberg-logs/Dockerfile.loader` |
| PyArrow (Parquet writer) | 26.0.1 (`parquet-cpp-arrow version 26.0.1` in the footers) | |
| `opentelemetry-proto` / protobuf | 1.45.3 / 7.36.2 | |
| SQLAlchemy (SQLite catalog) | 2.1.9 | |
| DuckDB (Python) | 2.0.1 (released 2026-11-20), `iceberg` extension build `f979b5b28a`, installed at image build time | pinned in `iceberg-logs/Dockerfile.query` |
| Generator | built from `bench/tracegen` at the commit of this checkout | |
| Host | Docker Desktop 29.9.3 on an Apple M4 Pro, 14 CPUs and 16 GB in the VM, linux/arm64 | same machine and VM as the other two runs |

Every Python package is pinned (`==`); `results/*/pip-freeze-*.txt` lists what the images held.
The image builds download the packages and the extension; nothing is downloaded when the timed
parts run.

## What the documentation says, and what the libraries did

Looked up on 2026-12-02. Where a page could not be read completely or did not answer, the
behaviour was tested, and what was found is in the next section.

- PyIceberg (py.iceberg.apache.org, 0.12): the SQL catalog takes a SQLAlchemy `uri`; SQLite
  "is intended only for exploratory or development use". Parquet write properties and their
  defaults: `write.parquet.compression-codec` `zstd`, `write.parquet.compression-level` unset
  ("PyIceberg decides"), `write.parquet.row-group-limit` 1,048,576 rows,
  `write.parquet.page-size-bytes` 1 MB, `write.parquet.page-row-limit` 20,000,
  `write.parquet.dict-size-bytes` 2 MB. `write.target-file-size-bytes` is not on that page; the
  0.12 source has 512 MB as the default. Timestamps: `TimestampType` is microsecond;
  nanosecond timestamps (`timestamp_ns`) need format version 3. Compaction: the API page calls it
  planned; the only maintenance call is `expire_snapshots`. `add_files` registers existing Parquet
  files without rewriting. The page does not say whether `append` applies the table's sort order.
- Iceberg (iceberg.apache.org, Configuration): `write.format.default` `parquet`,
  `write.parquet.compression-codec` `zstd`, compression level unset, row-group size 128 MB (Java
  writer), page 1 MB, dictionary 2 MB. The format version of a new table is 2 in these tools.
- DuckDB `iceberg` extension (duckdb.org, 2.0 documentation): `iceberg_scan` accepts a table
  directory (needs a `version-hint.text`, an explicit `version`, or
  `unsafe_enable_version_guessing`) or the path of one `*.metadata.json`; the option
  `metadata_compression_codec` reads a gzip-compressed metadata file; `allow_moved_paths` for tables
  that were moved; time travel by snapshot id or timestamp. The pages read say nothing about what
  is pushed down; `EXPLAIN ANALYZE` reports files and row groups scanned ("Row Groups Scanned: n / m"),
  and that is what is reported here.

## What did not work as documented or was missing (findings)

1. PyIceberg 0.12.0 cannot write format version 3 (`NotImplementedError: Writing V3 is not yet
   supported`), so nanosecond timestamps are not available. The table stores microseconds in the
   timestamp column plus a small integer column with the nanoseconds below the microsecond
   (0 to 999), so the exact value is `ts * 1000 + remainder`. The first version of the loader used full
   64-bit nanosecond columns, which cost about 8.8 bytes a record each in the smoke data; they were
   replaced before the official runs (35% fewer bytes in the smoke run).
2. PyIceberg 0.12.0 has no compaction. The documented alternative used: read each day's rows,
   sort them, and `overwrite` that partition (`dynamic_partition_overwrite` refuses a `day()`
   partition spec in 0.12: `ValueError ... non-identity-transform`), then expire the older
   snapshots, then delete the data files and manifests that the surviving snapshot does not
   reference (`expire_snapshots` in 0.12 drops snapshot entries only and deletes no file). The
   old `*.metadata.json` files stay, as Iceberg's metadata log keeps them.
3. PyIceberg's `append` does not apply the table's sort order: the sort order is recorded in the
   table metadata, and the rows are sorted by the loader (in the compaction step). This is
   checked in the footers of the files written by `append` (unsorted batches) and after
   compaction.
4. `partition by day(ts)` through `append` needs `pyiceberg-core` (a Rust extension) for the
   transform; it is not a dependency of the base package.
5. The SQLite catalog file (`catalog.db`) is not part of the Iceberg table; it is counted in
   the total and shown apart.

## The table

One table `logs.otel_logs`, format version 2, one column per OTLP log field, every column
optional. The loader's types, with the reason for each choice:

| Column | Iceberg type | Notes |
|---|---|---|
| `ts` | `timestamptz` (microseconds) | the filing time: `time_unix_nano`, or `observed_time_unix_nano` when the record has none (OpenTelemetry's rule, and what both servers do); the column partitioned, sorted and queried on; null only if both are 0 (none occurs) |
| `ts_ns_rem` | `int` | nanoseconds below the microsecond, 0 to 999: `ts` * 1000 + `ts_ns_rem` is the filing time exactly |
| `time_absent` | `boolean` | true when `time_unix_nano` was 0; the time as sent is then 0, otherwise the filing time. The smallest lossless form found: one boolean (dictionary and run-length encoded) instead of a second timestamp |
| `observed_ts`, `observed_ts_ns_rem` | `timestamptz`, `int` | `observed_time_unix_nano` the same way; both null when it was 0 |
| `severity_number` | `int` | |
| `severity_text` | `string` | |
| `body` | `string` | string bodies as they are; any other body type would be JSON text (none occurs in this data: the loader counts them, `non_string_bodies`) |
| `trace_id`, `span_id` | `fixed(16)`, `fixed(8)` | fixed binary, not hex text: half the bytes before compression and exactly what OTLP carries; null when absent. A hex string would be friendlier to ad-hoc SQL; DuckDB reads them as BLOB (`unhex('...')`) |
| `flags`, `dropped_attributes_count` | `long` | `uint32` in OTLP |
| `event_name` | `string` | |
| `service_name` | `string` | its own column, also left in `resource_attributes` |
| `resource_attributes`, `scope_attributes`, `log_attributes` | `map<string,string>` | integers, booleans and doubles as their text, everything else as compact JSON; one value type is the common layout for OTel in columnar tables, and loses the original value type (a text `"200"` and an integer 200 are the same) |
| `resource_dropped_attributes_count`, `resource_schema_url`, `scope_name`, `scope_version`, `scope_dropped_attributes_count`, `scope_schema_url` | `long` / `string` | |

Records without a time: the generator leaves `time_unix_nano` out of some records (100,173 of
5,060,388, 2.0%). They are filed under their observed time, so every count with the query time range
equals the generator's, which is a condition for calling a run official (`counts.tsv`). `time_absent`
and the observed-time columns keep what was sent.

**Nothing a record holds is dropped.** Checked by `load.py` after the load, for both
configurations: every 500th record is decoded again from the protobuf (the library's JSON mapping, a
different path from the loader's own conversion), looked up in the table by its filing time, rebuilt to the nanosecond from `ts` and `ts_ns_rem`,
and compared on all 22 fields (the time as sent and the observed time rebuilt from the columns), and
the table's row count is compared with the number of records decoded. `verify` in `load.json`: mismatches must be 0.

## The two configurations

**Headline: what a careful Iceberg user sets for logs, nothing exotic.**

- Partition spec `day(ts)`, sort order `ts` ascending recorded in the table, Parquet with zstd
  at **level 3**, set with the documented table property `write.parquet.compression-level` (the
  level of the ClickHouse exporter's schema and a common choice). The library default is not
  documented by PyIceberg ("PyIceberg decides"); measured on a test column, PyArrow's default
  gives the same size as level 1, so it is level 1; a third table, the headline layout with the level
  left unset (`headline-level1`), reports the size at the default. Dictionary encoding and column statistics on (PyArrow's defaults, and
  the Parquet files show `RLE_DICTIONARY` in every column), row groups at the default limit of 1,048,576 rows,
  page 1 MB, target file size 512 MB.
- Loaded in batches of 250,000 records (21 appends, each splitting into files per day), then
  compacted as described above: rows of a day sorted by `ts`, `ts_ns_rem`, `observed_ts`,
  `observed_ts_ns_rem`. Expected one file per day (a day is about 90 MB); the result is five files
  (four for the first day) of about 23 MB: PyIceberg splits output by the size of the data in memory,
  before encoding and compression, and the 512 MB target (explicitly set) therefore gave about
  1.3 million rows a file. Storage is measured after compaction, as
  ClickHouse is measured after `OPTIMIZE FINAL` and the server after its compaction.
- The loader time reported for this configuration includes decoding, appending and compaction.

**Default: the table as the writer leaves it, no thought.** No partition spec, no sort order, no
property set (zstd, which is PyIceberg's default codec, at PyArrow's default level, which is 1;
format version 2 as the writer chooses), the same batches appended and left as the
appends wrote them. Storage only. Its purpose is to show how much the choices in the headline
matter. The same loader and the same read-back check are used.

The `*.metadata.json` files are written uncompressed by PyIceberg 0.12; DuckDB reads the metadata
file by its path. (A property `write.metadata.compression-codec = gzip` was tried first and was not
honoured by the writer; it is not set. The DuckDB documentation says only gzip-compressed metadata
is supported, but the uncompressed file is read without an option.)

## How it is run

- Volumes `nwdb-expd-ice-data` (generator output) and `nwdb-expd-ice-wh` (both warehouses),
  containers `nwdb-expd-ice-gen`, `nwdb-expd-ice-loader-run`, `nwdb-expd-ice-query-run`; images
  `nwdb-expd-ice-loader` and `nwdb-expd-ice-query` (kept), the generator image `nwdb-tracegen:expd`.
  Containers and volumes are removed at the end.
- Generator: as in `official-l1.sh`, with `--logs-out-file` and `--out-file`; a no-content run
  still needs a corpus directory, made as `scripts/bench.sh` does.
- Loader: `iceberg-logs/load.py`, one run per configuration, not limited (it is ours, as
  the Collector is in the ClickHouse baseline). CPU: `cpu.stat` of its cgroup; peak memory:
  `memory.peak` (counts page cache), both read inside the container.
- Queries: `iceberg-logs/queries.py`, one Python process in a container limited as the others:
  `--cpus 2 --memory 4g --memory-swap 4g`, DuckDB `SET threads = 2` and `SET memory_limit =
  '4GB'`. It opens DuckDB once, loads the extension, creates a view
  `logs AS SELECT * FROM iceberg_scan('<metadata file>')`, and runs each query 20 times unmeasured
  and 200 times timed, one at a time. Each timed query runs `execute()` and `fetchall()`: every
  column of every returned row, as Python objects (maps as dicts). The clock runs inside the
  process: **there is no network hop and no JSON encoding**, which favours DuckDB against the server
  and ClickHouse, both measured over HTTP from another container. A service that wrapped DuckDB
  would add its own transport.
- The DuckDB documentation presents `iceberg_scan('<path or metadata file>')` as the way to read a
  local table and documents no setting that keeps the metadata loaded between queries; `ATTACH` is for
  REST catalogs only (none was run). So the headline is the per-call form: one `iceberg_scan` (through a
  view) per query, which binds the scan, and reads the table metadata, each time. The kind
  `0_bind_only` (not one of the seven) plans a query that reads no row, the floor of that cost.
- Extra rows, labelled NOT Iceberg (`pq_*` in `queries.jsonl`): the same queries on the table's current
  Parquet files through `read_parquet` (a glob, no table metadata), so the cost of the table
  format's planning can be told from the cost of scanning Parquet.
- The process is new when the queries start and the data files were written minutes earlier by
  another container, so the Docker VM's page cache probably holds them. Cold and warm were not
  separated (as in SPEC.md).

## Parameters and queries

The same as the server's run, as in SPEC.md: the service is the most frequent among the newest
1000 logs (ties by name), the five trace ids, the word (the middle of the three sample words) and
the phrase are from the generator summary; time range from the generator's start to 25 hours
later. `R` = `ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600)`. Every query
is `SELECT *`, `LIMIT 100`, newest first.

1. `WHERE R ORDER BY ts DESC LIMIT 100`
2. plus `AND service_name = '<service>'`
3. plus `AND severity_number >= 17`
4. plus `AND trace_id = unhex('<id>')`, the five ids in turn
5. headline `AND regexp_matches(lower(body), '(^|[^a-z0-9])<word>($|[^a-z0-9])')`: the word as a whole
   token, case folded, boundaries any non-alphanumeric byte (the bodies are ASCII); beside it
   `AND body ILIKE '%<word>%'`
6. headline `AND regexp_matches(lower(body), '(^|[^a-z0-9])<w1>[^a-z0-9]+<w2>($|[^a-z0-9])')`: the two
   words adjacent, any separator; beside it `body ILIKE '%<w1> <w2>%'`, which finds nothing
   because the data has a hyphen (`mistral-large-latest`)
7. `LIMIT 100 OFFSET 900`, and the keyset form `AND ts < make_timestamp(<microseconds of the
   900th row>)`; headline the faster by median. The boundary is read once before the timing.

Headline rule: kinds 1 to 4 the only form; 5 and 6 the regular expression (the correct answer);
7 the faster form. The exact SQL is in `results/*/queries/queries.sql`.

Correctness: `queries/counts.tsv` compares `count(*)` under each predicate, with and without the
time range, with the generator. Pairs that differ are explained in the results.

## Choices that could favour one side

- No network hop and no result serialisation in this client; the other two are over HTTP.
- DuckDB is one of several engines that read Iceberg (Spark, Trino, Athena, ClickHouse itself,
  DataFusion...). Another engine would give other query times on the same files.
- The layout is ours: partition by day, sort by time. A sort by service or trace id would help
  kinds 2 and 4 and hurt kind 1 (see the results).
- The table is small: 88 MB of Parquet in five data files; scans are cheap because
  everything fits in memory and in the page cache.
- The headline's storage is after our compaction step (sorted, rewritten per day); the default
  configuration is reported to show the other end.
- The headline and the default table differ in partition, sort, compression level and file layout
  together; the effect of the sort alone on bytes was not isolated.
- Row groups are PyIceberg's default limit (1,048,576 rows): nine row groups for the whole table.
  Smaller row groups give DuckDB finer statistics to skip with; no other size was tried.
- The SQLite catalog file is counted in the total but is not part of Iceberg's table.
- Synthetic logs, one laptop in Docker, one data set, one client at a time.

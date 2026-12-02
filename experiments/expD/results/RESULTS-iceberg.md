# Experiment D result: Apache Iceberg and DuckDB baseline for logs (dataset l1)

Two runs on 2026-12-02, each from fresh volumes, with `official-l1-iceberg.sh`
(`iceberg-run1` and `iceberg-run2`; the headline is `iceberg-run2`). Docker Desktop 29.9.3 on an
Apple M4 Pro (14 CPUs, 16 GB in the VM), linux/arm64, `docker ps` empty before both runs
(`iceberg-run*/docker-ps-before.txt`). Table written by PyIceberg `0.12.0` (PyArrow `26.0.1`,
`pyiceberg-core` `0.10.1`) from the generator's own OTLP file, queried with DuckDB `2.0.1` and its
`iceberg` extension (build `f979b5b28a`) in one process in a container limited to 2 CPUs and 4 GB
(`threads = 2`, `memory_limit = '4GB'`). Python base image
`python:3.13-slim-bookworm@sha256:f0fa218d5b06f9b9235024fa061cde2cb141f726de52134471053d2d9b5324a3`.
Method and every choice: [SPEC-iceberg.md](../SPEC-iceberg.md). The loader and the layout are ours:
there is no standard path from OTLP to Iceberg.

## Where Iceberg with DuckDB is ahead, and where it is not

Ahead:

- **Stored bytes per record.** 17.47 bytes a record for the whole table directory after
  compaction (88,054,248 bytes of Parquet, 316,748 of metadata, 20,480 of SQLite catalog file;
  88.4 MB for 5,060,388 records), against 20.63 for ClickHouse (indexes included), 33.5 for the
  server and 22.9 for the zstd level 3 reference of the request stream (16.9 at level 19). That is
  1.2 times smaller than ClickHouse and 1.9 times smaller than the server. Two cautions: ClickHouse's
  20.63 includes 8.8 bytes a record of full-text indexes, its data columns alone are 11.8 bytes a
  record (smaller than this table's 17.4), and this table has no index of any kind.
- **The layout choices matter little for bytes.** The table as the writer leaves it (no
  partition, no sort, 21 files) is 18.98 bytes a record, 8.6% larger than the headline.
- **What a sorted layout makes cheap.** The newest 100, one service and the keyset page take
  5.6, 5.6 and 17.2 ms at the median; they are still slower than ClickHouse (2.4, 2.8, 5.0 ms) and
  the server (0.45, 0.45, 1.2 ms), so no query of the seven is ahead.

Behind the server and ClickHouse:

- **All seven queries at the median against the server** (0.45 to 9.7 ms): 12.3 times slower for
  the newest 100, 12.4 for one service, 8.2 for severity, 8.8 for one trace, 38.6 for a word, 38.8
  for a phrase, 14.5 for the tenth page (keyset form). Against ClickHouse: 2.3, 2.0, 2.8, 7.6, 20.3,
  18.4 and 3.4 times slower. This is with DuckDB measured inside the process, without a network hop
  and without JSON encoding, which the other two have.
- **Word and phrase search: 374 ms**, a scan of the whole body column (about 2.1 million of the 5.06
  million rows are tested before 100 matches are found). The format has no text index.
- **Trace lookup: 35.5 ms**, a scan of the trace id column of every row group; the statistics of a
  random id do not exclude any row group.
- **Memory of the loader** (below): 7.8 GiB at the peak for the headline conversion (it holds a day
  in memory to sort it); the unsorted default conversion needed 0.8 GiB.

## Headline table

Server: `docs/benchmarks/server/20261202T131827Z-4d067b2d4f-l1-small.md` (commit `4d067b2d4f`,
same machine, same day, not interleaved). ClickHouse: [RESULTS.md](RESULTS.md), run 2. Iceberg and
DuckDB: `iceberg-run2`, run 1 in brackets. Same data: 5,060,388 log records, 697.6 MB of OTLP
requests before compression.

| | Iceberg + DuckDB run 2 (run 1) | ClickHouse | Server | zstd reference |
|---|---|---|---|---|
| Stored bytes (data files + metadata + catalog file) | 88,391,476 (88,391,545) | 104,413,943 | 169,485,452 | 115.7 MB (level 3) |
| Of which data files / metadata / catalog file | 88,054,248 / 316,748 / 20,480 | 104.4 MB all in parts | | |
| Bytes per record, total | 17.47 (17.47) | 20.63 | 33.5 | 22.9 (level 3), 16.9 (level 19) |
| Bytes per record, data files only | 17.40 | 20.63 | | |
| Data files, row groups | 5 files, 9 row groups | 2 parts | 99 parts | |
| Bytes per record, table as the writer leaves it | 18.98 (21 files, 21 row groups) | 21.29 before OPTIMIZE FINAL | | |
| Bytes per record, headline layout at the library's default zstd level (1) | 17.89 | | | |
| Bulk conversion by a Python loader, wall time | 34.7 s (34.9) | not comparable | not comparable | |
| Same, CPU seconds, user + system | 41.4 (42.8) | | | |
| Same, peak memory of the container | 7,763 MiB (7,575) | | | |
| p50 / p99 ms, newest 100 | 5.582 / 44.999 (5.744 / 46.802) | 2.378 / 2.961 | 0.454 / 0.615 | |
| p50 / p99 ms, newest 100 of one service | 5.612 / 45.902 (5.791 / 48.016) | 2.769 / 3.419 | 0.452 / 0.584 | |
| p50 / p99 ms, severity >= 17 | 13.474 / 213.567 (13.285 / 218.795) | 4.752 / 5.312 | 1.638 / 1.824 | |
| p50 / p99 ms, one trace | 35.519 / 40.719 (34.328 / 39.926) | 4.652 / 13.682 | 4.026 / 5.536 | |
| p50 / p99 ms, a word (`get`) | 374.014 / 388.438 (373.654 / 390.691) | 18.439 / 51.298 | 9.701 / 10.12 | |
| p50 / p99 ms, a phrase (`mistral large`) | 374.602 / 393.755 (393.793 / 457.889) | 20.334 / 56.852 | 9.658 / 10.4 | |
| p50 / p99 ms, tenth page of 100 | 17.169 / 229.941 (17.311 / 236.535) | 5.040 / 21.124 | 1.183 / 1.574 | |

Headline form of each query (details in the next table): 1 to 4 the only form; 5 and 6 the regular
expression that matches the word and the phrase as tokens (the `ILIKE` forms are beside them); 7 the
keyset form, because its median was lower in both runs (17.2 against 228 ms for `OFFSET 900`).

How much the two runs differ: stored bytes 0.0001% (the data files are identical to the byte; the
metadata differs by 69 bytes); loader wall time 0.5%, CPU 3.3%, peak memory 3.4%. Query medians
differ by 0.1% to 4% (the phrase regex by 5%: 374.6 and 393.8 ms); p95 and p99 move more, and for
the queries that stop early (newest 100, one service, severity, keyset page) p95 and p99 are
bimodal: most requests finish in 5 to 17 ms and a fraction in 40 to 230 ms, see the note below.

What each number includes:

- **Stored bytes:** every byte under the table's warehouse directory after compaction: `*.parquet`
  files, Avro manifests and manifest list, `*.metadata.json` files (26: Iceberg's metadata log of
  the 24 commits is kept), plus the SQLite catalog file (`catalog.db`, 20,480 bytes, not part of an
  Iceberg table). `load.json` shows that no data file, manifest or manifest list is on disk that the
  current snapshot does not reference (`unreferenced_files_left`: 0 in all headline runs). The
  default-configuration table has 20 such files: the manifest lists of its 20 earlier snapshots,
  which its snapshot log still references; it was not cleaned because it was left as the writer
  leaves it.
- **Loader:** the container that decodes the request file, converts and appends in 21 batches of
  250,000 records and compacts. Phases of the headline (run 2): decode and convert 25.3 s, appends
  4.2 s, compaction 3.3 s (10.0 CPU-seconds; the 3.3 s is wall time of the per-day rewrite). The
  container had no limit. Peak memory is `memory.peak` of its cgroup, which counts page cache. It
  is **bulk conversion by a Python loader and is not an ingest rate**: no server accepts requests,
  nothing is durable per request, the input is a file. It must not be compared with 173,248 or
  218,083 records a second.
- **Queries:** one DuckDB process, 20 warm-up and 200 timed per kind, one at a time, each timed query
  `execute()` plus `fetchall()` (every column of every row as Python objects, maps as dicts), clock
  inside the process. The container used 2,769 CPU-seconds and peaked at 1,419 MiB for the whole
  query phase (all 22 kinds, 4,840 requests, including the `read_parquet` kinds).

## Count comparisons (run 2; run 1 identical)

`queries/counts.tsv`: `count(*)` under each query's own predicate, time range applied, against the
generator's summary. The records that have no `time_unix_nano` (100,173, 2.0%) are filed under their
observed time, as OpenTelemetry's rule says and as both servers do; without that the in-range count
would be 4,960,215 and could not be compared.

| What | Generator | Iceberg + DuckDB | |
|---|---|---|---|
| All records | 5,060,388 | 5,060,388 | equal |
| Records inside the query time range | 5,060,388 | 5,060,388 | equal |
| `service_name = 'sales-copilot'` | 6,640 | 6,640 | equal |
| `severity_number >= 17` (`error_records`) | 203,641 | 203,641 | equal |
| `severity_text = 'ERROR'` | 203,641 | 203,641 | equal |
| `trace_id IS NOT NULL` (`with_trace_id`) | 60,388 | 60,388 | equal |
| Trace `e0cb9be7...` | 4 | 4 | equal |
| Trace `1f5800d2...` | 248 | 248 | equal |
| Trace `09a75512...` | 6 | 6 | equal |
| Trace `0205d7fe...` | 102 | 102 | equal |
| Trace `1fb58cfa...` | 224 | 224 | equal |
| Word `get`: `regexp_matches(lower(body), '(^|[^a-z0-9])get($|[^a-z0-9])')` | 2,596 | 2,596 | equal |
| Word `get`: `body ILIKE '%get%'` | 2,596 | 2,596 | equal |
| Phrase `mistral large`: `regexp_matches(lower(body), '(^|[^a-z0-9])mistral[^a-z0-9]+large($|[^a-z0-9])')` | 1,722 | 1,722 | equal |
| Phrase: `body ILIKE '%mistral large%'` | 1,722 | 0 | different |

The parameters the script derived equal the server's (`params-check.txt`: records, error_records,
with_trace_id, the word, the phrase and its count, the five trace ids, the service's count).
The one difference is explained by the data as in the ClickHouse baseline: the two words of the
phrase are separated by a hyphen in the data (`mistral-large-latest`), so the substring search with
a space finds nothing, in all 200 requests (0 results in `queries.jsonl`). The word `get` is a whole
token everywhere it occurs here, so the substring form returns the same rows (`forms-compared.tsv`);
on other data `ILIKE '%get%'` would also match `target`.

Nothing a record holds was lost: in both runs, for all three tables, every 500th record (10,121 of
them) was decoded again from the protobuf and found in the table, compared on all 22 fields, with the
nanosecond values rebuilt from the microsecond column and the remainder; 0 mismatches; the row
count equals the number of records decoded (`*/load.json`, `verify`). All bodies are strings
(`non_string_bodies`: 0).

## Queries: every form that was timed

200 requests per form after 20 warm-up, one at a time, run 2 (run 1 in
`iceberg-run1/queries/queries.jsonl`). Rows are summed over the 200 requests (20,000 = 100 a
request). Bold: the headline form. The kinds `pq_*` are **not Iceberg**: the same SQL on the
table's current Parquet files read with `read_parquet`, with no table metadata.

| Form | p50 ms | p95 ms | p99 ms | max ms | Rows |
|---|---|---|---|---|---|
| 0 floor: plan a query that reads no row (`WHERE false`) | 0.466 | 0.530 | 0.581 | 0.687 | 0 |
| **1 newest, `ORDER BY ts DESC LIMIT 100`** | 5.582 | 39.152 | 44.999 | 49.275 | 20000 |
| **2 service** | 5.612 | 39.606 | 45.902 | 49.793 | 20000 |
| **3 severity >= 17** | 13.474 | 26.865 | 213.567 | 219.647 | 20000 |
| **4 one trace** (five ids in turn) | 35.519 | 39.881 | 40.719 | 41.397 | 12400 |
| **5 word, regular expression on `lower(body)`** | 374.014 | 386.774 | 388.438 | 390.374 | 20000 |
| 5 word, naive `body ILIKE '%get%'` | 190.130 | 195.734 | 199.186 | 202.052 | 20000 |
| **6 phrase, regular expression, adjacent, any separator** | 374.602 | 387.957 | 393.755 | 397.170 | 20000 |
| 6 phrase, naive `body ILIKE '%mistral large%'` (wrong: 0 rows) | 204.020 | 211.088 | 213.571 | 215.446 | 0 |
| 7 tenth page, `OFFSET 900` | 228.129 | 244.106 | 251.033 | 251.769 | 20000 |
| **7 tenth page, keyset** | 17.169 | 225.911 | 229.941 | 238.206 | 20000 |
| `read_parquet` (not Iceberg), 0 floor | 0.376 | 0.391 | 0.405 | 0.466 | 0 |
| `read_parquet`, 1 newest | 630.449 | 658.371 | 667.256 | 679.054 | 20000 |
| `read_parquet`, 2 service | 191.914 | 200.991 | 204.389 | 205.905 | 20000 |
| `read_parquet`, 3 severity | 528.937 | 546.216 | 557.309 | 577.933 | 20000 |
| `read_parquet`, 4 trace | 28.044 | 41.150 | 43.153 | 46.374 | 12400 |
| `read_parquet`, 5 word, regular expression | 859.981 | 881.512 | 897.137 | 918.540 | 20000 |
| `read_parquet`, 5 word, `ILIKE` | 444.590 | 456.218 | 469.416 | 481.522 | 20000 |
| `read_parquet`, 6 phrase, regular expression | 888.558 | 904.407 | 908.363 | 913.501 | 20000 |
| `read_parquet`, 6 phrase, `ILIKE` (0 rows) | 199.360 | 205.618 | 207.799 | 214.781 | 0 |
| `read_parquet`, 7 tenth page, `OFFSET 900` | 761.389 | 836.881 | 860.284 | 862.334 | 20000 |
| `read_parquet`, 7 tenth page, keyset | 633.892 | 652.946 | 657.706 | 667.404 | 20000 |

The fixed cost of planning through Iceberg. The DuckDB documentation presents `iceberg_scan('<path or
metadata file>')` as the way to read a local table (here through a view over it), and no
documented setting keeps the table's metadata loaded between queries; `ATTACH` applies to REST
catalogs only, and none was run (nothing else was downloaded). So the headline is the per-call
form, one `iceberg_scan` per query. Its floor, a query that binds the scan and reads no row, is
0.47 ms at the median, against 0.38 ms for `read_parquet`: planning through the table
metadata (one metadata file, one manifest list, two manifests) costs about 0.1 ms here, and is
not what the queries spend their time on. With a table of many thousands of files that cost would be
larger; this one has five.

**The `read_parquet` rows are slower than the Iceberg rows for the queries that stop early** (630 ms
against 5.6 ms for the newest 100). `EXPLAIN ANALYZE` shows why for the queries that were checked: through Iceberg the scan produced 742 rows
for kind 1 (the file of the second day, then the other files were skipped by the ordering filter that
the Top-N pushes down), through `read_parquet` it produced all 5,060,388. The reason is not shown by
the plans and was not investigated further; one candidate is that the Iceberg scan has the file list
and the per-file bounds of `ts` from the manifest and visits the newest file first, while a glob of
files has no such order. Either way this means the table format's metadata is what made the
Iceberg figures here lower than a plain Parquet read, and the `read_parquet` row should be read as
"the same files without the planning information", not as what a tuned Parquet reader would do (a
glob listed newest first, or one file per day, was not tried).

Bimodal p95 and p99: in the early-stopping queries most requests take 5 to 17 ms and a fraction takes 40
to 230 ms (the p95 of the newest 100, one service and the keyset page is 39, 40 and 226 ms, so at least
5% of the requests are in the slow mode). The same
request alternates between a plan in which the Top-N filter prunes the other files and one in which
the scan reads most of the data (the `Row Groups Scanned` count of the single `EXPLAIN ANALYZE`
differed between the two runs: 2 of 9 in run 1 for kind 1, 9 of 9 in run 2, with 742 rows produced
in both). The cause was not isolated (two threads reading files in a varying order is the
likeliest); it is reported as measured.

## What each kind scanned (`EXPLAIN ANALYZE` of the first query of each kind, run 2, `queries/explain.txt`)

The table has 5 data files and 9 row groups (days: three files of 1,319,724 rows and one of
1,100,474 rows for 2026-01-01, one of 742 rows for 2026-01-02), all `ZSTD`, `RLE_DICTIONARY` in
every column, and every figure is for one execution, so the counts of row groups vary as said above.
"Data read" is DuckDB's own figure for the plan.

1. **Newest 100.** 88.1 MB data read, rows produced by the scan 742. The time-range predicate and the
   Top-N's dynamic filter on `ts` are pushed to the scan; the newest day's file is read first and
   the rest is skipped (consistent with the pushed filter and the bounds of `ts` in the file statistics;
   the plan does not say which). 4.7 ms in the plan. The data is sorted by
   `ts` within each file, which is what makes this cheap; sorted by anything else it would be a
   scan of the whole `ts` column.
2. **One service.** The service predicate is pushed to the scan as a filter on the Parquet column;
   the scan produced 600 rows, 6,640 qualify in all. No row group is excluded by the statistics
   (9 of 9 row groups were scanned), so the work is in reading the `service_name` column and
   stopping when 100 rows are known to be the newest.
3. **Severity >= 17.** Same shape, 2,059 rows produced; 12.4 ms in the plan. The 203,641 matches are
   spread through the day, so the engine finds 100 quickly after the first files.
4. **One trace.** 35.5 ms at the median (28 ms in the plan), 72.5 MB read; all row groups are opened and all 4 qualifying rows are found by
   scanning the `trace_id` column: the fixed-binary column's min and max statistics cover almost the
   whole value range in every row group, so no row group is skipped. A table sorted by
   trace id would exclude most row groups (and would make kind 1 a scan).
5. **A word.** 88.1 MB read, 2,149,792 rows produced by the scan before the regular expression's
   filter keeps 1,084 of them, then Top-N: about 40% of the table is read and tested before 100
   matches have been found. 372 ms for the regular expression, 180 ms for `ILIKE` (the `ILIKE` is
   a plain substring test, faster than the regular expression in this run for a reason that was not examined; it finds the same rows
   here only because the word is a whole token everywhere in this data). There is no pushdown of a
   text predicate to the Parquet statistics: a word has no min and max to prune on.
6. **A phrase.** The same as the word: 2,149,792 rows produced, 368 ms. The naive `ILIKE` form reads
   85.5 MB, finds nothing, so it scans everything (198 ms) and returns no row, in every request.
7. **The tenth page.** `OFFSET 900` produced 1,101,216 rows (the Top-N needs 1,000 rows in order,
   and the dynamic filter only starts to cut after enough rows are known): 218 ms. The keyset form
   puts `ts < <the 900th row's time>` into the scan's filter: it opens 8 of the 8 remaining row groups,
   produced 51,739 rows, 15.9 ms in the plan.

## What this comparison does and does not show

- **The loader and the layout are ours.** No standard path from OTLP to Iceberg exists and no Collector
  exporter writes it. The 17.47 bytes a record are for this loader's columns (a fixed-binary trace
  id, microseconds plus a nanosecond remainder, `map<string,string>` attributes, no index) and
  this layout (partition by day, rows sorted by `ts`, zstd level 3, PyArrow's dictionary
  encoding). Someone else's table would differ. The default layout (no partition, no sort) is 8.6%
  larger and the library's default zstd level (1) 2.4% larger than level 3. The biggest costs
  by column (run 2, bytes a record): body 6.89, the observed time 3.22 plus 1.26 for its nanosecond
  remainder, the filing time 2.25, log attributes 2.24, resource attributes 0.55, service name 0.39. The observed time of the
  service logs differs from their event time by an irregular amount, so it does not compress.
- **A different sort order would change the query times, and some bytes.** Not tried; what to
  expect: sorting by service and then time would make kind 2 a read of one service's range of rows (and
  would probably help compression, as service name, resource attributes and attributes would
  repeat), sorting by trace id would let kind 4 skip nearly every row group; both would hurt the newest listing (kind 1
  would have to merge one run per service, or scan). A sort by severity would help kind 3 and no other.
  A table has one sort order; the server and ClickHouse keep a time order and add indexes for the
  others. Row groups of 1,048,576 rows (PyIceberg's default) give 9 row groups, which is too few for
  statistics to skip much; smaller row groups would give DuckDB finer statistics and cost bytes.
  None of these was tried.
- **PyIceberg's "target file size" is not the file size.** The files are 23 MB, not 512 MB: the
  writer splits by the size of the data in memory (before encoding and compression), so a day became
  four files of about 1.3 million rows. The compaction was our own rewrite (the library has none), and
  it is what produced the compact layout.
- **Bulk conversion is not ingest.** The loader reads a finished file, in one process, with no request
  path, no acknowledgement, no durability per request and no concurrent reads; it holds up to 7.8 GiB
  for the headline. Its 34.7 s must not be set beside an ingest rate. A real Iceberg ingest path
  (Spark, Flink, a Collector with a lake exporter) would make other choices for small files and
  commits.
- **DuckDB is one of several engines that read Iceberg**, and it is measured here in the process of
  the client, with no network hop, no JSON encoding and no concurrency, while the server and
  ClickHouse are measured over HTTP from another container. A service wrapping DuckDB would add its
  own overhead. Spark, Trino or another engine would give other times on the same files. The
  `iceberg` extension is marked experimental by its authors.
- **There is no text index in the format.** A word or a phrase is a scan of the body column, and a scan grows with
  the data: this one reads about 40% of an 88 MB table in 0.37 s. The server and ClickHouse answer
  the same question through an index. The table is small, 5 million records in 5 files, and fits in
  the Docker VM's page cache and DuckDB's memory; on a table of billions of records the scans would not
  be 38 times slower than the server (the figure here) but very much more, while lookups that use
  an index or a sort order grow far more slowly with the data. This was not measured and nothing in
  this experiment extrapolates it. File-level statistics help only the queries that
  the sort order or the partition matches (time), as kind 1 and the keyset page show.
- **Cold and warm were not separated.** The files had been written minutes before by another container
  and the VM's page cache probably held them. There is no restart before the queries (as the server and
  ClickHouse have); the DuckDB process is new and the extension is loaded when it starts.
- **Synthetic logs, one laptop in Docker**, one data set, one client at a time, no concurrency, no
  updates or deletes, no retention, no schema change.
- **Ties.** The sort key is not unique: 5 records share the microsecond of the
  900th row (`page9-ties.tsv`: 896 newer, 5 equal), so the `OFFSET 900` page and the keyset page
  return different rows (`forms-compared.tsv`: different), as in the ClickHouse baseline; ordering
  by `ts DESC, ts_ns_rem DESC` returned the same rows as `ts DESC` for the newest 100 and page 10
  in this data, and each query returned identical rows when run twice (`repeat.tsv`).

## Things a reader who knows Iceberg or DuckDB may object to

- Format version 2 and microsecond timestamps with a remainder column, because PyIceberg 0.12.0 cannot
  write format version 3, which is what nanosecond timestamps need. Readers of the table must
  combine two columns for the exact value.
- The compaction is a per-day read, sort and `overwrite`, followed by deleting unreferenced files
  by hand, because PyIceberg 0.12.0 has no compaction, `dynamic_partition_overwrite` refuses a
  `day()` partition spec and `expire_snapshots` deletes no files. Engines with a rewrite procedure
  (Spark's `rewrite_data_files`) would do it differently.
- `append` does not apply the table's sort order; the sort order is recorded in the metadata
  and the loader sorts.
- SQLite as the catalog, on a local path: the library's documentation calls it exploratory.
  Iceberg's metadata files are read by their path; a catalog service was not used and `ATTACH` was not.
- Every request re-reads the table metadata (no cache is documented); at 5 files this costs
  about 0.1 ms.
- Row groups are the library default and the file size is not the documented 512 MB; no Bloom filters (PyIceberg 0.12 does not
  implement them), no row-group-level tuning.
- `trace_id` is `fixed(16)`, so SQL needs `unhex(...)`; a hex string column would be easier to
  query and larger.
- Attribute values are all strings; a numeric attribute cannot be compared numerically without a cast.
- The query client fetches Python objects with `fetchall()`, not Arrow; conversion of maps to dicts is
  in the timings.

## Files

`iceberg-run*/headline/load.json`, `default/load.json`, `headline-level1/load.json` (loader wall, CPU,
memory, phases, storage per file and per column, orphan check, read-back check, table properties),
`*/files.txt` (every file of each warehouse, bytes), `*/load.stdout`, `queries/` (`counts.tsv`,
`queries.sql` the exact SQL, `queries.jsonl` timings, `explain.txt`, `forms-compared.tsv`,
`page9-ties.tsv`, `repeat.tsv`, `params.json`, `resources.json`), `generator-summary.json`,
`params-check.txt`, `pip-freeze-*.txt`, `versions.txt`, `docker-ps-*.txt`. The 20,000-log smoke run is
`iceberg-smoke/`.

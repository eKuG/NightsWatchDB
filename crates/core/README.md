# nwdb-core

Layer 0 of NightsWatchDB: the types every other crate shares.

- `TraceId`, `SpanId`
- `Error` / `Result`
- time windows (`window_start`)
- `BatchLimits` (byte-bounded buffers)
- the span table: schema, `SpanRecord`, `SpanBatchBuilder`, `SpanColumns`.
  The seven origin columns (`resource`, `service_name`, `resource_schema_url`,
  `scope`, `scope_name`, `scope_version`, `scope_schema_url`) are dictionary
  columns: the builder stores each distinct value once per batch and each row
  holds a 4-byte key, so a large resource shared by many spans is not copied
  into every row. `SpanColumns::record` hands out plain slices as before.
- the log table: `log_schema`, `LogRecord`, `LogBatchBuilder`, `LogColumns`
  (see "The log table" below), and `table_of`, which says whether a batch is a
  span, log, metric or profile batch and refuses anything else. The
  origin columns are built by one piece shared by the builders.
- the metric tables: `metric_schema`, `series_schema`, `points_schema`,
  `MetricRecord`, `MetricBatchBuilder`, `MetricColumns` and
  `METRIC_WINDOW_NS` (see "Metrics" below).
- the profile buffer table: `profile_schema`, `ProfileBatchBuilder`,
  `ProfileColumns`, `Frame`, `ProfileRecord`, `frame_id`, `stack_id`,
  `PROFILE_WINDOW_NS` and the part caps (see the docs of the `profile` module
  for the layout and the frame identity).
- `TraceSummary`, `SummaryBuilder`, `summary_schema`
- `PartMeta`, with `PayloadTotals`: what the part's piece store holds, and
  `PartKind` (`spans`, the default when the manifest has no `kind`,
  `annotations`, `logs`, `metrics` or `profiles`; an unknown kind is an error). For an annotation part `rows` is
  the number of records, `traces` the number of distinct trace ids,
  `min_start_ns` and `max_end_ns` the smallest and largest `time_ns` of its
  records, `window_start_ns` and `window_ns` the window it belongs to, `files`
  its one file, `payload` zero totals, and `format_version` the annotation
  format version. For a log part `rows` is the number of log records,
  `traces` the number of distinct non-null trace ids, `min_start_ns` and
  `max_end_ns` the smallest and largest `time_ns`, and `payload` the totals of
  its piece store. For a metric part `rows` is the number of points, `traces`
  the number of series rows, `min_start_ns` and `max_end_ns` the smallest and
  largest point time, `files` its three files and `payload` zero totals. For a
  profile part `rows` is the number of samples, `traces` the number of stacks,
  `min_start_ns` the smallest profile start and `max_end_ns` the largest
  `time_ns`.
- `ReadAt` and `PartFiles`: positioned reads over the files of a part, which
  every part reader reads through, with `DirFiles` for a local directory and
  an impl for `std::fs::File`. `read_once` is for bytes the caller keeps (a
  footer, a whole index, a checksum pass), `prefetch` announces ranges about
  to be read, and `is_remote` says whether a read is a request to a remote
  store right now (false by default): readers announce ranges only then, so
  a local read pays for none of it. A source that could not fetch
  bytes puts `Unavailable` in its `io::Error` (`is_unavailable` tests for it),
  so readers report an I/O failure and not damage (`unavailable_in` finds it in
  the chain of sources of a library error).
- `RecordDecoder` (replaying the write-ahead log) and `PayloadSplitter` with
  `RawColumn`: the interface through which the part writer asks the OTLP crate
  which bytes of a raw column to store out of line, once per distinct content
  (see `nwdb-payload`). The writer checks the ranges and stores a value whole if
  they break the contract.

- `say!`, `operator_lines` and `LineQueue`: the lines a server process writes for
  its operator (see "Lines for the operator" below).

## The log table

One row per OTLP log record. `log_schema()` has these columns, in this order:

| Column | Type | Meaning |
|---|---|---|
| `time_ns` | `Int64` | the time the record is filed and sorted by |
| `time_unix_nano` | `Int64` | as sent |
| `observed_time_unix_nano` | `Int64` | as sent |
| `severity_number` | `Int32` | as sent, 0 if unset |
| `severity_text` | `Utf8`, nullable | |
| `body` | `LargeBinary`, nullable | the serialized `AnyValue`, no length prefix; null if the record had none |
| `attrs` | `LargeBinary` | length-prefixed `KeyValue` messages, as in the span table |
| `dropped_attributes_count` | `UInt32` | |
| `flags` | `UInt32` | |
| `trace_id` | `FixedSizeBinary(16)`, nullable | null when empty or all zero |
| `span_id` | `FixedSizeBinary(8)`, nullable | null when empty or all zero |
| `event_name` | `Utf8`, nullable | |
| the seven origin columns | dictionary | as in the span table, in the same order: `service_name`, `scope_name`, `scope_version`, `resource_schema_url`, `scope_schema_url`, `resource`, `scope` |
| `arrival` | `UInt64` | number of the write-ahead-log record the row arrived in |
| `seq` | `UInt32` | position of the row in that record, in decoder order |

Filing time: `time_ns` is `time_unix_nano` if that is not zero, else
`observed_time_unix_nano`. A record with both zero has no time and is not
stored. Both sent times are kept as sent, so nothing is lost when the two are
equal by chance. A record is filed by its own time, whatever its trace id says.

Order: rows of a part are ordered by `(time_ns, arrival, seq)`. `arrival` and
`seq` are 0 in a batch built by a decoder and set by the engine, so the key is
unique and the same after a restart.

`LogBatchBuilder` has the limits and guards of `SpanBatchBuilder`: it is full
at `max_rows` rows or `max_bytes` value bytes, or when one string column
(`severity_text`, `event_name`, or an origin dictionary of strings) holds 1 GiB,
so callers reject a single string longer than that. A resource or scope value
is stored once per batch (`intern_origin`, then `append_record`; `append`
interns on every call; `append_from` copies a row of another log batch and
hashes each distinct origin of it once). `LogRecord` has no origin fields:
the origin goes in as `Origin` or `OriginKeys` and comes out of
`LogColumns::origin`. `LogColumns::try_new` refuses a batch that is not the
log table (wrong column count, name or type, nulls in a required column, a
dictionary key outside its dictionary), a span batch included.

No network I/O, no async, no protobuf, and no file I/O and no threads with two
exceptions: `DirFiles` and the `ReadAt` of `std::fs::File` read the files of a
part, and `LineQueue` has a thread that writes. See the crate docs
(`cargo doc -p nwdb-core --open`) for the encoding of the raw columns.

## Metrics

Three schemas describe metric data. They share one point layout, so nothing is
converted between the buffer and a part.

- `metric_schema()` is the buffer: one row per data point. It is never written
  to disk, so it can change at no format cost.
- `series_schema()` is `series.parquet` of a metric part: one row per series.
- `points_schema()` is `points.parquet`: one row per point, with no series
  column. The columns of `points_schema()` are the last columns of
  `metric_schema()`, in the same order (a test pins this), so a flush builds
  point batches by selecting buffer rows.

`kind` is the field number of the data oneof of the OTLP `Metric`: 5 gauge, 7
sum, 9 histogram, 10 exponential histogram, 11 summary. `temporality` is 0 for
gauge and summary and else 1 (delta) or 2 (cumulative), as sent.

**The buffer, `metric_schema()`**, in order: `name`, `unit` (dictionary `Utf8`),
`description` (dictionary `Utf8`, nullable), `metadata` (dictionary
`LargeBinary`, nullable: `Metric.metadata` as received), `kind` and
`temporality` (`UInt8`), `monotonic` (`Boolean`), the seven origin columns as in
the span table, `attrs` (`LargeBinary`: the point's attributes as received,
length-prefixed `KeyValue` messages), `series_id` (`FixedSizeBinary(16)`), then
the point columns.

**Points, `points_schema()`:**

| Column | Type | Kinds |
|---|---|---|
| `time_ns` | `Int64` | all; `time_unix_nano` as sent |
| `start_ns` | `Int64` | all; `start_time_unix_nano` as sent, 0 if absent |
| `flags` | `UInt32` | all; bit 1 means no recorded value |
| `int_value` | `Int64`, nullable | gauge, sum |
| `double_value` | `Float64`, nullable | gauge, sum |
| `count` | `UInt64`, nullable | histogram, exponential, summary |
| `sum`, `min`, `max` | `Float64`, nullable | histogram and exponential; summary has `sum` |
| `bounds` | `List<Float64>`, nullable | histogram |
| `bucket_counts` | `List<UInt64>`, nullable | histogram |
| `scale` | `Int32`, nullable | exponential |
| `zero_count` | `UInt64`, nullable | exponential |
| `zero_threshold` | `Float64`, nullable | exponential |
| `positive_offset`, `negative_offset` | `Int32`, nullable | exponential |
| `positive_counts`, `negative_counts` | `List<UInt64>`, nullable | exponential |
| `quantiles`, `quantile_values` | `List<Float64>`, nullable | summary |
| `exemplars` | `LargeBinary`, nullable | all but summary: `Exemplar` messages as received, each preceded by its length as a varint |

A column that does not belong to the kind of a point is null. An int and a
double value in one series are both kept, by which column is not null. Core
never parses `exemplars`; the server renders it. Exemplars have no table of
their own: a point row already has the series id and the time they would need.

**The series, `series_schema()`**, in order: `name`, `kind`, `temporality`,
`monotonic`, `unit`, `series_id`, `description`, `metadata` (`LargeBinary`,
nullable), the seven origin columns, `attrs`, `first_point` (`UInt64`: the row of
the series' first point in `points.parquet`) and `points` (`UInt64`: how many it
has). `description` and `metadata` come from the first point of the series in
the part and are not part of its identity.

**Series identity.** `series_id` is 16 bytes built from a canonical encoding
that does not depend on the order of attributes: a digest of the resource
attributes, a digest of the scope (name, version, attributes), the name, unit,
kind, temporality and monotonic flag, and the sorted canonical attribute
encodings of the point (what an attribute means, not the bytes it arrived as). Bytes 4 to 15 are the high 96 bits of the XXH3-128 hash of that whole
encoding, and they alone identify the series. Bytes 0 to 3 are the high 32 bits
of the XXH3-64 hash of the resource attributes, so the series of one resource
sort next to each other; two resources that share those four bytes are still
told apart by the other twelve. Description, metadata, schema URLs and dropped
counts are not part of it.
The hash and its encoding are frozen once data is written; the OTLP crate
computes it, core only stores it.

**Builder and reader.** `MetricBatchBuilder` has the interface of
`LogBatchBuilder` (`new`, `with_reserve`, `intern_origin`, `append_record`,
`append`, `append_from`, `value_bytes`, `is_full`, `is_full_with`, `finish`) and
shares its origin dictionaries. `name`, `unit`, `description` and `metadata` are
dictionary columns too, so each distinct value is stored once per batch.
`value_bytes` counts `attrs`, `exemplars`, 8 bytes for each element of a list
column and the keys of the dictionary columns, so a batch of histograms is
bounded by what it holds and not by its row count. `MetricRecord` is one row;
`MetricColumns::try_new` refuses a batch that is not the buffer table, as the
log reader does.

`METRIC_WINDOW_NS` is the width of a metric part's time window, 2 hours. It is
a constant and not an option: every part repeats the series row of each series
in it. On generated data exported every 60 seconds (`experiments/expE`), a
15-minute window stores 25.6% more bytes in all than 2 hours (15.4% with delta
temporality), because its series tables take 19 MB of 75 MB against 2.6 MB of
56 MB.

## Lines for the operator

`eprintln!` ends the thread that calls it when the write fails, and holds it for
good when standard error is a full pipe that nobody reads. `say!` takes the same
arguments and does neither: the line goes into one queue for the process
(`operator_lines()`), and a thread of its own, `nwdb-lines`, writes it.

- At most 256 lines wait. One more is dropped and counted: `dropped()` gives the
  number, and the next line that can be written is followed by one that tells how
  many were lost.
- A line is cut at 8 KiB (`MAX_LINE`), at a character boundary.
- A line whose write fails is lost and not counted.
- `flush` waits for the lines that are left, at most the time it is given. It is
  for the end of a process.
- The queue does not know what a line holds. Whoever gives one must not put a
  token into it.

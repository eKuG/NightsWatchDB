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
  span batch or a log batch and refuses anything else. The origin columns are
  built by one piece shared by both builders.
- `TraceSummary`, `SummaryBuilder`, `summary_schema`
- `PartMeta`, with `PayloadTotals`: what the part's piece store holds, and
  `PartKind` (`spans`, the default when the manifest has no `kind`,
  `annotations` or `logs`; an unknown kind is an error). For an annotation part `rows` is
  the number of records, `traces` the number of distinct trace ids,
  `min_start_ns` and `max_end_ns` the smallest and largest `time_ns` of its
  records, `window_start_ns` and `window_ns` the window it belongs to, `files`
  its one file, `payload` zero totals, and `format_version` the annotation
  format version. For a log part `rows` is the number of log records,
  `traces` the number of distinct non-null trace ids, `min_start_ns` and
  `max_end_ns` the smallest and largest `time_ns`, and `payload` the totals of
  its piece store.
- `RecordDecoder` (replaying the write-ahead log) and `PayloadSplitter` with
  `RawColumn`: the interface through which the part writer asks the OTLP crate
  which bytes of a raw column to store out of line, once per distinct content
  (see `nwdb-payload`). The writer checks the ranges and stores a value whole if
  they break the contract.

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

No file or network I/O, no async, no protobuf. See the crate docs
(`cargo doc -p nwdb-core --open`) for the encoding of the raw columns.

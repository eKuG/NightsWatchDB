# nwdb-otap

Decodes the OpenTelemetry Arrow (OTAP) wire format of one gRPC stream into OTLP
export requests, for traces, logs and metrics. The crate has no async runtime and no
gRPC or protobuf library; the caller hands it the bytes of each
`BatchArrowRecords` message.

```rust
let mut stream = Stream::new(Signal::Traces, Limits::default());
let declared = stream.measure(&message)?;   // cheap: headers only
let batch = stream.decode(&message)?;       // keeps the stream's dictionaries
let (id, rows, len) = (batch.batch_id(), batch.rows(), batch.otlp_len());
for request in batch.requests(4 << 20) {    // OTLP bytes, built one at a time
    send(request?);
}
```

- A `Stream` holds the Arrow dictionaries of one gRPC stream. After any error
  from `decode` the stream cannot be used again, and every later call returns
  an error, because its dictionaries may be half updated.
- `measure` reads only the message and the IPC headers. It returns the bytes the
  message declares once decompressed, and refuses a message over the bound
  before anything is decompressed.
- `Batch::otlp_len` is known at decode time without building the output. The
  requests of `requests(usize::MAX)` add up to exactly that.
- `requests(target)` splits between root rows (spans or log records), never
  inside one. A request holds at least one row, so one row larger than the
  target is a request on its own. For metrics see "Metrics" below.

## How a message is decoded

- The protobuf message and the Arrow IPC framing are parsed by hand, with
  bounds checks on every length. `headers` and unknown protobuf fields are
  skipped. Payload order in a message does not matter.
- Each payload type has its own IPC stream, continued across messages. A new
  `schema_id` starts that type's stream again and drops its dictionaries.
- The schema of a payload is checked against the data model before any buffer of
  the body is decoded: column names, types, dictionary key and value types and
  the `encoding` metadata of id columns. A flat column the model does not know
  is ignored without being decoded; an unknown struct or nested column, a
  duplicate column name or a wrong type is invalid.
- Dictionaries are lists of chunks. A delta batch appends a chunk and a
  replacement batch drops the old chunks; chunks already held are never copied.
  Record batches are decoded with dictionary columns as their key columns, and
  keys are resolved to values with a bounds check.
- Both dictionary and plain columns, timestamps with no zone, `UTC` or
  `+00:00`, absent optional columns, and zstd-compressed buffers are accepted.
  Ids follow the `encoding` metadata: `plain` is absolute, otherwise resource,
  scope and root ids are running sums and attribute, event and link parent ids
  are quasi-delta (a row equal to its predecessor in key, type and value, or
  in name for events and trace id for links, stores the difference).
- Attribute kinds 0 to 7 are supported. Map and slice values are CBOR, parsed
  with a bound on depth and on number of elements.
- OTLP is written by hand, with the field order and the always-written fields of
  the reference marshaller (highest field number first; ids, bodies, resources,
  scopes and statuses are written even when empty). Repeated attribute keys and
  arrival order are kept. A new resource or scope group opens when its id or
  schema url differs from the previous row's.

## Metrics

`Signal::Metrics` reads these payload types: metrics (10), number data points
(11), summary (12), histogram (13), exponential histogram (14), the attributes
of each (15 to 18), the exemplars of the number, histogram and exponential
histogram points (19 to 21) and their attributes (22 to 24), plus resource (1)
and scope (2) attributes. Multivariate metrics (25) are refused as invalid, as
the reference does. Payload 26 (metric attributes) is read as `Metric.metadata`;
the reference does not read it, so this is an extension.

- `metric_type` is 0 (no data), 1 gauge, 2 sum, 3 histogram, 4 exponential
  histogram or 5 summary; anything else is invalid.
- Every column is optional. An absent column and a null both mean zero, except
  that a null optional `sum`, `min` or `max` stays unset. Null elements of a list
  are zero, and a null element of the quantile list is an empty quantile.
- Id columns follow the `encoding` metadata, with the reference defaults:
  metric, data point and exemplar `id` are running sums over their non-null
  rows; data point `parent_id` (the metric id) is a running sum; exemplar
  `parent_id` is quasi-delta on the exemplar value (a row with the same integer
  as the previous integer row, or the same double as the previous double row,
  stores the difference; a row with neither value is always a difference); the
  `parent_id` of every attribute table is quasi-delta on key, type and value.
  `plain` makes any of them absolute. Data point and exemplar attribute parents
  are 32 bits wide.
- Data points, exemplars and attributes whose parent does not exist are read and
  checked, then left out. A metric with no data points is written with its data
  field only if its type has one.
- `max_root_rows` counts metrics. `max_child_rows` applies to each data point,
  exemplar and attribute table separately. `max_row_bytes` bounds one data point
  with its attributes and exemplars, and the header of a metric on its own.
  The length of a list is bounded only by `max_ipc_bytes`, since its elements
  are in the IPC body.
- `Batch::rows()` counts metrics. A metric with many points is split between
  data points, never inside one, when it would not fit a request on its own; a
  metric that does fit starts a new request instead. Each piece repeats the
  metric header (name, description, unit, metadata, the data kind, aggregation
  temporality and monotonic flag) and, as for any request, the resource and
  scope with their schema urls. A piece holds at least one point.
- A compressed buffer whose length prefix is more than 32768 times its frame is
  refused as invalid before anything is decompressed, for every signal; a
  prefix over `max_ipc_bytes` is `TooLarge`.

What the reference encoder drops that no receiver can restore (from the
fixtures' `upstream_loss`): attributes with an empty value or an empty key are
not sent; the stream keeps duplicate keys of one list but the reference consumer
returns the last row only (this crate keeps all); metric metadata is not sent;
resources that differ only in int `1` against string `"1"`, in Empty against an
empty string, or in attribute order are merged into one; a sum, min or max of
exactly 0.0 is sent as null and comes back unset; an empty export request is
sent as one zero-row batch and comes back as an empty request.

## Bounds

Every value is accepted at the bound and refused above it with
`ErrorKind::TooLarge`. Anything else that is wrong with the bytes is
`ErrorKind::Invalid`.

| Limit | Default | What it bounds |
|---|---|---|
| `max_dictionary_bytes` | 64 MiB | dictionary values held by the stream, as the buffers declare them |
| `max_dictionary_chunks` | 4,096 | chunks of one dictionary (a replacement plus its deltas) |
| `max_payloads` | 32 | payloads in one message |
| `max_ipc_bytes` | 256 MiB | decompressed size one message declares, checked before decompressing |
| `max_root_rows` | 1,000,000 | rows of the spans, logs or metrics table of one batch |
| `max_child_rows` | 16,000,000 | rows of one attribute, event, link, data point or exemplar table of one batch |
| `max_cbor_depth` | 32 | nesting of a map or slice value |
| `max_cbor_elements` | 100,000 | values and keys in one map or slice value |
| `max_row_bytes` | 64 MiB | one root row as OTLP, with its attributes, events and links; for metrics one data point with its attributes and exemplars |
| `max_otlp_bytes` | 2 GiB | all the OTLP of one batch; rows that share a resource but are not next to each other repeat it, so the other bounds do not imply this one |

Other checks that do not have a setting: a `schema_id` over 1 KiB; ids of root
rows, events and links must be distinct; ids and parent ids stay inside the
range of their column; times may not be before the epoch; value types above 7,
CBOR tags, non-text map keys and integers above the `i64` range are invalid;
bytes after a CBOR value or after the end-of-stream marker are invalid; only
zstd buffer compression is accepted; big-endian data and IPC metadata older than
version 4 are refused.

## What it does not do

- Check ids against each other beyond what is listed above: a child row whose
  parent does not exist is read and checked, then left out, as the reference
  consumer does.
- Merge repeated attribute keys. The reference consumer keeps only the last of
  them; this crate keeps all.
- Reorder rows. Output follows the order of the root table.
- Send, receive or acknowledge anything: it has no network code.

## Tests

`tests/fixtures/` holds streams produced by the reference implementation, with
the OTLP its consumer returned (see `tests/fixtures/README.md`);
`tests/fixtures.rs` compares this crate's output with them byte for byte. The
unit tests in `src/tests.rs` and `src/tests/metrics.rs` build streams with the Arrow IPC writer and cover
the variants the fixtures cannot show: every limit at and over its bound,
truncation at every byte offset, flipped bytes, replacement and delta
dictionaries, schema changes and hostile framing.

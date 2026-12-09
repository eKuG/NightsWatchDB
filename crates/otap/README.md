# nwdb-otap

Decodes the OpenTelemetry Arrow (OTAP) wire format of one gRPC stream into OTLP
export requests, for traces and logs. The crate has no async runtime and no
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
  target is a request on its own.
- `Signal::Metrics` is not built: every call fails with `ErrorKind::Unsupported`.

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
| `max_root_rows` | 1,000,000 | rows of the spans or logs table of one batch |
| `max_child_rows` | 16,000,000 | rows of one attribute, event or link table of one batch |
| `max_cbor_depth` | 32 | nesting of a map or slice value |
| `max_cbor_elements` | 100,000 | values and keys in one map or slice value |
| `max_row_bytes` | 64 MiB | one root row as OTLP, with its attributes, events and links |
| `max_otlp_bytes` | 2 GiB | all the OTLP of one batch; rows that share a resource but are not next to each other repeat it, so the other bounds do not imply this one |

Other checks that do not have a setting: a `schema_id` over 1 KiB; ids of root
rows, events and links must be distinct; ids and parent ids stay inside the
range of their column; times may not be before the epoch; value types above 7,
CBOR tags, non-text map keys and integers above the `i64` range are invalid;
bytes after a CBOR value or after the end-of-stream marker are invalid; only
zstd buffer compression is accepted; big-endian data and IPC metadata older than
version 4 are refused.

## What it does not do

- Metrics.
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
unit tests in `src/tests.rs` build streams with the Arrow IPC writer and cover
the variants the fixtures cannot show: every limit at and over its bound,
truncation at every byte offset, flipped bytes, replacement and delta
dictionaries, schema changes and hostile framing.

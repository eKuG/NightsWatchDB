# nwdb-otlp

Converts a serialized OTLP `ExportTraceServiceRequest` (and, see Logs below, an
`ExportLogsServiceRequest`) into batches of the
span table (`nwdb_core::span_schema()`), and span-table batches back into OTLP
bytes. It reads the protobuf wire format itself and has no protobuf dependency.

```rust
let decoder = nwdb_otlp::TraceDecoder::new(nwdb_core::BatchLimits::DEFAULT);
let batches = decoder.decode(request_bytes)?;               // rows in request order
let (batches, stats) = decoder.decode_with_stats(request_bytes)?;
let otlp_bytes = nwdb_otlp::encode_spans(&batches)?;
```

`TraceDecoder` also implements `nwdb_core::RecordDecoder`, registered under
`RECORD_TAG_OTLP_TRACES` (1), so the engine can replay its log with it.

## Column mapping

| Column | Source |
|---|---|
| `trace_id`, `span_id` | `Span.trace_id` (16 bytes), `Span.span_id` (8 bytes); a span with any other length, or an all-zero id, is rejected (see below) |
| `parent_span_id` | `Span.parent_span_id`; null when empty or all zero |
| `name`, `kind`, `start_ns`, `end_ns`, `flags` | the span fields of the same name |
| `status_code`, `status_message` | `Span.status.code`, `Span.status.message` (empty is null) |
| `trace_state` | `Span.trace_state` (empty is null) |
| `dropped_*_count` | `Span.dropped_{attributes,events,links}_count` |
| `service_name` | string value of the resource attribute `service.name` |
| `scope_name`, `scope_version` | `InstrumentationScope.name`, `.version` (empty is null) |
| `resource_schema_url`, `scope_schema_url` | `ResourceSpans.schema_url`, `ScopeSpans.schema_url` (empty is null) |
| `operation` | `gen_ai.operation.name` |
| `provider` | `gen_ai.provider.name`, else `gen_ai.system` |
| `request_model` | `gen_ai.request.model` |
| `response_model` | `gen_ai.response.model` |
| `input_tokens` | `gen_ai.usage.input_tokens`, else `gen_ai.usage.prompt_tokens` |
| `output_tokens` | `gen_ai.usage.output_tokens`, else `gen_ai.usage.completion_tokens` |
| `conversation_id` | `gen_ai.conversation.id` |
| `session_id` | `session.id` |
| `user_id` | `user.id` |
| `agent_name` | `gen_ai.agent.name` |
| `tool_name` | `gen_ai.tool.name` |
| `error_type` | `error.type` |
| `resource`, `scope` | the `Resource` and `InstrumentationScope` messages exactly as received (so scope attributes and dropped-attributes count are kept); null when absent |

`service_name`, `scope_name`, `scope_version`, `resource_schema_url`,
`scope_schema_url`, `resource` and `scope` are the origin columns. They are
dictionary columns of the span table: a value that many spans share is stored
once per batch, and each row holds a key.
| `attrs` | every span `KeyValue`, bytes as received, each preceded by its length as a varint |
| `events`, `links` | the same for `Span.Event` and `Span.Link`; null when there are none |

The promotion table is the `PROMOTED` constant in `src/decode.rs`: new name
first, older names after. Promoted columns are copies; `attrs` keeps the
originals. A text column takes a string value. A token column takes an int
value, or a string that parses as a base-10 `i64`, that is not negative. A
negative number, or any other value type, is unusable (the attribute itself
stays in `attrs`). The first name, newest first, whose value is usable selects the
value, so a newer name beats an older one whatever their order, and a newer
name with an unusable value does not hide a usable older one. If no name has a
usable value the column is null. A key that occurs twice takes its last
occurrence.

## Large text: `OtlpSplitter`

`OtlpSplitter` implements `nwdb_core::PayloadSplitter` for the raw columns. The
part writer asks it which bytes of an `attrs`, `events` or `links` value to
store once per part in the piece store instead of in the row. It walks the
column with the forgiving reader (the one the JSON view uses), so it is total:
on truncated, damaged or random bytes it stops at the first thing it cannot
read, proposes cuts only for what it has read, and never panics. Its ranges
are ascending, not overlapping, not empty and inside the value.

It looks at every string and bytes value of an `AnyValue`, in a span's
attributes, in the attributes of its events and in the attributes of its
links, at any nesting depth up to `MAX_DEPTH` (64; deeper content stays
inline). A value is a cut candidate when it is at least `min_bytes` long
(default 256, `OtlpSplitter::new` sets another) or when it is not empty and sits
under a content key. The content keys are the tables `CONTENT_KEYS` (the
top-level attribute keys `gen_ai.input.messages`, `gen_ai.output.messages`,
`gen_ai.system_instructions`, `gen_ai.tool.definitions`,
`gen_ai.tool.call.arguments`, `gen_ai.tool.call.result`, `gen_ai.prompt`,
`gen_ai.completion`, `input.value`, `output.value`) and `CONTENT_PREFIXES` (any
key starting with `gen_ai.prompt.`, `gen_ai.completion.`, `llm.input_messages.`
or `llm.output_messages.`), the same keys inside event and link attributes. A
value nested inside the value of a content key (the messages of an array or a
key-value list) is under that key; nested keys are not themselves matched.

For a candidate whose bytes are one complete JSON array whose elements
average at least `MIN_AVERAGE_ELEMENT_BYTES` (32) bytes, each top-level element
is a cut and the brackets, commas and whitespace between them stay inline (the
scanner is `nwdb_payload::json_array_elements`); this is what lets a
conversation that grows by one message per call share every message it has
already sent. An array whose elements average less (numbers, short strings) is
cut as one piece, its whole text: a piece, a reference and a table entry for
each would cost more than the element, and the sender decides how many there
are. The array is still shared with an identical one and indexed as a unit.
(The bound is on the average, so one large message among small ones keeps the
array cut into its elements.) Otherwise the whole content of the string is one
cut. The tag and length prefix of the string always stay inline. An empty array
has no elements and so no cuts.

The splitter proposes; the part writer decides what is worth a piece: a cut
shorter than 8 bytes is stored inline (`WriterOptions::min_piece_bytes`) and a
part stops making new pieces at 16,777,216 (`WriterOptions::max_pieces`), see
`nwdb-segment`.

## Wire rules

- Varints, 64-bit, length-delimited and 32-bit fields are walked directly;
  unknown fields are skipped by wire type, at every level.
- Fields may come in any order. A resource after the scope spans, or a scope
  after its spans, is fine (two passes over each enclosing message).
- A field that should occur once takes its last occurrence. A repeated
  `resource`, `scope` or `status` message, or a repeated `value` of a
  `KeyValue`, is replaced, not merged as a strict protobuf decoder would
  (merging would, for example, keep the first `value` when a second, empty one
  follows it). This is a deliberate deviation: no real sender encodes these
  fields twice, and the attribute is kept as received in `attrs`. A test pins
  it.
- `Error::Corrupt`, with the field path in the message, for: group wire types
  and the reserved wire types 6 and 7, field number 0, truncated input, a length
  past the end of the enclosing message, a varint over 10 bytes or over 64 bits,
  the wrong wire type on a known field, a parent span id that is neither empty
  nor 8 bytes, and invalid UTF-8 in any string the
  decoder reads (name, trace state, status message, scope name and version,
  both schema URLs, attribute keys, and the values of promoted attributes and `service.name`).
- Strings over 1 GiB are rejected, because the table's `Utf8` columns use 32-bit
  offsets.
- No `unsafe`, no panics on any input, and no allocation from a length that has
  not been compared with the remaining input.

## Rejected spans

A span is invalid when its trace id is not 16 bytes or is all zero, or its
span id is not 8 bytes or is all zero. OTLP defines an all-zero id as invalid,
the same as an empty one, and the engine removes duplicate spans by span id,
so several spans with a zero id in one trace would collapse into one and
acknowledged data would be lost.

An invalid span is skipped: it is not stored and it does not fail the request.
`DecodeStats::rejected` counts it and `rejected_reason` holds a short
sentence about the first one (`span 2 of the request: trace_id is all zero`),
for the reply to the sender. `decode`, which the log replay uses, skips exactly
the same spans, so replay gives the same rows as the first decode. A request
whose spans are all invalid decodes to no batches without an error.

Damage to the structure of the request (see the wire rules) still fails the
whole request.

## Limits

One origin value (the serialized resource, its schema URL, the serialized
scope, its schema URL) may be at most 64 KiB
(`DEFAULT_MAX_ORIGIN_BYTES`, `TraceDecoder::with_max_origin_bytes`). All spans
of a `ResourceSpans` or `ScopeSpans` with a larger value are rejected and
counted like the spans above, with a reason that names the value; the rest of
the request is decoded. The contents of an oversized resource or scope are
not read.

## Cost

Strings are copied once, from the request into the Arrow builder. `attrs`,
`events` and `links` are not contiguous in the request (each element has a tag
byte before it), so each is assembled in a reused scratch buffer and then
appended to the builder: two copies for those columns. Writing straight into
the builder needs a streaming append in `nwdb-core`.

The origin values are not copied per span. The decoder hashes and stores the
resource-level values once per `ResourceSpans` and the scope-level values once
per `ScopeSpans` (`SpanBatchBuilder::intern_origin`), and each span then
appends four bytes of key for each of the seven origin columns
(`append_span`). The work per span does not depend on the size of the origin,
and the decoded batches hold each distinct origin value once per batch. When a
batch fills and is finished in the middle of a message, the next span interns
the origin again, so each batch is complete in itself. A message with no span
that is stored interns nothing.

### Memory of a decoded request

The memory of the decoded batches (`get_array_memory_size` summed) is at most
8 times the size of the request, plus 64 KiB for each batch and 8 bytes for
each row (the `arrival` column, which the decoder fills with zeros), for the shapes
the tests try: one large resource with many small spans, many small
`ResourceSpans` each with its own resource, many small `ScopeSpans` under one
large resource, and requests of random shape. The origin limit and the
request size bound the dictionaries; the keys cost 28 bytes a row.

Spans that carry almost nothing are the exception. A span with only its two
ids is 30 bytes on the wire (with the field header around it) and takes about
198 bytes in the table (8,192 spans in one batch measure 198 bytes a row, the
`arrival` column's 8 included), because every column has a slot per row
(offsets, fixed-width values, 28 bytes of keys). Arrow's buffers also grow by doubling,
so a batch whose row count is just past a power of two holds up to twice what
its rows need. Measured on requests of only such spans, the worst case is 10.6
times the request size (4,097 spans in one batch; 6 to 7 times for 8,192
rows), not counting the 64 KiB per batch. A span with a short
name and two timestamps is about 60 bytes on the wire and stays under the 8
times bound.
Both are pinned by `crates/otlp/tests/regressions_decode.rs`.

That is the memory of the finished batches. While a request is being decoded
the decoder also holds its interning tables and the builders' buffers, so the
peak is higher: measured with an allocator that counts every heap byte, the
worst shape is 14.0 times the request (a scope of its own for each span, a
little past 1,000 spans), 12.8 for a resource of its own for each span and
11.8 for requests of minimal spans, plus a fixed part of a few tens of KB that
matters only for tiny requests. The server's door therefore charges 16
times the decompressed size plus 64 KiB for decoding a request; the test
`decoding_never_needs_more_than_the_door_charges` in the server crate checks
that against these shapes.

## JSON view of the raw columns

`write_attrs`, `write_resource`, `write_scope_attrs`, `write_events` and
`write_links` write JSON text straight to a `std::io::Write` in one pass. They
use a fixed 8 KiB buffer plus the recursion stack (at most `MAX_DEPTH`, 64,
values deep), so the memory does not grow with the column, and the only error
they return is the writer's own: whatever the stored bytes hold, the output is
valid JSON. `resource_dropped_attributes` and `scope_dropped_attributes` give
the `dropped_attributes_count` of a resource and a scope (0 when absent or
unreadable).

Mapping: string, bool, int (number), double (number; `"NaN"`, `"Infinity"` and
`"-Infinity"` as strings), array, key-value list (object), bytes (standard
base64), unset (null). Events carry `time_ns`, `name`, `attributes` and
`dropped_attributes_count` when not zero. Links carry `trace_id` and `span_id`
(hex), `trace_state` when not empty, `flags` when not zero, `attributes` and
`dropped_attributes_count` when not zero.

Deviations from what a protobuf parser would make of the same bytes:

- A string or key that is not valid UTF-8 is written with each invalid
  sequence replaced by U+FFFD.
- What cannot be read as the message it should be (a key-value, an any-value,
  an event, a link, or the rest of a column once its framing is broken) and a
  value nested deeper than `MAX_DEPTH` is written as
  `{"$unparsed": "<base64 of the raw bytes>"}` in the place of the value; for
  an unreadable entry of an object, as the member `"$unparsed"` (it repeats if
  that happens more than once in one object). The walk goes on with the next
  sibling when the framing allows it.
- Keys are written in stored order and are not de-duplicated: a key the sender
  repeated appears twice. JSON parsers keep the last occurrence, which is the
  rule the promoted columns use. De-duplicating would need memory proportional
  to the number of keys.
- When a `KeyValue` carries its `value` field twice, the last occurrence is
  shown. Protobuf merges them (a second string replaces the first, an empty
  second value leaves the first in place, and two key-value lists are
  appended); merging needs the whole message in memory.

## The protobuf view is always valid OTLP

The decoder keeps attributes, events, links, resource and scope as sent
without reading them, so `encode_spans` checks each stored piece before writing
it, with a walk that allocates nothing: the structure of its message type at
every level, wire types of known fields, and UTF-8 in every string field. A
piece that passes is written byte for byte as stored. Otherwise a repaired copy
is written:

- A string that is not UTF-8 gets U+FFFD for each invalid sequence.
- A key-value, event or link that cannot be read is left out and counted in the
  `dropped_attributes_count`, `dropped_events_count` or `dropped_links_count`
  of the message it was in (for an event or link attribute, of the event or
  link). The rest of a column whose length prefixes are broken counts as one.
- A value nested more than 64 messages deep (a value in an array in an array is
  four) is treated as unreadable. This is counted in messages rather than
  values because common parsers refuse more than 100 levels of messages.
- A resource or scope that cannot be read at all is written as an empty
  message.

## Logs

`LogDecoder` converts a serialized `ExportLogsServiceRequest` into batches of
the log table (`nwdb_core::log_schema()`). It is used like `TraceDecoder`
(`decode`, `decode_with_stats`, `with_max_origin_bytes`, `RecordDecoder`), is
registered under `RECORD_TAG_OTLP_LOGS` (2), and shares its walk over request,
resource and scope with it: the three messages have the same field numbers as
their trace counterparts, so the code is one generic walk compiled for each
builder, and the trace decoder's output and error messages are unchanged.
Wire rules, the stored-once origin columns and the origin size limit are those
described above. A decoding failure names `resource_logs.scope_logs.log_records`
and the field.

| Column | Source |
|---|---|
| `time_ns` | `time_unix_nano` if not zero, else `observed_time_unix_nano` |
| `time_unix_nano`, `observed_time_unix_nano` | as sent (unsigned on the wire, the same 64 bits stored) |
| `severity_number`, `flags`, `dropped_attributes_count` | the fields of the same name |
| `severity_text`, `event_name` | the fields of the same name (empty is null) |
| `body` | the serialized `AnyValue` as sent, without a length prefix; null when the record has no `body` field (a `body` that is present and empty is stored as empty) |
| `trace_id`, `span_id` | 16 and 8 bytes; null when empty or all zero |
| `attrs` | each `LogRecord` attribute, bytes as received, each preceded by its length as a varint |
| `arrival`, `seq` | 0; the engine sets them |
| resource and scope columns | as for spans |

Every known `LogRecord` field is kept; unknown fields are skipped. When a
field that should occur once occurs more than once, the last occurrence wins.

### Records that are not stored

A record is skipped and counted in `DecodeStats::rejected`, and the rest of the
request is decoded, when:

- `trace_id` is neither empty nor 16 bytes: `trace_id is not 16 bytes`;
- `span_id` is neither empty nor 8 bytes: `span_id is not 8 bytes`;
- both times are zero: `time_unix_nano and observed_time_unix_nano are both zero`;
- the time it is filed under (`time_unix_nano`, else `observed_time_unix_nano`)
  is above 9,223,372,036,854,775,807 ns, the largest signed 64-bit number
  (11 April 2262): `its time is past the year 2262`. The table stores times as
  signed numbers, so such a time would be negative, in the far past, and
  retention would delete the record after it was acknowledged. The largest
  signed time is accepted, and the time that is not the filing time is stored
  as sent, whatever it is;
- its resource or scope (or a schema URL) is over the origin limit: the same
  two sentences as for spans.

`DecodeStats::rejected_reason` holds the first reason, as
`record N of the request: <reason>`. Several rejections of one record report
the first of: origin size, trace id, span id, time. `decode` skips exactly the
same records, so replay gives the same rows. A request of only rejected
records is not an error.

### Memory of decoding a logs request

`tests/logs_memory.rs` measures the heap `LogDecoder::decode` holds at its
peak with the default batch limits, with a counting allocator, as the heap
alive at the peak above what was alive before decoding, the batches included.
The interning tables and the builders' buffers, which double as they grow, are
alive at the same time as the finished batches.

| Shape | Records | Request | Peak heap | Peak per request byte |
|---|---|---|---|---|
| records with only a time | 100,000 | 1.10 MB | 14.9 MB | 13.5 |
| the same, each in a resource of its own (no attributes) | 100,000 | 1.50 MB | 14.9 MB | 9.9 |
| each in a resource of its own with `service.name` | 100,000 | 4.59 MB | 20.6 MB | 4.5 |
| each in a scope of its own | 100,000 | 2.79 MB | 19.2 MB | 6.9 |
| each in a resource and a scope of its own | 100,000 | 6.08 MB | 24.8 MB | 4.1 |
| ordinary records (body, attribute, ids) | 100,000 | 10.99 MB | 20.8 MB | 1.9 |
| records with only a time, just past a power of two | 1,025 | 11 KB | 250 KB | 22.1 |
| the same | 2,049 | 22.5 KB | 482 KB | 21.4 |
| the same | 4,097 | 45 KB | 948 KB | 21.0 |
| no time (all rejected) | 100,000 | 0.20 MB | 17 KB | 0.1 |

The same shapes were measured at 1, 10, 63, 65, 1,000, 1,025, 2,049, 4,097,
8,192 and 8,193 records. The worst peak per request byte is 22.1, for records
with only a time at 1,025 records, just past the point where the builders'
buffers double: the smallest record that is stored is 11 bytes (a 9-byte time
and 2 bytes of framing), a row of the log table costs about 150 bytes while
its batch is being built, and a buffer just doubled is half empty. With more
records than a batch holds the figure falls again (8,192: 11.6), because a
finished batch is not doubled. The test fails if the peak for any of these
shapes exceeds 24 bytes per request byte plus 64 KiB. The charge the server
takes for decoding a logs request, and its test, are in the server crate.

### What is searchable

`OtlpSplitter` cuts the `body` column as one `AnyValue`: a body that is a
string or bytes value is searchable whatever its length (the writer's minimum
piece size then decides how short a piece may be). Inside a structured body (an
array or key-value list, at any depth) only values of 8 bytes or more
(`MIN_BODY_LEAF_BYTES`, the floor span text has through the writer's default
minimum piece size) are cut and searchable; keys and shorter values are stored
inline with the rest of the body, returned unchanged, and are not searchable.
The same floor holds for attributes: under a content key such as
`gen_ai.input.messages` a leaf nested in an array or key-value list is cut
only from 8 bytes (a string or bytes value that is the whole value of the
attribute is cut at any length), in logs, spans, events and links alike (span
text under 8 bytes stays inline in the writer anyway, so no span part changes).
Each cut is one value's own bytes. Heap while a part is written, for a 16 MiB
body: one string (a piece) about 2x (33 MiB); an array of 8-byte strings, the
smallest leaves that become pieces, about 6.5x (105 MiB, 1,398,101 pieces at
about 45 bytes of bookkeeping each; `tests/regressions_body_small_pieces_memory.rs`
pins it at 110 MiB); a body stored inline, such as an array of one-letter
strings, about 6x (97 MiB; the old rule cut every one-letter string and needed
225 MiB). The inline cost is the segment writer's cost of a large value kept in
the row, the same one span attributes of many short values have.
The `attrs`
column is cut as span attributes are: values from the splitter's minimum
length, and values under a content key such as `gen_ai.input.messages` (nested
leaves from 8 bytes, as above: an attribute of 16 MiB of one-letter strings
under that key costs the writer what the same attribute stored inline costs,
97 MiB, where it cost 218 MiB when every nested leaf was cut). Short
attribute values, `severity_text`, `event_name` and the origin columns are not
cut.

### JSON of a body

`write_any_value(out, bytes)` writes one serialized `AnyValue` as JSON: a
string, number, bool, array, object (a key-value list, in stored order), a
base64 string for bytes, `null` for an empty value. Bytes that cannot be read
are written as `{"$unparsed": "<base64>"}` as in the other writers, so the
output always parses; the limits and the replacement of invalid UTF-8 are
those of the JSON view above.

## Not handled

- The bodies of `events` and `links`, and attribute values that are not
  promoted, are not looked into when decoding: they are stored as received and
  malformed contents there are not detected. The readers above cope with that.
- OTLP/JSON and OTLP/HTTP framing, gzip, gRPC: the input is the protobuf body.
- Metrics.
- `encode_spans` groups on consecutive equal resource bytes and resource
  schema URL, and within those on equal scope bytes and scope schema URL, so
  two `ResourceSpans` or `ScopeSpans` that were adjacent and equal come back
  merged. A row with no `scope` bytes but a scope name or version gets a scope
  rebuilt from those two.

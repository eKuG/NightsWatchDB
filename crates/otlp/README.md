# nwdb-otlp

Converts a serialized OTLP `ExportTraceServiceRequest` (and, see Logs and
Metrics below, an `ExportLogsServiceRequest` or an
`ExportMetricsServiceRequest`) into batches of the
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

Each promoted column names only its current attribute key in the code. The
older names tried after it come from the rename table of the `nwdb-semconv`
crate (`gen_ai.system` for `provider`, `gen_ai.usage.prompt_tokens` and
`gen_ai.usage.completion_tokens` for the token columns), in the order the table
gives (the current key, then its earlier names nearest first). The names are
read from the table, and checked (each list starts with its key and fits the
per-column state), the first time a span is decoded, not at start-up: a table
that fails the check panics then. `enduser.id` is not a name of `user.id` and fills nothing. Parts already
stored are not rewritten: a column promoted before a name was in the table stays
as it was; the original attribute is always kept in `attrs`.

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
value, where the names are the current key and then its earlier names nearest
first (the table's order), so the newest name with a usable value beats an
older one whatever their order in the span, and a newer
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

## Metrics

`MetricDecoder` converts a serialized `ExportMetricsServiceRequest` into
batches of the metric buffer table (`nwdb_core::metric_schema()`): one row per
data point, in request order. It is used like `LogDecoder` (`decode`,
`decode_with_stats`, `with_max_origin_bytes`, `RecordDecoder`), is registered
under `RECORD_TAG_OTLP_METRICS` (3), and shares the walk over request, resource
and scope with the other two decoders. A decoding failure names
`resource_metrics.scope_metrics.metrics.data_points` and the field. In
`DecodeStats` a row is a point, and `rejected` counts points.

A `Metric` is read in two passes. The first reads `name`, `unit`,
`description`, `metadata` and finds the data field: of `gauge` (5), `sum` (7),
`histogram` (9), `exponential_histogram` (10) and `summary` (11), the last one
on the wire wins, and a repeated one replaces the earlier (it is not merged).
The second walks the points of that field. Every point is read whole before it
is stored or rejected, so damage inside a rejected point still fails the
request.

| Column | Source |
|---|---|
| `name`, `unit` | `Metric.name`, `Metric.unit` |
| `description` | `Metric.description` (empty is null; not part of the identity) |
| `metadata` | each `Metric.metadata` `KeyValue`, bytes as received, each preceded by its length as a varint; null when there are none (not part of the identity) |
| `kind` | the field number of the data field: 5, 7, 9, 10 or 11 |
| `temporality` | `aggregation_temporality` (1 delta, 2 cumulative); 0 for gauge and summary |
| `monotonic` | `Sum.is_monotonic`; false for the other kinds |
| `attrs` | each point attribute, bytes as received, each preceded by its length as a varint |
| `series_id` | see below |
| `time_ns`, `start_ns`, `flags` | `time_unix_nano`, `start_time_unix_nano` (0 if absent), `flags`, as sent |
| `int_value`, `double_value` | gauge and sum: `as_int` or `as_double`, the last of the two on the wire; the other is null |
| `count` | histogram, exponential histogram, summary: always set |
| `sum` | summary: always set (0 if absent); histogram and exponential histogram: null if absent |
| `min`, `max` | histogram and exponential histogram: null if absent |
| `bounds`, `bucket_counts` | histogram: always set, possibly empty |
| `scale`, `zero_count`, `zero_threshold`, `positive_offset`, `negative_offset`, `positive_counts`, `negative_counts` | exponential histogram: always set; a missing `Buckets` message is offset 0 and no counts |
| `quantiles`, `quantile_values` | summary: always set; one element of each for every `ValueAtQuantile`, in order, every bit pattern kept |
| `exemplars` | gauge, sum, histogram, exponential histogram: each `Exemplar` message as received, each preceded by its length as a varint; null when there are none. Never looked into, so a damaged exemplar is kept |
| resource and scope columns | as for spans |

`bucket_counts` and `explicit_bounds` of a histogram, and `bucket_counts` of an
exponential histogram, are read whether the sender packed them, sent one
element at a time, or mixed both in one message.

### Data points that are not stored

A point is skipped and counted in `DecodeStats::rejected`, and the rest of the
request is decoded, when:

- its resource or scope (or a schema URL) is over the origin limit: the same
  two sentences as for spans;
- the metric name is empty or over 1,024 bytes, or the unit is over 1,024
  bytes (the directory of a part holds a name and a unit in a record of a
  bounded size);
- a sum, histogram or exponential histogram has `aggregation_temporality`
  0 (`aggregation_temporality is unspecified`) or another value than 1 and 2
  (`aggregation_temporality is neither delta nor cumulative`);
- `time_unix_nano` is zero, or above 9,223,372,036,854,775,807 ns, or
  `start_time_unix_nano` is above that (the table stores signed times);
- a gauge or sum point has no value and not the no-recorded-value flag (bit 1
  of `flags`); a point with the flag and no value is stored with both value
  columns null;
- a histogram has a `bucket_counts` length other than `explicit_bounds` length
  plus one (both empty is accepted), or a bound that is NaN, +Inf or -Inf, or
  bounds that are not strictly increasing;
- an exponential histogram has a scale outside -10 to 20, a bucket offset
  plus the number of its counts above 2^31 - 1, or a `zero_threshold` that is
  negative, NaN, +Inf or -Inf (`zero_threshold is negative or not finite`; a
  NaN threshold never equals itself, so every cumulative point of the series
  would look like a reset); -0 is accepted;
- the points are in a data field that a later data field of the same `Metric`
  replaced (the last one on the wire wins): each such point is counted, with
  the reason `a later data field of the same metric replaced the field holding
  it`, and not stored.

`DecodeStats::rejected_reason` holds the first reason, as
`data point N of the request: <reason>`. Several reasons for one point report
the first of the list above. `decode` skips exactly the same points, so replay
gives the same rows, and `rows + rejected` is the number of points sent, the
points of a replaced data field included. (A repeated `Buckets` message of one
point holds no points of its own: the last replaces the earlier buckets of
that point, and the point is counted once.) A
request of only rejected points is not an error.

### The series id

`series_id` is 16 bytes. It is frozen: changing how it is built splits every
stored series in two, and the test `series_id_of_a_fixed_request_is_golden`
pins eleven values. The rules, which are enough to build it again:

- All hashes are XXH3 with the default secret and seed 0 (`XXH3_64bits` and
  `XXH3_128bits`). Numbers are little-endian, except where written big-endian.
- `item(b)` is the length of `b` as a `u32`, then `b`.
- `attrs(list)` is the number of attributes as a `u32`, then `item(kv)` for each
  attribute in canonical form, sorted by bytes (ascending, as byte strings),
  duplicates kept. The order they arrived in does not matter. The canonical
  form is the ascending, minimal protobuf encoding of the decoded key and value
  (`KeyValue`: field 1, then field 2; an `AnyValue`: its one member, the last
  on the wire, with a minimal varint or length; arrays and key-value lists
  canonical inside, in the order sent), so field order, long varints, repeated
  and unknown fields do not matter. An attribute with an empty key or an unset
  value is left out (nested ones are kept). The stored attribute bytes are
  still the ones received. Bytes of an attribute that do not parse are used as
  received.
- `RA` is `attrs` of the `Resource` attributes (field 1), and is the empty list
  (count 0) when there is no resource or no attributes. Dropped counts and the
  schema URL are not in it.
- `resource_digest` is the XXH3-128 of `RA`, as 16 bytes big-endian.
- `scope_digest` is the XXH3-128 of `item(scope name)`, `item(scope version)`
  and `attrs(scope attributes, field 3)` joined in that order, as 16 bytes
  big-endian. An absent name or version is empty.
- The identity is, joined in this order: `item(resource_digest)`,
  `item(scope_digest)`, `item(name)`, `item(unit)`, kind (1 byte),
  temporality (1 byte), monotonic (1 byte, 0 or 1), `attrs(point attributes)`.
- The id is bytes 0 to 3: the high 32 bits of the XXH3-64 of `RA`, big-endian;
  bytes 4 to 15: the first 12 bytes of the XXH3-128 of the identity, as 16 bytes
  big-endian (its high 96 bits).

Not in the identity: description, metadata, schema URLs, dropped counts, the
times, the values, exemplars and the order of attributes. A resource with no
attributes is the same as no resource.

The first four bytes only cluster: ids compare bytewise, so the series of one
resource sort next to each other inside a metric, where they share their export
times, which the part's encodings use. They are not relied on for identity, and
a collision among them is harmless. Identity rests on the other 96 bits alone,
which is a chance of about 6e-12 of any collision among 10^9 series, whether or
not two series share a resource. The id is built in one function
(`series_id` in `src/metrics.rs`); the resource digest is computed once per
`ResourceMetrics`, and the scope digest once per `ScopeMetrics`, not once per
point.

Golden values (the requests are in `tests/metrics_identity.rs`):

| Request | `series_id` |
|---|---|
| a gauge `g`, no resource, no scope, no attributes | `48b2c9263ab24a7f39ca5d0d5cf2f4bd` |
| cumulative monotonic sum with resource, scope and two point attributes | `e6e8b38fa4bd80bb551168b3df57bbc2` |
| the same, point attributes in the other order | `e6e8b38fa4bd80bb551168b3df57bbc2` |
| the same, delta and not monotonic | `e6e8b38f549b42e0b235a18efbc91750` |
| the same as a histogram | `e6e8b38fa1737dd9a3793c897b86f9b6` |
| the same as an exponential histogram | `e6e8b38f9bd435387a872d8e40a1bc38` |
| the same as a summary | `e6e8b38f56743c1c06c54f4cc7e384a1` |
| the same as a gauge with unit `By` | `e6e8b38fa37eade112287f7ba01c32bf` |
| point attributes of every value type | `e6e8b38f0a5403020ab44a2bdd540285` |
| no resource attributes, a scope with a name only | `48b2c926abd6889b8f88260b31a9d82f` |
| non-ASCII metric and scope names | `e6e8b38fb78fa10094ef8ebea086cb5f` |

### Exemplars as JSON

`write_exemplars(out, column)` writes the `exemplars` column as a JSON array of
`{"time", "value", "trace_id", "span_id", "attributes"}`: `time` in
nanoseconds; `value` the integer or the double (a non-finite double is the
string `"NaN"`, `"+Inf"` or `"-Inf"`), left out when the exemplar has neither; `trace_id` and `span_id` as lower-case hex,
left out when empty; `attributes` an object as for spans. An exemplar that
cannot be read is written as `{"$unparsed": "<base64>"}`, so the output always
parses. `write_exemplar_members(out, message)` writes the members of one
exemplar message, without the braces.

### Memory of decoding a metrics request

`tests/metrics_memory.rs` measures the heap `MetricDecoder::decode` holds at its
peak with the default batch limits, with a counting allocator, as the heap
alive at the peak above what was alive before decoding, the batches included.
It measures nineteen shapes at counts from 1 to at least 1,000,000, with counts
just past each power of two from 2^6 to 2^19 and just below each from 2^10 to
2^19 (the builders'
buffers double there; the worst case is just past a power of two, as for logs).
`METRICS_DECODE_FACTOR` (42) is the smallest round value that leaves the worst
measurement, in a request of 16 KiB or more, at 0.85 of the bound or less (the
worst is 34.4 beyond the fixed part, which needs 41, and the test asserts the
0.85); `METRICS_DECODE_FIXED` (96 KiB: a request of one
point peaks at 90,000 bytes, which is more than the 64 KiB of the span and log
bounds, because the metric builder has 37 columns). The test fails if any
measurement exceeds `METRICS_DECODE_FACTOR` times the request plus
`METRICS_DECODE_FIXED`. The worst rows of each shape, and its largest count:

| Shape | Points | Request | Peak heap | Per byte | Beyond fixed, per byte |
|---|---|---|---|---|---|
| tiny histogram points (a time only, 11 bytes), worst | 4,097 | 45 KB | 1.65 MB | 36.6 | **34.4** |
| tiny exponential histogram points (11 bytes), worst | 4,097 | 45 KB | 1.65 MB | 36.5 | 34.3 |
| tiny summary points (11 bytes), worst | 4,097 | 45 KB | 1.65 MB | 36.6 | 34.4 |
| one summary point of n empty quantiles, then a point of one, worst | 262,145 | 524 KB | 16.8 MB | 32.1 | 31.9 |
| one exponential point of n zero buckets, then a point of one, worst | 1,000,000 | 1.00 MB | 24.1 MB | 24.1 | 24.0 |
| a short name per tiny summary point, worst | 4,097 | 82 KB | 1.96 MB | 23.9 | 22.7 |
| a short scope per tiny exponential point, worst | 4,097 | 119 KB | 2.27 MB | 19.2 | 18.4 |
| one point, n empty resource (or scope) attributes, worst | 16,385 | 33 KB | 0.53 MB | 16.0 | 13.0 |
| tiny points (a time and a flag, 13 bytes), worst | 4,097 | 53 KB | 1.65 MB | 31.0 | 29.2 |
| the same, largest | 1,000,000 | 13.0 MB | 243 MB | 18.7 | 18.7 |
| a metric of its own per point, worst | 4,097 | 122 KB | 2.04 MB | 16.8 | 15.9 |
| the same, largest | 1,000,000 | 31.9 MB | 260 MB | 8.2 | 8.2 |
| a scope per point, worst | 4,097 | 146 KB | 2.40 MB | 16.4 | 15.7 |
| the same, largest | 1,000,000 | 37.9 MB | 281 MB | 7.4 | 7.4 |
| a resource per point (with `service.name`), worst | 4,097 | 220 KB | 2.56 MB | 11.6 | 11.2 |
| the same, largest | 1,000,000 | 55.9 MB | 296 MB | 5.3 | 5.3 |
| one point, n zero exponential buckets, worst | 1,000,000 buckets | 1.00 MB | 16.1 MB | 16.1 | 16.0 |
| 10,000 zero exponential buckets in each of n points, worst | 5 | 50 KB | 0.79 MB | 15.8 | 13.8 |
| one point, n empty exemplars, worst | 262,145 | 524 KB | 0.87 MB | 1.7 | 1.5 |
| one point, n unpacked bucket counts and bounds, worst | 262,145 | 4.72 MB | 12.6 MB | 2.7 | 2.7 |
| one point, n unsorted attributes, worst | 8,193 | 114 KB | 0.66 MB | 5.8 | 4.9 |
| one point, n empty attributes (2 bytes each), worst | 262,145 | 524 KB | 6.76 MB | 12.9 | 12.7 |

The worst shape is the tiny point with no value field: a row of the buffer
table costs about 200 bytes while its batch is being built against 11 bytes on
the wire (the 13 of a gauge point before the others were tried), and a batch
of 4,097 rows has just doubled its buffers (an 8,192-row batch is not doubled
again, so a request of a million of them settles at 18.7). The compressed
request, which the door also holds, is not in these numbers; the door's own test (see the server README) adds it, and the compressed frames.

### Decode speed

A request of 50,000 number points (a cumulative double sum with three
attributes each, 72 bytes a point) decodes at about 230,000 points a second on
one core in the unoptimised test build inside the test container
(`decode_speed_of_a_number_heavy_request` prints it). This is rough: it is one
run, debug build, and the machine was shared; a release build is faster.

## Profiles

`ProfileDecoder` converts a serialized `ExportProfilesServiceRequest` into
batches of the profile buffer table (`nwdb_core::profile_schema()`), one row
per `Sample`. It is registered under `RECORD_TAG_OTLP_PROFILES` (4).

### Dictionary

All profiles of a request refer into one dictionary. Tables of a `dictionary`
field that occurs twice are joined. Every index, 0 included, is resolved by
what the entry holds, because a sender need not put the zero value first: an
entry that holds nothing means none (no mapping, no link, an attribute that is
skipped, an empty stack; an attribute with no key whose value message has no
member). Index 0 into an absent or empty table is none; any
other index out of range, or negative, refuses the profile that reaches it. A
bad entry that nothing reaches is no harm.

A singular message field given twice takes the last one.

A `KeyValue` takes its inline `key` when it is not empty, else the string
`key_strindex` names; `string_value_strindex` is replaced by the string. A
resource or scope without references keeps its bytes as received. The service
name is read after references are followed.

### Rows

| Column | Source |
|---|---|
| `profile` | id (null when absent, all zero or not 16 bytes), start, duration, sample and period type and unit, period, profile attributes, dropped count |
| `attrs` | the sample's attributes as plain `KeyValue` messages, in the order sent; units dropped |
| `link` | trace and span id; an empty or all-zero id is absent |
| `stack` | frames, leaf first, one per location and line |
| `time_ns` | `time_unix_nano + duration_nano`; with no start, the largest timestamp of the samples |
| `value` | the sum of `values`, or the number of timestamps |
| `values`, `timestamps` | as sent |

With no `time_unix_nano` the start is the smallest timestamp that is not zero.
Mapping and location attributes are stored canonical and sorted, as the frame
identity needs. Mapping attributes whose key starts with `pprof.mapping.has_`
are not stored: they say what one export managed to symbolise and change
between exports of one program. A mapping with no file name and only such
attributes counts as unnamed. Two places in unnamed code under the same generic
mapping name, or two builds of one file sent without a build id, share a frame
id. A stack over 1,024 frames keeps its 512 root-most and 511 leaf-most
frames with `[truncated]` between them.

### Refused profiles

A profile is checked whole before its first row is stored, so a refused one
leaves no row. It is refused for: a reached index out of range; a reached
string of the table that is not UTF-8; an empty sample type name, or a type or
unit over 1,024 bytes; a sample with neither values nor timestamps, or with
different numbers of both; a time, duration or their sum past `i64::MAX`; a sum
of values past 64 bits; no time at all; a link id of a wrong length; an
attribute or attribute set over 64 KiB, or a value nested 64 deep; a resource,
scope or schema URL over 64 KiB; a resource whose `service.name` is over 1,024
bytes (every profile under it, the other resources of the request are stored);
the output bound. Function, system and file
names over 4 KiB are cut. Damaged protobuf fails the whole request, and so does
invalid UTF-8 in an inline resource key, the scope name or version, or a schema
URL, as in the other decoders.

`DecodeStats` counts samples in `rows` and profiles in `profiles` and
`rejected`; `rejected_reason` names the first refused profile by its place
among the profiles of the request. Only the first reason is reported, and what
a refused profile was charged is not given back.

### Output bound

Before anything is stored, what it will hold is charged to a budget of
`PROFILE_DECODE_FACTOR` (28) bytes per byte of request plus 8 MiB. Work that is
refused is charged too. A profile that does not fit is refused, and so is every
later one that needs anything, so both memory and work stay in proportion to
the request. The heap a decode holds, batches included, is at most
`PROFILE_DECODE_FACTOR * length + PROFILE_DECODE_FIXED`
(`tests/profiles_memory.rs`). This holds for the default batch limits (8,192
rows, 32 MiB) or larger; a smaller batch stores shared values again more often
than was charged.

A batch holds the text of each mapping, function and set of location
attributes once, so a frame is charged by its small entry, plus one byte for
each 16 of its whole text, the work of making it.

Rejections depend only on the request bytes and constants, not on the batch
limits, so replay skips the same profiles.

## Graph

`nwdb_otlp::graph` derives the entity graph of a set of traces from span rows.
It does no IO and keeps no global state. `Graph::add_trace` takes one whole
trace (one copy of each span, in any order); `Graph::finish` returns the
entities sorted by id, the edges sorted by (source, destination, type) and
three counters. The same spans in any order, added in any order of traces,
give the same result. Each trace must be added once, whole: a trace added
twice counts twice. After `add_trace` has returned an error the graph is spent:
every later `add_trace` returns an error, and the caller must drop the graph
and not call `finish` on it (past the entity cap the trace that failed has
made its entities but not its edges; past the edge cap it has made both).
`finish` keeps its signature and cannot tell. This section is the rules of one
trace. Which traces belong to a range, and the limits of a request, are not
decided here.

`graph_spans` builds the `GraphSpan` rows the rules read from batches that
hold `GRAPH_COLUMNS` by name (a missing or mistyped column is `Corrupt`).

### Words

- Kind 0 is read as INTERNAL. The service of a span is the
  (`service.namespace`, `service.name`) of its resource, else the
  `service_name` column. A span with no service name takes no part in any
  edge or entity of the rules below, except that its resource still makes
  its entities.
- A value is identity only as text: a string as it is, an integer in decimal.
  Any other type is absent, and so is an empty string. When a key occurs more
  than once, its last occurrence is its value. DNS names (`server.address`,
  `net.peer.name`, `host.name`) are lower-cased; service, agent and tool names
  are not. Names and keys shown are cut to 256 bytes with `...`; the id covers
  the whole value. An address that parses as an IP address (after removing
  `[ ]` and a `%zone`) makes a weak entity.
- Peer attributes are read from the span's `attrs` with this list of names and
  no other: `server.service.name`, `service.peer.name`, `peer.service`,
  `server.address`, `net.peer.name`, `server.port`, `net.peer.port`,
  `db.system.name`, `db.system`, `db.namespace`, `db.name`,
  `messaging.system.name`, `messaging.system`, `messaging.destination.name`,
  `messaging.destination`, `messaging.operation.type`, `messaging.operation`,
  `gen_ai.transfer.target.name`. `net.host.*` is never read. `attrs` is
  parsed only for CLIENT, PRODUCER and CONSUMER spans and for the outermost
  span of a tool chain that has a caller agent (an in-process agent span among
  its ancestors, in any service) and is not the far side of a tool call; no
  other span has its attributes touched. So the peer, database and messaging attributes count
  only on CLIENT, PRODUCER and CONSUMER spans: an INTERNAL or SERVER span that
  carries messaging attributes gives nothing. Model identity comes from
  columns and has no such limit.
- The identity of a span is the first that applies: messaging (a messaging
  system), database (a database system), model (a request model, on a span
  that is not `invoke_agent` or `execute_tool`), remote agent (kind CLIENT,
  operation `invoke_agent`, an agent name), else none.
- A call chain is a maximal set of spans of one service, linked parent to
  child, whose members are CLIENT spans, PRODUCER spans and INTERNAL spans with
  model identity (a chat span that a framework emits as INTERNAL). It is one
  call: an INTERNAL chat span with its HTTP client child is one model call, a
  PRODUCER with its HTTP client child is one publish, and neither draws an
  `external`. A CONSUMER is never a member. Known limit: an INTERNAL span
  without model identity between two client spans splits a chain, so the two
  halves are two calls. Known limit: the HTTP client child of a CONSUMER span
  is a call of its own and draws an `external`, because the span kinds do not
  say whether a consumer's client child is a call made while it processes a
  message or the transport of its poll. The identity of a chain is that of its first span with
  one, from the outermost inward (shallowest, then earliest start, then span
  id); for a chain with messaging identity the operation type and the kind are
  those of the span that gave the identity, and a chain with database identity
  gives the database call and nothing from messaging. The peer name (for `external`) is
  taken the same way: from the first span, in that order, that has one. A chain
  is answered by the services of the children of its spans that are SERVER, or
  belong to another service whatever their kind. Its error and duration are
  those of its outermost span.
- A tool chain is the same for spans with operation `execute_tool` that are
  INTERNAL or CLIENT. Its tool name is the first one from the outermost span
  inward; with none, the chain is counted in `unnamed_calls` and makes no tool
  entity and no `uses` edge (its transfer target, if any, still draws a
  handoff). A tool chain whose outermost span has a SERVER `execute_tool` span
  among its ancestors, as far up as the spans stay in its own service (the far
  side of an MCP call, already counted by the caller), gives nothing: no edge,
  no tool entity. A SERVER `execute_tool` span
  is in no tool chain.
- An in-process agent span has operation `invoke_agent`, a kind other than
  CLIENT and an agent name. The caller agent of an in-process agent span and
  of a tool chain (for a handoff) is the nearest in-process agent span among
  all ancestors, whatever their service; without one, a span with its own agent
  name has that agent, except a CLIENT `invoke_agent` span, whose name is its
  callee's. The agent context of a model call or a tool (for `uses`) is the
  nearest in-process agent span among the span itself and its ancestors, going
  up only while the spans belong to the span's own service: the search stops at
  the first span of another service and at a span with no service, and does not
  resume above it. A span's own agent name stands for an agent only when no
  in-process agent span is above it in any service. So a plain service called
  by an agent keeps its own `calls` edge to its model, even when its spans
  carry the agent's name. Known limit: a handoff never draws an
  agent invoking itself, so a same-name agent of a called service that is not
  below the tool span is not reached by a handoff from under the caller agent
  of that name. An agent is (service, agent name).
- Duration is `end - start`, and 0 when that is negative. An error is status
  code ERROR.

### Entities

The id is XXH3-128 over the type and each identity attribute (name and text).

| Type | Identity | Strong | From |
|---|---|---|---|
| `service` | `service.namespace` (if any) + `service.name` | yes | resource |
| `host` | `host.id`, else `host.name` | by id | resource |
| `k8s.cluster` | `k8s.cluster.uid`, else `k8s.cluster.name` | by uid | resource |
| `k8s.namespace` | cluster identity (if any) + `k8s.namespace.name` | with a strong cluster | resource |
| `k8s.node` | `k8s.node.uid`, else cluster identity (if any) + `k8s.node.name` | by uid | resource |
| `k8s.workload` | the first of the deployment, statefulset, daemonset, job and cronjob uids; else namespace + that kind + its name | by uid | resource |
| `k8s.pod` | `k8s.pod.uid`, else `k8s.namespace.name` + `k8s.pod.name` (none without the namespace) | by uid | resource |
| `database` | system, address, port, namespace (each if any) | with a DNS address | call chain with database identity |
| `messaging.destination` | system + destination name | yes | span or chain with messaging identity and a destination name |
| `external` | the first of `server.service.name`, `service.peer.name`, `peer.service`; else address (+ port) | by name, by DNS address | unanswered call chain with no identity |
| `model` | provider (if any) + request model | yes | span with model identity |
| `agent` | in process: service + name. Remote: `remote`, address or provider, name. Unresolved handoff target: `unresolved` + name | in process only | the rules below |
| `tool` | service of the tool chain + tool name | yes | tool chain |

`first_ns` and `last_ns` are the earliest start and the latest end of the
spans that showed the entity. A resource is parsed once per distinct bytes in a
`Graph` while the resource cache holds it (see below); its entities and `on` edges are made when a span of the trace carries
it.

### Edges

An edge has `calls`, `errors`, `duration_sum_ns`, `duration_max_ns` and at
most three example trace ids (traces with an error on the edge first, then the
smallest ids). `on` edges carry none of these.

For every call chain, of service A:

| Identity | Answered by | Edges |
|---|---|---|
| none | services B1..Bn | `calls` A to each distinct Bi (A to A is a self loop) |
| none | nobody | `calls` A to `external` by the peer name of the first span that has one, from the outermost inward; with no name, count `unnamed_calls` |
| database | any | `calls` A to the database, and A to each answering service other than A |
| model | any | `uses` agent to model when the chain has an agent context in its own service, else `calls` A to model; and `calls` A to each answering service other than A |
| remote agent | no in-process agent span of that name below the chain, in any service | the remote agent; `invokes` from the caller agent, else `calls` from A; and `calls` A to each answering service other than A |
| remote agent | an in-process agent span of that name below the chain, answered or not | `calls` A to each answering service; no remote agent |
| messaging | any | the messaging rule once, and nothing else |

| Edge | Rule |
|---|---|
| `calls` | a span of service B whose parent belongs to another service A and is not in a call chain, unless the span has messaging identity: one call per (parent span, B), from the child with the earliest start (ties by span id) |
| `publishes` | service to destination: a span or chain with messaging identity and a destination name whose operation type (`messaging.operation.type`, else `messaging.operation`) is `create`, `send` or `publish`; with no type, kind PRODUCER |
| `consumes` | destination to service: the same with `receive`, `process` or `deliver`; with no type, kind CONSUMER. Each SERVER span of another service under a PRODUCER also consumes the producer's destination (one `consumes` per such span) |
| (none) | type `settle`: nothing. A destination with no name, or kind CLIENT with no type: count `unnamed_calls` |
| `runs` | service to agent: one per in-process agent span |
| `invokes` | agent to agent: an in-process agent span whose caller agent (the agent context of its parent, across services) is another agent |
| `invokes` | a tool chain whose outermost span has `gen_ai.transfer.target.name` T and a caller agent G, in five ordered steps: (1) T is G's own name: nothing; (2) an in-process agent span named T has G as caller agent: nothing, ancestry drew it; (3) an ancestor of the tool span is an in-process agent span named T (a handoff back): G to that agent, the nearest one, and nothing when that agent is G; (4) the in-process agent span named T with the earliest start at or after the tool span's start (ties by span id): G to it, and nothing when it is G; (5) G to the unresolved agent T |
| `uses` | agent to tool, once per tool chain with an agent context in its own service, from the outermost span; a chain with no such agent context makes the tool entity only |
| `on` | service to pod (else host), pod to node, pod to workload, workload to namespace, namespace to cluster, from the entities of one resource; only when both ends exist |

### Counters, robustness, limits

- `parent_missing`: a parent id that is not in the trace; the span is a root.
- `unnamed_calls`: a call or message with no usable identity.
- `unreadable_attrs`: `attrs` of a span, or resource bytes (once per distinct
  bytes in a trace), that did not parse; they are skipped and never panic.
- A cycle of parent links is broken by making its span with the smallest span
  id a root; a span that is its own parent is a root. Two spans with one id:
  the first in a total order of all their fields is kept.
- Parsed resources are cached by the XXH3-128 and the length of their bytes
  (two different strings of one length and one 128-bit hash would share a
  parse); the cache holds at most 4096 of them and is emptied past that.
- `Graph` keeps entities and edges only, under `GraphLimits`. Past a cap
  `add_trace` fails with `InvalidArgument` saying to narrow the range; the sets
  only grow, so whether a cap is passed does not depend on the order of
  traces.

## Not handled

- The bodies of `events` and `links`, and attribute values that are not
  promoted, are not looked into when decoding: they are stored as received and
  malformed contents there are not detected. The readers above cope with that.
- OTLP/JSON and OTLP/HTTP framing, gzip, gRPC: the input is the protobuf body.
- OTLP/JSON for metrics.
- `encode_spans` groups on consecutive equal resource bytes and resource
  schema URL, and within those on equal scope bytes and scope schema URL, so
  two `ResourceSpans` or `ScopeSpans` that were adjacent and equal come back
  merged. A row with no `scope` bytes but a scope name or version gets a scope
  rebuilt from those two.

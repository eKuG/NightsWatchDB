# OTAP test fixtures

Each directory is one OTAP stream of one signal, produced by the Go reference
implementation (otel-arrow v0.60.2). Do not edit by hand; regenerate with the
program in `../gen` (see its README).

```
<case>/
  stream.bin        the stream: for each message a 4-byte little-endian length,
                    then that many bytes of one protobuf BatchArrowRecords, as
                    returned by the reference Producer
  input-<n>.otlp    the OTLP export request fed to the producer for message n
                    (0-based); protobuf of ExportTraceServiceRequest,
                    ExportLogsServiceRequest or ExportMetricsServiceRequest
  expected-<n>.otlp what the reference Consumer returned for message n, same
                    encoding; an empty file means "no data"
  case.json         signal ("traces" | "logs" | "metrics"), description,
                    number of messages, upstream_loss
```

`upstream_loss` lists plain sentences about anything the reference round trip
changed or dropped beyond re-ordering. An empty list means `expected` has the
same content as `input`, possibly in a different order.

## Comparing output with expected

- The reference producer re-orders. Spans are sorted by name then trace id,
  resources and scopes are grouped, attributes are ordered by value type then
  key, events by name, links by trace id, exemplars ascending, metrics by name
  (observed on the `*-edge-ordering` cases). Log records and data points keep
  their order. Compare as sets or normalise
  order before comparing; `expected-<n>.otlp` equals `input-<n>.otlp` byte for
  byte only when the input is already in producer order and nothing is lost.
- Key order inside nested map values is sorted by the generator (the reference
  consumer's order is random).
- Dictionaries are per stream. Decode each stream from its first message with
  one decoder; messages are not independent.

## Cases

- `traces-*`, `logs-*`, `metrics-*` `-basic`, `-gauge-sum`, `-histogram`,
  `-exp-histogram`, `-summary`, `-exemplars-flags-metadata`, `-kinds-status-flags`:
  one message covering the fields of the signal.
- `*-edge-attributes`, `*-edge-resource-ids`, `*-edge-ordering`: inputs the
  reference encoder treats specially; see `upstream_loss`.
- `*-stream-dict-growth`: six messages whose dictionaries grow.
- `*-stream-dict-upgrade-u16`: dictionary index grows from 8 to 16 bits in the
  middle of the stream (the schema ids change).
- `traces-stream-dict-fallback-plain`: a dictionary column falls back to plain
  values. `traces-stream-no-dictionary`: producer option without dictionaries.
- `*-compression-none` and `traces-compression-zstd`: IPC compression off and
  on (on is the producer default and is used by all other cases).
- `*-stream-zero-rows`: a message with zero rows in the stream.
- `min-*`: the smallest streams that show one behaviour of the reference
  consumer each (no IPC compression, as the Collector's exporter sends):
  empty bytes values written as null that continue a parent id run
  (`*-empty-bytes`), times of 2^63 and above (`*-time-past-i64`), a negative
  span duration (`min-traces-end-before-start`) and parent id differences that
  wrap in unsigned arithmetic (`min-metrics-exemplar-wrap`,
  `min-traces-attr-wrap`, found by searching seeded value lists).

A 16 to 32 bit index upgrade is not included: it needs more than 65,535
distinct values, which is about 2.4 MB of fixtures even with 3-byte strings.

# Captured profile export requests

Raw protobuf bytes of two `ExportProfilesServiceRequest` messages, as the gRPC
server received them from `otel/opentelemetry-collector-contrib:0.166.0`
(linux/arm64), profiling itself with the `pprof` receiver. Nothing in the files
was edited. They hold no resource attributes, so no host or user name.

| File | Receiver mode | Size |
|---|---|---|
| `collector-0.166.0-pprof-heap.bin` | `remote`, scraping `/debug/pprof/heap` | 54,670 bytes |
| `collector-0.166.0-pprof-cpu.bin` | `self` (CPU) | 3,856 bytes |

## How they were produced

Collector configuration:

```yaml
extensions:
  pprof:
    endpoint: localhost:1777
receivers:
  pprof/heap:
    remote:
      endpoint: http://localhost:1777/debug/pprof/heap
      collection_interval: 10s
      initial_delay: 5s
  pprof/cpu:
    self:
      collection_interval: 10s
      initial_delay: 2s
exporters:
  otlp_grpc:
    endpoint: host.docker.internal:14399
    tls:
      insecure: true
service:
  extensions: [pprof]
  pipelines:
    profiles:
      receivers: [pprof/heap, pprof/cpu]
      exporters: [otlp_grpc]
```

Run with `--feature-gates=service.profilesSupport`. The receiving end was a
plain gRPC server that wrote each request and its metadata to a file.

## Request metadata

| Name | Value |
|---|---|
| `otlp-profiles-development-version` | `1` |
| `user-agent` | `OpenTelemetry Collector Contrib/0.166.0 (linux/arm64) grpc-go/1.85.0` |
| `content-type` | `application/grpc` |

## Entry 0 is not the zero value

The proto says that entry 0 of every dictionary table is the zero value. These
requests do not do that: **entry 0 of every table that is present is a real
entry, and index 0 refers to it.** String 0 is
`process.executable.build_id.gnu` (no empty string is in the table at all),
the only mapping is mapping 0 and every location uses it, and stack 0,
location 0, function 0 and attribute 0 are all referred to. A reader that
refuses such a table, or reads index 0 as "not set", loses these requests or
their mapping and build id. Only an absent `link_table` (index 0 everywhere)
means "not set" here.

## Contents

| Fact | heap | cpu |
|---|---|---|
| resource profiles / scope profiles / profiles | 1 / 1 / 4 | 1 / 1 / 2 |
| samples per profile | 94 | 2 |
| mapping / location / function table | 1 / 405 / 385 | 1 / 20 / 24 |
| link / string / attribute / stack table | absent / 596 / 47 / 93 | absent / 48 / 6 / 2 |
| entry 0 of the present tables | not zero | not zero |
| resource attributes | none (empty `Resource`), so neither inline keys nor references | same |
| `schema_url` | `https://opentelemetry.io/schemas/1.43.0` | same |
| sample types | `inuse_space`/`bytes`, `alloc_space`/`bytes`, `inuse_objects`/`count`, `alloc_objects`/`count` | `cpu`/`nanoseconds`, `samples`/`count` |
| `period_type`, `period` | `space`/`bytes`, 524288 | `cpu`/`nanoseconds`, 10000000 |
| `time_unix_nano` | the time of the scrape | the start of the collection |
| `duration_nano` | 0 (absent) | 10,002,597,254 |
| sample shape | one value, no timestamps | one value, no timestamps |
| timestamps | none | none |
| values | none negative, many are 0 | none negative |
| `profile_id` | absent (length 0) | absent |
| `original_payload_format`, `original_payload` | empty, 0 bytes | same |
| `dropped_attributes_count` | 0 | 0 |
| profile attributes | `pprof.profile.drop_frames`, `.keep_frames`, `.doc_url`, all empty strings | same |
| sample attributes | `bytes` (integer, no unit) on every sample | none |
| largest stack depth after inline expansion | 79 | 16 |
| locations | all have lines and an address; 49 have more than one line | all have lines and an address; 3 have more than one line |
| functions | all have a name and a system name | same |
| mapping | `/otelcol-contrib`, attributes `process.executable.build_id.gnu` (string) and `pprof.mapping.has_functions` (bool) | same |
| location attributes (`profile.frame.type`) | none | none |
| link table use | none | none |
| duplicate entries | none | none |

## Heap values are cumulative

Heap scrapes 10 s apart gave the same totals (for example `alloc_space`
25,693,126 and `inuse_space` 17,625,400 in two consecutive ones) until the Go
runtime published a new heap profile, after which `alloc_space` was 48,932,471.
They are snapshots of totals since process start (`alloc_*`) or of what is live
(`inuse_*`), not deltas, so adding two of them counts the same memory twice.
Note that the Collector sends them with the scrape time and no duration, not
with the process start and a long duration.

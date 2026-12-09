# OTAP fixture generator

A small Go program that produces the test fixtures in `../fixtures`. It uses the
reference implementation, module `github.com/open-telemetry/otel-arrow/go` at
v0.60.2 (the version pinned by OpenTelemetry Collector contrib v0.166.0), with
pdata v1.70.0, both pinned in `go.mod` and `go.sum`.

For every case in `traces.go`, `logs.go` and `metrics.go` the program:

1. builds fixed OTLP data (no clocks, no random values),
2. feeds each message to a reference `Producer` (options per case, see below),
3. feeds the resulting `BatchArrowRecords` to one reference `Consumer` per
   stream, in order,
4. writes the stream, the OTLP input and the consumer output.

Regenerate everything (existing case directories are removed first, the
fixtures `README.md` is kept):

```
cd crates/otap/tests/gen && go run .
```

An optional first argument names another output directory. The module needs
Go 1.26 or newer; with an older `go` the toolchain is downloaded automatically.

The output is byte-identical from run to run. The one source of variation in the
reference code is the key order inside nested map attribute values, which the
consumer rebuilds from Go maps; `canon.go` sorts those keys in the consumer
output. The program also prints the producer's dictionary upgrades, overflows
and resets per message, which is how the stream-behaviour cases were checked.

Producer options: cases use the producer defaults (zstd IPC compression on,
dictionary index starts at 8 bits and may grow to 16 bits, spans ordered by name
and trace id) unless the case description says otherwise.

`upstream_loss` in each `case.json` is written by hand from what the round trip
showed; if the reference version changes, regenerate and compare
`input-<n>.otlp` with `expected-<n>.otlp` before trusting it.

# Topology fixture

A small run of the load generator's topology profile, with the file of what it
sent. `tests/graph_api.rs` replays the requests through the OTLP door and
compares the entity graph with `truth.json`.

- `requests.bin`: the requests in the order the generator sent them. Each is a
  4-byte big-endian length followed by that many bytes of a serialized OTLP
  `ExportTraceServiceRequest`, with nothing between or after them (230
  requests, 860,298 bytes).
- `truth.json`: the generator's truth file (see "Truth file" in
  `bench/tracegen/README.md`).

110 traces, seed 7, 2,046 spans sent and 2,044 distinct. Every shape is there
(web 39 traces, messaging 9, external 20, self call 15, agent 27), and every
oddity: 3 traces with an error, 1 span whose parent is never sent, 2 spans sent
twice, 209 HTTP spans under a chat span, 15 under a database span and 12
sidecar pairs.

Regenerate both files, from the repository root:

    cd bench/tracegen && go run . --topology --traces 110 --seed 7 \
      --start 2026-12-01T00:00:00Z \
      --out-file ../../crates/server/tests/fixtures/topology/requests.bin \
      --truth-file ../../crates/server/tests/fixtures/topology/truth.json

The generator is deterministic for a seed, a count and a start; a change of the
generator can change the files, and then the test must be run again.

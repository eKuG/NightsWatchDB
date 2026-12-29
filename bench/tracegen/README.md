# tracegen

Temporary load generator that emits deterministic, LLM-agent-shaped OpenTelemetry traces for three
storage-engine experiments. It is meant to be deleted once blitz can generate the same data.

Traces have many spans, large text payloads, and heavy repetition (every chat span's input holds the
whole conversation so far). Text comes from a corpus directory you supply, sliced at seeded offsets.
The same flags always produce byte-identical output.

## Example

    go build -o tracegen . && ./tracegen --corpus ../../.data/corpus --bytes 4GB --out-file /tmp/traces.bin

A JSON summary (counts, bytes, throughput, p50/p90/p99/max per profile, chat-span payloads, bytes by attribute
class, repeated-content fractions) is printed to stdout.

## Corpus

`--corpus DIR` may contain role subdirectories `system/`, `user/`, `assistant/`, `tool/`, `tooldefs/` made by
`../corpusprep`. Each holds shard files of records: 4-byte big-endian length, then that many bytes of UTF-8.
`system/` and `tooldefs/` are used as whole entries; the other roles are concatenated and sliced at seeded
offsets aligned to UTF-8 boundaries. A role without a subdirectory falls back to the plain files elsewhere under
DIR (sliced the same way); tool definitions and system prompts are then synthesised from that text. A missing or
empty corpus is an error. `--corpus-max-bytes` caps total bytes loaded; whole-entry roles load first and the
rest is split between the other roles.

Memory use is the loaded corpus (up to `--corpus-max-bytes`) plus roughly 100 MB, independent of run size.

## Flags

| Flag | Default | Meaning |
|---|---|---|
| `--traces N` / `--bytes SIZE` / `--spans N` | none | Stop after N traces / at least SIZE encoded bytes / at least N spans, always at a trace boundary. Exactly one required. Sizes: `KB MB GB` (decimal), `KiB MiB GiB` (binary). |
| `--corpus DIR` | required | See above |
| `--corpus-max-bytes` | 1GiB | Cap on corpus bytes loaded |
| `--out-file PATH` | | Write framed OTLP requests (format below) |
| `--otlp-endpoint HOST:PORT` | | Send the same batches over OTLP gRPC, without TLS unless `--otlp-ca-file` is given. Any export error or rejected span aborts the run |
| `--otlp-token-env NAME` | | Send the token in the environment variable `NAME` as `authorization: Bearer <token>` with every request of every signal, with or without TLS. A variable that is not set or empty is an error. There is no flag for the token itself, because everybody on the machine can read the arguments of a process |
| `--otlp-ca-file PATH` | | Use TLS for `--otlp-endpoint` and trust only the certificate authority in this PEM file |
| `--compression` | none | Compression of the gRPC requests: `none` or `gzip` |
| `--rate` | 0 | gRPC spans per second, 0 = unlimited |
| `--seed` | 1 | Seed for everything |
| `--mix` | `simple=0.50,chat=0.25,task=0.17,coding=0.08` | Profile weights |
| `--traces-per-session` | 3 | Mean of the geometric traces-per-session distribution |
| `--context-cap` | 500KB | When accumulated messages exceed this, the oldest half is dropped (about 128K tokens) |
| `--max-payload-bytes` | 1MiB | Cap on any one attribute value. Only the input message history is truncated (from the front, whole messages); other values are generated below the cap |
| `--no-content` | off | Omit gen_ai.input.messages, output.messages, system_instructions, tool.definitions, tool.call.arguments and tool.call.result. Everything else, including ids, timestamps and token counts, is identical to the same seed without the flag. Content is still generated internally, so the corpus is still required and the class and repeated-fraction statistics describe the content that was left out |
| `--subagent-prob` | 0 | Chance a tool call is a nested agent run (max 3 agent levels including the root) |
| `--window`, `--start` | 24h, 2026-01-01T00:00:00Z | Trace start times are spread over the window with seeded jitter, non-decreasing. In `--bytes` mode the trace count is unknown, so spacing assumes about 1 MB per trace |
| `--batch-spans`, `--batch-bytes` | 512, 3MiB | A batch closes at whichever limit hits first (bytes counts encoded spans) |
| `--logs-per-span N` | 0 | Exactly N log records for every span, see Logs below |
| `--service-logs N` | 0 | N plain service logs without trace ids, spread over `--window` |
| `--logs-out-file PATH` | | Write framed OTLP log requests (same framing as `--out-file`, but `ExportLogsServiceRequest`) |
| `--batch-logs` | 2000 | Max log records per request (the byte limit is `--batch-bytes`) |
| `--metrics` | off | Generate metrics, see Metrics below |
| `--metrics-interval` | 60s | Time between exports over `--window`; at least 1s |
| `--metrics-temporality` | cumulative | `cumulative` or `delta`, for sums and histograms |
| `--metrics-exp-hist` | off | Send `gen_ai.client.operation.duration` as an exponential histogram |
| `--host-metrics N` | 0 | N hosts with 50 host-style series each |
| `--metrics-out-file PATH` | | Write framed OTLP metric requests (same framing as `--out-file`, but `ExportMetricsServiceRequest`) |
| `--profiles` | off | Send profiles instead of traces, see Profiles mode below |

At least one of `--out-file` / `--otlp-endpoint` is required. gRPC sends are synchronous. With `--otlp-endpoint`, logs go to the same address through
`LogsService/Export`, with the same `--compression` and `--rate` (here counted in log records); a log record the
server rejects through partial success is counted in the summary and does not stop the run, unlike a rejected span.
`--logs-out-file` needs one of the log flags.

## Output file format

A sequence of records, each: 4-byte big-endian length N, then N bytes of one serialized
`opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest` protobuf. No header or footer.
A trace may span several records (batches cut at span or byte limits); a record may hold several traces.
Spans are written in finish order, so children come before their parent and the root is the trace's last span.
`encoded_bytes` in the summary is the file size (length prefixes included).

## Data model

Sessions (session id, user id, one resource) contain a geometric number of traces. A trace is one
`invoke_agent` root for an agent drawn from a pool of 12 names, with steps; each step is a `chat` span then zero
or more `execute_tool` spans. Span kinds: chat CLIENT, execute_tool and invoke_agent INTERNAL.

Each agent name has one system prompt and one tool-definition value, fixed for the whole run and emitted on
every chat span of that agent, as real SDKs do. Every chat span also carries the full conversation so far, so
most input bytes repeat an earlier span. Compaction drops the oldest half of the messages above the context
cap. Message bodies are lognormal slices: first user message median 3 KB / p99 25 KB; assistant median 400 B /
p99 7 KB (max 18 KB); tool result median 500 B / p99 20 KB (coding: 900 B / 30 KB), max 100 KB. Tokens are
bytes/4. Chat spans fail 5% of the time; tool spans 3% (15% in coding); failures set error status and
`error.type`. LLM spans last 1 to 30 s scaled by output size; tool spans 10 ms to 30 s, short-heavy. Tool
definitions come from the `tooldefs/` entry closest in size to a draw from {0.7 KB 20%, 20 KB 50%, 75 KB 25%,
340 KB 5%} (synthesised to that size without a corpus directory). System prompts are whole `system/` entries
or synthesised at 2 to 12 KB, median 5 KB.

Content is emitted as JSON strings (message list, tool definitions). Structured AnyValue encoding of these
attributes is not generated yet.

Default profile table (`profiles` in `gen.go`):

| Profile | LLM calls | Tool calls per non-final call | Tool result median / p99 | Tool error |
|---|---|---|---|---|
| simple (0.50) | 1 to 2 | none | 500 B / 20 KB | 3% |
| chat (0.25) | 3 to 8 | 1 with p=0.05 | 500 B / 20 KB | 3% |
| task (0.17) | lognormal median 12, p90 40, cap 150 | 1 p=0.72, 2 p=0.20, else 0; burst of 3 to 15 p=0.01 | 500 B / 20 KB | 3% |
| coding (0.08) | lognormal median 50, p90 90, cap 150 | exactly 1 | 900 B / 30 KB | 15% |

## Summary statistics

Besides the per-profile and overall distributions, the JSON has `chat_span_payload_bytes`, `bytes_by_class`
(string value bytes of input messages, output messages, system instructions, tool definitions, tool
arguments/results, and everything else as the remainder of the encoded bytes), and `repeated_fraction`: bytes of
input messages, system instructions and tool definitions byte-identical to content already emitted earlier in
the same trace, over the total of those three. `repeated_across_traces` gives the share of system-instruction
and tool-definition bytes whose agent had already appeared in an earlier trace.

## Attribute names

All names live in one struct, `names`, in `gen.go`. GenAI conventions moved out of
`open-telemetry/semantic-conventions` (v1.45.0: `docs/gen-ai/README.md` is a "moved" notice and
`model/gen-ai/` holds only `deprecated/`) to `open-telemetry/semantic-conventions-genai` (latest release v0.1.0;
files read from the default branch). Read there:

- `model/gen-ai/registry.yaml`: gen_ai.operation.name (values chat, execute_tool, invoke_agent),
  gen_ai.provider.name, gen_ai.request.model, gen_ai.response.model, gen_ai.usage.input_tokens,
  gen_ai.usage.output_tokens, gen_ai.conversation.id, gen_ai.agent.name, gen_ai.tool.name,
  gen_ai.tool.call.id, gen_ai.tool.type, gen_ai.tool.call.arguments, gen_ai.tool.call.result,
  gen_ai.response.finish_reasons, gen_ai.input.messages, gen_ai.output.messages, gen_ai.system_instructions,
  gen_ai.tool.definitions
- `model/gen-ai/spans.yaml`: span kinds (inference CLIENT, execute_tool INTERNAL, in-process invoke_agent
  INTERNAL) and span names (`{operation} {model|agent|tool}`)
- `model/gen-ai/gen-ai-input-messages.json`, `gen-ai-output-messages.json`, `gen-ai-system-instructions.json`:
  message shape (role, parts of type text / tool_call / tool_call_response)

Read in `open-telemetry/semantic-conventions` at v1.45.0: `model/error/registry.yaml` (error.type),
`model/user/registry.yaml` (user.id), `model/session/registry.yaml` (session.id).

`gen_ai.tool.definitions` is typed `any` in the registry (key at `model/gen-ai/registry.yaml`).

Not fully confirmed: the exact value `tool_calls` for finish reasons (the registry gives examples such as `stop`,
`length`, `error`, and says values are provider-specific); the tool argument/result attributes are typed `any`
in the registry and are emitted here as strings (arguments as a JSON object string, result as plain text).
The system prompt is emitted in `gen_ai.system_instructions`, not duplicated inside `gen_ai.input.messages`,
as the registry intends.

## Logs

Both flags off (the default) leave the output byte-identical to a run without them. Logs use their own random
streams, so turning them on does not change the traces either.

- `--logs-per-span N`: N records per span, carrying the span's trace id and span id and its resource. Their times
  are spread evenly and strictly between the span's start and end; severity is INFO, or ERROR (number 17, text
  "ERROR") for a span with error status. Bodies come from seven short templates over the span name (lowercased,
  underscores as spaces) and a number, for example `chat gpt-4o step 12 ok` or `execute tool search failed after 340 ms`.
- `--service-logs N`: N records with no trace id from 5 services (`checkout-api`, `orders-svc`, `auth-gateway`,
  `inventory-worker`, `billing-svc`), each with its own resource. 200 templates (20 subjects by 10 patterns) are
  drawn with a Zipf-like skew inside their severity group; ids, durations, counts and paths vary, so bodies are
  partly distinct. Severity is about 80% INFO, 8% DEBUG, 8% WARN, 4% ERROR. Every record has `http.method`,
  `http.status_code` and `thread.id`. Times follow the window in order, in bursts of 1 to 6 records that share one
  millisecond exactly; about 2% have `time_unix_nano` 0 and only `observed_time_unix_nano` set. Service logs are
  generated after the traces.

Bodies contain only lowercase letters, digits, spaces and the punctuation `/ - .` (never `_`).

### Summary: `logs`

Present when either flag is on:

| Field | Meaning |
|---|---|
| `records`, `rejected`, `requests` | Records sent, records the server rejected (gRPC only), requests made |
| `wire_bytes` | Uncompressed protobuf bytes of all requests, without the 4-byte file framing |
| `by_severity`, `by_service` | Record counts |
| `with_trace_id`, `zero_time_unix_nano`, `error_records` | Records with a trace id, with `time_unix_nano` 0, with severity ERROR |
| `sample_traces` | Up to 5 `{trace_id, logs}`: the first traces and their exact log counts |
| `sample_words` | 3 `{text, records}`: words at about the 30th, 60th and 90th percentile of body frequency; `records` is the exact number of records whose body contains the word |
| `sample_phrase` | One `{text, records}`: two adjacent words, separated by one space, with the exact number of records containing them |

A word is a run of letters (3 or more, no digits) between non-alphanumeric characters, case folded, so counts hold
for a search that folds ASCII case and splits on those. A phrase is two words next to each other, whatever
non-alphanumeric characters separate them. There is no zstd size, because the module has no zstd package.

Example for `--logs-per-span 2 --service-logs 200000` over 30 traces (trimmed):

    "logs": {"records": 200972, "rejected": 0, "requests": 101, "wire_bytes": 27763625,
      "by_severity": {"DEBUG": 16106, "ERROR": 7886, "INFO": 160948, "WARN": 16032},
      "by_service": {"auth-gateway": 39990, "checkout-api": 40000, "docs-qa": 8, "...": 0},
      "with_trace_id": 972, "zero_time_unix_nano": 4017, "error_records": 7886,
      "sample_traces": [{"trace_id": "e0cb9be709df61cace697560442c007e", "logs": 4}],
      "sample_words": [{"text": "from", "records": 4018}, {"text": "web", "records": 34}, {"text": "ops", "records": 10}],
      "sample_phrase": {"text": "report pool", "records": 168}}

Service log records are about 140 bytes on the wire, span log records about 100.

## Metrics

`--metrics` adds metrics to the run. Without it nothing changes: output is byte-identical to a run without the
flag, and with it the traces are unchanged too. The other metric flags are an error without `--metrics`.
With `--otlp-endpoint`, requests go to the same address through `MetricsService/Export`, with the same
`--compression` and `--rate` (counted in data points). Points the server rejects through partial success are
counted in the summary and do not stop the run. `--metrics-out-file` needs `--metrics`.

Everything is deterministic by `--seed`. The window `--window` is cut into N = ceil(window / interval) intervals.
Export k (k from 0) closes interval k, see the time model below. Requests are sent one after the other;
nothing is paced in real time. A request holds whole resources and at most
2000 points (a resource has at most 50).

### Series

| Metric | Type | Unit | Attributes |
|---|---|---|---|
| `gen_ai.client.token.usage` | histogram, bounds 1, 4, 16, ... x4 ..., 67108864 | `{token}` | `gen_ai.operation.name`, `gen_ai.request.model`, `gen_ai.response.model`, `gen_ai.token.type` (`input`, `output`) |
| `gen_ai.client.operation.duration` | histogram, bounds 0.01, 0.02, 0.04, ... x2 ..., 81.92; or exponential histogram, scale 3, with `--metrics-exp-hist` | `s` | `gen_ai.operation.name`, `gen_ai.request.model`, `gen_ai.response.model` |
| `system.cpu.time` | sum, double, monotonic | `s` | `cpu` (int, 0-7), `state` (`user`, `system`, `wait`, `idle`) |
| `system.memory.usage` | gauge, int | `By` | `state` (`used`, `free`, `cached`, `buffered`) |
| `system.network.io` | sum, int, monotonic | `By` | `device` (`eth0`, `eth1`, `lo`), `network.io.direction` (`receive`, `transmit`) |
| `system.filesystem.usage` | gauge, int | `By` | `device`, `mountpoint` (`/`, `/var`, `/data`, `/boot`), `type`, `state` (`used`, `free`) |

The two GenAI histograms are recorded for every `chat` span, at the span's end time. The bounds are the advisory
bounds of the GenAI semantic conventions; the metric and attribute names are constants at the top of `metrics.go`.
The GenAI series share one resource (`service.name` = `tracegen.genai`), scope `tracegen.genai`. Host series have
a resource per host (`host.name` = `host-0000`, ..., `os.type`), scope `tracegen.host`.

Exemplars: each GenAI histogram point carries up to two, the first value of its interval and the largest of the
later ones. Each has the real trace id and span id of a generated chat span, that span's end time as its time, and
the recorded value (seconds or tokens). Cumulative points keep only the exemplars of their own interval.

Host values: counters never decrease in cumulative mode; CPU time is counted in 1/1024 s so sums of deltas are
exact. In delta mode each sum point is the increase over its interval and its start is the previous export time
(the window start for the first). In cumulative mode the start of every sum and histogram point is the window
start. Gauges have no start time.

### Time model and value model

Times. Each host has its own phase, uniform in the interval, and export k is stamped
`start + phase + (k+1) * interval + jitter`, jitter uniform in +-5 ms at nanosecond resolution (kept increasing).
Inside a host export, the four families (cpu, memory, network, filesystem) are stamped by their own scrapers: the
export time plus an increasing offset of 20 to 200 microseconds drawn per export; the points of one family share one
timestamp. The GenAI resource has its own phase and jitter, never earlier than the end of its interval. Within an
interval resources are written in time order. The last GenAI export is stamped no earlier than
`max(start + window, latest span end)`. Hosts have no such rule, so their last export can pass the window end by
the phase.

Start times. Cumulative: every host has a boot time, up to 30 days before `--start` (at least 1 hour), used as the
start of all its cumulative series for the whole run; the GenAI resource has its own. Counters begin at a value that
matches that uptime (CPU time shares of about 25% user, 8% system, 1% wait, the rest idle; network bytes at an
average rate), not at zero. The GenAI histograms count only what was generated, so their counts do not match the
long start time. Delta: a point starts at the previous point of the same series; the first starts one interval
before its time. Gauges have no start time.

Values. CPU time moves in 1/1024 s steps; user takes 5 to 45% and system 2 to 17% of an interval, `wait` is zero in
about 9 of 10 intervals per cpu. Network counters grow by a random amount per second. Memory and filesystem
gauges move in whole 4096-byte pages as random walks within bounds; the `/boot` mount is read-only and never
changes. Nothing else is correlated: series do not follow a daily pattern and hosts do not share load.

Hosts have resources of 8 attributes: `host.name`, `host.id` (32 hex), `host.arch` (amd64, arm64), `os.type`,
`cloud.provider`, `cloud.region` and `cloud.availability_zone` (four consistent sets: aws us-east-1 and eu-west-1,
gcp us-central1, azure westeurope), and `deployment.environment.name` (prod, staging). The GenAI resource has
`service.name`, `service.instance.id` and `deployment.environment.name`. All of it is drawn from the host's own
random stream, so a host looks the same at any host count.

### Series and point counts

With H = `--host-metrics`, N = ceil(window / interval), M = number of models that appear in a chat span (at most 8):

- series = 50 * H + 3 * M (M duration series, 2M token series)
- number points = 50 * H * N, in both temporalities
- histogram points (or exponential, for duration) in cumulative mode = 3 * M * N; every observed series sends one
  point per interval, a zero count before its first value
- the same in delta mode = one point per series and interval that had at least one chat span, at most 3 * M * N
- requests: about points / 2000 (a request closes before a resource would pass 2000 points)
- bytes in `--metrics-out-file`: about 75 bytes a number point (1.08 GB for 14.4 million points)

Example, 200 hosts, 24 h at 60 s, cumulative, with GenAI histograms from 300 traces: 10,024 series, 14,400,000 number
points and 34,560 histogram points, 7,236 requests, 1,076,085,171 bytes in the file.

    ./tracegen --corpus DIR --traces 300 --window 24h --metrics --metrics-interval 60s \
      --metrics-temporality cumulative --host-metrics 200 --out-file traces.bin --metrics-out-file metrics.bin

### Metrics output file

Same framing as the trace and log files: a sequence of records, each a 4-byte big-endian length N followed by N
bytes of one serialized `opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest`, exactly the bytes
sent over gRPC, in send order (intervals in time order). No header or footer.

### Summary: `metrics`

Present with `--metrics`:

| Field | Meaning |
|---|---|
| `points` | `{number, histogram, exponential_histogram}`: data points sent by kind |
| `series` | Series count, by the formula above |
| `exemplars` | Exemplars sent |
| `rejected` | Points the server rejected (gRPC only) |
| `requests`, `wire_bytes` | Requests made; protobuf bytes of all requests without the 4-byte framing |

## Topology profile

`--topology` replaces the random agent profiles with a fixed, seeded world and sends traces that cross it, so
the calls, agents and resources a store should derive are known. It needs no corpus. `--out-file`, the `--otlp-*`
flags, `--compression`, `--batch-spans`, `--batch-bytes`, `--seed` and `--start` work as before;
`--bytes`, `--spans`, `--mix`, logs and metrics flags do not apply.

| Flag | Default | Meaning |
|---|---|---|
| `--topology` | off | Select the profile |
| `--traces N` / `--duration D` | none | Exactly one is required: N traces, or `--trace-rate` times D traces |
| `--trace-rate` | 10 | Traces started per second. Trace k starts at `k / rate` after the run start |
| `--paced` | off | Real-clock mode, see below. Without it the run is as fast as possible |
| `--truth-file PATH` | | Write the truth file |

### World

Eight services in two namespaces, two or three pods each on three nodes (`node-a`, `node-b`, `node-c`) of cluster
`prod-eu`: `shop` has `gateway` (3 pods), `orders` (3), `inventory` (2), `billing` (2) and `worker` (2); `ai` has
`agent` (3), `mcp-tools` (2) and `summarizer` (2). `worker` is a plain host: its two resources carry only
`service.name`, `service.namespace`, `service.version`, `deployment.environment.name`, `host.name` and `host.id`.
Every other pod is one OTLP resource with those and `k8s.cluster.name`, `k8s.cluster.uid`, `k8s.namespace.name`,
`k8s.node.name`, `k8s.node.uid`, `k8s.deployment.name`, `k8s.deployment.uid`, `k8s.pod.name`, `k8s.pod.uid`
(`host.name` is the node name). From trace N/2 on, one `orders` pod is replaced: new pod name and uid, same
deployment. Names and uids come from the seed. A request holds the spans of one service, grouped by pod resource.

### Shapes

Drawn per trace by seeded weight. Server spans start a little after and end a little before their client.

| Shape (weight) | Spans |
|---|---|
| web (0.35) | `gateway` SERVER root, CLIENT to `orders` SERVER, which makes a PostgreSQL CLIENT (`db.system.name`, `db.namespace`, `server.address`, `server.port`), a Redis CLIENT, and a CLIENT to an `inventory` SERVER |
| messaging (0.15) | `orders` SERVER root and a Kafka PRODUCER (`orders.created`); a CONSUMER in `worker` in the same trace as child of the producer, starting after it ended, which makes a PostgreSQL CLIENT |
| external (0.15) | `billing` SERVER root and a CLIENT to an uninstrumented API, in four variants: `server.address`+`server.port`; the same plus `server.service.name`; only `net.peer.name`+`net.peer.port`; only `peer.service` |
| self_call (0.10) | `gateway` SERVER root, CLIENT to `inventory`, whose SERVER makes a CLIENT to `inventory` again, answered on a different pod |
| agent (0.25) | 20 s to 5 min of span time, see below |

Agent run: INTERNAL `invoke_agent` (agent `planner`, in `agent`, with `session.id` and `user.id`) with `chat`
CLIENT spans (provider, request and response model, token usage, provider `server.address`) and INTERNAL
`execute_tool` spans. Every run has, in random order, a chat, a plain tool, an MCP tool (`execute_tool` with a CLIENT
child with `mcp.method.name`, answered by a SERVER in `mcp-tools` that makes a MySQL CLIENT), a handoff
(`execute_tool` with `gen_ai.transfer.target.name=researcher`, then a nested `invoke_agent` for `researcher`) and a
remote sub-agent (CLIENT `invoke_agent` for `summarizer`, answered by a SERVER in `summarizer` whose child is an INTERNAL
`invoke_agent` with a chat). More chats, tools, MCP tools, handoffs, remote calls and `critic` sub-agents (nested
`invoke_agent` with no handoff) follow until the target length is reached.

Nests, drawn per span or trace from a separate random stream, so they do not move any other draw of a trace. A nest
is one call: only the outermost CLIENT span counts, with its duration and error, and the SERVER spans under one chain
are one answer.

| Nest | Share | Spans |
|---|---|---|
| HTTP under chat | half of the `chat` CLIENT spans | A CLIENT child in the same service and pod, inside the chat span, with `http.request.method` POST, the chat span's `server.address`, `server.port` 443 and status code 200, no SERVER child and no `gen_ai` attributes. The chat is still one call to the model and none to the address |
| HTTP under database | a third of the Redis CLIENT spans (web shape) | A CLIENT child in the same service and pod, inside the database span, with `http.request.method` POST and the same `server.address` and `server.port`, no SERVER child. The database call stays one |
| Sidecar pair | a third of the web traces | On the `gateway` to `orders` edge: CLIENT (`gateway`), CLIENT `outbound proxy` (`gateway`, same resource), SERVER `inbound proxy` (`orders`), then the usual `orders` SERVER. Still one call from `gateway` to `orders` |

Oddities, each drawn per trace: 2% of traces get status ERROR (and `error.type`, status code 500) on one CLIENT and
its SERVER child (only shapes that have such a pair); 1.5% have a leaf database or external CLIENT span whose
parent id is never sent (a Redis span that has an HTTP child is one of them, and its child keeps it as parent); 1.5% send one span twice, the second copy in a later request.

### Export order

Spans are sent when they end. Each service has its own batch interval (`gateway` and `inventory` 1 s, `orders` and
`mcp-tools` 2 s, `worker` and `summarizer` 3 s, `agent` 4 s, `billing` 5 s) with its own phase, and flushes the spans
that ended, in end-time order. A span is held back, and everything after it in that service, until its children that
ended before it were sent or are in the same request, so a parent never arrives before its child. A consumer ends
after its producer and is not waited for.

`--paced` ties the run to the clock: span times are real wall-clock times from the start of the run, and a request is
sent when its flush is due, so an agent run spreads over many requests and minutes. Without it the same requests are
built on a virtual clock that starts at `--start`, without waiting. The two modes send the same spans in the same
requests for a seed and count; only the times differ.

### Truth file

All numbers are integers; durations and times are nanoseconds. A service is `{namespace, name}`.

| Field | Meaning |
|---|---|
| `seed`, `flags` | The seed; `traces`, `trace_rate`, `paced`, `start_unix_nano`, `duration_ns` |
| `time_range` | `first_span_start_unix_nano`, `last_span_end_unix_nano` over all spans sent |
| `resources` | One entry per distinct resource that sent spans: `attributes`, `spans` (sends, duplicates included), `first_span_start_unix_nano`, `last_span_start_unix_nano` |
| `calls` | One entry per (caller service, callee): `caller`, `callee`, `self` (true for a call to the caller's own service), `calls`, `errors`, `duration_sum_ns`, `duration_max_ns` of the CLIENT, PRODUCER or CONSUMER spans. `callee` holds one of `service`; `database` (`system`, `address`, `port`, `namespace`); `messaging` (`system`, `destination`, `direction` publish or consume); `external` (the peer attributes present among `server.address`, `server.port`, `server.service.name`, `net.peer.name`, `net.peer.port`, `peer.service`, as strings); `model` (`provider`, `request_model`). A CLIENT answered by a SERVER span is a `service` call to that span's service |
| `agents.invocations` | `service`, `agent`, `invocations`: INTERNAL `invoke_agent` spans |
| `agents.tool_calls` | `service`, `agent`, `tool`, `calls`: INTERNAL `execute_tool` spans, attributed to the enclosing agent (handoff spans are tool calls too) |
| `agents.chat_calls` | `service`, `agent`, `provider`, `model`, `calls` |
| `agents.agent_calls` | `caller` and `callee` (`service`, `agent`), `how` (`nested`, `handoff`, `remote`), `calls` |
| `agents.mcp_calls` | `service`, `agent`, `tool`, `mcp_server` (service), `calls` |
| `oddities` | `traces`, `spans` (distinct), `span_sends` (with duplicates), `missing_parent_spans`, `duplicate_sends`, `error_traces`, `by_shape` (`traces`, `spans` per shape), and the nests sent: `nested_http_under_chat`, `nested_http_under_database`, `sidecar_pairs` |

Calls, agents and the span counts count each span once; a duplicate adds only to `span_sends`, `duplicate_sends` and
the resource `spans`. All lists are sorted, so for a seed and count the file is the same apart from times.

Fast, with a truth file (about 318 bytes a span, 16 spans a trace on average):

    ./tracegen --topology --traces 100000 --trace-rate 50 --out-file /tmp/topo.bin --truth-file /tmp/truth.json

Paced, 20 traces a second for 10 minutes, to a server:

    ./tracegen --topology --paced --duration 10m --trace-rate 20 --otlp-endpoint HOST:4317 --truth-file /tmp/truth.json

## Profiles mode

    tracegen --profiles --otlp-endpoint 127.0.0.1:4317 --profiles-truth-file truth.json

Sends `ExportProfilesServiceRequest` messages of a small fixed world. It needs no corpus and does not combine with the
trace, topology, log or metric flags. `--seed`, `--start`, `--compression`, `--out-file` and the `--otlp-*` flags work as
usual; `--rate` is samples per second here. A rejected count other than the expected one ends the run with an error.

| Flag | Default | Meaning |
|---|---|---|
| `--profiles-requests N` | 10 | Number of requests |
| `--profiles-per-request N` | 8 | Good profiles per request; they cycle through the eight kinds below |
| `--profiles-samples N` | 200 | Samples per profile, at least 2 |
| `--profiles-duration` | 5s | Duration of one profile |
| `--profiles-span` | 0 | Time covered from `--start`: request end times are `span / requests` apart. 0 means requests times duration |
| `--profiles-bad` | on | One more profile per request that the server must reject; reasons cycle: stack index out of range, values and timestamps of different lengths, empty sample type name, no time at all, value sum over int64 |
| `--profiles-truth-file PATH` | | Write the truth file |
| `--profiles-link-truth PATH` | | Link samples to spans of the `--topology` run that wrote this truth file (its ids are rebuilt from its seed and trace count). Without it the ids are generated |
| `--profiles-version-header` | `1` | Value of `otlp-profiles-development-version`; `absent` leaves it out, any other text is sent as it is |

Kinds: `cpu`/`nanoseconds` of two processes of `orders` (one binary at two load addresses), `samples`/`count` of
`inventory` (20 Hz) and `billing` (97 Hz; every second one without a time, timestamps only), `inuse_space`/`bytes` of
`agent` (time is an hour before `--start`, duration up to now), `wall`/`nanoseconds` with some negative values, and
`alloc_space` in `bytes` and in `kilobytes`. The `orders` stacks hold recursion, an inline chain, frames with an
address only, one function name in two files, a system name only, `[cpython]` and `[unknown]` frames, the empty stack
and one stack of 1,500 frames.

### Profiles truth file

One JSON object, computed from what was sent by the rules the server documents. Ids are lower-case hex; times are
nanoseconds.

- `seed`, `flags`.
- `counts`: `requests`, `profiles` (sent, bad ones included), `rejected_profiles`, `rejected_by_reason`, `samples`
  (to be stored), `distinct_stacks` and `distinct_frames` by content (the empty stack is one stack, the
  `[truncated]` marker is one frame), `truncated_stacks` (distinct stacks that were cut).
- `keys`: one per `service`, `sample_type`, `sample_unit`, `period_type`, `period_unit`, `period`, with `additive`,
  `rows`, `sum` (all rows), `observations` (timestamps of a row, 1 if it has none, added up), `first_time_ns` and
  `last_time_ns` (end of collection, or the last timestamp of a profile without a time), `min_profile_start_ns`,
  `largest_duration_ns`, `profile_times` (distinct end times), `negative_rows`, `negative_total`.
- `keys[].snapshots`: for a type that is not additive, `time_ns`, `rows`, `sum` and `observations` of each end time.
- `keys[].labels`: `label`, `self`, `total` (once per stack that holds the label).
- `keys[].tree`: `[parent index, label, total, self]`, root first (parent -1, its self is the value of the empty
  stacks), parents before children. Siblings are one frame key each, so two may show one label. Rows with a negative
  value are in neither `labels` nor `tree`.
- A stack over 1,024 frames is its 511 leaf-most frames, `[truncated]`, and its 512 root-most.
- `traces`: `trace_id`, `key` (index into `keys`), `rows`, `sum`, `start_ns` and `end_ns` (the profiles that carry it).
- `spans`: the same with `span_id`. Negative rows are never linked.

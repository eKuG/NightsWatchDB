# querybench

Measures the HTTP API of a running server and prints one JSON object: per kind
the request count, errors, p50/p95/p99/max in ms, bytes of the replies and, for
the log and metric kinds, the records the replies held (`results`). Requests go
one after the other unless `-concurrency` says otherwise; `-warmup` requests per
kind are not timed.

## A server with tokens or TLS

| Flag | Meaning |
|---|---|
| `-token-env NAME` | send the token in the environment variable `NAME` as `Authorization: Bearer <token>` with every request; a variable that is not set or empty is an error |
| `-ca-file PATH` | ask `https://` instead of `http://` and trust only the certificate authority in this PEM file |

The token needs the right `read`, and also `ingest` for the annotation kinds,
which write (`-annotate=false` skips them). There is no flag for the token
itself, because everybody on the machine can read the arguments of a process.
`-wait` takes a whole URL and uses neither flag.

## Metrics mode: `-metrics`

`-metrics` adds six kinds, beside `-logs`. `-metrics-only` skips the trace kinds
(use `-annotate=false` with it, as for `-logs-only`). The data set it is written
for:

    tracegen --no-content --traces 20000 --seed 1 --window 24h --metrics \
      --metrics-interval 60s --metrics-temporality cumulative --host-metrics 200

It has 10,000 host series (200 hosts), the GenAI histograms, exports every 60 s,
and starts at `-from-ns`. The list and series kinds cover `-from-ns` to `-to-ns`.
The other kinds draw their range from `-seed`: a start on a whole minute so that
the range lies inside the 24 hours after `-from-ns`, one range per request,
drawn in kind order. The data must be cumulative, with explicit-bound
histograms (no `--metrics-exp-hist`).

Every request but `metrics_list` selects its stream with all of `name`, `kind`, `unit`,
`temporality` and `monotonic` (no `temporality` for the gauge, which has none).
The reply is checked as below; a request that fails a check, or that gets a
status other than 200, counts in `errors`, and the message of the first one is
in the kind's `first_error` (for a 4xx, the server's answer, cut to 200 bytes).
The summary also has `metrics_params` (seed, window, region).

Request lines for `-seed 1 -warmup 0 -n 1` (the draws depend on warmup + n),
with `-from-ns 1767225600000000000` and the default `-to-ns`; parameters are
shown in the order they are sent, unescaped:

| Kind | Request | Asserts |
|---|---|---|
| `metrics_list` | `GET /api/v1/metrics?from=1767225600000000000&to=1767315600000000000&limit=1000` | status 200; `metrics` has at least one item, each with name, kind and unit |
| `metrics_series` | `GET /api/v1/metrics/series?name=gen_ai.client.token.usage&kind=histogram&unit={token}&temporality=cumulative&monotonic=false&from=1767225600000000000&to=1767315600000000000&limit=1000` | at least one and at most 1000 series, each with a 32 hex digit id, resource and attributes |
| `metrics_last` | `GET /api/v1/metrics/query?name=system.memory.usage&kind=gauge&unit=By&monotonic=false&fn=last&step=60000000000&from=1767249720000000000&to=1767253320000000000` | the reply repeats name, fn, step, from, to; `by` is `[]`; exactly one group; 60 values; at least one cell that holds a number |
| `metrics_rate` | `GET /api/v1/metrics/query?name=system.network.io&kind=sum&unit=By&temporality=cumulative&monotonic=true&attr.cloud.region=us-east-1&fn=rate&by=host.name&step=60000000000&from=1767237360000000000&to=1767240960000000000` | as above with `by` = `["host.name"]`; at most 100 groups, each keyed by `host.name`, 60 values each; at least one cell that holds a number |
| `metrics_quantile` | `GET /api/v1/metrics/query?name=gen_ai.client.operation.duration&kind=histogram&unit=s&temporality=cumulative&monotonic=false&fn=quantile&q=0.99&by=gen_ai.request.model&step=60000000000&from=1767280980000000000&to=1767284580000000000` | as `metrics_rate` with `by` = `["gen_ai.request.model"]` |
| `metrics_exemplars` | `GET /api/v1/metrics/exemplars?name=gen_ai.client.operation.duration&kind=histogram&unit=s&temporality=cumulative&monotonic=false&from=1767311700000000000&to=1767312000000000000` | `exemplars` and `truncated` present; at least one exemplar; each has `series`, `point_time` and either `$unparsed` or `time` and `attributes` |

Every group of a query reply must also have `key`, `series` of at least 1 and
`incompatible`; the reply must have `points_read`. At least one cell must hold
a number: `null` and the strings of values that are not finite (`"NaN"`,
`"+Inf"`, `"-Inf"`) do not count. The checks do not look at values beyond that.

Notes:

- **`last` of the memory gauge** is one group over the whole stream: the
  latest value of each series in the bucket, summed over every series. The
  gauge has four series per host (`used`, `free`, `cached`, `buffered`), so
  the number is the sum over 200 hosts of the four states together, about the
  total memory of the fleet. It is a load figure, not a usage figure.
- **`rate` filter.** 200 hosts exceed the limit of 100 groups. The hosts are
  spread over four regions (`cloud.region`) with 38, 46, 48 and 68 hosts for
  data seed 1; the kind filters on `us-east-1`, which leaves 38 hosts. The
  environment attribute does not help: `prod` has about 105 hosts.
- Ranges: query kinds use a 1 hour range (60 buckets of 60 s), exemplars 5
  minutes. A range is (`from`, `to`], so a range start falling on an export
  has that point only as a predecessor.

## Flags of the metrics mode

| Flag | Meaning |
|---|---|
| `-metrics` | run the six kinds |
| `-metrics-only` | with `-metrics`: skip the trace kinds |
| `-from-ns`, `-to-ns` | start of the data; end of the list and series window |
| `-seed` | draws the ranges |
| `-n`, `-warmup`, `-concurrency` | as for every kind |

The same queries for another system are in [METRICS_QUERIES.md](METRICS_QUERIES.md).

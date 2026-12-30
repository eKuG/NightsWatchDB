# scripts

The scripts that start a server set `NWDB_NO_AUTH=1` for it: it is open on
purpose, because they check or measure other things, and its ports are published
on the loopback address of this machine only. `access-check.sh` is the exception.

## test.sh

Runs the checks that count, in one `rust:1.100.0-bookworm` container, failing
at the first problem:

1. `cargo fmt --all --check`
2. `cargo clippy --workspace --all-targets --locked -- -D warnings`
3. `cargo test --workspace --locked`

```sh
scripts/test.sh                 # everything
scripts/test.sh -- --nocapture  # extra arguments go to `cargo test`
CPUS=2 MEM=4g scripts/test.sh   # container limits (defaults: 4 CPUs, 6g)
```

The source tree is mounted read-only at `/src`. Build output goes to the
Docker volume `nwdb-target` and the cargo registry to `nwdb-cargo`, never to
the host directory. To start from a cold cache, remove those two volumes.
Engineers working at the same time set `NWDB_TARGET_VOLUME` (and `NWDB_CARGO_VOLUME`)
to names of their own.

The image has no rustfmt or clippy, so the script installs them at the start
of each run (a few seconds).

## gen-semconv.sh

Regenerates `crates/semconv/src/table.rs`, the renames of the OpenTelemetry
semantic conventions, from the tag in `SEMCONV_VERSION` (default `1.46.0`).

```sh
scripts/gen-semconv.sh
SEMCONV_VERSION=1.47.0 scripts/gen-semconv.sh   # a newer tag
```

It makes a shallow clone of the public tag into a temporary directory (removed
on exit) and runs the generator in `crates/semconv/gen` (Go, one dependency: a
YAML parser) with `crates/semconv/overrides.txt`. It prints how many pairs it
read from each source, the classes and names written, and every rename it left
out with its reason (the rules are in `crates/semconv/README.md`). The same tag and overrides always give the same bytes. It
fails on any input it does not know (a new kind of change in the schema file, a
new shape of `deprecated`) and on an override line that matches nothing. A
different tag also needs the `VERSION` check in `crates/semconv/src/tests.rs`
changed. Needs `git` and `go`; the Rust checks of the generated file run in
`test.sh`. The generator's own tests: `cd crates/semconv/gen && go test ./...`.

## e2e.sh

Builds the server image (`Dockerfile`) and the load generator image
(`bench/tracegen/Dockerfile`), starts the server in a container limited to 2
CPUs and 1 GB, loads generated traces over OTLP gRPC (half uncompressed, half gzip, from a
real grpc-go client) and checks the data
through the HTTP API: the span count must equal what the generator sent, and a
listed trace must open with as many spans as its summary says, and a word and a
two-word phrase taken from the text of a stored trace (read through the API) must
find that trace in `/api/v1/search` once the data is flushed (search covers
flushed parts only, so this waits up to 150 seconds for a flush). It repeats the
checks after `kill -9` and after a `docker stop`, which must exit with code 0.

Annotations: after the load it picks four traces from the listing and writes
through `POST /api/v1/annotations`: on trace 1 a `quality` score that it then
overwrites (0.9 `good`, then 0.2 `bad`), a span-level `thumbs` label with a
comment and a `checked` label; on trace 2 a `quality` score that it then
deletes; nothing on trace 3; on trace 4 a `quality` score of 0.9 and a `thumbs`
label `up`. One request mixes a valid item with one for a trace id that does
not exist (accepted 1, one rejection with index 1). The same
write with `Content-Type: text/plain` must get 415, and with a foreign `Origin`
or `Sec-Fetch-Site: cross-site` 403, and must change nothing. The trace views
and the filters of the list are checked in the same three states as
the rest (right after the writes, from the memory buffer; after `kill -9`, from
the log; after the clean stop, from parts). Each filter is checked both ways, so
that a server that ignored it would fail: `annotation_max=0.5` lists trace 1
(0.2) and not trace 4 (0.9); `annotation_min=0.5` the reverse;
`annotation_label=down` lists trace 1 and not trace 4 (`up`), and `up` the
reverse; `annotation=quality` lists trace 1 and not trace 2, whose score was
deleted (also with `annotation_source=e2e`). After the clean stop
`/api/v1/stats` must show `annotation_parts` of at least 1 and
`annotations_buffered` of 0. A failed check prints its name and the response it
got.

Logs: the gzip half of the load also sends two log records per span and
`E2E_SERVICE_LOGS` (default 4000) service logs without a trace id, through
`LogsService/Export`. The uncompressed half sends none, so that the counts of
the sample words, which the generator reports for one run, hold for the whole
database. The generator must report 0 rejected records. In each of the three
states (after the load, after `kill -9`, after the clean stop) the script
checks, over a range that covers the whole dataset:

1. `log_rows + logs_buffered` of `/api/v1/stats` equals the records sent.
2. Paging every log (`GET /api/v1/logs` with `limit=1000`, following `next` as
   `before`) returns exactly the records sent, and the keys decrease strictly
   as three numbers (time, arrival, sequence) compared field by field.
3. For each of the generator's sample traces, `trace_id=` lists exactly the
   logs the generator sent for it, all carrying that trace id.
4. `severity_min=ERROR` lists exactly the generator's `error_records`, all
   with `severity_number` of at least 17.
5. Once every log is in parts (`logs_buffered` 0 and `log_rows` equal to the
   records sent; search covers flushed logs only, so this waits up to 150
   seconds), `q=` of each of the generator's sample words and of its sample
   phrase (in double quotes) lists exactly the number of records the generator
   counted. The generator counts words as the search splits them: case folded,
   split on every character that is not a letter or a digit, a phrase being two
   adjacent words.

After the clean stop `logs_buffered` must also be 0 right after the start (a
clean stop flushes) and `log_parts` at least 1. The paging is one function of
the script, used at every point; it needs only `curl` and `awk`.

Metrics: the gzip half of the load also sends metrics (`E2E_METRIC_HOSTS`
hosts, default 5, with 50 series each, every 60 s over the one hour window,
plus the GenAI histograms of its traces) through `MetricsService/Export`. The
generator must report 0 rejected points. In each of the three states the
script checks, with a query over the whole range (one bucket):

1. `metric_points + metrics_buffered` of `/api/v1/stats` equals the points
   sent.
2. The `count` of each of the four host metrics (two gauges and two counters)
   is the same in every state, and the four add up to the generator's number
   of number points.
3. For the two counters, `increase` over the whole range is more than 0, equals
   the sum of `increase` over four 30 minute buckets, and is the same in every
   state. The generator's summary has no per-counter total, so this is the
   check the summary supports; it does not compare with a sent total.
4. Every trace id in the exemplars of `gen_ai.client.operation.duration` (up
   to 1000 exemplars) opens with `GET /api/v1/traces/{id}` (status 200).
5. `/api/v1/metrics` lists all six metric names the generator sends.

After the clean stop `metric_parts` must be at least 1. Then the script sends
the same seed again (the traces too, with no logs and no content, so the spans
arrive twice and are not checked any more) and runs the same checks twice, right
after the send and once all metrics are flushed: the held points must be between
one and two copies (a flush or a merge keeps one copy of a point, so the count
falls to one copy once all is flushed and merged), while the counts and
increases, which read each series and time once, must still be those of one
copy.

SQL: after the load and after the clean stop, `psql` 17 (the image
`postgres:17-alpine`, pulled at the start) connects to the server's PostgreSQL
port, lists the tables with `\dt` (the names must be exactly the seven tables),
counts `spans` (the count must equal what the generator sent) and
selects three rows (a 16-digit span id and a 32-digit trace id each). This runs
before the same seed is sent a second time.

It prints `PASS` or `FAIL` and removes its containers, network and volume on
exit; the two images (`nightswatchdb:e2e`, `nwdb-tracegen:e2e`) stay.
`E2E_TRACES` sets the number of traces (default 3000).

## semconv-check.sh

Checks "names that mean the same" (attribute keys and metric names that
OpenTelemetry renamed) end to end, against the server image. It builds the
image `nightswatchdb:e2e` as `e2e.sh` does, starts the server (2 CPUs, 1 GB)
and sends a small set of hand-written spans, logs and metrics, so that it
controls every name.

The server takes OTLP over gRPC only. The script therefore starts an
OpenTelemetry Collector (`otel/opentelemetry-collector-contrib`, one container,
no processors, no queue) that accepts OTLP JSON over HTTP from `curl` and
forwards it unchanged to the server; it checks that every request was stored
without a partial failure. Timestamps are fixed nanosecond values inside one
two-hour window.

Three groups of checks, each with positive and negative cases, plus one small
group for metrics with two earlier names:

- HTTP: `http.method` and `http.request.method` through `attr()` on span
  attributes, a resource attribute pair and a log attribute pair, `canonical_attr`,
  a `GROUP BY` over rows stored under both names, `attr_exact` (NULL on the
  other name), a metric stored as `http.server.duration` that
  `http.server.request.duration` must NOT find (404), and `semconv=bogus` (400).
- Database: `db.statement` and `db.query.text`; the one-way rename
  (`db.collection.name` finds `db.cassandra.table` and `db.mongodb.collection`,
  never the reverse, and the two old names do not find each other);
  `canonical_metric`; metrics asked by the new name and by the old name (reply
  carries `name` and `name_asked`), `attr.db.system.name` and `by=` over series
  stored with `db.system`, a series with `state=idle` that
  `attr.db.client.connection.state` must not match, replies identical with
  `semconv=off` when the name is stored as asked, and a counter sent under both
  names that must not be added.
- GenAI: the provider and token columns filled from `gen_ai.system` and
  `gen_ai.usage.prompt_tokens` / `completion_tokens`; `enduser.id` that must
  leave `user_id` NULL; `gen_ai.client.operation.time_to_first_chunk` read by
  its newer name, with `attr.gen_ai.provider.name`.
- Two earlier names of a chain (`k8s.replication_controller.available_pods`
  and `k8s.replicationcontroller.available_pods`) stored and the newest name
  absent: asking the later name is a 400 that names both, and 404 with
  `semconv=off`.

Every check runs twice: first with the data in the memory buffer, then after
the script has waited for the flush (until the stats show nothing buffered).
The output has one line per check, `ok: [state] ...` or `FAIL: [state] ...`,
a wrong answer does not stop the run, and the script exits non-zero if any
check failed. It ends with `OK: N checks`. On exit it removes its containers,
network and volume; the images stay.

```sh
scripts/semconv-check.sh
```

## bucket-check.sh

Checks bucket mode end to end against the Azurite emulator (the image
`mcr.microsoft.com/azure-storage/azurite:3.38.0-arm64`, or `-amd64` on other
machines), with the server image `nightswatchdb:e2e` built as `e2e.sh` does it.
Needs Docker and `python3` (standard library only). The server takes OTLP over
gRPC only, so a Collector container forwards hand-written JSON, as in
`semconv-check.sh`.

The script creates the storage container (neither Azurite nor the database
does), ingests spans, logs, metric points, an annotation and a small profiles
run of the load generator (`nwdb-tracegen:e2e`), waits for the
flush and records the answers of fixed queries over the HTTP API and `psql`.
Then:

- every part the newest manifest names is in the bucket with every file at its
  recorded size, and nothing else is under `parts/`;
- a second server on an empty disk without `--take-over` exits non-zero, its
  last lines name the writer and the flag, and the bucket gains no manifest
  version;
- after a clean stop and the removal of the first server's disk, a server on
  a new empty disk with `--take-over` gives every recorded answer and uploads
  no part;
- a copy of a bucket-mode disk started in local mode is refused (this check
  needs the engine to refuse a directory that holds a `node-id`; it is marked
  in the output);
- a third server with `--take-over` makes the older one exit by itself with a
  last line saying another writer owns the bucket; the bucket is whole after the
  newer one restarts;
- with `--local-bytes 1` the local parts go away, the answers do not change and
  the stats show ranged reads of the bucket;
- `NWDB_DISCARD_LOCAL_LOG=1` in the environment does not let a replaced node
  start; the flag on the command line does;
- a server on the local disk only, given the same input, gives the same
  answers to the same 29 queries as the bucket-mode server (the reference);
- a server with compaction on (`--compaction-quiet 20s`) and `--retention 1h`,
  over a bucket prefix of its own, is sent the January data (which expires) and
  three fresh traces (which do not): merges upload, retention removes parts,
  the stats show deletes, the answers about the fresh traces do not change, the
  expired trace is gone, and the bucket holds exactly the parts of the newest
  manifest, also after a clean stop.

Every recorded answer's HTTP status is part of the comparison: 200, or 404 for
the one query about a trace that does not exist. Compaction is off in every
server but the last one, so the bucket does not change between checks. The emulator's development key is read at run time from the Azurite
image (a constant in the emulator's source) and kept in a shell variable
for the helper `bucket-check.py`, which creates the container and lists the
bucket; no key is stored in the repository. If it cannot be read, the script
fails. Output, exit code and clean-up are as for `semconv-check.sh`; it ends
with `OK: N checks`.

```sh
scripts/bucket-check.sh
```

## graph-check.sh

Checks the entity graph routes (`GET /api/v1/graph` and `GET /api/v1/entities`)
against what the load generator's topology profile says it sent. It builds the
server image (`nightswatchdb:e2e`), the generator (`nwdb-tracegen:e2e`) and the
comparison program (`nwdb-cmp-compare:cmp`, from `bench/compare`) as the other
scripts do, and needs Docker and `python3` (standard library only; the helper
`bucket-check.py` creates the storage container).

The comparison program in graph mode (`compare --graph-api HOST:PORT --truth
FILE [--from NS] [--to NS]`) asks both routes with `limit=10000` for the range of
the truth file (from one second before its first span to one second after its
last span end, unless `--from` and `--to` are given) and maps the truth file to
the graph the way the server's test `graph_matches_the_truth_file_of_the_topology_profile`
does. It checks every expected edge with its calls, errors, duration sum and
maximum (for `runs`, `uses` and `invokes` the calls); that no other edge is
there; the entities of the resources and the `on` edges; the model calls, which
the truth counts by service and the graph by agent; that the four external
callee variants fold into two nodes; that the entities route lists the same
entities; `parent_missing` against the truth's `missing_parent_spans`; `traces`
and `spans`; `unnamed_calls`, `unreadable_attrs` and `traces_over_cap` zero;
`complete` true; and `covered_from_ns` equal to `from_ns`. It prints each
difference with the expected and the got value, one line per group with counts
and `EQUAL` or `DIFFERS`, and exits 0 when all is equal, 1 when not, 2 when it
could not compare.

The script:

- starts a local server (compaction off) and a server in bucket mode on the
  Azurite emulator (`--local-bytes 1`, a 1 MiB block cache), and sends each a
  paced topology run (3 traces a second for 60 s of trace starts, then until the
  longest agent run has ended, which is up to five minutes more; the two runs go
  on together);
- compares the local server's graph with its truth file (1) at once, with spans
  still in the memory buffer, (2) after `kill -9` and a restart on the same
  volume, still without compaction, over many parts and a replayed log, and (3)
  after a clean stop and a restart with compaction on (`--compaction-quiet
  10s`), once every window is one part and a merge was made. All three must be
  equal. In (1) and (2) the answer must report at least 20 split traces
  (`GRAPH_SPLIT_MIN` changes the threshold), so the comparison really reads
  traces spread over several parts and the buffer; in (3) the number is printed,
  and it must be 0 when one part is left;
- compares the bucket-mode server's graph, after the parts have left the local
  disk: equal, and the answer must report evicted reads; it prints the bucket
  requests (`gets`, `range_gets`, `multi_gets`, `ranges`, `bytes_down`) before
  and after one graph query;
- negative checks: the truth file of another seed (with the range of the real
  run), truth files with one calls number, one duration or `missing_parent_spans`
  changed, and a range after the data must each fail with exit code 1; a missing
  truth file exits 2; a range before the data gives an empty, complete graph;
- limits: a server with `--graph-max-spans` at half the spans of a second data
  set (600 traces over five minutes of trace starts, sent unpaced) answers with
  `covered_from_ns` later than `from_ns`, at a minute boundary, and
  `graph_cut_by_cap` goes up; 24 queries at once are each answered 200 or 503
  and every 503 has `Retry-After: 1` (the script prints how many of each, and
  does not require a 503, which depends on timing); an unknown parameter is 400,
  an unknown root 404 and `limit=0` 400.

The server has no flag for the flush interval (30 s) or the window (15
minutes), so the script prints how many windows the range touches; a run
crosses a window boundary only when the clock does. `GRAPH_RATE` and
`GRAPH_SECONDS` change the rate and the length of the paced runs. The run takes
about 6 to 9 minutes after the images are built. The emulator's development
key is read at run time from the Azurite image and kept in a shell variable;
no key is stored in the repository. Output, exit code and clean-up are as for
`bucket-check.sh`: containers (with their volumes), the network and the volumes
are removed on exit, the images stay, and it ends with `OK: N checks`.

```sh
scripts/graph-check.sh
```

## profiles-check.sh

Checks that profiles read back equal to what was sent. It builds the three
images `graph-check.sh` builds and needs Docker and `python3`.

The comparison program in profiles mode (`compare --profiles-api HOST:PORT
--sql HOST:PORT --truth FILE`) reads the truth file of `tracegen --profiles`
and checks:

- the types route: one entry per key with its rows, times, largest duration,
  `additive` and, for an additive type, `sum`;
- the flame graph of every key: the totals and counts, and the tree as a set of
  root-to-node paths with `total` and `self`; a snapshot type over several times
  is a 400 without `agg=sum`, and each single time of it equals that profile;
- every trace and span of the truth file: the types of the trace, the flame
  graph's `total` and `rows`, and `trace_total` with a span;
- the largest tree at a few values of `max_nodes`: the root's total does not
  change, every node's total is its self and its children, and the number of
  nodes is the limit, the `other` nodes aside;
- SQL: rows and sums by the columns of a key, the count of rows, the sum per
  leaf `function` and per function of `unnest(functions)` for every key, and a
  join to `spans` on `trace_id` and `span_id`.

It prints each difference with the request, what it got and what it wanted, then
`EQUAL` or `NOT EQUAL`, and exits 0, 1, or 2 when it could not compare.

The script checks that a version header of `2` is refused with nothing stored
and that no header and `1` are accepted; sends a topology run and a profiles
run linked to its spans, the second at 400 samples a second so that a flush
falls inside it; and compares (1) with samples still in the memory buffer, (2)
after `kill -9` and a restart, (3) after a clean stop and a restart with
compaction on, once the profile parts are merged, and (4) on a server in bucket
mode on the Azurite emulator with `--local-bytes 1`, after the parts have left
the local disk. The truth file of another seed, a truth file with one sum, one
tree total or one span total changed and a missing file must fail, and a range
before the data gives empty answers. The rejected profiles the sender was told
of must be as many as the truth file counts. The run takes about 4 minutes
after the images are built. Clean-up and the last line are as for
`bucket-check.sh`.

```sh
scripts/profiles-check.sh
```

## access-check.sh

Checks tokens and TLS end to end with the clients people use: an OpenTelemetry
Collector (`otel/opentelemetry-collector-contrib:0.166.0`), `curl`, `psql` 17 and
the load generator, against the server image. It builds the images
`nightswatchdb:e2e` and `nwdb-tracegen:e2e` as `e2e.sh` does it, and needs Docker,
`curl` and `openssl` (OpenSSL or LibreSSL).

For each run it makes four tokens in a temporary directory: one that may only
send, one that may only read and two that may do both. It also makes a certificate
authority, two certificates from it for the server's names (the container's name,
`localhost` and `127.0.0.1`), and a second authority that signed neither. The
credentials file, the certificate and the key are in one directory, and that
directory is mounted, not the files: only then does the container see a file that
was renamed over another one on the host. No token is printed, and none is an
argument of a command, because everybody on a machine can list those: `curl` reads
it from a file (`-H @file`, `-K file`), the other clients from the environment.
Docker keeps the environment of a container in its configuration, so whoever may
use Docker can read those tokens with `docker inspect` until the container is
removed.

The parts, by the letter in the output:

- **A**, the start. The image without settings exits with code 2 and names
  `NWDB_TOKEN`, `--auth-file` and `--no-auth`. A credentials file without a
  credential, a token that is too short and the key of another certificate end the
  start with code 2 as well. With `NWDB_NO_AUTH=1` the server answers
  `/api/v1/stats` without a token and says that it serves everybody; with
  `NWDB_TOKEN` and no certificate it says that there is no TLS.
- **B**, the HTTP API over TLS. `/healthz` needs no token. `/api/v1/stats` is 401
  without one, 403 with the token that may only send, and 200 with the one that may
  read, as a bearer token and as the password of Basic. `http://` gets no answer in
  HTTP. The server warns that others can read its credentials and its key, which
  is so on purpose here: the user of the image has to be able to read them.
- **C**, a Collector with `scripts/access-check/collector.yaml`. The spans that
  the generator sends through the `otlp` exporter, and then through the `otelarrow`
  exporter, are all at the API.
- **D**, the same Collector with a wrong token. Nothing arrives,
  `auth_refused_otlp` counts, and the refusal is in the Collector's log. The `otlp`
  exporter writes `code = Unauthenticated` and drops the data. The `otelarrow`
  exporter writes `"code": 16`, the number of that status, keeps the data and opens
  its streams again without a pause, so the script gives the Collector one CPU.
- **E**, `psql` with `sslmode=verify-full`. A count equals the spans that were
  sent. No password, the token that may only send, a wrong token,
  `sslmode=disable` and the second authority are each refused with a message of
  their own.
- **F**, rotation under load. A generator sends in real time with token 1. After
  10 s the credentials file is replaced by one with tokens 1 and 2; once token 2
  is accepted, a second generator starts with it. Then the certificate is replaced,
  and its key only when the server has said that it read the new certificate with
  the old key and does not use them: in between the server goes on with the old
  pair, and afterwards the API and the OTLP port show the new certificate. When both
  generators have ended, every span they sent is at the API. At last token 1 is
  taken out while a third generator sends with it and a session of `psql` that was
  opened with it is idle. The API refuses the token, the generator fails with
  `Unauthenticated`, the server closes the session, and a new session with token 2
  works. The server reads the files every 30 s; the script allows 45 s for a change
  and 90 s for the idle session.
- **G**, leaks. None of the four tokens is in the log of a server or in the
  arguments of the server's container, neither as it is nor in base64 as Basic
  sends it.

The run takes about 6 minutes after the images are built, most of it in part F,
which waits for the generators to end. The output has one line per check,
`ok: [part] ...` or `FAIL: [part] ...`; a wrong answer does not stop the run, and
the script exits non-zero if any check failed. It ends with `OK: N checks`. On
exit, also after an interrupt, it removes its containers, its network and its
directory; the images stay. After an interrupt that can take some seconds, because
Docker may still be creating a container. Only `kill -9` leaves things behind:
everything whose name starts with `nwdb-access-`, and the directory.

```sh
scripts/access-check.sh
```

## compat-fixture.sh

Writes the kept directories of a release, which `crates/server/tests/compat.rs`
opens with every later build. It is run by hand when a release is published (see
`docs/RELEASING.md`), not in CI. It needs Docker, `curl` and the published server
image of the release, which it uses as it is; it builds only the load generator.

```sh
sh scripts/compat-fixture.sh X.Y.Z ghcr.io/<owner>/nightswatchdb:X.Y.Z   # VERSION IMAGE
```

The result is the new directory `crates/server/tests/fixtures/compat/VERSION/`. All
its data has fixed times in January 2026. It holds:

- `local/`: a data directory with one time window merged into one part of each
  kind, a second window with one unmerged part of each kind, and a log with
  records of each kind that are in no part. The log ends in the middle of a
  record: the server runs with a limit on the size of a file and dies while it
  writes;
- `bucket/`: a bucket that is a directory, with one merged part of each kind, and
  the data directory of its server, which has these parts too and records of each
  kind in its log. The server was killed with `SIGKILL`;
- `local-plain/` and `bucket-plain/`: the same two for an installation that never
  received a profile, stopped cleanly;
- `README.md`: the digest of the image, the commit it was built from, what the data
  has and what it does not have.

In each are the requests that the release was asked (`queries.txt`) with its answers
as it sent them (`answers/`), and SQL statements (`sql.txt`) with their rows
(`sql/`). For the requests whose answer changes when the log is written to parts,
which only text searches may do, the later answer is kept too. The load generator
and hand-written requests make the data. The files in `scripts/compat-fixture/`
are templates for what the generator does not make: every type of attribute
value, every kind of metric point, every field of a profile, annotations on spans
and deletes.

The script refuses a version that is there already and an image that prints another
version. It checks what each answer must hold, and the number of parts and of log
records. It fails if the version takes more than 2 MiB, which the test asserts as
well. Some steps have to be faster than the flush timer of 30 s; if they are not,
the script says so and is run again. It takes about five minutes. On exit it
removes its containers, network, volumes and the image of the generator, and when
it fails it leaves nothing in the repository. It ends by saying that
`scripts/test.sh --test compat` is to be run before the directory is committed.

## disk-full-check.sh

Checks what the server does when its disk fills up. It builds the server image
(`nightswatchdb:e2e`) as `e2e.sh` does it and needs Docker. The server runs on a
memory file system of 256 MiB inside its container, under a shell loop that
starts it again when it exits, so it can be stopped and started on the same
files. One trace at a time goes through a Collector without queue and retry, and
counts as acknowledged when the Collector answers 200 with no partial success.
Compaction is off.

- **The floor** (`--min-free-bytes` at 128 MiB). Traces are sent until one is
  refused: the server has not exited. What is buffered is still written into a
  part. With less than the floor free every trace is refused, an annotation gets
  503, `/healthz` stays 200, a stored trace is read, and the statistics and a line
  on standard error say why. When space is back traces are acknowledged without a
  restart. After a clean stop and a start every acknowledged trace is there and no
  refused one.
- **Filled from outside, with the floor off** (`--min-free-bytes 0`). Another
  file takes the last byte. The server exits with code 1 and names the cause, and
  nothing sent after that was acknowledged. When space is back the next start
  needs no flag, and every trace that was acknowledged is there.
- **Text that does not compress.** The parts of such text are larger than its
  log records. The buffer is filled until a trace is refused, and flushed: the
  floor is still free afterwards, because a request is refused while less is
  free than the floor and twice what is buffered.

It sends traces only. Output and exit code are as for `bucket-check.sh`; it ends
with `OK: N checks`. On exit it removes its containers and its network; the images
stay.

```sh
scripts/disk-full-check.sh
```

## backup-check.sh

Runs the four command blocks of `docs/BACKUP.md`, which it takes from the page,
and the copies that a start must refuse. It builds the images `nightswatchdb:e2e`
and `nwdb-tracegen:e2e` as `bucket-check.sh` does it, needs Docker, and sends the
same kinds of data: spans, logs, metric points, an annotation and a small profiles
run. It records the answers of 19 HTTP requests and 10 SQL statements, and a
server on a copy has to give the same ones.

A block of the page stands after a line `<!-- block: NAME -->`. The script puts the
names of its own container, volumes and image in the place of the page's, gives the
container that a block makes a name, and changes nothing else. A block on the page
without such a line fails the run.

- **The blocks for a container.** The first one stops the running server, copies its
  volume into a directory of the host with a list of checksums, and starts the server
  again. The second one fills a new volume from it, whose files are those of the list
  and no other. A server on that volume starts with no flag for it, replays nothing
  and gives every recorded answer, and so does the original. The first block copies
  nothing when the stop fails or when another container has the volume, and the
  second one copies nothing into a volume that is not empty.
- **The blocks for a host** run in a container that plays the host, in which the
  server is an ordinary process of its user. `pidof` stands in for `pgrep`, which the
  image does not have; the rest is as on the page. The server on the restored
  directory gives the HTTP answers recorded before the stop. A user who may not stop
  the server gets no copy.
- **A server that is killed** with `SIGKILL` right after a trace was acknowledged. A
  server on a copy of its volume replays the log and gives the HTTP answers recorded
  just before the kill. If the flush timer of 30 s was faster than the kill, the
  script says so and fails; run it again.
- **Copies that are refused**: without `wal/`, without one part directory, with one
  Parquet file a byte short and without `manifest/`. Each start exits with code 1 and
  the message the page gives, and changes no file, directory, link, owner or mode.
  With `--accept-lost-log` the copy without `wal/` starts and gives every recorded
  answer. A copy whose log ends too early is refused as well; that start cuts the
  damaged last record of the log and changes nothing outside `wal/`.
- **Starts that say nothing.** An empty directory, and an empty bucket with
  `--take-over`, start as a new database: `recovered: 0 parts` and `"acked_lsn":0`. A
  start deletes a part directory that the manifest does not name.
- **Bucket mode** with a directory as the bucket (`file:///store`): a server on
  copies of the bucket and of the data directory gives every recorded answer. On a
  copy of the bucket with an empty data directory it is refused without
  `--take-over` and gives every recorded answer with it.

Compaction is off in every server, so the parts do not change between checks. What
the blocks print and the last lines of every refused start are in the output. The run
takes about two minutes after the images are built. Output and exit code are as
for `bucket-check.sh`; it ends with `OK: N checks`. On exit, also after an interrupt,
it removes its containers, network, volumes and directory; the images stay. After
`kill -9` everything whose name starts with `nwdb-backup-` stays until a later run
has the same process id, and the directory stays for good.

```sh
scripts/backup-check.sh
```

## bench.sh

Benchmarks the server image: one dataset on one resource profile.

```sh
scripts/bench.sh [--dataset d1|d2|smoke|l1|m1] [--profile small|standard] [--out DIR]
```

- Profiles: `small` limits the server to 2 CPUs and 4 GB, `standard` to 8 CPUs
  and 12 GB. The generator and the query tool are not limited.
- Datasets: `d1` is `tracegen --bytes 8GB --seed 1` (text-heavy) and `d2` is
  `tracegen --no-content --spans 10000000 --seed 1` (spans only), the
  definitions of `experiments/expA`. `smoke` is `--no-content --spans 30000
  --seed 1`, for checking the harness (about a minute); it needs no corpus.
  `l1` is `smoke` with `--window 24h --logs-per-span 2 --service-logs 5000000`:
  the same traces plus about 5.06 million logs, to measure logs. `m1` is
  `--no-content --traces 20000 --seed 1 --window 24h --metrics
  --metrics-interval 60s --metrics-temporality cumulative --host-metrics 200`:
  the traces plus 14.4 million metric points over 24 hours, to measure metrics.
- `d1` and `d2` read the text corpus from the Docker volume `nwdb-bench-corpus`.
  The first run copies `.data/corpus` into it (read-only, once); later runs
  reuse it. If `.data/corpus` is missing the script says so and names
  `bench/corpusprep`.
- Steps: build the three images, create a network and a fresh data volume,
  start the server, load the dataset over OTLP gRPC with gzip, record storage,
  restart cleanly, load a small extra batch and `kill -9` the server, restart,
  then run `bench/querybench` against the restarted server. After each step the
  span count the server reports is compared with what was sent; any difference
  fails the run.
- Output: `result.json` and `result.md` in `DIR`
  (default `.data/bench/<date>-<commit>-<dataset>-<profile>/`), plus the
  generator summaries and the raw `querybench.json` and `querybench-annotations.json`. Only these small files
  reach the host; data stays in Docker volumes.
- `BENCH_QUERIES`, `BENCH_WARMUP` and `BENCH_CONCURRENCY` change the query
  phase (defaults 200, 20, 1).
- Compaction runs in the server while the data loads. After the load the script
  waits until the buffer is flushed, no merge is running and no window has more
  than one part (`BENCH_COMPACTION_TIMEOUT`, default 3600 seconds), and records
  how long that took, the server CPU it used and the compaction statistics;
  storage is measured after that. The server runs with a short quiet period,
  `BENCH_COMPACTION_QUIET` (default `5s`; production defaults to 60 seconds), so
  the wait is short. `BENCH_NO_COMPACTION=1` starts the server with
  `--no-compaction` and skips the wait, to see what compaction saves.
- `BENCH_CORPUS_DIR` is the host directory that fills the corpus volume (the
  first time only; default `.data/corpus`).
- It removes its containers, network and data volume on exit. The images and
  the corpus volume stay. It refuses to start while another `nwdb-bench-*`
  container is running.
- Memory peaks: the annotation phase is a second querybench run
  (`-annotate-only`; the first run has `-annotate=false`), so that the peak is
  read between them. `server_peak_memory_after_queries_bytes` (the row "after
  queries") is the peak before the annotation phase, as in earlier results;
  `server_peak_memory_after_annotations_bytes` the peak after it. The first
  run's output is `querybench.json` (`queries` in `result.json`), the
  second's `querybench-annotations.json` (`annotation_queries`), which has
  the annotation step and the kinds that use annotations.
- Annotations: after its normal query kinds, querybench writes annotations
  (10% of the traces get a `quality` score, 1% a `human` label `down`, the
  two sets disjoint: the human ones are taken from the other end of the
  permutation of the trace ids, in requests of 500), waits until `annotations_buffered` is 0 and times the
  queries that use them (see below). The script then waits for compaction a
  second time and adds to `result.json` (`annotations`) and `result.md`:
  annotations sent and per second, seconds until they were in parts, seconds
  until compaction settled, `annotation_parts` and `annotation_bytes` right
  after the flush and after settling, bytes per annotation, and a second
  measurement of the data volume. That second `du` runs in the helper
  container while the server runs (the helper only reads), so it also holds the
  crash batch and any log not yet folded into parts; the first one is taken
  with the server stopped, as before. `BENCH_NO_ANNOTATIONS=1` skips the whole
  annotation phase, for a server without annotations.

### Logs

`BENCH_LOGS` holds extra generator flags that add logs to any dataset, for
example `BENCH_LOGS="--logs-per-span 2 --service-logs 5000000"`; for `l1` it
replaces the default flags. Empty (the default) means no logs, and then the
run and its output are as before. With logs:

- The load report adds the records sent, rejected and per second (over the
  whole load: spans and logs are sent in one run and share its wall time), the
  requests and the wire bytes. After the load the server's `log_rows +
  logs_buffered` must equal the records sent minus the rejected ones; it is
  checked again after the crash restart, where the logs come back from the log,
  and after the log queries.
- The wait after the load also needs `logs_buffered` to be 0 (the wait for
  `windows_with_many_parts` 0 stays).
- Storage, read after the clean restart: `log_rows`, `log_bytes`, `log_parts`,
  stored bytes per record, wire bytes per record and their ratio. The volume
  figures (total, bytes per span) include the log parts.
- A third querybench run, after the other two, times the log kinds
  (`-logs -logs-only -tracegen-summary`, the summary being mounted from the
  output directory): `logs_newest`, `logs_service`, `logs_errors`,
  `logs_trace`, `logs_word`, `logs_phrase` and `logs_page10` (ten pages of 100,
  the tenth timed), newest first with `limit=100`. The output is
  `querybench-logs.json`; `result.json` gets `logs` and `log_queries`, and
  `result.md` a table with p50, p99, the number of records returned and the
  bytes received. The run fails if a kind has request errors or never returns
  a record.
- The run measures the server only. Other systems measured on the same data
  set are in `experiments/expD`; `result.md` and `result.json` point there.

### Metrics

`BENCH_METRICS` holds extra generator flags that add metrics to any dataset,
for example `BENCH_METRICS="--metrics --host-metrics 50"`; for `m1` it replaces
the default flags (the metric queries are written for the `m1` data: a different
interval, temporality or host count can make a query kind fail its checks).
Empty (the default) means no metrics, and then the run and its output are as
before. With metrics:

- The load report adds the points sent (by kind), rejected, series, exemplars,
  requests and wire bytes, points a second and wire MB a second (over the whole
  load: spans and metrics are sent in one run and share its wall time) and the
  server CPU seconds per million points. That CPU figure is the CPU of the
  whole load divided by the metric points, so it includes the spans; for `m1`
  the spans are a small part. After the load the server's `metric_points +
  metrics_buffered` must equal the points sent minus the rejected ones; it is
  checked again after the crash restart and after the metric queries.
- The wait after the load also needs `metrics_buffered` to be 0.
- Storage, read after the clean restart: `metric_points`, `metric_bytes`,
  `metric_parts`, stored bytes per point (`metric_bytes / metric_points`), wire
  bytes per point (uncompressed protobuf) and their ratio. Then the same stored
  bytes against the whole request stream under zstd-3 and zstd-19 and against
  each request alone under zstd-3, as bytes a point and as stored over
  reference (1 or less beats the reference). The volume figures include the
  metric parts.
- The zstd sizes are not measured by the script (no tool here has zstd). Give
  them as whole numbers of bytes in `BENCH_METRICS_ZSTD3_BYTES`,
  `BENCH_METRICS_ZSTD19_BYTES` and `BENCH_METRICS_ZSTD3_PER_REQUEST_BYTES`; a
  missing one shows as "not measured". Make them with `experiments/expE`: write
  the generator's request stream with `--metrics-out-file` (`experiments/expE/gen.sh`
  does that for the `m1` data, in the Docker volume `nwdb-expe-data`), then
  `experiments/expE/refs.sh` runs its `refs` mode over each stream and writes
  `results/refs-<name>.jsonl`, one line with `zstd3_stream`, `zstd19_stream` and
  `zstd3_per_request`. For example, for `m1`:

      f=experiments/expE/results/refs-m1-cumulative.jsonl
      export BENCH_METRICS_ZSTD3_BYTES=$(grep -o '"zstd3_stream":[0-9]*' "$f" | cut -d: -f2)
      export BENCH_METRICS_ZSTD19_BYTES=$(grep -o '"zstd19_stream":[0-9]*' "$f" | cut -d: -f2)
      export BENCH_METRICS_ZSTD3_PER_REQUEST_BYTES=$(grep -o '"zstd3_per_request":[0-9]*' "$f" | cut -d: -f2)

  The sizes must be those of the same request stream as the run, so a run with
  other `BENCH_METRICS` flags needs its own `refs` figures.
- A querybench run after the log run (if any) times the six metric kinds
  (`-metrics -metrics-only`): `metrics_list`, `metrics_series`, `metrics_last`,
  `metrics_rate`, `metrics_quantile` and `metrics_exemplars`, as described in
  `bench/querybench/README.md`. The output is `querybench-metrics.json`;
  `result.json` gets `metrics` and `metric_queries`, and `result.md` a table
  with p50, p99, the number of results and the bytes received. The run fails
  if there are not six kinds, if a kind has request errors or if a kind never
  returns a result.
- The run measures the server only. ClickHouse measured on the same data set
  is in `experiments/expF`; `result.md` and `result.json` point there.

### Query kinds

The kinds of `bench/querybench`, in the order they run (all are in the
`Query` table of `result.md`): `open_trace`, `list_newest_50`,
`list_service_50`, `list_model_50`, `list_error_50`, `tokens_range`,
`tokens_hour`, `exp_list1`, `exp_list2`, `exp_agg`, `search_*`. Then, unless
the phase is skipped (`querybench -annotate=false`):

- `annotate_post_500`: one request of 500 annotations, one at a time; latency
  per request. The totals (sent, accepted, rejected, seconds, per second, the
  wait until they were in parts and the annotation fields of `/api/v1/stats`)
  are in the `annotation` object of its output. A rejected item fails the run,
  and so does a buffer that is not empty after 120 seconds.
- `open_trace_annotated`: a trace that has an annotation.
- `list_annotated_50`: `annotation=quality` (10% of the traces).
- `list_annotation_label_50`: `annotation=human&annotation_label=down` (about
  1%).
- `list_annotation_value_50`: `annotation=quality&annotation_min=0.999` (about
  0.01%, the selective case that walks the whole range).
- `open_trace_after` and `list_newest_50_after`: the requests of `open_trace`
  and `list_newest_50` again, to show what annotations cost the queries that do
  not ask for them.

## compare-doors.sh

Checks that the same data reads back equal whichever way it was sent. It
builds the server image (`nightswatchdb:cmp`), the generator and the
comparison program (`bench/compare`), and starts two servers with empty data
and one OpenTelemetry Collector (`otel/opentelemetry-collector-contrib:0.166.0`)
on a private network. The Collector sends every signal to both servers: to A
with the `otlp` exporter, to B with the `otlp` or the `otelarrow` exporter. The
`otelarrow` configuration sets `disable_downgrade: true`, so the exporter
cannot fall back to OTLP, and leaves compression, streams and stream lifetime
at their defaults. Both exporters block instead of dropping and retry a failed
send.

```sh
scripts/compare-doors.sh                    # door B = otelarrow (the default)
scripts/compare-doors.sh --door-b otlp      # both doors OTLP: the control, must be equal
scripts/compare-doors.sh --door-b otlp --off attr-maps,sorted-lists
scripts/compare-doors.sh --door-b otelarrow --plant   # self-test, must fail
```

The server image is built with `docker build` on every run, so it always comes
from the working tree (the layers are cached when nothing changed).

### What it sends

Two sources go through the same Collector, so both reach both exporters:

- Generated load, over OTLP gRPC: about 1500 traces (spans with large text
  attributes, a log record for every span), 40000 service log records and
  27000 metric points: host series (cumulative in one run, delta in the other),
  explicit histograms, an exponential histogram and their exemplars.
  `CMP_TRACES`, `CMP_SERVICE_LOGS` and `CMP_METRIC_HOSTS` change the amounts. A
  probe of one trace goes first; if server B has not received it after 20
  seconds the run stops with the Collector counters and its exporter error
  lines (this is what happens when the server has no Arrow service).
- The inputs of the OTAP test fixtures (`crates/otap/tests/fixtures/*/input-<n>.otlp`,
  75 files, each one serialized OTLP export request), posted to the Collector's
  OTLP/HTTP receiver (`/v1/traces`, `/v1/logs`, `/v1/metrics`, protobuf). They
  carry what the generator does not: span events and links; bool, double,
  bytes, array and map attribute values; empty keys, unset values and repeated
  keys; summaries and exponential histograms; metric metadata; records without
  a time or with a time past the year 2262, which the server refuses at both
  doors (the OTLP door says so in a partial-success reply, the Arrow door has
  no such reply). Some of them reuse trace and span ids of others, and the store
  keeps one span for an id, so which one stays depends on arrival order: each
  request is therefore delivered to both servers before the next is posted.

The script prints how many requests were posted and accepted, how many spans,
log records and metric points the fixtures added at the Collector and, after
the comparison, how many rows they added to each server. Then it waits, at most
10 minutes and stopping after 60 seconds without progress, until the
Collector's own counters show everything it accepted sent to both servers, or
failed for good, with nothing queued. Before the comparison it prints what the
two doors did: Collector retries, batches and bytes sent over Arrow, partial-
success replies and Arrow stream ends in the Collector's log. After the
comparison it prints the servers' own counters (`records_ingested`,
`duplicate_spans_dropped`, `metric_points_deduplicated`) and, for the Arrow
door, how many streams it opened and how each ended, how each batch was
answered, and how many requests it stored (the `arrow_` counters of
`/api/v1/stats`).

### What equal means

The comparison program reads `spans`, `logs`, `metric_series` and
`metric_points` of both servers through the SQL port. Spans are matched by
(`trace_id`, `span_id`), log records as a multiset of whole records, metric
points by (series description, time); the series description is the resource,
scope, name, unit, kind, temporality, monotonic flag and point attributes, not
the stored series id. Counts per table are always printed. The SQL surface
writes attributes as JSON in stored order and keeps a repeated key as many
times as it was sent, and it writes an int as `1` and a double as `1.0`, so
objects are compared as multisets of key and typed value (a repeated key
counts as many times as it occurs) and the number text is compared as it is.
Bytes are base64 strings, so bytes and a string of the same text look alike.

What is normalised before comparing (each step can be switched off with `--off`
and its counts on each side are printed):

- `null-empty`: a NULL text or JSON column equals an empty string.
- `empty-resource-scope`: an empty resource or scope equals `{}` and NULL.
- `attr-maps`: attributes, resource, scope and the attributes of events, links
  and exemplars are multisets of entries, in any order.
- `sorted-lists`: span events, span links and exemplars are compared as sorted lists.
- `nan-equal`: NaN equals NaN.

With `--door-b otelarrow` the Collector's Arrow encoder is the reference
implementation, which loses some things before the data reaches the server
(listed in `crates/otap/tests/fixtures/README.md`). They are removed from A or
counted as upstream loss, and only at the attribute-list level where the
encoder drops them, not inside nested values:

- `drop-empty-attrs-a`: on side A, attributes with an empty key or an unset
  value are removed.
- `drop-metadata-a`: on side A, metric metadata is removed.
- `zero-stat-loss`: a histogram or exponential histogram point whose sum, min
  or max is exactly 0 on A and absent on B.
- `resource-merge-loss`: a resource or scope that is the same on both sides
  except that an int or an unset attribute value became the same text as a
  string on B (the encoder merges resources that differ only in that).

With `--door-b otlp` nothing is lost between the doors, so these four are off
and the comparison is strict. Rows that differ only by one of the two loss
kinds are counted in their own section and do not fail the run. The number of
series that have an equal description and a different series id is printed as
information, as are the counts of objects with a repeated key and of NULL
columns per table and column.

Resource grouping is not compared: each row carries its own resource and scope.

### Verdict

Every table prints its number of differing rows. When there are none the
program prints `EQUAL` and the script ends with `OK: door B (...) reads back
equal to door A`. Otherwise the program prints `NOT EQUAL`, up to 20 differing
rows per table with the columns that differ and both values from the first
difference (rows that exist only on one side are listed as such), and the
script ends with `FAIL: the servers do not read back equal` and exit status 1.

`--plant` puts a processor on the Collector's pipeline B only, which changes
one attribute on about one span in sixteen, drops the log records of severity
ERROR and alters one metric unit; the run must then fail and show those rows.

A run takes a few minutes once the images are built (the posting of the
fixtures one at a time takes about a minute and a half; the first build of the
server image takes several minutes). Every container, network and volume it
makes is named `nwdb-cmp-*` and is removed on exit; the images stay.

### Gaps

- The generated load and the fixtures are fixed data; nothing is random per run.
- Spans of the fixtures are delivered one request at a time, so the comparison
  does not cover concurrent arrival of colliding span ids.
- Bytes and strings, and a NaN or infinite double and the string of the same
  name, cannot be told apart in the JSON the SQL surface returns.
- Resource grouping, dictionary state across stream restarts and very large
  batches are not covered beyond what the generated load does.
- The store keeps one span for a trace and span id, so a span batch that was
  sent twice does not show as extra rows. The signs are a higher
  `duplicate_spans_dropped` on B than on A, which the server counts when it
  merges parts, some time after the delivery, and the door's own count of
  batches that ended without a status after part of them was stored
  (`arrow_batches_without_status_partly_stored`). Log records would show a
  re-sent batch as extra rows. The Collector's retry counter does not see a
  batch the `otelarrow` exporter sends again.
- Only one stream lifetime of 30 seconds and the default stream count are
  exercised, and the script does not capture the headers of the Arrow calls; it
  reads the Collector's counters and log.

## bench-doors.sh

Measures what the server pays to receive the same data through the OTLP door
and through the OpenTelemetry Arrow door. One data set per invocation; the
data sets and the `small` profile (2 CPUs, 4 GB) are those of `bench.sh`.

```sh
scripts/bench-doors.sh --dataset d1|d2|l1|m1|smoke [--runs N] [--rate N]
                       [--doors otlp,arrow] [--otlp-compression gzip|zstd]
                       [--batch N] [--out DIR]
```

- Each run is a fresh server (container, network and data volume of its own),
  one Collector (`otel/opentelemetry-collector-contrib:0.166.0`, 4 CPUs, 6 GB)
  in front of it with one exporter, and the generator (`bench/tracegen`) sending
  to the Collector over OTLP gRPC without compression. The doors are measured in
  separate runs, never fanned out together. With the default `--doors otlp,arrow`
  the order alternates: otlp first in odd runs, arrow first in even runs.
- The Collector configurations are `scripts/bench-doors/collector-otlp.yaml`
  (`otlp` exporter, compression `gzip`, the exporter's default, unless
  `--otlp-compression zstd`) and `collector-arrow.yaml` (`otelarrow` exporter
  with `arrow.disable_downgrade: true`, compression, streams and stream lifetime
  at their defaults). Both have the same `batch` processor (`--batch` items,
  default 512, 32 for `d1` whose spans are large; timeout 200 ms) and a sending
  queue that blocks instead of dropping, and retry without end. Nothing else is
  set; the `otelarrow` exporter also batches on its own by default, so the
  Collector warns about double batching.
- `--rate` is the generator's rate limit in items a second per signal (0 is
  unlimited). Without a limit the generator sends faster than the server takes
  data and the OTLP door is refused for a while by the server's in-flight byte
  limit (the exporter retries with a back-off), which measures the back-pressure
  and not the door; the results use a rate both doors keep up with.
- Measured per run: items sent (spans, log records, metric points) and items
  stored (the server's counts; the run waits for them, at most `BD_TIMEOUT`
  seconds, default 1800, and 180 seconds without a change); wire bytes as the
  server's `eth0` `rx_bytes` before and after (this includes HTTP/2 and TCP
  framing and the generator's few API polls); server CPU seconds from the
  container's cgroup `cpu.stat` from before the load to the moment everything is
  stored, and, as "settling", from then until compaction has settled (the wait
  of `bench.sh`); server peak memory from `memory.peak` (at the moment
  everything is stored; the value after settling is in the json); Collector CPU
  seconds from the Collector's own `otelcol_process_cpu_seconds`; generator send
  seconds, drain seconds (from the end of the generator to everything stored)
  and wall seconds (their sum); the Collector's failed items and retries, the
  server's `duplicate_spans_dropped` and `last_error`, and the `arrow_`
  counters. A run with any failed item, retry, duplicate or error is marked in
  its status and is left out of the table's median and range; a run that does
  not finish is marked `FAILED`.
- Output: `<stamp>-<commit>[-dirty]-<dataset>-small-doors[-otlp-zstd].md` and
  `.json` in `--out` (default `.data/bench-doors/`), and a `-machine.txt` with
  `docker stats --no-stream` of every container before each run and the first
  retry lines of the Collector when there were retries. `-dirty` in the name
  means the working tree had uncommitted changes.
- `d1` and `d2` need the text corpus (`BENCH_CORPUS_DIR`, default `.data/corpus`),
  copied into a volume of the run. Containers, networks and volumes are named
  `nwdb-bd-*` and removed on every exit path; the images (`nightswatchdb:bd`,
  `nwdb-bd-tracegen:bd`) stay. It refuses to start while another `nwdb-bd-*` or
  `nwdb-bench-*` container runs, and stops a run with under 45 GB free.

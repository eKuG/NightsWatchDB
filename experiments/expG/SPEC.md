# Experiment G: GreptimeDB and OpenObserve beside this database

Experiments A, D and F compared with ClickHouse. This one compares with two
stores of a closer shape: GreptimeDB (takes OTLP itself, SQL over the PostgreSQL
protocol) and OpenObserve (one binary, OTLP, SQL over logs, traces and metrics).
The same requests are loaded into all three, under the same limits, and every
answer is checked against what was sent.

It is a comparison of defaults for one generated workload on one machine, not a
ranking. Where a store is not run with its defaults, or answers a slightly
different question, this file says so, and `summarize.py` prints it with the
numbers it touches.

## Run it

Needs Docker, Go, `python3` and the text corpus of `bench/corpusprep`, in
`.data/corpus` of the checkout or named by `CORPUS_DIR`.

A small run proves the harness. It may run beside other containers, and its
numbers are never results:

    SIZE=small N=5 QUIET=20 ALLOW_OTHERS=1 ./official-g1.sh openobserve logs
    python3 -I summarize.py results-small

The measured runs need a machine with nothing else running, on mains power and kept
awake. Each store is run twice, the second time in the opposite order:

    export SIZE=full
    for s in nwdb greptimedb openobserve; do REP=1 ./official-g1.sh $s all; done
    for s in greptimedb openobserve; do REP=1 RUN=indexed ./official-g1.sh $s all; done
    for s in greptimedb openobserve; do REP=1 RUN=sync ./official-g1.sh $s all; done
    for s in openobserve greptimedb; do REP=2 RUN=sync ./official-g1.sh $s all; done
    for s in openobserve greptimedb; do REP=2 RUN=indexed ./official-g1.sh $s all; done
    for s in openobserve greptimedb nwdb; do REP=2 ./official-g1.sh $s all; done
    python3 -I summarize.py

`LATER=7200` on one set of each of the two other stores measures the disk again
two hours later, to show that nothing was still on its way (the store was started
again and asked in between, so its log and its own metadata may differ).
OpenObserve's metrics wait for the end of the clock hour in which they were loaded
(see "Done loading").

## The published results

[results/RESULTS.md](results/RESULTS.md) holds the tables of two repetitions of
2026-12-30, 42 sets, each of which ended with exit status 0. Of this database they
measure **release 0.1.0**: the image was built from commit `98ccf22`, whose code is
that of the tag `v0.1.0`. The harness builds the tree it lies in, so a run from a later
tree measures that tree and not the release. GreptimeDB 1.3.3 and OpenObserve 1.3.0 were
the newest stable releases of the two on that day (see "Sources").

What a later tree does that 0.1.0 does not, and whether these sets meet it:

| New | Met by these sets |
|---|---|
| No start without credentials on an address that is not on loopback | yes, so the harness sets `NWDB_NO_AUTH=1` (see "Settings") |
| At most 1,000,000 metric series over two periods of two hours, 250,000 for one metric name | no: the full set `metrics` has 10,024 series in all. The server now remembers the series it has seen, which takes some memory and CPU that 0.1.0 did not use |
| No data is taken while less is free than 1 GiB and twice what is buffered (2 GiB together at most) | only if the disk of the Docker machine is that full. A refused request fails the run, so it would not pass unseen. The server reads the free space at most every 100 ms while it takes data |
| Closer limits for connections without an accepted request | no: they hold with credentials only. The limits for all, 1,024 connections for OTLP and 256 for the API, are those of 0.1.0, and the harness has one request at a time |
| At most 128 KiB for the head of an API request | no: the longest request line in `queries.txt` has 171 bytes. SQL does not go through the API |

None of this was measured: no full run of a later tree exists. The generator's source
has changed since as well, so a full run makes the data again. The four small sets of
a later tree have the same checksums as before; for a full set `versions.txt` tells.

**The machine.** The rule above asks for mains power. That was not kept: 27 of the 42
sets ran on battery, all of the second repetition among them (`versions.txt`, "power").
The four sets of this database ran on mains power in the first repetition and on battery
in the second, and their load times differ by 1 to 8 %. In the first repetition
GreptimeDB had mains power for one of its four default sets and OpenObserve for two. No
other container ran. In the second repetition the host itself was busier at two times:

- while GreptimeDB's default sets `traces`, `narrow` and `logs` ran: a load average of
  4.2 to 5.5 at the end of the loads, against 1.3 to 2.9 for the two others
  (`phases.jsonl`). Its columns `text index` and `log synced` are not touched.
- while OpenObserve's default set `metrics` settled and answered its queries: a load
  average of 4.3 at the end of its merge, 7.3 at the end of the quiet time and 7.1 to 7.9
  through the queries, against 2.2, 1.7 and 1.6 to 2.0 in the first repetition. Its load,
  before that, is not touched (1.6). Merge and quiet time took 14.2 s of CPU, against 11.9
  in the first repetition; they are in the row for load and settling.

The figures of these are mostly the slower ones of the two repetitions, and the first is
the fairer one to the store. The README marks them with `*`, but not the disk, which does
not depend on the load of the host. Five other timed phases began or ended with a load
average of 4 or more and are not marked: GreptimeDB's queries of `traces` (4.2 at the end)
and its load of `metrics` (4.0 at the end) in the first repetition, and in the second its
load of `metrics` (4.16 at the start, 2.77 at the end), this database's queries of
`traces` (4.05 at the end) and the quiet time of OpenObserve's `traces` with the text
index (7.4 at the start, 3.2 at the end, 0.3 s of CPU). Those figures are the faster ones
of the two or differ little from the other repetition.

GreptimeDB's load of `traces` was repeated alone later the same day, on mains power and
with a load average of 2.6 at its start: 101.85 s, against 100.93 in the first repetition
and 113.72 in the second. That repeat is not in the tables, and only its load is used:
other containers were started on the machine before its queries ended, and its other sets
did not run. Its files are in
[results/repeat/greptimedb-traces-default](results/repeat/greptimedb-traces-default).

`results/` holds what `summarize.py` reads, so `python3 -I summarize.py` prints the
tables again, and the files that its notes name; `results/repeat/`, which it does not
read, holds the repeat above. Left out: the stores' logs, the query plans and the line
for each request, for their size; the generator's summary and the expected answers,
which the harness makes again from the seed (`versions.txt` has the checksums of the
requests and of the expected answers).

## Stores

| Store | Image | Digest | Licence |
|---|---|---|---|
| NightsWatchDB | `nwdb-xg-nwdb:test` (or the name in `NWDB_IMAGE`), built from this checkout with its `Dockerfile` | local | see `LICENSE` |
| GreptimeDB 1.3.3 | `greptime/greptimedb:v1.3.3` | `sha256:efabd0fb50c5986afb2b17a16e8fc96b5fc2236ce2d8886217377696f4cd665e` | Apache-2.0 (enterprise features under a separate licence) |
| OpenObserve 1.3.0, open source edition | `public.ecr.aws/zinclabs/openobserve:v1.3.0` | `sha256:8a7a4e2ea1b7e5ca8b38291e16921ac6c141c2f7370ce45b00e0eb8225c048b9` | AGPL-3.0 |

A full run always builds the image of NightsWatchDB, refuses a checkout with
uncommitted changes under `crates`, `Cargo.toml`, `Cargo.lock` or `Dockerfile`,
and writes the whole commit into `versions.txt`. The two others are releases. The
runs here are on arm64, where OpenObserve publishes one build under its plain and its
SIMD tag; for amd64 it has a separate SIMD image, which a run there should use.

On publishing benchmark results, nothing was found in either project's
licence, repository page or (OpenObserve) terms of service at
<https://openobserve.ai/terms/>. The Apache licence restricts use of the
licensor's names to describing the work.

## Kinds of run

| `RUN` | What | Sets |
|---|---|---|
| `default` | each store as it is set up by default | all four, all three stores |
| `indexed` | the store's text index turned on for the six message columns of spans | `traces`, the two other stores |
| `sync` | the store syncs its log before it acknowledges, as NightsWatchDB always does; ends when the load is counted | the two other stores; not the metrics of OpenObserve, for which no setting was found: the setting for logs and traces is not read there, its source passes a constant `fsync = false` |

## Settings

Each store runs as one process in its documented single-node form, data on a
Docker volume. No partition, block size, cache size or schema was set for any of
the three. Every setting that differs from its default:

| Store | Setting | Default | Runs | Why |
|---|---|---|---|---|
| NightsWatchDB | `NWDB_API_ALLOWED_HOSTS` = the container name | loopback names | all | its API refuses other host names |
| NightsWatchDB | `NWDB_NO_AUTH=1` | not set: from the release after 0.1.0 on the server then does not start in a container | all | the client is another container. It changes nothing that is measured: with it the server takes requests as 0.1.0 does, without a token and without TLS. 0.1.0 does not read it, and it is not in the `settings.txt` of the published results |
| GreptimeDB | listening addresses `0.0.0.0` | loopback | all | as in its Docker instructions; the client is another container |
| GreptimeDB | `GREPTIMEDB_STANDALONE__ENABLE_TELEMETRY=false` | true | all | no reports from a benchmark |
| GreptimeDB | trace header `X-Greptime-Pipeline-Name: greptime_trace_v1` | none: its documentation calls the header required, and without it the source answers with an error | all | version 1 of its trace table gives one column for each attribute, which the SQL here relies on. Its documentation offers a version 2 as well, with the attributes in three `JSON2` columns, and says which to choose for which layout; version 2 was not tried |
| GreptimeDB | metric header `x-greptime-otlp-metric-promote-all-resource-attrs: true` | false | all | by default only a list of resource attributes is kept, `host.name` is not in it, series of different hosts fall together and the rate by host cannot be asked. A narrower header that names single attributes (`x-greptime-otlp-metric-promote-resource-attrs`) was not used: with it `host.id`, `host.arch`, `os.type` and `cloud.provider` would not have become labels too, so the disk and the CPU of its metrics may be higher here than they need to be |
| GreptimeDB | `ADMIN flush_table` after the load | a memtable is written out by size or after 10 minutes | all | the disk would otherwise hold the log only |
| GreptimeDB | `ALTER TABLE ... MODIFY COLUMN ... SET FULLTEXT INDEX` for six columns, after the load, then `ADMIN build_index` | no text index on span columns | indexed | its documented statement, with its default options |
| GreptimeDB | `GREPTIMEDB_STANDALONE__WAL__SYNC_WRITE=true` | false | sync | |
| OpenObserve | `ZO_ROOT_USER_EMAIL`, `ZO_ROOT_USER_PASSWORD`, `ZO_DATA_DIR=/data` | none for the user and the password, `./data/openobserve/` for the directory | all | its getting-started command sets them |
| OpenObserve | `ZO_INGEST_ALLOWED_UPTO=87600` hours | 5 | all | older data is discarded otherwise; the data is dated 2026-01-01 |
| OpenObserve | `ZO_TELEMETRY=false` | true | all | no reports from a benchmark |
| OpenObserve | `PUT /node/flush` after the load | a memtable is written out by size or after 600 s | all but sync | time only: see "Done loading" |
| OpenObserve | `ZO_COMPACT_INTERVAL=86400` s during the load and until all files are in storage, and again once everything is merged, until the disk is measured | 10 | all | its merge waits for the files. No file is merged during the load, which can shorten the load time |
| OpenObserve | `ZO_MAX_FILE_RETENTION_TIME=10` s, after the load, until all files are in storage | 600 | all but sync | time only: when files move to storage |
| OpenObserve | `ZO_COMPACT_INTERVAL=2` s, while it merges | 10 | all but sync | time only: pauses between the hours |
| OpenObserve | `ZO_COMPACT_DELETE_FILES_DELAY_MINUTES=1`, while it merges | 120 | all but sync | time only: when files that a merge replaced are deleted |
| OpenObserve | `ZO_MAX_FILE_RETENTION_TIME=10` s, `ZO_COMPACT_OLD_DATA_INTERVAL=120` s, `ZO_COMPACT_OLD_DATA_MAX_DAYS=3650`, `ZO_COMPACT_OLD_DATA_MIN_FILES=1`, while it merges | 600, 3600, 7, 10 | the set `metrics` | its job for late data looks back at every hour of the data: see "Done loading" |
| OpenObserve | `ZO_FEATURE_FULLTEXT_EXTRA_FIELDS` = the six message columns | empty | indexed | its setting for more full-text fields; it indexes a file when it writes it, so it is on from the start |
| OpenObserve | `ZO_WAL_FSYNC_DISABLED=false` | true | sync | |

The queries of OpenObserve are answered by a container that was started with its
user and directory, `ZO_INGEST_ALLOWED_UPTO` and `ZO_TELEMETRY` (and the full-text
fields in the indexed run), and otherwise with its defaults. What each container was
started with is in `settings.txt`; GreptimeDB's whole configuration as it says it
runs is in `config-as-run.toml`. No request of OpenObserve that shows all of its settings
was found.
That its log is synced shows in the bytes and requests written during the load
(`phases.jsonl`).

## Limits

The store: `--cpus 2 --memory 4g --memory-swap 4g`. Two CPUs are a quota, not two cores.
GreptimeDB and OpenObserve read the quota and the memory limit and size threads and
caches from them (see "Sources"); NightsWatchDB takes its number of worker threads from
the quota and does not read the memory limit. So the memory of the two others is what
they use when given 4 GiB, not the least they need. The 4 GiB bound what is charged to
the container: files that a restarted store reads may already lie in the file cache of
the virtual machine, which is charged to no container. The helper that generates, loads
and asks is not limited. One store runs at a time.

## Data

Generated once by `bench/tracegen` with seed 1 into the volume `nwdb-xg-data`,
with the expected answers, and replayed into every store. The full sets are
those of the earlier experiments, whole:

| Set | Full | Small (proof only) |
|---|---|---|
| `traces` (with content, as D1 of experiment A) | `--bytes 8GB` | `--bytes 150MB` (1,711 spans), corpus cap 100 MB |
| `narrow` (as D2) | `--no-content --spans 10000000` | `--spans 100000` |
| `logs` (l1) | `--no-content --spans 30000 --window 24h --logs-per-span 2 --service-logs 5000000` | `--spans 3000 --service-logs 100000` |
| `metrics` (m1) | `--no-content --traces 20000 --window 24h --metrics --metrics-interval 60s --metrics-temporality cumulative --host-metrics 200` | `--traces 2000 --host-metrics 8` |

A set holds one signal: the spans of the logs and metrics runs are not loaded.
The data is made again when the flags or the source of the generator change.

## Loading

`tools/` (`expg replay`, Go) sends the requests of the file unchanged, gzip, one in
flight (`INFLIGHT`, the same for all). NightsWatchDB and OpenObserve take OTLP over
gRPC. GreptimeDB documents OTLP over HTTP for all three signals, so it gets the same
requests as HTTP/protobuf, gzip. A request that fails or is partly refused fails the
run; a request that is accepted with a message is counted in `replay.json`.

The same replay goes once to a sink that reads a request and acknowledges it, over gRPC
and over HTTP (`sink-replay.json`). That is how long the client needs by itself. It is
measured once for a set and a transport and copied into every run.

## Done loading

Time is not a setting of a comparison: a store should be measured in the state in
which it keeps data of normal age, not in the state it is in a second after the
load. The steps:

1. Every request is acknowledged. Here the load time ends.
2. The store's own count of rows equals the generator's: spans, log records, or
   metric data points (for the two other stores, the rows of the number series plus
   the `_count` rows of the histograms). How long that took is a row of its own.
3. The store's own work is finished:
   - **NightsWatchDB** reports nothing buffered, no merge running and no time window
     with more than one part.
   - **GreptimeDB**: every table is flushed by command. A flush starts a compaction by
     itself where the store wants one, and a compaction the next one, so its own
     gauge of compactions in flight must be 0 through the quiet time of step 4.
     Files by table, region and level: `files-loaded.txt` and `files-settled.txt`.
   - **OpenObserve** (1) writes its memtables to files when asked with its flush
     request, (2) moves those files to storage when they are old enough, (3) merges
     the files of each hour, (4) deletes the files that a merge replaced. The hourly
     merge walks over the hours of a stream once, from its oldest hour, so it must
     not walk before the files are in storage: files that arrive later wait for a
     job that looks back at most 7 days, and the data is older than that. The
     harness holds the merge until step (2) is over, by its interval, and then lets
     it run with short pauses. Once all is merged, only the walk over the empty hours
     from the data to the present is left, which fresh data does not have; it is held
     for step 4. These settings are read at start, so there is a container for the
     load, one for (2), one for (3) and (4), one for step 4, and one with the default
     times that answers the queries.
     For a metric that is a plain number the walk begins at the hour in which the
     store first saw the metric, so with old data it meets none of the files. Fresh
     data has no such gap: there each hour is merged, and its files get the index
     that OpenObserve builds for metrics. To reach the same state its job for late
     data is let run over every hour of the data. That job runs only when the
     clock hour of the load is over, so the harness waits for that, with the store
     off.
     The helper stream with the times of the traces is born with the load as well. It
     is left as it is: its few files stay unmerged, no query here reads it, and its
     size is in `merge.txt`.
     The state after each step, from the store's own tables, is in `merge.txt`, and
     so are the files that lay on the disk when it was measured. The run waits until
     every stream was merged up to its last hour, no merge job is open and no replaced
     file is left, for at most an hour. If that is not reached, the store is measured
     unmerged and the table says so.
4. In every store: the data directory keeps its size and less than 0.25 s of CPU
   is used in each 5 s, for 60 s.

Then the disk is measured, the store is started again, and the queries are asked.

## Measured

- **Start work.** Neither the load nor the first query begins before a store has done
  what it does by itself after a start: OpenObserve says that it is ready while it still
  downloads its address databases (on an empty volume) or loads them. The rule is the
  same for all: less than 0.15 s of CPU in 3 s, and for OpenObserve the line of its log
  that says it is done.
- **Load time**: from the first request to the last acknowledgement, to the
  hundredth of a second. It is not an ingest rate, because the requests come one at a
  time and the client compresses them inside that time.
- **CPU** of the store, from its cgroup, for the load and for the settling. CPU that a
  store uses while it starts or stops and for its start work is in `phases.jsonl`
  (`start-*`) and in no row of the table.
- **Memory**: the process's own memory (`anon` of the cgroup's `memory.stat`), read
  each second from before the load until the store has settled; the row is the
  largest sample. The cgroup's own peak is a second row: it holds file cache and is
  bounded by the limit, so it says little about need. Kills for lack of memory are
  counted.
- **Disk**: allocated bytes of the data directory after step 4, with and without the
  write-ahead log, by directory in `disk.tsv`. It holds each store's own metadata.
  Left out are OpenObserve's downloaded address databases and its result cache, and
  GreptimeDB's own text logs. GreptimeDB keeps files of its write-ahead log for
  reuse: its purge threshold is 1 GiB, and 194 to 1549 MiB lay there. That is in the row
  with logs, so the row without them favours it.
- **Queries**: time in the client from sending the request to the last byte of the
  reply. The time that also holds the client's decoding and reduction is a second
  figure in `queries.jsonl` (`total_ms`). No store compresses its replies: the client
  does not offer it.
  - Every timed request is one that the store has not seen, where the question
    has that many: 50 trace ids, words or time ranges, or as many as the data has
    (services, models). The answer of each is checked in the run that is timed. A
    figure is the median, the least and the greatest; the table gives N for each row.
    A second form of a question (below) is asked at least five times and then for ten
    minutes at most.
  - A kind that is one request ("the newest logs") is repeated N times. OpenObserve
    answers a repeat from its result cache. Those kinds therefore have a second
    figure with that cache off for the request (`use_cache=false`), and so have its
    PromQL rows, whose cache also serves overlapping ranges. GreptimeDB
    keeps parts of an answer by condition: the rows of a scan (`range_result`) and the
    rows that an index or a filter selects (`index_result`, `prefilter_result`). Its own
    counters of hits are recorded for each kind and noted under the table.
  - "First" is the first request of the kind after the restart. The kinds come in the
    same order in every store. Before the first of them the store has only counted
    its rows and done its start work. The file cache of the virtual machine is not
    dropped.

## Queries

The exact text of every query of every store is written by each run to
`queries.txt`; the source is `tools/stores.go`. NightsWatchDB is asked over its HTTP
API and a second time in SQL (`*_sql`), GreptimeDB in SQL over the PostgreSQL
protocol, OpenObserve through its SQL search API.

Expected answers come from the request file (`tools/ref.go`), not from a store. They
follow this project's rules for a word, a phrase, a rate, a quantile and a page, and
the other stores are asked in SQL written to follow those rules.

For text the rules are those of the code (`crates/otlp/src/splitter.rs`,
`json_search_text` in `crates/payload/src/json.rs`, `crates/textindex`). A message
attribute that is a JSON array is searched element by element: each element is one
message. Any other value is one message, and so is an array whose elements are shorter
than 32 bytes on average. In a message that is valid JSON the escapes are decoded and
everything else stays, keys, quotes and colons included. A word is a run of letters,
digits and characters outside ASCII; whatever else stands between two words parts
them. A phrase is its words in a row in one message. **So in this database a phrase
may run from a JSON key into its value:** `"content starts"` finds the message
`{"role":"user","content":"starts now"}`. The regular expression that the other stores
are asked with allows the same.

| Kind | Question | Checked |
|---|---|---|
| `open_trace` | all spans of a trace; 50 traces, one of them the largest | span id, start and end (microseconds), name, service, token counts, the six message attributes (as parsed JSON) |
| `list_service` | newest 50 traces whose root span is of a service | trace ids in order |
| `list_error_model` | newest 50 traces with a failed span and a span of a model | trace ids in order |
| `tokens_by_model` | spans, input and output tokens by request model | every number |
| `search_word` | newest 50 spans whose message text has a word that is in about 5 % of the spans with text | span ids in order |
| `search_phrase` | the same for two words in a row in one message, in about 1 % | span ids in order |
| `search_id` | the same for the id of a tool call, in a few spans | span ids in order |
| `logs_newest`, `_service`, `_errors`, `_trace` | newest 100 records, of all, of a service, of severity error, of a trace | time (microseconds), service, body |
| `logs_word`, `_phrase`, `_id` | newest 100 records whose body has a word (in about 0.5 %), two words in a row (0.1 %), a record id (a few) | the same |
| `logs_page10` | the tenth page of 100 | the same |
| `metrics_list` | the metric names | names, after the Prometheus-style spelling is undone |
| `metrics_series` | series of the token histogram | operation, models, token type |
| `metrics_last` | sum over series of the latest memory point, 60 buckets of an hour | every bucket to 9 digits |
| `metrics_rate` | bytes a second by host of one region, the same buckets | every cell |
| `metrics_quantile` | 0.99 of call duration by model, the same buckets | every cell |
| `metrics_exemplars` | up to 100 exemplars of 5 minutes | each is an exemplar of the range, and there are min(100, all) |

Rows of a page that share a microsecond may come in any order, and those that share
the microsecond of the page's edge are counted only. A range is (from, to].

The words and phrases are drawn from the data by how often they occur (of spans, the
first 2,000 with text), before any store has seen it. Of the spans only words are
drawn that the text has both with and without an s at the end, so that no names of
people or projects get into the queries.

A second form of a question is in a row of its own and does not fail a run. The second
forms are asked after all the others, for the same words, traces and ranges, which a
store may by then hold in a cache:

| Row | What |
|---|---|
| `*_sql` (NightsWatchDB) | the question in SQL, the like of what the two other stores are asked. For metrics and for search these are the statements of the other stores in our schema |
| `search_*_matches_term` (GreptimeDB, default run) | its own word function without an index, on six columns joined with OR |
| `logs_word_regex`, `logs_phrase_regex` (OpenObserve) | a regular expression over every body, without its index |
| `metrics_last_range` (GreptimeDB) | its range SQL (`RANGE ... ALIGN`) |
| `metrics_*_promql` (both) | a PromQL range query over their Prometheus-compatible HTTP API |

Not expressible: `metrics_exemplars` in GreptimeDB (its OTLP mapping keeps no
exemplars).

A row of a store that refuses a request, or takes too long for its own limit, says "no
answer", and the notes give the store's message. Two limits of the SQL of NightsWatchDB
will show on the full set. It holds at most 64 MiB of one trace, and the largest trace
has 339 spans with 90 MB of text: the row `open_trace_sql` ends without an answer. A
statement takes at most 60 s, which is about what a scan of all message text needs by
the small runs: the rows `search_*_sql` may end so too. Its HTTP API, which the main
rows use, has neither limit in the way: it returned that trace, and it searches with
its word index.

## Where a store answers by its own rule

Such a query is checked against the answer by that rule, also computed from the
request file, and how often this is the answer by the rule of the other rows is
recorded and printed below the table.

- **Words.** Message attributes are JSON text. NightsWatchDB searches the decoded
  messages; a character outside ASCII is part of a word. The regular expression that
  the two others get for their scans follows both rules, escapes such as `\n`
  included. (In a text that is not JSON it takes a backslash for an escape too, where
  NightsWatchDB searches what was sent. No page of 50 of either size differs by that.)
  Their own functions see the JSON text as it was sent and end a word at
  every character that is not an ASCII letter or digit: `\nauth` is there the word
  `nauth`. OpenObserve's index keeps the parts of a word in camel case as well.
- **Phrases.** GreptimeDB's word function wants the exact text, one space between the
  two words, so it finds no phrase that runs from a key into its value. OpenObserve's
  `match_all` finds rows with both words anywhere; the regular expression then keeps
  those where they follow each other, a key and its value included. The phrases drawn
  are never found with another separator than one space in the first spans of the
  data. In later spans they may be, and a word of a phrase may be a key there.
  The expression reads an attribute as a whole, so it would also find a phrase that
  runs from the end of one message into the next. It is checked against the answers by
  our rule all the same, because the data cannot hold such a phrase: every message
  begins with the key `role` or `type`, and a phrase is drawn from words of five
  letters or more.
- **Times of metrics** are kept in milliseconds by GreptimeDB (its default) and in
  microseconds by OpenObserve. A point less than that after a whole minute falls into
  the bucket before it.
- **PromQL.** `sum(last_over_time(x[1m]))` is `metrics_last`. `rate(x[2m])` and
  `histogram_quantile` over it cannot be the same as our rate: they divide an increase by
  the time between the two points of the window and extend it to the window's edges,
  where our rule divides by the 60 s of the bucket; they do not extend a counter to
  before it was zero; and a series needs two points in the two minutes. The points come
  every 60 s give or take a few milliseconds, so the values differ by up to about
  0.02 %, and cells of a series that begins or pauses in the range can be missing.
  The limit at zero holds for each bucket of a histogram by itself. While a bucket has
  counted fewer calls before the window than in it, the buckets of one histogram are
  extended by different amounts, and the quantile can be quite another one: in the small
  set for 5 of 8,434 cells, all in the first minutes of a series, the largest 39.4 s
  where our rule gives 10.2 s.
- **Exemplars.** OpenObserve keeps an exemplar's own time and not its point's, so its
  range applies to that time. NightsWatchDB returns the first 100 by series,
  OpenObserve any 100.

## What a run records

Results of full runs go to `results/`, of small ones to `results-small/`, which git
ignores. `order.tsv` there lists every run with its start and end; `expected/` holds
the expected answers of each set, which the runs name by checksum. What of it is in the
repository is said above, under "The published results". A run is
`run<REP>/<store>/<set>/<RUN>/`:

| File | What |
|---|---|
| `versions.txt` | images, commit, Docker, machine, power source, host load before and after, flags and checksum of the data |
| `settings.txt`, `config-as-run.toml` | what the store was started with, for each container; GreptimeDB's configuration as it reports it |
| `phases.jsonl` | for each phase (`start-*` until the store is ready, `start-work-*` until it has come to rest): seconds, CPU, throttled periods and time, kills for lack of memory, bytes and requests written, peak with file cache, number of other containers, host load |
| `memory.tsv` | each second: own memory, file cache, kernel memory |
| `replay.json`, `sink-replay.json` | exact seconds, bytes, the client's CPU, refusals and messages |
| `load.json` | items, N, requests in flight, checksums, polls and seconds until the count was right, after the load and after the restart; seconds from start to ready |
| `files-*.txt`, `store-counters.txt`, `merge.txt`, `stats.json`, `streams.json`, `indexes.txt` | the state that is measured, by each store's own account |
| `disk.tsv`, `disk-later.tsv` | the data directory, two levels deep |
| `queries.jsonl`, `queries.txt`, `replies.jsonl.gz` | results by kind, query texts, and a line for every request: bytes, both times, what the store says of its own work (OpenObserve: files and bytes scanned, share from the result cache) |
| `plans.txt.gz` | the two other stores: the store's own plan with run-time figures (`EXPLAIN ANALYZE`, `TQL ANALYZE`) of the first request of each kind, asked again after all timing, so that parts of it may come from a cache |
| `store.log.gz`, `store-error-lines.txt` | the store's whole log, and its lines with "error" or "panic" |
| `FAILED` | the step at which the run failed. A run in which only a query got another answer, or none, keeps its load and disk rows |

The expected answers also count the cases that a small set may not hold (`cases`):
ties at a page edge, more exemplars than a reply holds, requests whose answer is
another one by a store's own rule, spans of the largest trace.

`summarize.py` refuses a table whose stores differ in size, items, N, requests in
flight, expected answers, request file or the generator's summary, and prints "Proof on
a small set, not results" over one that is not of full size.

## Fairness notes

1. **Search in log bodies.** All three have a text index on log bodies by default and
   are asked through it. The `_regex` rows show OpenObserve without it.
2. **Search in span text.** NightsWatchDB builds a word index over message text by
   default. The two others index no message column by default and scan it with a
   regular expression in the default run; the `indexed` run has their index. In our
   index and in that expression a phrase may run from a JSON key into its value (see
   "Queries").
   OpenObserve's function for a part of a text (`str_match_ignore_case`) also finds the
   word inside longer words, which is another question, and it was not timed here.
   GreptimeDB's own function without its index is in the rows `search_*_matches_term`; it
   takes longer than the expression.
   GreptimeDB's index serves conditions on one column, or on several joined with AND, but
   not joined with OR, so that run asks six searches joined with `UNION`. Its index was
   built after the load, so it is in the CPU row for load and settling and not in the
   load time; OpenObserve's is built as files are written.
3. **How rare a word is.** GreptimeDB's default text index is one Bloom filter for
   each 10,240 rows. It can only skip a block that does not hold the word at all, and
   a word that is in 0.5 % of the rows is in nearly every block. The searches for an
   id are the case that suits such an index. A span of the set `traces` holds about
   90 KB of text, so one filter covers most of a file there. Its documentation also
   offers finer filters (`granularity`) and another, larger index for selective
   searches (`backend = 'tantivy'`, asked through another function); neither was tried,
   and either could change its figures.
4. **Trace lists.** NightsWatchDB keeps a row for each trace, written with the part, and
   lists traces from it. The SQL that the harness sends to GreptimeDB and OpenObserve
   finds the traces among the spans. That is a difference of design, not of speed at the
   same work. A trace is opened by its id alone: no store is told its time.
   Each of the two has a trace interface of its own, and neither was used: GreptimeDB
   answers the Jaeger HTTP API under `/v1/jaeger`, and OpenObserve has `traces/latest`
   for a list and `traces/{trace_id}/details` for one trace. OpenObserve also keeps a
   stream with the times of each trace (`trace_time_index_default`, 5,150 records here,
   `merge.txt`), which no query here reads. By its source, its own list first searches the
   spans and then completes the traces of the page with the help of that stream, and its
   request for one trace first asks the stream for the time of the trace. So the rows
   `list_*` and `open_trace` of the two show SQL over spans and say nothing about those
   interfaces.
5. **Tenth page.** NightsWatchDB follows its cursor; the nine pages before it are read
   first and are not timed. The two others are asked for the rows older than the last
   row of the ninth page, the like of a cursor.
6. **Attributes.** GreptimeDB flattens span attributes into one column each and log
   and resource attributes into JSON columns; OpenObserve flattens everything into
   columns named with `_` for `.`, adds its own columns (cost, roles) and keeps span
   times in nanoseconds beside a microsecond `_timestamp`. On a tool span it also
   copies the call's arguments and result into the input and output message columns,
   which the sender did not set (`evidence/`); the check of `open_trace` leaves those
   two copies out. Scope and resource identity of metrics is partly dropped by both
   Prometheus-style models.
7. **What each store does at ingest that the others do not.** NightsWatchDB: a word
   index over message text and log bodies, a row for each trace. GreptimeDB: 16
   partitions by trace id, skipping indexes on `trace_id`, `parent_span_id` and
   `service_name`, no index on a text column of spans, two helper tables for traces, a
   text index on log bodies, and, because the harness asks for it, all resource
   attributes as labels of metrics.
   OpenObserve: by its defaults a secondary index on `trace_id`, `service_name` and
   `operation_name` and a Bloom filter on `trace_id` (see "Sources"; `merge.txt` shows the
   files of both), a text index on log bodies, a helper stream with the times of the
   traces, cost columns, usage records.
8. **Metric list.** Only NightsWatchDB applies the time range; the others list their
   tables or streams. The data covers the whole range.
9. **Query forms.** NightsWatchDB's API does counter and quantile work in the server;
   in SQL all three stores return partial sums and the client finishes the quantile. Its
   list and search replies are summaries; the SQL ones are ids. `open_trace` and the
   log queries return whole rows everywhere.
10. **Acknowledgement.** NightsWatchDB syncs its log before it acknowledges. The two
    others do not by default, so after a power loss they can lose what they
    acknowledged in the last seconds. The `sync` runs show the load with that sync.
11. **Where storage work falls.** NightsWatchDB writes and merges parts while it loads.
    The two others write files when a buffer is full, so on a small set most of that
    work comes after the load. The CPU row for load and settling covers it for all. For
    OpenObserve that work runs at the harness's shorter intervals (see "Settings"), sooner
    than it would by itself.
12. **Background traffic.** OpenObserve downloads address databases when it has none,
    and a model price list at each start. Nothing is timed before that is over (see
    "Measured", start work).
13. **Limits of the comparison.** One node, one laptop, arm64, one client, one request
    at a time. The generated text repeats its corpus, so it compresses well: 8.0 GB of
    requests take 84.7 to 911.2 MiB in the stores. Nothing here says anything about
    clusters, larger data or cost, nor about what the two others do that NightsWatchDB
    does not (clustering, PromQL, alerting, dashboards, users; release 0.1.0 has no
    access control at all, later trees have tokens with rights).

## Sources for the statements about the two other stores

What a store did in these runs is in its raw files: its settings (`config-as-run.toml`,
`settings.txt`), its indexes (`indexes.txt`, `streams.json`), its files (`files-*.txt`,
`merge.txt`) and its caches (`store-counters.txt`). The statements that rest on the
documentation or the source of a store are listed here with the passage. All pages were
read on 2026-12-30 and 31. The documentation of GreptimeDB is that for version 1.3; that of
OpenObserve has no versions, so its source is named at the tag of the release. What
"Done loading" says of metrics that are plain numbers is what the harness met with old
data; no page was found that says it.

| Statement | Source | Passage |
|---|---|---|
| 1.3.3 was the newest stable release of GreptimeDB | [release v1.3.3](https://github.com/GreptimeTeam/greptimedb/releases/tag/v1.3.3) | published 2026-12-18 and marked as the latest; the newer ones, 1.4.0 beta and nightly, are marked as pre-releases |
| 1.3.0 was the newest stable release of OpenObserve | [release v1.3.0](https://github.com/openobserve/openobserve/releases/tag/v1.3.0) | published 2026-12-23 and marked as the latest |
| GreptimeDB takes OTLP over HTTP | [OpenTelemetry Protocol (OTLP)](https://docs.greptime.com/user-guide/ingest-data/for-observability/opentelemetry/) | "an observability backend to consume OpenTelemetry Metrics natively via OTLP/HTTP protocol"; logs and traces have an "OTLP/HTTP API" too. No page on OTLP over gRPC was found |
| Two versions of its trace table | [Trace Data Modeling](https://docs.greptime.com/user-guide/traces/data-model/) | "Choose `greptime_trace_v2` for JSON2 attributes without adding a table column for every attribute key, or `greptime_trace_v1` for flattened attribute columns." |
| The header with that version is required | the OTLP page above; [`manager.rs`](https://github.com/GreptimeTeam/greptimedb/blob/v1.3.3/src/pipeline/src/manager.rs) | "`greptime_trace_v2` or `greptime_trace_v1` (required) - The pipeline name to process the traces"; without a name and a default the source ends in `PipelineMissingSnafu.fail()` |
| Its resource attributes of metrics | the OTLP page above; [`metrics.rs`](https://github.com/GreptimeTeam/greptimedb/blob/v1.3.3/src/servers/src/otlp/metrics.rs#L74) | "Only selected resource attributes are kept by default."; "Persist all resource attributes. Default to `false`."; the 19 names of `DEFAULT_PROMOTE_ATTRS` do not hold `host.name`. The narrower header, `x-greptime-otlp-metric-promote-resource-attrs`: "If not persisting all resource attributes, the attribute name list to be kept." |
| Its text index | [Data Index](https://docs.greptime.com/user-guide/manage-data/data-index/) | `backend`: "Default: `bloom`"; `granularity`: "The size of data chunks covered by each filter. A smaller granularity improves filtering but increases index size", "Default: `10240`"; Tantivy backend: "Best for: High-selectivity queries", "Higher storage overhead (close to original data size)", for "`matches()` queries" |
| It serves conditions joined with AND, not with OR | [`builder.rs`](https://github.com/GreptimeTeam/greptimedb/blob/v1.3.3/src/mito2/src/sst/index/fulltext_index/applier/builder.rs#L153) | `extract_requests` follows `Operator::And` and takes one column from each condition; every other operator is passed over |
| It listens on loopback by default, and on `0.0.0.0` in its Docker instructions | [GreptimeDB Deployment Configuration](https://docs.greptime.com/user-guide/deployments-administration/configuration/); [GreptimeDB Standalone](https://docs.greptime.com/getting-started/installation/greptimedb-standalone/) | `http.addr`: `127.0.0.1:4000`; the `docker run` command has `--http-addr 0.0.0.0:4000` and `--postgres-addr 0.0.0.0:4003` |
| Its telemetry is on by default | the configuration page above | "Whether to enable GreptimeDB telemetry. Enabled by default." |
| Its log is not synced for each write by default | `config-as-run.toml` of the default runs; [`standalone.example.toml`](https://github.com/GreptimeTeam/greptimedb/blob/v1.3.3/config/standalone.example.toml#L337) | `sync_write = false` in both; the second: "Whether to use sync write." |
| It sizes its caches from the limit | the configuration page above; [`resource.rs`](https://github.com/GreptimeTeam/greptimedb/blob/v1.3.3/src/common/stat/src/resource.rs) | `page_cache_size`: "If not set, it's default to 1/8 of OS memory."; the source takes the limit of the cgroup for that memory, and `config-as-run.toml` has 512 MiB |
| It sizes threads from the quota | the same two | `num_workers`: "Number of region workers (default: 1/2 of cpu cores)."; the source: "Get CPU limit from cgroups filesystem."; `config-as-run.toml` has `num_workers = 1` under a quota of 2 CPUs on 14 |
| Its own interface for traces | [Jaeger](https://docs.greptime.com/user-guide/query-data/jaeger/) | "GreptimeDB exposes the Jaeger HTTP APIs under the `/v1/jaeger` endpoint." |
| OpenObserve does not sync its log by default | [Environment Variables Reference](https://openobserve.ai/docs/administration/configuration/environment-variables/) | `ZO_WAL_FSYNC_DISABLED`, default `true`: "Skips the fsync call when a WAL file is synced, so data is flushed to the OS but not forced to disk." |
| No setting was found that syncs its log of metrics before the acknowledgement | [`metrics/ingest.rs`](https://github.com/openobserve/openobserve/blob/v1.3.0/src/core/src/metrics/ingest.rs#L582) | "for performance issue, we will flush all when the app shutdown", `let fsync = false;`. The code for logs and for traces reads the setting there |
| The defaults of its settings for merging, late data, old data and telemetry | the variables page above | the entries of the variables in "Settings" |
| Its hourly merge goes forward hour by hour, and the job for old data looks back a number of days | [`merge/job.rs`](https://github.com/openobserve/openobserve/blob/v1.3.0/src/compaction/src/merge/job.rs) | begins at `stream_created`, writes `job_end + 1` as the next offset, and waits when "the time is future"; the other job reads `old_data_max_days` |
| It downloads address databases and a list of model prices | the variables page above; [`config/mod.rs`](https://github.com/openobserve/openobserve/blob/v1.3.0/src/config/src/config/mod.rs#L2871) | "By default, MMDB files are downloaded automatically."; "uses DB pricing definitions and syncs from GitHub" |
| It sizes its buffers and caches from the limit | the variables page above; [`cgroup.rs`](https://github.com/openobserve/openobserve/blob/v1.3.0/src/config/src/utils/sysinfo/cgroup.rs) | `ZO_MEM_TABLE_MAX_SIZE`: "Default is 50 percent of total memory."; the source: "Get memory limit by cgroup or return the node memory size" |
| It sizes threads from the quota | the same source; [`config/mod.rs`](https://github.com/openobserve/openobserve/blob/v1.3.0/src/config/src/config/mod.rs#L4457) | "Get cpu limit by cgroup or return the node cpu cores"; `http_worker_num`, `grpc_runtime_worker_num` and `job_runtime_worker_num` take that number when they are not set |
| Its indexes on spans by default | [`config/mod.rs`](https://github.com/openobserve/openobserve/blob/v1.3.0/src/config/src/config/mod.rs#L336); the variables page above | `_DEFAULT_SQL_SECONDARY_INDEX_SEARCH_FIELDS` has `trace_id`, `service_name` and `operation_name`; `ZO_BLOOM_FILTER_ENABLED`, default `true`: "only enabled for trace_id field" |
| Its getting-started command sets the user, the password and the directory | [Getting Started with OpenObserve](https://openobserve.ai/docs/getting-started/) | `-e ZO_DATA_DIR="/data"`, `-e ZO_ROOT_USER_EMAIL="root@example.com"`, `-e ZO_ROOT_USER_PASSWORD="<YOUR_PASSWORD>"` |
| Its request for the latest traces | [Search Traces](https://openobserve.ai/docs/reference/api/traces/trace-search-api/) | "Retrieve traces within a specified time range.", `GET /api/{org_id}/{stream_name}/traces/latest` |
| What that request and the one for a trace read | [`list/mod.rs`](https://github.com/openobserve/openobserve/blob/v1.3.0/src/api/search/src/traces/list/mod.rs), [`details.rs`](https://github.com/openobserve/openobserve/blob/v1.3.0/src/api/search/src/traces/details.rs), [`config/mod.rs`](https://github.com/openobserve/openobserve/blob/v1.3.0/src/config/src/config/mod.rs#L2615) | `ZO_TRACE_LIST_TIME_INDEX_ENABLED`, default `true`: "Complete trace list summaries from the trace time index; off keeps the per-partition aggregates" |
| Its text functions | [Full-Text Search Functions in OpenObserve](https://openobserve.ai/docs/reference/sql-functions/full-text-search/) | `str_match_ignore_case`: "Filters logs where the specified field contains the string value."; `match_all`: "searching for the keyword across all fields that have the Index Type set to Full Text Search"; `str_match_ignore_case`: "Filters logs where the specified field contains the string value." |
| Its index keeps the parts of a word in camel case | [`o2_tokenizer.rs`](https://github.com/openobserve/openobserve/blob/v1.3.0/src/config/src/tantivy/tokenizer/o2_tokenizer.rs#L118) | `// Split "CamelCase" -> ["Camel", "Case"] and buffer them for later` |
| One arm64 build under two tags | [`buildspec-tag-arm64.yml`](https://github.com/openobserve/openobserve/blob/v1.3.0/deploy/build/buildspec-tag-arm64.yml) | tags the image `latest-arm64` as `$GIT_TAG-arm64-simd` as well |
| PromQL, dashboards, alerts and clusters | [its README](https://github.com/openobserve/openobserve/blob/v1.3.0/README.md) | "Logs, metrics, traces, RUM, dashboards, alerts, and incidents in one tool"; "metrics with SQL or PromQL"; "For clustered deployments, see the High Availability deployment guide" |
| Users | [Organizations](https://openobserve.ai/docs/user-guide/account-administration/identity-and-access-management/organizations/) of OpenObserve; [Static User Provider](https://docs.greptime.com/user-guide/deployments-administration/authentication/static/) of GreptimeDB | "Access in the open-source mode": "Any authenticated user can create new organizations"; "GreptimeDB supports username/password authentication with `static_user_provider`" |

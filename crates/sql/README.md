# nwdb-sql

Ad-hoc SQL over the stored data, read-only. The crate has three parts: a SQL
core on DataFusion 56 that sees storage only as tables returning Arrow
batches; a catalog that makes PostgreSQL clients (psql, CloudBeaver, Grafana)
work; and a PostgreSQL wire front end (`wire`) that serves the core over TCP.
The `tables` module implements the seven tables over the storage engine. It is
the only crate that uses the SQL library, and the server library does not link
it: the server binary composes it, behind the Cargo feature `sql` (on by
default). It adds 105,382,624 bytes to the release binary (115.1 MiB against
14.6 MiB) and 187 s to a clean release build (234 s against 47 s); `cargo build
--release --no-default-features -p nightswatchdb` builds the server without it.

## What this is, and how to try it

Start the server and connect with any PostgreSQL client. The endpoint is on
`127.0.0.1:4322` by default (`--pg-addr`, or `NWDB_PG_ADDR`; an empty value
turns it off). Any user and database name are accepted. A server without
credentials asks for no password:

```sh
psql -h 127.0.0.1 -p 4322 -U any -d nwdb -c 'select count(*) from spans'
```

A server with credentials asks for one, which is a token with the `read` right,
and a server with a certificate accepts encrypted connections only (see
[Passwords and TLS](#passwords-and-tls)):

```sh
PGPASSWORD="$(cat reader.token)" psql \
  "host=nwdb.example.com port=4322 user=any dbname=nwdb sslmode=verify-full sslrootcert=ca.crt" \
  -c 'select count(*) from spans'
```

Seven tables: `spans`, `traces`, `logs`, `metric_series`, `metric_points`,
`annotations`, `profile_samples`. In `psql`, `\dt` lists them and `\d spans` shows the columns.
DBeaver and CloudBeaver show the table tree and run statements, and Grafana's
PostgreSQL data source works. For example:

```sql
select trace_id, root_service, root_name, span_count, start_time
from traces order by start_time desc limit 20;

select service_name, count(*) as spans, avg(end_ns - start_ns) / 1e6 as mean_ms
from spans group by service_name order by spans desc;

select name, start_time from spans
where attr(attrs, 'gen_ai.request.model') = 'gpt-4o'
order by start_time desc limit 10;
```

What to know before pointing it at anything:

- **Whoever may use it can read everything stored and can load the server with
  statements**, and may be able to end the server process (see Memory and Known
  gaps). Without credentials that is everybody who can reach the address, which is
  on loopback by default; with them it is every holder of a `read` token. Give
  those to clients you trust.
- **Read-only.** No statement can write, create, copy or read a file (see
  Read-only).
- **Every statement is bounded**: memory, time, number running at once,
  structure, and the size of what one function call can build (see Limits,
  Statement text and depth, Bounded functions, Connection limits). A bound
  that is passed ends that statement with an error. Some things are not
  bounded, so one statement can still take a lot of memory or keep a slot
  for minutes (see What this does not bound, under Bounded functions, and Known
  gaps).
- **Answers can differ from the HTTP API** in a few places, for example in how
  retried spans are counted (see How SQL answers can differ from the HTTP API).
- **Limits and gaps** are in Limits and Known gaps below.

## Contents

- [Tables](#tables): conversion rules, what is read, the columns of each table,
  how answers differ from the HTTP API
- [Catalog and clients](#catalog-and-clients): what `psql`, DBeaver and Grafana
  see, and the recorded statements
- [Read-only](#read-only)
- [Wire protocol](#wire-protocol): supported messages, passwords and TLS,
  connection limits, memory, transactions
- [Engine API](#engine-api): the Rust API, statement text and depth, where
  statements run, bounded functions, limits, errors
- [The table interface](#the-table-interface): what a storage table
  implements, hints, execution
- [Known gaps](#known-gaps)

## Tables

`EngineSource::new(engine)` is the `Source` over the storage engine: the
server passes a clone of the `Engine` handle it holds. Its `statement()` takes
one engine snapshot and returns seven tables bound to it, so a join or a
sub-select over several tables sees one consistent state, whatever is
ingested or flushed meanwhile. `spans`, `traces`, `logs`, `metric_series`,
`metric_points`, `annotations` and `profile_samples` are the engine's seven scans; their code is in
`src/tables/`, one file for each table and `convert.rs` for the rules below.

### Conversion rules

One place applies them, to every table:

- **Ids** (`trace_id`, `span_id`, `parent_span_id`, `series_id`, `profile_id`,
  `stack_id`) are text of
  lower-case hex: 32 digits for a trace, a series, a profile or a stack, 16 for a span. NULL stays
  NULL.
- **Times.** Every stored `*_ns` time column stays a `bigint` of nanoseconds
  since the epoch under its stored name, and gets a twin of type
  `timestamptz` (nanosecond precision, UTC): `start_time` of `start_ns`,
  `end_time` of `end_ns`, `time` of `time_ns` (logs, points, annotations and profile samples),
  `profile_start` of `profile_start_ns` (only the twin is a column),
  `observed_time` of `observed_time_unix_nano`. The twin is NULL, not the
  epoch, for a stored value that is not above 0. OTLP uses 0 for "unset", and
  the epoch would put unset rows in 1970, where they would win every `min()`
  and fall in every early range. A stored value below 0 is a time the sender
  gave as an unsigned number above the largest `bigint` (the engine keeps the
  same 64 bits): the `bigint` column shows it as the negative number it is
  stored as, and the twin is NULL because the timestamp type cannot hold it.
  The two columns of a pair are the same instant for every row that has one;
  `time_ns` of a log is the sent time, or the observed time when none was sent.
- **Text columns** the engine stores as dictionaries (service, scope names,
  schema URLs, metric names and units, descriptions) are plain `text`.
- **Values in the engine's own encodings** are `text` of JSON, written by the
  renderer of `nwdb-otlp` that the HTTP API uses, so the text is what the API
  prints for the same stored value: `attrs`, `metadata` as an object of the
  attributes (keys in stored order, a key the sender repeated appears twice),
  `body` as one JSON value (`null` text for an empty value, SQL NULL for no
  body), `events` and `links` as arrays, `exemplars` as an array, `resource`
  and `scope` as objects of the attributes. Bytes are base64 text; a value
  that cannot be read is `{"$unparsed": "<base64>"}`. `resource` and `scope` are
  dictionary columns in the engine: each distinct value of a batch is rendered
  once, not once for each row.
- **Unsigned integers** become the next signed type that holds them:
  `smallint` for 8 bits, `bigint` for 32 and for 64 bits. A 64-bit value above
  the largest `bigint` is an error of class `Internal` that names the column
  (for example a histogram `count` of 2^63 or more); a statement that does not
  ask for the column does not meet it.
- **Lists of numbers** (histogram bounds and bucket counts, quantiles) stay
  lists: `double precision[]` and `bigint[]`. An empty list is `[]`, not NULL.
- **Column order:** ids first, then times, then the rest in the order of the
  engine's schema; `profile_samples` starts with the time of the sample and
  keeps each id with what it belongs to.
- **Errors.** An engine scan that was told to stop is `Cancelled`; state over
  `scan_state_bytes` is `ResourceLimit`; anything else is `Internal` with the
  engine's message.

### What is read

- **Time ranges are fast.** A comparison (`=`, `<`, `<=`, `>`, `>=`, `BETWEEN`)
  of a constant with `start_ns` or `start_time` (`spans`, `traces`), or with
  `time_ns` or `time` (`logs`, `metric_points`, `profile_samples`), becomes the range of the
  scan, inclusive at both ends: the engine skips parts and row groups outside
  it. The range is a hint, and SQL filters the rows again. The other time
  columns (`end_ns`, `observed_time`, `start_ns` of a point) are not hints.
- **`spans.trace_id = '<32 lower-case hex digits>'` is fast.** It is answered
  through the trace index, one lookup that reads only that trace, and gives the
  rows a scan gives for it. Any other text on the right (upper case, wrong
  length, not hex) matches no row, as it does in a scan, and nothing is read.
  The result of a lookup is held in memory, so it counts against
  `scan_state_bytes`. No other column of these tables is a key.
- **`profile_samples.service_name = '...'` and `sample_type = '...'`** let the
  scan skip the runs of a part that hold other services or types.
- **Frames are read only when asked for.** A statement that names none of
  `function` and the frame lists of `profile_samples` reads no frame, and one
  that does not name `stack_id` either reads no stack. The stacks and frames a
  scan holds count against `scan_state_bytes`.
- **Everything else scans everything:** a filter on any other column
  (`service_name = 'x'` outside `profile_samples`, `LIKE`, a function of a column, `OR`, `IN`), every
  filter on `metric_series`, and every filter on `annotations`. Annotations
  have no time hint on purpose: a newer record replaces or deletes an older
  one whatever its time, so skipping by time could bring a replaced annotation
  back. `LIMIT` stops the scan early: a `LIMIT 10` on a large table reads a
  few batches.
- **Only the needed columns are read.** The engine is asked for the columns
  the statement uses, each once (a twin and its nanosecond column share one),
  and `SELECT count(*)` asks for none. The large text of `attrs`, `events`,
  `links` and `body` is stored as shared pieces that are loaded only when one
  of those columns (or a filter on it, `attr(attrs, 'k')`) is used; `name`,
  `resource` and `scope` do not load any. A lookup by trace id reads whole
  spans, pieces included.

`EngineSource::stats()` returns the counters of the scans (rows and batches the
engine returned, scans, trace lookups, JSON values rendered, scans still alive,
scans that were stopped, and the engine columns last asked for by each table);
the tests use them to show what a statement read.

### Columns

#### spans

One row for each `(trace, span)`. A span stored twice (a sender that retried)
is one row: the copy that arrived first, as in the trace view of the API.

| column | type | source |
|---|---|---|
| `trace_id` | text | id of the trace |
| `span_id` | text | id of the span |
| `parent_span_id` | text | id of the parent, NULL for a root |
| `start_ns` | bigint | start, nanoseconds (time hint) |
| `start_time` | timestamptz | twin of `start_ns` (time hint) |
| `end_ns` | bigint | end, nanoseconds; 0 if unset |
| `end_time` | timestamptz | twin of `end_ns` |
| `name` | text | span name |
| `kind` | integer | OTLP span kind |
| `status_code` | integer | OTLP status code |
| `status_message` | text | status message |
| `trace_state` | text | W3C trace state |
| `flags` | bigint | span flags |
| `service_name` | text | `service.name` of the resource |
| `scope_name` | text | instrumentation scope name |
| `scope_version` | text | instrumentation scope version |
| `resource_schema_url` | text | schema URL of the resource |
| `scope_schema_url` | text | schema URL of the scope |
| `operation` | text | GenAI operation name |
| `provider` | text | GenAI provider |
| `request_model` | text | GenAI request model |
| `response_model` | text | GenAI response model |
| `input_tokens` | bigint | GenAI input tokens |
| `output_tokens` | bigint | GenAI output tokens |
| `conversation_id` | text | GenAI conversation |
| `session_id` | text | session |
| `user_id` | text | user |
| `agent_name` | text | GenAI agent |
| `tool_name` | text | GenAI tool |
| `error_type` | text | error type |
| `resource` | text | JSON: resource attributes |
| `scope` | text | JSON: scope attributes |
| `attrs` | text | JSON: span attributes |
| `events` | text | JSON: array of events |
| `links` | text | JSON: array of links |
| `dropped_attributes_count` | bigint | attributes the sender dropped |
| `dropped_events_count` | bigint | events the sender dropped |
| `dropped_links_count` | bigint | links the sender dropped |
| `arrival` | bigint | number of the log record the span arrived in |

#### traces

One summary row for each trace. It is the engine's summary of the trace, the
one the trace list shows, so it counts every stored copy of a span until the
parts are merged.

| column | type | source |
|---|---|---|
| `trace_id` | text | id of the trace |
| `start_ns` | bigint | earliest span start (time hint) |
| `start_time` | timestamptz | twin of `start_ns` (time hint) |
| `end_ns` | bigint | latest span end |
| `end_time` | timestamptz | twin of `end_ns` |
| `root_service` | text | service of the root span |
| `root_name` | text | name of the root span |
| `span_count` | bigint | number of spans, copies included |
| `error` | boolean | true if any span failed |
| `input_tokens` | bigint | sum over the spans, copies included |
| `output_tokens` | bigint | sum over the spans, copies included |
| `models` | text[] | sorted distinct request models |
| `session_id` | text | smallest session id of the spans |
| `user_id` | text | smallest user id of the spans |

#### logs

One row for each log record. Two equal records are two rows.

| column | type | source |
|---|---|---|
| `trace_id` | text | trace of the record, NULL if none |
| `span_id` | text | span of the record, NULL if none |
| `time_ns` | bigint | the time it is filed under (time hint) |
| `time` | timestamptz | twin of `time_ns` (time hint) |
| `time_unix_nano` | bigint | the time the sender gave, 0 if none |
| `observed_time_unix_nano` | bigint | the observed time, 0 if none |
| `observed_time` | timestamptz | twin of `observed_time_unix_nano` |
| `severity_number` | integer | OTLP severity number |
| `severity_text` | text | severity text |
| `body` | text | JSON: the body, NULL if none |
| `attrs` | text | JSON: record attributes |
| `dropped_attributes_count` | bigint | attributes the sender dropped |
| `flags` | bigint | log record flags |
| `event_name` | text | event name |
| `service_name` | text | `service.name` of the resource |
| `scope_name` | text | instrumentation scope name |
| `scope_version` | text | instrumentation scope version |
| `resource_schema_url` | text | schema URL of the resource |
| `scope_schema_url` | text | schema URL of the scope |
| `resource` | text | JSON: resource attributes |
| `scope` | text | JSON: scope attributes |
| `arrival` | bigint | number of the log record it arrived in |
| `seq` | bigint | position in that log record |

#### metric_series

One row for each series (a metric stream and a `series_id`) that has a point.
Join `metric_points` to it on `series_id`.

| column | type | source |
|---|---|---|
| `series_id` | text | id of the series |
| `name` | text | metric name |
| `kind` | smallint | field number of the OTLP data type (gauge 5, sum 7, histogram 9, exponential histogram 10, summary 11) |
| `temporality` | smallint | 0 for gauge and summary, 1 delta, 2 cumulative |
| `monotonic` | boolean | monotonic sum |
| `unit` | text | unit |
| `description` | text | description |
| `metadata` | text | JSON: metric metadata |
| `service_name` | text | `service.name` of the resource |
| `scope_name` | text | instrumentation scope name |
| `scope_version` | text | instrumentation scope version |
| `resource_schema_url` | text | schema URL of the resource |
| `scope_schema_url` | text | schema URL of the scope |
| `resource` | text | JSON: resource attributes |
| `scope` | text | JSON: scope attributes |
| `attrs` | text | JSON: attributes of the series |

#### metric_points

One row for each `(series, time)`. A point stored twice is one row, the copy
that arrived first. Points flagged "no recorded value" are rows.

| column | type | source |
|---|---|---|
| `series_id` | text | id of the series |
| `time_ns` | bigint | time of the point (time hint) |
| `time` | timestamptz | twin of `time_ns` (time hint) |
| `start_ns` | bigint | start of the interval, 0 if none |
| `start_time` | timestamptz | twin of `start_ns` |
| `flags` | bigint | data point flags; the lowest bit (value 1) is "no recorded value" |
| `int_value` | bigint | integer value |
| `double_value` | double precision | double value |
| `count` | bigint | histogram count |
| `sum` | double precision | histogram sum |
| `min` | double precision | histogram minimum |
| `max` | double precision | histogram maximum |
| `bounds` | double precision[] | explicit bucket bounds |
| `bucket_counts` | bigint[] | explicit bucket counts |
| `scale` | integer | exponential histogram scale |
| `zero_count` | bigint | exponential histogram zero count |
| `zero_threshold` | double precision | exponential histogram zero threshold |
| `positive_offset` | integer | offset of the positive buckets |
| `negative_offset` | integer | offset of the negative buckets |
| `positive_counts` | bigint[] | positive bucket counts |
| `negative_counts` | bigint[] | negative bucket counts |
| `quantiles` | double precision[] | summary quantiles |
| `quantile_values` | double precision[] | summary quantile values |
| `exemplars` | text | JSON: array of exemplars |

#### annotations

One row for each annotation shown: of the records with one identity (trace,
span or none, name, source) the newest, unless it is a delete.

| column | type | source |
|---|---|---|
| `trace_id` | text | id of the trace |
| `span_id` | text | id of the span, NULL for the trace as a whole |
| `time_ns` | bigint | time given by the writer |
| `time` | timestamptz | twin of `time_ns` |
| `name` | text | annotation name |
| `source` | text | who wrote it |
| `value` | double precision | score, NULL if none |
| `label` | text | label, NULL if none |
| `comment` | text | comment, NULL if none |
| `arrival` | bigint | number of the log record it arrived in |

#### profile_samples

One row for each sample of a profile. The frames of its stack are parallel
lists, leaf first: the same length in one row, empty for an empty stack. A
stack cut because it was too deep ends in a frame named `[truncated]`.

```sql
select function, sum(value) as self from profile_samples
where sample_type = 'cpu' group by function order by self desc limit 20;

select s.name, p.function, p.value from profile_samples p
join spans s on p.trace_id = s.trace_id and p.span_id = s.span_id;

select f, sum(value) from (select unnest(functions) as f, value
from profile_samples where sample_type = 'cpu') t group by f;
```

The last one counts a function once for each of its frames in a stack, so a
recursive function counts more than once. `unnest` belongs in the select list,
as above: `FROM profile_samples, unnest(functions) AS f` is refused.

**Batches.** Samples that share a stack each show its frames, so a statement
that reads one of the frame lists runs in batches of at most 256 rows, all the
way to the client, and not the usual 8,192. One row is never split: the floor
of a batch is one sample, with a stack of up to 1,024 frames, and 256 of the
deepest ones with every list are some tens of megabytes. `unnest` in the select
list repeats the other columns of a row for each of its frames: at most 256
output rows, or one input row, at a time, so up to 1,024 copies of a long value
such as `resource`. The form above, `unnest` in a subquery that selects only
what the outer statement groups, repeats nothing wide.

The name and version of the scope are stored and not exposed yet; `scope` holds
its attributes only.

| column | type | source |
|---|---|---|
| `time` | timestamptz | twin of `time_ns` (time hint) |
| `time_ns` | bigint | end of collection of the profile, nanoseconds (time hint) |
| `value` | bigint | value |
| `value_kind` | text | `additive` if values may be summed over time, else `unknown` |
| `sample_type` | text | sample type, such as `cpu` |
| `sample_unit` | text | unit of the value |
| `period_type` | text | period type |
| `period_unit` | text | period unit |
| `period` | bigint | period |
| `profile_id` | text | id of the profile, NULL if the sender gave none |
| `profile_start` | timestamptz | start of collection |
| `duration_ns` | bigint | length of collection |
| `service_name` | text | `service.name` of the resource |
| `resource` | text | JSON of the resource attributes |
| `scope` | text | JSON of the scope attributes |
| `attrs` | text | JSON of the sample attributes |
| `profile_attrs` | text | JSON of the profile attributes |
| `trace_id` | text | linked trace, NULL without a link |
| `span_id` | text | linked span, NULL without a link |
| `stack_id` | text | id of the stack |
| `timestamps` | bigint[] | times of the observations, nanoseconds |
| `values` | bigint[] | values of the observations |
| `function` | text | label of the leaf frame, NULL for an empty stack |
| `functions` | text[] | label of each frame: function name, else system name, else `<mapping file>+0x<address>`, else `[<frame type>]`, else `[unknown]` |
| `system_names` | text[] | system name, empty if none |
| `files` | text[] | source file, empty if none |
| `lines` | bigint[] | source line |
| `addresses` | text[] | normalised address as `0x` hex text (a kernel address does not fit a `bigint`), empty if none |
| `mapping_files` | text[] | file of the mapping, empty if none |
| `build_ids` | text[] | build id with its kind, `gnu:`, `go:` or `htlhash:`, empty if none |
| `frame_types` | text[] | frame type, empty if none |

### How SQL answers can differ from the HTTP API

- **Copies of a span.** `spans` shows one copy of a span that was stored
  twice, the trace view's rule. `traces.span_count` and the token sums, and
  the token totals of the API, count every copy until a merge: after a retry
  that crossed a flush, `SELECT count(*) FROM spans` says 1 and
  `SELECT span_count FROM traces` says 2 for the same trace.
- **Metric ranges and missing values.** The API's metric queries use `(from,
  to]` and skip points flagged "no recorded value"; SQL does neither unless the
  statement says so. To count as the API does, write
  `time_ns > :from AND time_ns <= :to AND flags % 2 = 0`.
- **No default range.** The API lists the last hour when it is given no range.
  SQL has none: `SELECT count(*) FROM logs` counts every record stored.
- **Ids are lower case.** `trace_id = 'ABCD...'` matches nothing, because the
  column holds lower-case text; write the id in lower case
  (`lower('ABCD...')`).
- **`attr()` does not fall back to the resource.** The API looks a key up in
  the point attributes and then in the resource attributes. `attr(attrs,
  'host')` on a series is NULL when only the resource has `host`; write
  `coalesce(attr(attrs, 'host'), attr(resource, 'host'))`.
- **`attr()` knows renamed names.** The key asked is looked up first, exactly.
  Only when the object has no such key, the other names the OpenTelemetry
  semantic conventions give for it (generated table of the `nwdb-semconv`
  crate) are tried: `attr(attrs, 'http.request.method')` also finds
  `http.method`, and the reverse. The rule has a direction: the new name finds
  its old names, and an old name finds the new one when the rename is two-way.
  A rename is one-way when its new name has two or more old names or the
  table's overrides say so (a specific old name and a generic new one):
  `attr(attrs, 'db.collection.name')` finds `db.cassandra.table`, but
  `attr(attrs, 'db.cassandra.table')` does not find `db.collection.name`, and
  two older names of one newer name do not find each other. Nothing
  stored is changed and values are never translated. The table is applied to
  any JSON object `attr` is given, including a log `body` that is a map.
  `attr_exact(json, key)` is the exact lookup alone.
  `canonical_attr(text)` and `canonical_metric(text)` give the current name of
  an attribute key or a metric name, or the text itself when the table does not
  know it (NULL gives NULL): `WHERE canonical_metric(name) =
  'db.client.connection.count'` matches streams stored under either name. The
  current name is the end of the chain of renames, and several earlier names can
  share one current name, so `GROUP BY canonical_metric(name)` puts the names of
  a chain together, and `GROUP BY canonical_attr(key)` puts keys together also
  across a one-way rename, where `attr` would not find one by the other
  (`db.cassandra.table` and `db.mongodb.collection` have the same current name,
  `db.collection.name`).
- **Text search.** `body LIKE '%error%'` scans every row and matches inside
  words (`terror`); the API's search uses the text index and matches whole
  words. A `LIKE` on a large table is slow where the API's search is not.
- **Unsigned times.** A time above the largest `bigint` is printed by the API as
  the unsigned number it was sent as; SQL shows the negative `bigint` the
  engine stores, and NULL in the twin.
- **Empty scope.** The API leaves out scope attributes when there are none;
  `scope` in SQL is `{}` for a scope with a name and no attributes, and NULL
  only when the row has no scope.

## Catalog and clients

Every statement gets a catalog generated from the tables of its
`Source::statement()`: database `nwdb`, schema `public`, `pg_catalog` (39
relations: namespace, class, attribute, type, database, settings, index,
constraint and the rest the clients join), `information_schema` (`tables`,
`columns`, `schemata`) and the functions clients call (`format_type`,
`pg_get_expr`, `quote_ident`, `current_setting`, `version`, `pg_typeof`,
`attr` and so on).
Types are PostgreSQL's: `information_schema.columns.data_type` and
`format_type` say `bigint`, `text`, `timestamp with time zone` (for an array
column `data_type` says `text[]`, where PostgreSQL says `ARRAY`; `udt_name` is
`_text` as in PostgreSQL). The rows of
`pg_type` are the rows of PostgreSQL 17.12 (taken from a real server, one table
in `functions.rs`) in the columns clients read: category, input, output,
receive and send functions, array type, alignment, storage, collation. A client
chooses number, date and array handling from them: DBeaver and CloudBeaver show
the seven tables' columns as text, numeric, date-time and boolean, show
timestamps with their zone and read `text[]`, `bigint[]` and `double
precision[]` as arrays. `pg_attribute` has the length, by-value, alignment,
storage and dimensions of its column's type. A table's oid
is 16385 plus its position in the source's list, a column's `attnum` is its
position plus one: stable while the source lists its tables in the same order.
The session time zone is UTC and timestamp columns carry the zone `UTC`, so
they print with an explicit offset.

Most `pg_catalog` tables are empty by design: this database has no triggers,
rules, policies, aggregates, tablespaces, event triggers, subscriptions,
extensions, foreign data wrappers or servers, conversions, languages, operator
classes or families, and no shared descriptions or role memberships. They
exist, with the column names and kinds of PostgreSQL 17 (`catalog/columns.rs`),
so that the folder of a database tool that reads one opens empty instead of
failing; so do `pg_proc` (no functions are listed), `pg_extension` and
`pg_roles` (one role, `nwdb`). `pg_policies` and `pg_available_extensions`,
which are views in PostgreSQL, are empty tables. The functions those folders
call exist and answer honestly: the sizes (`pg_total_relation_size`,
`pg_table_size`, `pg_indexes_size`, `pg_database_size`) are 0, the definitions
(`pg_get_ruledef`, `pg_get_triggerdef`, `pg_get_viewdef`, `pg_get_indexdef`,
`pg_get_functiondef`), `pg_tablespace_location` and `shobj_description` are
NULL, `pg_typeof` names the type the endpoint sends (`bigint` for an integer
literal, which PostgreSQL calls `integer`), and every type is visible.

`SERVER_VERSION` (17.12) is the one constant for the version the server
reports (`server_version`, `version()`, `server_version_num`); the wire
front end must send the same value at startup. `psql` chooses its catalog
queries by it.

Output is named like PostgreSQL: `?column?` for an unnamed constant or
operator, the function name for a function call (`count` for `count(*)`).
Helper columns a rewrite needs (an `ORDER BY` subquery moved into the select
list) are never shown; the unique suffix that keeps a duplicate name apart for
the library is not shown either, so `SELECT name, name` has two columns named
`name`.

### What the recorded statements are

`tests/corpus.json` holds 80 statements as three clients sent them to a real
PostgreSQL 17.12 or to this endpoint, with their parameters: psql 17.12 (29:
connect, `\l`, `\dn`, `\dt`, `\d`, `\d+`, `\dv`, `\df`, `\bind`, and later
`\dT`, `\du`, `\dx`, `\dn+`, `pg_typeof`), CloudBeaver 26.3 over the
PostgreSQL JDBC driver (44: connect, the table tree, columns, the data view,
and later the folders of the database and of a table: data types, functions,
aggregates, event triggers, subscriptions, extensions, tablespaces, foreign
data wrappers and servers, roles, operator classes and families, encodings,
languages, available extensions, triggers, rules, policies, sizes)
and Grafana OSS with its PostgreSQL data source (7: health check, version,
table and column lists, time series and table queries). The tests run all of
them and check the content: the six tables, the columns of `spans` with names,
order, types and nullability, what Grafana needs to list tables and columns,
the CloudBeaver tree. A client other than these three, or another version of
them, may send statements outside the corpus that fail until a rule is added.

How they are made to plan:

- `rewrite.rs` rewrites the parsed statement: schema-qualified function and
  type names, `OPERATOR(pg_catalog.~)`, `COLLATE`, `ARRAY(subquery)`, scalar
  functions used as tables, `ORDER BY` subqueries, duplicate output names,
  `'name'::regclass` (the oid of the table; an unknown name is an
  `UndefinedTable` error), correlated scalar subqueries. A rewrite that can
  change what a statement means (`COLLATE` dropped, `ARRAY(subquery)`, a
  scalar subquery made one row, a condition hoisted out of a subquery, an
  `ORDER BY` subquery moved into the select list) runs only when every table
  the statement reads is a catalog table (`pg_catalog.*`, `information_schema.*`,
  decided on the parsed statement, sub-selects, CTEs and joins included). A
  statement that reads a storage table or no table gets only the rewrites that
  keep its meaning; what the library cannot plan of it is the library's own
  error. Of the catalog statements, `ARRAY(subquery)` is rewritten only
  without `LIMIT` and its element order is not kept, and a correlated
  `count` is not hoisted.
- `canned.rs` replaces the seven `psql` statements the library cannot plan
  (items 6, 7, 9, 13, 14, 15 and 17 of the corpus: the `\d` and `\d+` queries
  for policies, publications, column collations and table options). They are
  tied to `psql` 17 and matched on the tokens of the statement (words in any
  case, white space ignored), so a key inside a string literal or a comment
  matches nothing. Text that matches no key is returned byte for byte; a match
  changes only the text of the key.

## Read-only

A statement can only read the tables of the source and the catalog. It is
enforced in layers, and the plain `SessionContext::sql` of the library (which
accepts `CREATE TABLE`) is never called:

1. The parsed statement is sorted before planning: `INSERT`, `UPDATE`,
   `DELETE`, `MERGE`, `TRUNCATE`, `CREATE ...`, `ALTER`, `DROP`, `COPY`,
   `CREATE EXTERNAL TABLE`, `SET datafusion.*` are `ReadOnly` (`COPY` in
   either direction, `\copy` of `psql` included, is refused before parsing,
   because the parser would report it as a syntax error); more than one
   statement is `FeatureNotSupported`; a table name that is a string
   literal or contains `/`, and table functions that read files (`read_*`,
   `*parquet*`, `*_cache`) are `FeatureNotSupported`.
2. Every plan is checked with the library's `SQLOptions` (no DDL, no DML, no
   COPY, no statements) before it is run, also inside `EXPLAIN` and
   `EXPLAIN ANALYZE`; a violation is `ReadOnly`.
3. The session has no disk manager and does not enable URL tables, and the
   file formats the library compiles in are unreachable from SQL.

The tests refuse each of: the DDL and DML forms, `COPY` to a path, `CREATE
EXTERNAL TABLE` over files, `SET` of engine options, file paths and URLs as
table names, the file-reading table functions, `EXPLAIN ANALYZE` of a
forbidden statement and several statements in one text. They also check that
nothing was scanned and no file was written. The generators `generate_series`
and `range` stay available: as table functions they stream, and an endless one
is stopped by the deadline; as functions that return a list they are capped
(see Bounded functions).

## Wire protocol

`wire::serve(listener, WireConfig, stop)` accepts PostgreSQL protocol 3.0
connections on a listener the caller binds, and returns once `stop` resolves
and every connection is down. `WireConfig::new(sql)` has the defaults below; its
field `access` holds the credentials and the certificate (crate `nwdb-access`),
and by default there are none.
The messages are `pgwire` 0.43's (message types only); the connection loop is
this crate's. No type of the SQL library is in the public API.

### Supported

- Start-up: `GSSENCRequest` gets the single byte `N`, and so does `SSLRequest`
  on a server without a certificate; with one it gets `S` and the TLS handshake
  follows. Any user and database are accepted, with a password if the server has
  credentials (see Passwords and TLS). The server sends
  `server_version` (`SERVER_VERSION`), `client_encoding` UTF8, `DateStyle`
  `ISO, MDY`, `TimeZone` UTC, `integer_datetimes` on,
  `standard_conforming_strings` on, `server_encoding` UTF8 and
  `application_name` as the client sent it, then a process id and a secret key
  from a random source.
- Simple protocol: the text (UTF-8 only: other bytes are refused with 22021,
  as is the text of a `Parse`) is split into statements by the SQL parser (a
  `;` in a literal, a name or a comment does not split). They run in order and an
  error stops the rest. Empty or comment-only text gives
  `EmptyQueryResponse`. `SET`, `RESET`, `DISCARD`, `BEGIN`, `START
  TRANSACTION`, `COMMIT`, `END`, `ROLLBACK` and `ABORT` are answered with
  their command tags.
- Extended protocol: `Parse` (named or unnamed, parameter oids given or not),
  `Bind` (text or binary parameters, one format code or one per parameter;
  result format codes for all columns or one per column), `Describe` of a
  statement or a portal (control statements describe as `NoData`), `Execute`
  with a row limit (`PortalSuspended`, and `Execute` again continues), `Close`,
  `Flush`, `Sync`. After an error everything is skipped until `Sync`.
- `CancelRequest` on a new connection, with the process id and key of the
  session. It ends the statement of that session in any phase (cutting the
  text, planning, waiting for a slot, streaming, and while the server waits to
  write to a client that reads slowly) with SQLSTATE 57014, and the session
  goes on. In the last phase the rows already encoded are written out first
  (within the statement's deadline), so the error follows whole messages. A
  wrong pid or key does nothing, and gets no reply. A cancel with no statement
  running does nothing. A client that disconnects while a statement runs
  stops it: the scans see their stop flag. The server keeps reading while a
  statement runs (into the input buffer, which holds at most the message limit
  and a few KiB), so the close is seen also when the client sent more bytes
  before it, a `Terminate` for one. A client that has sent more than that
  buffer holds and then closes is not seen until the statement asks for more
  input. A `CancelRequest` is accepted without a password, and with and without
  TLS also on a server with a certificate: the key is its proof, and it carries no
  data.
- Types, in text and in binary: `bool`, `int2`, `int4`, `int8`, `float4`,
  `float8`, `text` and `varchar`, `timestamptz` and `timestamp` (microseconds;
  a parameter declared with either type carries 0001-01-01 to 9999-12-31 in
  text and in binary; compared with a time column of the tables, which holds
  nanoseconds, a value before 1677-09-21 or after 2262-04-11 becomes the
  earliest or the latest nanosecond, before or after every stored time, and
  a value that is not a timestamp is a data error, 22000; a timestamp text
  in a literal or a cast, such as `'9999-12-31'::timestamptz`, outside
  1677-09-21 to 2262-04-11 is refused with 22008 and is not saturated), `oid`,
  `int8[]`, `float8[]`, `text[]`. The Arrow Null type is sent as `text` with
  NULL in every row. Any other type is sent as text, in text format only; a
  binary result format for it is refused at `Bind` with 0A000, as is a binary
  parameter of such a type. The oid in `RowDescription` always matches what is
  written. The columns sent are exactly `Prepared::schema()`; a parameter's
  oid is the one declared, else the planner's type.

Decisions: a timestamp prints as `YYYY-MM-DD HH:MM:SS.ffffff+00`; one outside
0001-01-01 to 9999-12-31 is error 22008 for that statement (the value is never
wrapped or clipped). Floats print as the shortest text that reads back, in
scientific form below 1e-4 and from 1e15, with `NaN`, `Infinity` and
`-Infinity`. A text value that holds a NUL byte is error 22021 (PostgreSQL text
cannot hold one); a text parameter with a NUL or invalid UTF-8 is 22021 at
`Bind`, and the text of a `Query` or `Parse` that is not UTF-8 is 22021 when
the message is read. An array parameter has one dimension.

### Passwords and TLS

With credentials the server asks for a password in clear text, after the
start-up packet and before it uses a parameter or takes a session. The
password is a token with the `read` right. The user name is not used and may be
anything. Under TLS nobody else on the network sees the password; without a
certificate everybody there can read it.

- The credentials and the certificate are those of the whole server, and it
  reads their files again while it runs (see the server README, "Changing tokens
  and certificates").
- With a certificate a connection has to ask for TLS (`SSLRequest`). One that
  does not is refused before the password. Direct TLS, which `libpq` 17 has as
  `sslnegotiation=direct`, is not supported: the handshake fails and `psql` prints
  `SSL error: wrong version number`. The default, `sslnegotiation=postgres`,
  works.
- `sslmode=verify-full` with `sslrootcert` is the setting that checks whom the
  client talks to. `sslmode=require` encrypts and checks nothing.
- A password ends at its first zero byte, and the message that carries it has at
  most 10,000 bytes. The front end overwrites the token in its buffer after the
  check and keeps only a hash of it. The TLS library keeps the bytes in a buffer
  of its own until a later message overwrites them.

A refusal is a `FATAL` message, and the connection ends:

| Situation | SQLSTATE | Message |
|---|---|---|
| A certificate is set and the client does not use TLS | 28000 | `this server accepts encrypted connections only: use sslmode=verify-full with its certificate authority, or at least sslmode=require` |
| A password that is not a valid token, an empty one included | 28P01 | `password authentication failed: the password is a token with the read right, the user name is not used` |
| A valid token without the `read` right | 42501 | `the credential does not have the read right` |
| The token of an open session was removed | 28P01 | `the credential of this session is no longer valid` |
| Bytes sent in clear behind the `SSLRequest` | 08P01 | `unexpected data after the SSL request` |
| A second `SSLRequest` inside TLS | 08P01 | `the connection is encrypted already` |

`psql` without a password says `no password supplied` itself, and `certificate
verify failed` when the certificate is not from its authority.

**A token that was removed** ends its sessions, once the server has read the
file again (every 30 s). A file that is emptied or deleted removes no token (see
the server README, "A token that was removed"). The token is checked before each
statement, before any of its text is looked at, and every 30 s (`recheck`) while the session waits for
its client or writes an answer; closing takes up to about 2 s more. A statement
that is running is not cut: its rows go on to their end or to the statement's
deadline of 60 s. There are two exceptions. The session of a client that took
nothing between two checks ends at the second one, and over TLS a client that
reads very slowly can count as such a one, because the TLS library takes the bytes
at once. And planning has no time limit of its own, so a session that is planning
stays until that is done.

### Connection limits

| Limit | Default | At the limit |
|---|---|---|
| `max_connections` | 64 sessions | a client that sends its start-up packet when all are in use gets FATAL 53300 and is closed. Sockets that have not finished start-up hold no session; at most `2 * max_connections + 16` of them (144) are open, those that are being refused included. When a newer one arrives, the oldest of them that has sent nothing is closed (without a message), or the oldest of all when every one has sent something, so a flood of silent sockets cannot close a client in the middle of its start-up. A flood of sockets that each send a byte, or one that is fast enough, still closes a new client before its start-up is read |
| `max_message_bytes` | 4 MiB | a message whose declared length is over it closes the connection with FATAL 08P01, before any of it is read or allocated; a start-up packet is also capped at 10,000 bytes |
| `max_statement_bytes` | 256 KiB | the text of a `Query` or `Parse` message over it is refused with 54000 (the session goes on; after a `Parse` the messages up to `Sync` are skipped), before the text is decoded, tokenized or copied |
| `max_stored_bytes` | 64 MiB for the whole server | each connection has an equal share, `max_stored_bytes / max_connections` (1 MiB at the defaults), that no other connection can take. Its prepared statements and bound portals are charged to it: a statement its name, its text, 2 KiB and 128 bytes per result column and parameter (an empty statement too); a portal its name, 2 KiB, and 128 bytes and the length of each parameter value. A `Parse` or `Bind` that does not fit fails with 53200. The charge goes back on `Close`, when a statement or portal is replaced and when the connection ends |
| names | 255 bytes | a `Parse` or `Bind` that names a statement or portal with a longer name fails with 42622 |
| parameter values | `max_statement_bytes` each | a `Bind` with a longer value fails with 54000: a value is converted at a multiple of its size, as a text is parsed |
| result columns | 1,664 per statement | a statement with more fails at `Parse` with 54011 (the count in a RowDescription is 16 bits) |
| parameters | 65,535 per statement | a statement that uses a parameter number over it fails at `Parse` with 54001 |
| statement size | 512 levels, 64 relations, weight 600,000, 100 set operations, 64 wildcards in a select list, a plan of 70,000 nodes (CTE references expanded) | 54001 (see Statement text and depth) |
| `startup_timeout` | 10 s | a client that has not finished start-up is closed; the TLS handshake, the password and the parameters share this time |
| `recheck` | 30 s | the time between two looks at the token of an open session (see Passwords and TLS); only with credentials |
| `drain` | 5 s | after `stop`: no new connections, running statements are cancelled and connections told (57P01); what is still open after the drain is dropped |
| statements per connection | 256 named, plus the unnamed one | `Parse` fails with 53400 |
| portals per connection | 128 named, plus the unnamed one | `Bind` fails with 53400 |
| suspended portals | 1 holds a running stream | `Execute` with a row limit on a second portal while one is suspended fails with 53400; close or finish the first |

The engine's limits apply as they do to any caller: memory 53200, statement
slots 53400, deadline 57014 with PostgreSQL's statement-timeout message,
cancel 57014 with its own message, errors in computing a value 22000, a time
outside the nanosecond range 22008 (`DatetimeOverflow`),
internal errors XX000. Messages are the
first line of the engine's message with anything that looks like a file path
replaced. Non-protocol bytes (an HTTP request, for one) close the connection.
End of input from the client, also a half-close, is a disconnect. TCP
keepalive is on for every accepted socket (first probe after 60 s of silence,
then every 10 s), so the system ends a connection whose peer vanished without
closing. There is no idle timeout: a session whose peer is alive and silent
stays until the peer closes or the server stops.

### Memory

Results are not collected. A connection holds: the message being read (at most
`max_message_bytes`, plus up to 8 KiB of the next message; the buffer grows by
doubling only as bytes arrive and never past that, so a large declared length
reserves nothing, and its capacity is given back once a large message is
consumed); output of at most 32 KiB plus one row, which is written to the
socket before more rows are taken; one batch of the result being encoded; and
its statements and portals (charged to its share of `max_stored_bytes`). The scans
behind a statement keep what the engine documents (two batches each, plus the
one being built). So a result of any size streams in a fixed amount of memory,
as fast as the client reads. With TLS a connection also holds the buffers of the
TLS library: about 64 KiB of encrypted output, about 16 KiB of decrypted input
and the record that is arriving. The table below does not have them.

A client that stops reading blocks the socket write, so the server takes no
more rows. While the write is blocked the statement's deadline still runs:
when it passes, the slot is freed and the connection is closed without a
message (part of a message may be on the wire). The deadline of a suspended
portal is watched while the connection reads and writes too: when it passes
the portal's statement is dropped, whether or not the client ever reads
again (a later `Execute` of it fails with 57014), and its slot is free once
its driver has ended, at the next batch any of its operators asks for (see
Where statements run). A cancel while the
write is blocked ends the statement and keeps the session (see CancelRequest).
Rows already encoded are sent when no further batch is ready, so a slow table's
first rows arrive without waiting for a full buffer.

Parsing is the other cost. The text of a statement is read into a message
(at most `max_statement_bytes`), copied once or twice (the decoded text, the
text given to a planning thread), then tokenized, parsed, rewritten and
planned on one of the 4 planning threads. Measured at the peak, for the
densest text there is (a token per byte, `v in (1,1,1,...)`), 262,122 bytes
cost 68 MB over the process (260 bytes per byte of text); text with longer
tokens costs less per byte. A stored statement keeps its text once (4
statements of 131,098 bytes held 900,465 bytes, 1.7 times their text, the
connection's read buffer included) and no tree. A parameter value is at most
`max_statement_bytes`; converting the densest one, a `text[]` of 131,071
one-letter elements (262,143 bytes), cost 786,514 bytes at the peak, 3 times
its size.

Worst case at the defaults, in bytes:

    connections            max_connections * (max_message_bytes + 8 KiB + 32 KiB + one batch)
                           = 64 * about 4.1 MiB                         = about 262 MiB
    parsing and planning   4 threads * 260 * max_statement_bytes
                           = 4 * 260 * 256 KiB                          = about 260 MiB
    stored statements      max_stored_bytes, names included             = 64 MiB
    running statements     max_statements * (memory_bytes + scan_state_bytes
                           + driver stack, at most 64 MiB, touched only as deep
                           as the statement recurses
                           + parsing and planning the text again, 260 *
                           max_statement_bytes
                           + converting the parameters of its Bind, which
                           hold at most max_message_bytes together, about 3
                           times their size at the peak)
                           = 8 * (256 + 64 + 64 + 65 + 12) MiB          = about 3.6 GiB
    outside the pool       one value of at most 16 MiB for each call of a
                           capped function in progress (calls side by side
                           add up), the batches of the scan channels (two for
                           each of at most 8 scans per statement) and of the
                           channel to the caller (two), the batch being
                           encoded and one row of it

The first two lines are the cost of the front end, and move with the limits
they name. The last line has no fixed bound: a batch is up to 8,192 rows, and
a constant is copied into every row of it. Measured in a debug build, each
statement on a server in a child process limited to 7 GiB of address space
(standing for a machine of 8 GB), alone and eight at once:

| statement | alone | eight at once |
|---|---|---|
| `select repeat('x', 16000000) from generate_series(1, 8192)` | `XX000` in 0.3 s (the library panics before it builds an array over 2 GiB of text, and the panic ends the statement), peak 191 MB | the same for all eight, peak 0.8 GB |
| the same value through a cross join | the same, peak 223 MB | the same, peak 1.1 GB |
| a 200 KiB literal over 100,000 rows | answered, 19.5 GB sent in 3.5 s, peak 3.0 GB | some answered, the others `XX000` when an allocation failed, peak 4.9 GB; the process lived |
| the same literal in 1,000 columns | rows of 200 MB each, 787 sent in 30 s, peak 5.4 GB | the process ended with SIGABRT |

Where an allocation of the library's buffers fails, the statement ends with
`XX000` and the process lives; where an allocation of a standard collection
fails, the process aborts, and where the machine commits memory it cannot
hold, the system ends the process.

### Transactions

The database is read-only, so a transaction changes nothing but what is
reported. `BEGIN` and `START TRANSACTION` make `ReadyForQuery` say `T`;
`COMMIT`, `END`, `ROLLBACK` and `ABORT` make it say `I`. An error inside a
transaction makes it say `E`; until the transaction ends, every statement but
`COMMIT`, `END`, `ROLLBACK` and `ABORT` fails with 25P02 (as PostgreSQL does),
and `COMMIT` of such a transaction answers `ROLLBACK`. `BEGIN` inside a
transaction and `COMMIT` or `ROLLBACK` outside one send a warning notice and
the usual tag. Each statement still reads one consistent state of its own: a
transaction does not hold a snapshot between statements.

### Not there

TLS without an `SSLRequest` (`sslnegotiation=direct`), client certificates,
SCRAM (the password is asked for in clear text), users and rights for one table
(a token that may read reads all of them), `COPY`, writes of any kind, `LISTEN`
and `NOTIFY`, and multi-dimensional array parameters. On a server without a
certificate `sslmode=require` is refused by the client after the `N`.

## Engine API

This part is for code that embeds the SQL core. It is also where the limits
that every statement meets are defined.

```rust
let sql = Sql::new(source, Limits::default());
let prepared = sql.prepare("SELECT service_name, count(*) FROM spans GROUP BY 1", &[]).await?;
prepared.schema();                                  // result columns, before running
let mut rows = prepared.execute(&[], Cancel::new()).await?;
while let Some(batch) = rows.next().await { /* RecordBatch or SqlError */ }
```

`Sql::new(source, limits)`, cheap to clone. `prepare(sql, parameter_hints)`
parses and plans without running and gives a `Prepared`: `kind()`, `schema()`
(result columns named as PostgreSQL names them, empty for control
statements), `parameter_types()` (the planner's type for each `$n`; a hint
only fills a placeholder the planner cannot type; text if neither knows).
`execute(parameters, cancel)` takes text parameters (`None` is NULL), converts
them to the planned types and returns a `RowStream` of `RecordBatch`. Every
execution parses and plans again in a fresh session of its own (about 30
microseconds of planning in a release build), so nothing leaks from one
statement to the next, and a `Prepared` keeps only the text of the statement,
its result columns and its parameter types, not the syntax tree (which costs
about 260 times the text).

### Statement text and depth

Everything that touches the text of a statement or its syntax tree runs on
threads the engine owns, not on the caller's runtime. `prepare` and the
cutting of a text into statements run as jobs on the planning threads: a job
runs on a thread with a stack of 256 MiB (only the part a job reaches is ever
touched), whatever stack the caller's runtime has, and at most 4 jobs run at
once over all clones of one `Sql`. A job that cannot start within
`STATEMENT_WAIT` fails with `ResourceLimit` ("too many statements are being
planned"). The caller only waits for the result: a caller that stops waiting
(a cancel, a disconnect) leaves the job to finish on its thread, which drops
what it produced. `execute` does not use these threads: it parses, rewrites,
plans, optimizes, builds the physical plan, runs it and drops all of it on
the statement's driver (see Where statements run), whose stack is 64 MiB.
What a `Prepared`, an error and a wire message hold is flat (text, a schema,
types, strings) except the types of the result columns and parameters, which
can nest. They nest at most 32 levels, checked before any formatter, encoder
or description is built from them (see the bounds below), so what is
cloned, displayed or dropped on the caller's runtime or on a connection's task
recurses at most 32 levels: `Describe` and `Bind` read the stored schema and
types.

Parsing, our rewrite, cloning, displaying and dropping the tree, planning,
optimizing and running the plan all recurse once per level of nesting, and
planning and optimizing take time that grows with the statement once every
reference to a CTE is expanded (a CTE read twice is in the plan twice). A
statement over a bound below fails with `TooComplex` (54001). It is measured
three times:

- On its tokens, before it is parsed, with no recursion: the tokens that can
  open a level (operators, keywords, brackets: anything but names, literals
  and separators) number at most 20,000, which bounds how deep the parser's
  tree can be, and so how deep dropping it recurses; `UNION`, `INTERSECT` and
  `EXCEPT` appear at most 100 times; `EXPLAIN` at most twice (the parser
  recurses once for each, with no limit of its own); a run of `[]` (the
  dimensions of an array type, or empty subscripts) is at most 32 long.
- On its tree, after it is parsed and before anything else walks it, as the
  plan will have it, every reference to a CTE expanded:
  - it nests at most 512 levels: a query, an expression (a chain of `a + b +
    c` nests one level per operator), a table of a FROM clause (a
    parenthesised join one more per join) and the set operations of a query
    open one level each, and a reference to a CTE adds the levels of the CTE;
  - it has at most 64 relations: a table, a table function, a sub-select
    anywhere (FROM, the select list, WHERE, HAVING, ORDER BY, IN, EXISTS, the
    arms of a set operation) and a CTE definition count one each, and a
    reference to a CTE counts one plus the relations of the CTE;
  - it weighs at most 600,000: each node of an expression, query or table
    counts once for each level it is nested in (a chain of `n` operators
    weighs about `n * n`), and a reference to a CTE adds the weight of the
    CTE. What the optimizer works on more than once counts that many times:
    the operand of `BETWEEN` twice (it becomes `x >= a AND x <= b`), the
    operand of an IN list of up to 3 items once per item (it becomes
    `x = a OR ...`), and what is inside a sub-select in an expression twice
    for each such sub-select around it (measured: each level of nesting
    takes 1.8 to 1.9 times the time of the one inside it);
  - a select list has at most 64 wildcards (`*`, `t.*`): the planner expands
    each to every column it names before it refuses a repeated column.

  This is one walk of the tree. A CTE is measured once, when its body has
  been walked, and its cost is added at each reference with saturating
  arithmetic, so a chain of 40 CTEs that each read the one before twice
  (2^40 reads) is measured in one walk of its text. The walk recurses once
  per level of the tree and stops at the first level over 512, so it
  recurses at most that deep whatever the tree is; what it does not count as
  a level is bounded by the parser's recursion limit (brackets, `ARRAY<...>`),
  by the run of `[]` above (the parser reads the `[]` of a type in a loop
  that its limit does not see) or by the tokens (a chain of set operations).
- On its logical plan, after it is planned and before it is optimized: at
  most 70,000 nodes (plan nodes and the nodes of their expressions,
  sub-queries included, a part used twice counted twice; an IN list of
  65,536 items fits), at most 1,000 levels and a weight of at most 600,000
  (as above). This sees what the planner adds that the text does not show.
  The count stops at the first limit passed, so it costs at most the
  limits, and recurses through the library's guarded recursion, which grows
  the stack on the heap.

Besides these:

- the statement reads at most 8 storage tables at once (each read is a scan with
  a thread and a state of its own): counted in the plan, subqueries and
  repeated uses of a table included, catalog tables (in memory) not;
- a parameter number is at most 65,535 (checked before anything is sized by
  it);
- a type nests at most 32 levels (each list, struct, map, union, dictionary
  and run-end-encoded type is a level): the casts of the logical plan are
  checked with its count, and the type of every result column and every
  parameter before anything is built from it (`TooComplex`);
- a GROUP BY makes at most 4,096 grouping sets, counted on the parsed
  statement with saturating arithmetic before anything is planned, in every
  sub-select and CTE: a CUBE of `n` columns makes 2^n, a ROLLUP of `n` makes
  `n + 1`, GROUPING SETS the sum of its sets (a CUBE or ROLLUP inside one
  expanded), and the items of one GROUP BY multiply (`TooComplex`). `WITH
  ROLLUP` and `WITH CUBE` are syntax errors in this dialect. Planning 4,096
  sets takes under 0.1 s; running them is 4,096 aggregates (see Known gaps).

The parser has a recursion limit of its own (50 levels of brackets, function
calls, sub-selects, unary operators); where it reports it, it is `TooComplex`
too, and in a few places it backtracks over it and reports a syntax error.

How the numbers were measured: `shapes::how_large_each_shape_grows` (an
ignored test) sends each shape through the wire protocol to a server in a
child process with these bounds lifted, in a debug build (planning threads
of 256 MiB, drivers of 64 MiB), doubling its size until it is refused, ends
the process, or its `Parse` or its `Bind` and `Execute` take over 20 s. No
shape ended the process at any size it reached: time binds, not the stack.

| shape | largest that ran | `Parse`, then `Bind` and `Execute` | next size | bound now |
|---|---|---|---|---|
| chain of `+` over a column | 2,048 | 1.2 s, 12.4 s | over 20 s | 512 levels (512: 0.1 s, 0.8 s) |
| chain of `\|\|` | 2,048 | 1.9 s, 5.4 s | over 20 s | 512 levels |
| AND, OR of comparisons in WHERE | 4,096 | 0.2 s, 9.0 s; 0.2 s, 12.8 s | over 20 s | 512 levels (512: 0.2 s in all) |
| JOIN ... ON, comma join, parenthesised join | 1,024; 2,048; 2,048 | 1.2 s, 6.0 s; 1.6 s, 8.6 s; 3.4 s, 10.5 s | over 20 s | 64 relations (64: under 0.1 s) |
| JOIN ... ON of catalog tables | 256 | 2.4 s, 6.4 s | over 20 s | 64 relations (64: 0.2 s, 0.4 s) |
| chain of CTEs | 1,024 | 5.7 s, 6.1 s | over 20 s | 64 relations |
| CTEs that each read the one before twice | 8 | 11 ms, 127 ms | over 20 s | 64 relations (4 CTEs) |
| IN, EXISTS sub-selects side by side | 4,096 | 0.5 s, 6.8 s; 0.7 s, 6.1 s | over 20 s | 64 relations |
| scalar sub-selects side by side | 1,024 | 0.1 s, 0.4 s | 54011 (columns) | 64 relations |
| sub-selects nested in the select list, IN, EXISTS | 16 | 5.1 s; 3.7 s; 2.0 s | the parser's limit | weight, about 13 levels |
| UNION, UNION ALL, INTERSECT, EXCEPT | 2,048 | 5 to 7 s, 11 to 13 s | over 20 s | 100 (under 0.2 s) |
| nested functions, CASE, derived tables, parenthesised joins | 16 to 32 | under 0.1 s | the parser's limit | the parser's limit |
| CASE branches, VALUES rows, IN list at the statement limit | 10,530; 34,151; 45,533 | under 0.5 s, about 1 s | the statement limit | the statement limit |
| `concat` arguments | 131,050 (the statement limit) | 1.7 s, 3.5 s | the statement limit | 70,000 plan nodes |

So the bounds are a quarter or less of the largest sizes that ran: 512
levels against chains of 2,048, 64 relations against joins of 1,024 and
more, 100 set operations against 2,048. Within them a `concat` of 70,000
arguments takes 0.9 s on a planning thread and 1.9 s on its driver, and
chains of `+` that weigh 600,000 together about 2 s on the driver, in a
debug build. The slowest statement found is a stack of 480 window functions
at the weight bound: 0.6 s on a planning thread, then about 25 s on its
driver, almost all of it optimizing and building the physical plan, which
cannot be interrupted (`checks3::what_the_bounds_cost`). The longest a
planning job runs is a statement at the statement limit that its plan budget
refuses once it is planned: 1.7 s for that `concat` of 131,050 arguments. A
release build is several times faster.

`StatementKind` says who answers a statement:

| kind | statements | who answers |
|---|---|---|
| `Query` | queries, `EXPLAIN`, `SHOW name` | `execute` (`SHOW` reads the fixed settings; `SHOW ALL` is not supported) |
| `Empty` | empty or comment-only text | the caller (an empty response) |
| `Set` | `SET`, `RESET`, `DISCARD` of a client setting | the caller acknowledges; nothing changes |
| `Begin`, `Commit`, `Rollback` | transaction statements | the caller acknowledges |

`execute` on anything but a `Query` is an internal error. `SET` and `RESET`
of a name under `datafusion` (the library's own options) are refused, not
acknowledged, however the name is written: quoted in one piece
(`"datafusion.execution.batch_size"`) or in parts, in any case. Text with more than one statement is not supported; the caller
splits it.

### Where statements run

- **Callers' runtime.** `execute` only waits for its driver and receives from
  it. No SQL computation runs on the caller's runtime: not parsing, planning,
  constant folding, the operators nor a function call.
- **Drivers.** Each running statement has a driver: a thread of this crate with
  a stack of 64 MiB and a current-thread runtime of its own, started by
  `execute` once it holds a slot. There are at most `max_statements` of them.
  The driver parses, measures, rewrites and plans the statement, counts its
  plan, converts the parameters into it, optimizes it, builds the physical
  plan, and polls the result stream, racing every poll against the statement's
  stop signal and its deadline. Each operator of the physical plan is also
  wrapped, after the plan is optimized, so that its output stream looks at
  the stop signal and the deadline before each batch it gives: an operator
  that takes many batches from its child in one poll (a join that emits a
  batch per row, an aggregate, a window) ends at its child's next batch. The
  wrapper changes no result, order, partitioning or statistics and is not
  shown by `EXPLAIN`; it adds no measurable time (a scan and aggregate of
  30,000,000 rows, five runs each in a debug build: 0.64 to 0.67 s with it,
  0.66 to 0.67 s without, `checks3::what_the_stop_wrapper_costs`). It
  sends batches through a channel of two batches. Scans run on blocking
  threads of the driver's runtime.
- **The caller's stream.** `RowStream` receives from that channel and watches
  the deadline and the `Cancel` with timers of the caller's runtime. When
  either fires it answers `Deadline` or `Cancelled` at once, whatever the
  driver is doing, and tells the driver to stop. A cancel or a deadline that
  comes while `execute` still waits for the plan gives a stream whose first
  poll is that error. Dropping the stream tells the driver to stop.
- **The slot.** The driver holds the statement's slot, and the slot is released
  only when the driver has really ended (after its scans have ended). A driver
  told to stop ends at the next batch any of its operators asks for. What
  runs between two batches cannot be interrupted: one call of a function, one
  planning or optimizing step, and the work one operator does on one batch.
  The driver finishes it first, and keeps its slot, its thread and its CPU
  until then. How long one call can run is bounded by the limits on functions
  below; how long one batch or one planning step can run is not bounded (see
  Known gaps). At most `max_statements` drivers exist, so the process holds a
  fixed number of threads however many statements are abandoned, and a new
  statement waits for a slot (and fails after `STATEMENT_WAIT`) while they
  finish.
- **A panic** on a driver ends the statement with `Internal` and releases its
  slot.

### Bounded functions

The library counts neither the values that one call of a function builds nor
the time a call takes, and cannot stop a call that has begun. The session
therefore registers wrappers, under the same names, for the functions whose
result size is set by the value of an argument or whose time is not linear. A
wrapper computes from the arguments how big a value the call would build, or
how much work it would do, and refuses the call with `ResourceLimit` before
anything is allocated:

| what | functions | limit |
|---|---|---|
| value size | `repeat`, `lpad`, `rpad` (counted in characters, so up to 4 times as many bytes), `array_repeat`, `array_resize`, the list forms of `range` and `generate_series` (integers only; over dates and timestamps they are available as table functions only), `replace`, `regexp_replace` (a bound from the lengths, not the matches), `array_to_string`, `concat_ws`, `array_replace`, `array_replace_n`, `array_replace_all`, the operator `\|\|` (of texts, bytes and lists), `concat`, `array_concat`, `array_append`, `array_prepend`, and their aliases (`list_*`, `array_join`, `array_cat`, `array_push_*`) | one call builds at most the smaller of 16 MiB and `memory_bytes` |
| work | `levenshtein`, `btrim`, `ltrim`, `rtrim`, `trim` with a set of characters | the product of the lengths in bytes of the two arguments, summed over the rows of the call, is at most 16,000,000 (about 0.2 s in a debug build) |
| not registered | `arrow_cast`, `arrow_try_cast`, `cast_to_type`, `try_cast_to_type` | they reach large strings, lists and views, which the tables never produce |

Every other scalar function is linear in its arguments (checked on texts of
8 MB and lists of a million elements: the slowest took under a second in a
debug build), and its result is no larger than a fixed multiple of them. A test compares the
registry of the session with its list of classified functions, so a library
upgrade that adds a function fails it until the function is classified.

`||` is an operator, which the library computes outside any function. The
session plans it as a call of the library's own kernel, with the operator's
types, implicit casts and NULL handling (`x || NULL` is NULL), through the
same check; the library's planner writes `||` of lists as calls of its own
`array_concat`, `array_append` and `array_prepend`, which the session puts
through their capped forms. The test also compares the list of the
library's expression planners (which write operators as calls) with the ones
looked at, so a planner that an upgrade adds fails it too. So a value grown
by repeated concatenation stops at the cap: the step that would pass it is
refused.

What this does not bound:

- The cap is on one call. Many capped values side by side (a select list or
  `make_array` of many `repeat` calls, each under 16 MiB) or one capped value
  repeated over many rows add up outside the memory pool, up to what the
  statement's text and plan bounds allow (see the worst case under Memory).
- A call is one batch of rows, and the cap counts the bytes of all its rows
  together. `'a' || col`, or a capped function over a text column, is refused
  when one batch holds more than 16 MiB of that text, which an ordinary
  statement over large text columns can meet.
- `array_union`, `make_array` and the other functions that hold each argument
  once are not capped: their result is the sum of their arguments.
- Matching a regular expression (`regexp_*`, `~`, `LIKE`) takes time
  proportional to the text and to the compiled size of the pattern, and a
  pattern with nested counted repetitions (`((a{1,30}){1,30}){1,30}`) can keep
  one call busy for minutes. The caller is answered at the deadline, but the
  driver keeps its slot until the call returns.
- Functions that are linear can still take up to a second or two on values
  near the 16 MiB cap.

### Limits

| limit | default | what happens |
|---|---|---|
| `memory_bytes` | 256 MiB per statement | operator state (hash tables, sort buffers) is counted in a pool of the statement; over it the statement fails with `ResourceLimit`. Spilling to disk is disabled: nothing grows past the limit and no temporary file is created. Batches in the scan channels, the channel to the caller and buffers an operator does not register are not counted. Values built by one call of a function are not counted either, but the functions that build them are capped (see Bounded functions). |
| `deadline` | 60 s | counted from the start of `execute`, rows flowing or not. At the deadline the caller's stream ends with a `Deadline` error at once and tells the driver to stop; the driver stops at the next batch any of its operators asks for, and a call, a planning step or the work on a batch already running finishes first and keeps the slot (see Where statements run). |
| `max_statements` | 8 running at once | a statement over the cap waits `STATEMENT_WAIT` (1 s) for a slot, then fails with `ResourceLimit`. The slot is held by the statement's driver until the driver has ended, not until the caller is done with the stream. `prepare` takes no slot; it uses one of the 4 planning threads (see Statement text and depth). |
| `scan_state_bytes` | 64 MiB per statement | divided evenly between the scans of the statement (one scan gets all of it, eight get 8 MiB each) and handed to each table as `ScanRequest::state_bytes`; the table enforces it and fails with `ResourceLimit`. |
| scans | 8 per statement | a statement that reads more than 8 storage tables at once (a table read twice is two scans) fails with `TooComplex` before anything is read. Catalog tables are in memory and do not count. |

`Cancel` is a handle the caller keeps: `cancel()` makes the stream answer
`Cancelled` at once, also while rows are flowing, and tells the driver to
stop; the driver stops at the next batch any of its operators asks for (a
call or the work on a batch already running finishes first). Dropping the
stream tells the driver to stop without an error.

### Errors

`SqlError` has a message (first line is the summary) and an `ErrorClass`:
`Syntax` (also other invalid statements: types, arguments), `UndefinedTable`,
`UndefinedColumn`, `UndefinedFunction`, `FeatureNotSupported`, `ReadOnly`,
`ResourceLimit`, `TooComplex` (tokens, nesting, relations, weight, wildcards,
the plan's size, scans, parameter number, the nesting of a type or the
grouping sets of a GROUP BY over the bounds above),
`Deadline`, `Cancelled`, `DataException`, `DatetimeOverflow`, `Internal`. A parameter value that
does not convert to its type is a `DataException`.
`DataException` is a value that cannot be computed (division by zero, a cast
that fails, a value out of range, an argument a function cannot take): an
error of that statement with those data. `Internal` is a bug, a failure of
the storage, or a failure of the library that fits no other class. A panic
while a statement is prepared or run ends that statement with `Internal`; its
slot is released and the engine answers the next statement. The class comes
from the SQL library's error variants. Only a missing table or function has no variant
and is recognised by the fixed start of its message (`error.rs`). A table's own
`SqlError` passes through the library unchanged. The wire front end maps the
classes to SQLSTATE.

The message is plain text. A parser error is `syntax error: expected an SQL
statement, found: selec at line 1, column 1` (the library prints it as the
debug form of its error type). A memory pool that a sort, a join or an
aggregate spent is one sentence, `the statement needed more memory for a sort
than its memory limit allows: add a LIMIT or a WHERE, or select fewer
columns`, class `ResourceLimit`; the size of the limit is in it only when the
library's own message names the pool, which it does not for a sort.

## The table interface

This part is for code that adds a table. A storage table implements `Table`; a
`Source` hands the tables of one statement to the engine. Neither names a type
of the SQL library.

- `Source::statement()` is called once per statement execution, so every table
  of the statement reads one consistent state (take the snapshot there). It
  runs on the statement's path: keep it quick. `prepare` calls it once to plan
  and drops the tables; `execute` calls it again, so a prepared statement
  holds no snapshot between runs.
- `Table::name()` is lower case and unique, `schema()` is the SQL-facing
  schema: unique column names, plain Arrow types (no dictionaries, no
  unsigned integers), every timestamp column in UTC. A statement over a source
  that breaks one of these fails with an internal error before anything runs.
- `Table::scan(ScanRequest)` is blocking and runs on a thread of its own. The
  iterator it returns yields batches that have exactly the requested columns
  in the requested order (anything else is an internal error). It must return
  once `request.stop` is set. Rows come in no particular order, and may be a
  superset of what the hints ask for. A `ScanRequest` with no columns asks
  only for the number of rows: the batches must carry it.
- `Table::hints()` names the columns a hint may refer to: `time` lists columns
  that carry the same instant of a row (an integer column of nanoseconds, or
  another unit, and a timestamp column of it), `keys` lists text columns.

### Hints

The engine reports every pushed-down filter to the SQL library as Inexact: it
filters again whatever the table returns, so no result depends on a table
honouring a hint. The request carries two hints, both derived from the
filters of the scan:

- `time`: an inclusive range of nanoseconds, from comparisons (`=`, `<`, `<=`,
  `>`, `>=`, `BETWEEN`, constant on either side) of a declared time column
  with an integer or timestamp constant, or a text constant the SQL library
  turns into one (Grafana sends `time BETWEEN '<rfc3339>' AND '<rfc3339>'`).
  Several comparisons intersect. A strict bound becomes inclusive (`< x` asks
  up to and including `x`): a hint is wider than the filter by at most the
  bound itself, never narrower.
- `equals`: `(column, text)` for `key_column = 'constant'`.

Anything else gives no hint: `OR`, `NOT`, `<>`, `IN`, functions and casts of
the column, a comparison between two columns, a column that is not declared.
A table that ignores hints is correct and only slower.

### Execution

Each scan runs on a blocking thread of the statement's driver (see Where
statements run) and hands its batches over through a channel of two batches,
so the memory in flight per scan is two batches plus the one being built. Each
scan is one partition and the session has one target partition, so the
operators of a statement run on one thread, its driver. When the reader is
gone (stream dropped, deadline, cancel) the driver drops the scans' streams at
its next poll, which sets each scan's `stop` flag; the scan thread ends at its
next batch or send. A table in the middle of a long read should check the
flag. A statement holds at most 8 scans of storage tables at once (see
Limits).

## Known gaps

- Every holder of a `read` token can end the server process with a statement,
  because SQL runs inside it and not every allocation is bounded (the next point,
  and Memory). On a server without credentials that is everybody who can reach the
  port. A process of its own for SQL is not built.
- A client that begins TLS without an `SSLRequest` is not understood, and a TLS
  handshake that runs into `startup_timeout` is not counted in the server's
  `tls_handshakes_failed`.
- The memory pool does not count everything (see Limits and Bounded
  functions): the batches in the channels and the values of capped functions
  are outside it. The caps and the deadline bound the rest, except what
  Bounded functions lists as not bound, and except a constant copied into
  every row of a batch: a literal of 200 KiB over many rows makes batches of
  1.6 GB, and a few such statements at once can end the process on a machine
  of 8 GB (see Memory).
- The operators of a statement run on one thread, its driver, and each scan
  has a thread of its own: a heavy aggregate uses one core.
- A call of a function that has begun cannot be interrupted. The caller is
  answered at the deadline or the cancel, but the driver finishes the call and
  holds its slot until then.
- Planning and optimizing cannot be interrupted either: a statement within
  the bounds can keep a planning thread for up to about 2 s and its driver
  for about 25 s (480 window functions at the weight bound) in a debug build
  (see Statement text and depth).
- The work one operator does on one batch cannot be interrupted either, and
  for two operators it has no bound but the size of the input:
  - a join on a condition that never holds (`on x + y < 0`) compares every
    row of its build side with each batch of its probe side in one poll:
    with 200,000 rows on its build side it held its slot 30 s after a
    deadline of 3 s, with 2,000,000 rows 300 s, in a debug build; the time
    grows with the build side, up to what the memory limit lets it hold;
  - an aggregate of many grouping sets computes all of them for one batch in
    one poll: a CUBE of 12 columns (4,096 sets) over 10,000 rows ran 40 s in
    a debug build before the memory limit refused it.

  The caller is answered at the deadline or the cancel; the driver keeps its
  slot until the batch is done.
- Two kinds of statement over storage tables are refused with
  `FeatureNotSupported`, because the library cannot run them there and an
  answer from a rewrite would not always be right: a correlated scalar
  subquery that the library cannot turn into a join (one with a condition on
  the outer row inside, such as `SELECT (SELECT count(*) FROM spans s WHERE
  s.trace_id = t.trace_id AND t.span_count > 100) FROM traces t`) and
  `ARRAY(subquery)`. A statement of these kinds gives the right answer or this
  error, never another answer. Over catalog tables only the rewrites listed
  under Catalog and clients apply.
- `SHOW ALL`, `SHOW TABLES`, `SHOW COLUMNS` and `DESCRIBE` are refused (`FeatureNotSupported`); `SET` has no
  effect; there are no indexes, constraints, policies or comments in the
  catalog.
- `attr` returns a JSON `null` value as the text `null`, and gives NULL for a
  text nested deeper than 128 levels.
- A statement that mixes the `pg_catalog` of PostgreSQL with expressions the
  library does not have still fails with the library's error.
- A sort, join or aggregate that does not fit the memory limit of the
  statement fails with `ResourceLimit` (53200); nothing spills to disk. DBeaver
  and CloudBeaver trigger it: a click on a column header of the data viewer
  sends `SELECT s.* FROM public.spans AS s ORDER BY s.start_time DESC` with no
  `LIMIT`, and over a spans table whose rows carry large JSON text the sort
  needs more than the limit (256 MiB by default). The error says to add a
  `LIMIT` or a `WHERE` or to select fewer columns; the viewer's own filter
  box (a `WHERE`) or the SQL editor does that. The same sort on the smaller
  tables works.
- DBeaver and CloudBeaver: the "Dependencies" folder of a table sends a
  statement that joins more than 12 catalog tables; it is accepted if it has
  at most 64 relations, CTE references expanded (see Statement text and
  depth). The "Jobs" folder reads `pgagent.pga_job`, which does not exist (as on a
  PostgreSQL server without pgAgent) and shows no entries. The folders that
  read the stub tables (triggers, rules, policies, event triggers,
  subscriptions, extensions, tablespaces, foreign data wrappers and servers,
  languages, encodings, operator classes and families, aggregates) open and
  are empty. A table's Properties show owner `nwdb`, a row count estimate of 0
  and sizes of 0, and "extended DDL" is not offered by CloudBeaver for any
  table. The table DDL lists the columns and nothing else (no keys, indexes
  or comments).
- `psql` commands that read catalog tables this endpoint does not have or
  columns it does not have, or use what the library cannot plan, still fail:
  `\dp` (a type coercion the library rejects), `\dd` and `\dL` (the system
  column `tableoid`), `\dC` (`pg_cast`), `\do` (`pg_operator`), `\dc`
  (`pg_conversion_is_visible`), `\dy` (a column alias the library cannot
  resolve), `\dRp` (`pubowner`), `\dF` (text search tables). `\d`, `\d+`,
  `\dt`, `\dn+`, `\dT`, `\du`, `\dx`, `\l`, `\db`, `\df`, `\dg`, `\dew`,
  `\des`, `\dRs`, `\da` and `\dA` work.

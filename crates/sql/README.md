# nwdb-sql

Ad-hoc SQL over the stored data. A read-only SQL core on DataFusion 56 that
sees storage only as tables returning Arrow batches, a catalog that makes
PostgreSQL clients (psql, CloudBeaver, Grafana) work, and a PostgreSQL wire
front end (`wire`, see Wire protocol) that serves the core over TCP. It is the
only crate that uses the SQL library; it does not depend on the storage
engine.

```rust
let sql = Sql::new(source, Limits::default());
let prepared = sql.prepare("SELECT service_name, count(*) FROM spans GROUP BY 1", &[]).await?;
prepared.schema();                                  // result columns, before running
let mut rows = prepared.execute(&[], Cancel::new()).await?;
while let Some(batch) = rows.next().await { /* RecordBatch or SqlError */ }
```

## The table interface

A storage table implements `Table`; a `Source` hands the tables of one
statement to the engine. Neither names a type of the SQL library.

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

Each scan runs on a blocking thread and hands its batches over through a
channel of two batches, so the memory in flight per scan is two batches plus
the one being built. Each scan is one partition (the session has one target
partition). When the reader is gone (stream dropped, deadline, cancel) the
scan's `stop` flag is set at once and the thread ends at its next batch or
send; a table in the middle of a long read should check the flag.

## Engine API

`Sql::new(source, limits)`, cheap to clone. `prepare(sql, parameter_hints)`
parses and plans without running and gives a `Prepared`: `kind()`, `schema()`
(result columns named as PostgreSQL names them, empty for control
statements), `parameter_types()` (the planner's type for each `$n`; a hint
only fills a placeholder the planner cannot type; text if neither knows).
`execute(parameters, cancel)` takes text parameters (`None` is NULL), converts
them to the planned types and returns a `RowStream` of `RecordBatch`. Every
execution plans in a fresh session of its own (about 30 microseconds in a
release build), so nothing leaks from one statement to the next.

`StatementKind` says who answers a statement:

| kind | statements | who answers |
|---|---|---|
| `Query` | queries, `EXPLAIN`, `SHOW name` | `execute` (`SHOW` reads the fixed settings; `SHOW ALL` is not supported) |
| `Empty` | empty or comment-only text | the caller (an empty response) |
| `Set` | `SET`, `RESET`, `DISCARD` of a client setting | the caller acknowledges; nothing changes |
| `Begin`, `Commit`, `Rollback` | transaction statements | the caller acknowledges |

`execute` on anything but a `Query` is an internal error. `SET datafusion.*`
and `RESET datafusion.*` (the library's own options) are refused, not
acknowledged. Text with more than one statement is not supported; the caller
splits it.

### Limits

| limit | default | what happens |
|---|---|---|
| `memory_bytes` | 256 MiB per statement | operator state (hash tables, sort buffers) is counted in a pool of the statement; over it the statement fails with `ResourceLimit`. Spilling to disk is disabled: nothing grows past the limit and no temporary file is created. Batches in the scan channels and buffers an operator does not register are not counted. |
| `deadline` | 60 s | counted from the start of `execute`, rows flowing or not; the stream ends with a `Deadline` error and the scans are stopped. |
| `max_statements` | 8 running at once | a statement over the cap waits `STATEMENT_WAIT` (1 s) for a slot, then fails with `ResourceLimit`. The slot is held until the stream ends or is dropped. `prepare` takes no slot. |
| `scan_state_bytes` | 64 MiB per scan | handed to the table as `ScanRequest::state_bytes`; the table enforces it and fails with `ResourceLimit`. |

`Cancel` is a handle the caller keeps: `cancel()` ends the stream with a
`Cancelled` error at once, also while rows are flowing. Dropping the stream
has the same effect on the scans without an error.

### Errors

`SqlError` has a message (first line is the summary) and an `ErrorClass`:
`Syntax` (also other invalid statements: types, arguments), `UndefinedTable`,
`UndefinedColumn`, `UndefinedFunction`, `FeatureNotSupported`, `ReadOnly`,
`ResourceLimit`, `Deadline`, `Cancelled`, `Internal`. The class comes from the
SQL library's error variants. Only a missing table or function has no variant
and is recognised by the fixed start of its message (`error.rs`). A table's own
`SqlError` passes through the library unchanged. The wire front end maps the
classes to SQLSTATE.

## Read-only

A statement can only read the tables of the source and the catalog. It is
enforced in layers, and the plain `SessionContext::sql` of the library (which
accepts `CREATE TABLE`) is never called:

1. The parsed statement is sorted before planning: `INSERT`, `UPDATE`,
   `DELETE`, `MERGE`, `TRUNCATE`, `CREATE ...`, `ALTER`, `DROP`, `COPY`,
   `CREATE EXTERNAL TABLE`, `SET datafusion.*` are `ReadOnly`; more than one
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
and `range` stay available: an endless one is stopped by the deadline and the
memory pool.

## Catalog and clients

Every statement gets a catalog generated from the tables of its
`Source::statement()`: database `nwdb`, schema `public`, `pg_catalog` (23
relations: namespace, class, attribute, type, database, settings, index,
constraint and the rest the clients join), `information_schema` (`tables`,
`columns`, `schemata`) and the functions clients call (`format_type`,
`pg_get_expr`, `quote_ident`, `current_setting`, `version`, `attr` and so on).
Types are PostgreSQL's: `information_schema.columns.data_type` and
`format_type` say `bigint`, `text`, `timestamp with time zone`. A table's oid
is 16385 plus its position in the source's list, a column's `attnum` is its
position plus one: stable while the source lists its tables in the same order.
The session time zone is UTC and timestamp columns carry the zone `UTC`, so
they print with an explicit offset.

`SERVER_VERSION` (17.12) is the one constant for the version the server
reports (`server_version`, `version()`, `server_version_num`); the wire
front end must send the same value at startup. `psql` chooses its catalog
queries by it.

Output is named like PostgreSQL: `?column?` for an unnamed constant or
operator, the function name for a function call (`count` for `count(*)`).
Helper columns a rewrite needs (an `ORDER BY` subquery moved into the select
list) and the unique suffix of a duplicate name are never shown.

### What the recorded statements are

`tests/corpus.json` holds 55 statements as three clients sent them to a real
PostgreSQL 17.12, with their parameters: psql 17.12 (24: connect, `\l`, `\dn`,
`\dt`, `\d`, `\d+`, `\dv`, `\df`, `\bind`), CloudBeaver 26.3 over the
PostgreSQL JDBC driver (24: connect, the table tree, columns, the data view)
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
  `'pg_class'::regclass`, correlated scalar subqueries.
- `canned.rs` replaces the seven `psql` statements the library cannot plan
  (items 6, 7, 9, 13, 14, 15 and 17 of the corpus: the `\d` and `\d+` queries
  for policies, publications, column collations and table options). They are
  tied to `psql` 17, matched on the statement with its white space collapsed,
  and any text that matches no key is left alone.

## Wire protocol

`wire::serve(listener, WireConfig, stop)` accepts PostgreSQL protocol 3.0
connections on a listener the caller binds, and returns once `stop` resolves
and every connection is down. `WireConfig::new(sql)` has the defaults below.
The messages are `pgwire` 0.43's (message types only); the connection loop is
this crate's. No type of the SQL library is in the public API.

### Supported

- Start-up: `SSLRequest` and `GSSENCRequest` get the single byte `N`. Trust
  authentication: any user and database are accepted. The server sends
  `server_version` (`SERVER_VERSION`), `client_encoding` UTF8, `DateStyle`
  `ISO, MDY`, `TimeZone` UTC, `integer_datetimes` on,
  `standard_conforming_strings` on, `server_encoding` UTF8 and
  `application_name` as the client sent it, then a process id and a secret key
  from a random source.
- Simple protocol: the text is split into statements by the SQL parser (a `;`
  in a literal, a name or a comment does not split). They run in order and an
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
  session. It ends the statement of that session in any phase (planning,
  waiting for a slot, streaming) with SQLSTATE 57014. A wrong pid or key does
  nothing, and gets no reply. A cancel with no statement running does nothing.
  A client that disconnects while a statement runs stops it: the scans see
  their stop flag.
- Types, in text and in binary: `bool`, `int2`, `int4`, `int8`, `float4`,
  `float8`, `text` and `varchar`, `timestamptz` (microseconds), `oid`,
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
`Bind`. An array parameter has one dimension.

### Limits

| Limit | Default | At the limit |
|---|---|---|
| `max_connections` | 64 sessions | the next connection gets FATAL 53300 and is closed |
| `max_message_bytes` | 16 MiB | a message whose declared length is over it closes the connection with FATAL 08P01, before any of it is read or allocated; a start-up packet is also capped at 10,000 bytes |
| `startup_timeout` | 10 s | a client that has not finished start-up is closed |
| `drain` | 5 s | after `stop`: no new connections, running statements are cancelled and connections told (57P01); what is still open after the drain is dropped |
| statements per connection | 256 named, plus the unnamed one | `Parse` fails with 53400 |
| portals per connection | 128 named, plus the unnamed one | `Bind` fails with 53400 |
| suspended portals | 1 holds a running stream | `Execute` with a row limit on a second portal while one is suspended fails with 53400; close or finish the first |

The engine's limits apply as they do to any caller: memory 53200, statement
slots 53400, deadline 57014 with PostgreSQL's statement-timeout message,
cancel 57014 with its own message, internal errors XX000. Messages are the
first line of the engine's message with anything that looks like a file path
replaced. Non-protocol bytes (an HTTP request, for one) close the connection.
End of input from the client, also a half-close, is a disconnect.

### Memory per connection

Results are not collected. A connection holds: the message being read (at most
`max_message_bytes`, grown as its bytes arrive, so a large declared length
reserves nothing); output of at most 32 KiB plus one row, which is written to
the socket before more rows are taken; one batch of the result being encoded;
and its statements and portals (bounded above, a portal holds its parameters
and a handle). The scans behind a statement keep what the engine documents
(two batches each, plus the one being built). So a result of any size streams
in a fixed amount of memory, as fast as the client reads. A client that stops
reading blocks the socket write, so the server takes no more rows; the
statement's deadline still runs, and when it passes the slot is freed and the
connection is closed without a message (part of a message may be on the
wire). Rows already encoded are sent when no further batch is ready, so a slow
table's first rows arrive without waiting for a full buffer.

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

TLS (`sslmode=require` is refused by the client after the `N`), passwords and
SCRAM, `COPY`, writes of any kind, `LISTEN` and `NOTIFY`, and multi-dimensional
array parameters.

## Known gaps

- The memory pool does not count everything (see Limits); the channel and the
  deadline are what bound the rest.
- One partition per scan and one partition per statement: a heavy aggregate
  uses one core.
- `SHOW ALL`, `SHOW TABLES` and `DESCRIBE` are not supported; `SET` has no
  effect; there are no indexes, constraints, policies or comments in the
  catalog.
- `attr` returns a JSON `null` value as the text `null`, and gives NULL for a
  text nested deeper than 128 levels.
- A statement that mixes the `pg_catalog` of PostgreSQL with expressions the
  library does not have still fails with the library's error.

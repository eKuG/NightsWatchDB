# Experiment D, part A: logs through the Collector's Cassandra exporter

One run on 2026-12-02 with `official-cassandra-logs.sh` (raw files: `cassandra-logs/run1/`). No timing in
this part. Docker Desktop 29.9.3, Apple M4 Pro, linux/arm64.

| | Tag | Digest |
|---|---|---|
| Cassandra | `cassandra:5.0.9` | `sha256:2f273c245a9252da83fae68a926036c4ed7988c69a847c7b6e73e8f802eada31` |
| Collector | `otel/opentelemetry-collector-contrib:0.166.0` | `sha256:3e18fe04181de50bdd72e23ad4a4d6214b54351e63d496f1c58127cc4541ad7f` |
| Generator | `nwdb-tracegen:expd`, built from `bench/tracegen` | |

Cassandra: one node, 2 CPUs and 4 GB, heap 2 GB (`MAX_HEAP_SIZE=2G`), and the GC thread count and the
direct-memory limit set for 2 CPUs and 4 GB (`cassandra-jvm.txt`; the image's start script takes both from
the VM's 14 CPUs and its memory otherwise). The Collector has the exporter with its own defaults
(`cassandra-logs/collector.yaml`): keyspace `otel`, table `otel_logs`, SimpleStrategy with replication
factor 1, `LZ4Compressor`.

## The claim, tested

The claim read from the source was: the logs table has the primary key (span id, severity number) with no
time in it, so records without a span id, and records that share a span id and a severity, overwrite one
another, and none of the seven queries can be answered from that table without a scan.

- **The key is as read.** `PRIMARY KEY (spanid, severitynumber)`, nothing else.
- **Records that share a span id and a severity do collapse.** The generator's `--logs-per-span 2` gives
  every span two records with the same severity, so 6,008 records with a span id became 3,004 rows.
- **Records without a span id are not collapsed to one row per severity. They are not stored at all.** The
  exporter writes an empty string for a missing span id, and Cassandra refuses an empty partition key
  (`Key may not be empty`). All 20,000 records without a span id were lost, and the Collector counted them
  as sent. So "every record is kept" is wrong, and the losses are larger than the claim said.

## What was sent, what was stored

Generator flags: `--no-content --spans 3000 --seed 1 --window 24h --logs-per-span 2 --service-logs 20000`,
gzip. The counts of what was sent come from the generator's own output file, decoded by
`cassandra-tools/wirecount` (`generator-keys.json`), and agree with its summary.

| | Count |
|---|---|
| Log records sent (generator summary; 0 rejected) | 26,008 |
| of them with a span id | 6,008 |
| of them without a span id (the service logs) | 20,000 |
| Distinct (span id, severity number) pairs among those with a span id | 3,004 (one per span; 2 records each) |
| Severities of the records without a span id | 4 (5, 9, 13, 17): at most 4 rows if they had been accepted |
| Distinct primary keys of the sent records, counting the empty span id | 3,008 |
| Rows in `otel.otel_logs` (`SELECT count(*)`) | 3,004 |
| Records lost | 23,004 of 26,008 (88.5%): 20,000 without a span id, 3,004 as second records of a key |
| Collector: log records accepted / exporter-sent / send-failed / refused | 26,008 / 26,008 / 0 / 0 |
| Collector log lines at warn or error | 266: 228 `Key may not be empty` (the Collector samples repeated log lines, so this is not the number of failures), 38 on the span table |

The exporter logs a failed insert and returns success to the pipeline (the source: insert errors are
logged, not returned), so the Collector's own counters show no failure. The only trace of the loss is the
sampled error lines. The 3,008th key (empty span id) is the one Cassandra refuses; the other 3,004 are all
there.

The service chosen for the one-service query (`billing-svc`, the busiest) has no stored record at all: its
records have no span id. Of the records with a span id, 124 rows carry the trace id `1f5800d2...`, for 248
records sent (two per span).

Side observations, not the point of this part: (1) on an empty cluster the Collector does not start: the
exporter opens its session on the keyspace `otel` before it creates the keyspace, so the start fails with
`no connections were made when creating the session` (`first-start.txt`). The keyspace was created by hand
with the exporter's own statement (`CREATE KEYSPACE IF NOT EXISTS otel WITH REPLICATION = { 'class' :
'SimpleStrategy', 'replication_factor' : 1 };`) and the Collector started; the table was then created by the
exporter. (2) The generator sends traces too and aborts on a rejected span, so the Collector also had a
traces pipeline into the same exporter. Its span table has `Duration int` and `PRIMARY KEY (SpanId)`; 38
logged errors were `marshal int: value ... out of range` (spans longer than 2.147 s), and it held 1,060 rows
for 3,004 spans sent. The other missing spans were not individually explained; the spans are not part of
this baseline (`describe-otel_spans.cql`, `count-otel_spans.txt`).

## The table as the exporter created it

`describe-otel_logs.cql` (the table options shown by `DESCRIBE` are Cassandra's defaults plus what the
exporter sets). The statement the exporter issues, from its source (`constants.go`):

```
CREATE TABLE IF NOT EXISTS otel.otel_logs (TimeStamp TimeStamp, TraceId text, SpanId text, TraceFlags int,
  SeverityText text, SeverityNumber int, Body text, ResourceAttributes map<text, text>,
  LogAttributes map<text, text>, PRIMARY KEY (SpanId, SeverityNumber)) WITH COMPRESSION = {'class': 'LZ4Compressor'}
```

What `DESCRIBE` shows: columns `spanid text, severitynumber int, body text, severitytext text, timestamp
timestamp, traceid text, traceflags int, logattributes map<text,text>, resourceattributes
map<text,text>`; `PRIMARY KEY (spanid, severitynumber)`; `compaction = SizeTieredCompactionStrategy`;
`compression = LZ4Compressor, chunk_length_in_kb 16`; `default_time_to_live = 0`. There is no secondary
index on the table (`system_schema.indexes` is empty for the keyspace). The service name is only a key in
the map `resourceattributes`.

## The seven queries, as CQL

Parameters from the generator summary: service `billing-svc`, trace `1f5800d20d55fe7152d4306c634c564f`,
word `latest`, phrase `ledger updated`. Every statement and the answer: `queries.cql`,
`queries-answers.txt`. "Scan" means `ALLOW FILTERING`, which reads every row.

| # | Query | CQL as written | Cassandra's answer |
|---|---|---|---|
| 1 | newest 100 | `SELECT * FROM otel.otel_logs ORDER BY timestamp DESC LIMIT 100;` | Error: `ORDER BY is only supported when the partition key is restricted by an EQ or an IN.` The same with `ALLOW FILTERING`: the same error. Cannot be answered. |
| 2 | one service | `... WHERE resourceattributes['service.name'] = 'billing-svc' ORDER BY timestamp DESC LIMIT 100;` | Error: `Cannot execute this query as it might involve data filtering ... use ALLOW FILTERING`. With `ALLOW FILTERING` and no `ORDER BY`: runs as a scan, 0 rows (that service's records were not stored). No newest-first order is possible. |
| 3 | severity >= 17 | `... WHERE severitynumber >= 17 ORDER BY timestamp DESC LIMIT 100;` | Error: the same `ORDER BY` error. With `ALLOW FILTERING` and no `ORDER BY`: a scan, rows in token order, not by time; 199 rows match in the table. |
| 4 | one trace | `... WHERE traceid = '1f5800d2...' ORDER BY timestamp DESC LIMIT 100;` | Error: needs `ALLOW FILTERING` (with it and `ORDER BY` together was not tried; query 1 shows the `ORDER BY` error stays). With `ALLOW FILTERING` and no `ORDER BY`: a scan, 124 rows (248 records were sent for it). |
| 5 | a word | `... WHERE body LIKE '%latest%' ORDER BY timestamp DESC LIMIT 100;` | Error: `LIKE restriction is only supported on properly indexed columns.` Also with `ALLOW FILTERING`. `CONTAINS` on `body`: `Cannot use CONTAINS on non-collection column body`. Cannot be answered: the exporter creates no index. |
| 6 | a phrase | `... WHERE body LIKE '%ledger updated%' ORDER BY timestamp DESC LIMIT 100;` | The same `LIKE` error, with and without `ALLOW FILTERING`. |
| 7 | tenth page | `... ORDER BY timestamp DESC LIMIT 100 OFFSET 900;` | Syntax error: `mismatched input 'OFFSET'`. CQL has no `OFFSET`; paging goes through the driver's paging state, in token order, not time order. |

So none of the seven can be answered as specified. Queries 2, 3 and 4 can return the matching rows only as
a full scan with no order (a client would have to sort them), and 1, 5, 6 and 7 cannot be expressed at all
against this table. A secondary or SAI index on the body, a table keyed by time, and the missing span id
would all be schema changes outside the exporter. The logs baseline on this path is therefore not measured:
the exporter loses data before there is anything to time.

## What this does and does not show

- One small data set (26,008 records), one run, a deterministic generator. The loss mechanism is in the
  exporter's source and its table definition, and does not depend on the size.
- The records without a span id are the common case for logs from services (all service logs here, 77%
  of the records); the generator's span-linked logs are the exception. A real deployment of this exporter
  would have the same empty span id on every log that is not inside a span.
- It does not show what a tuned Cassandra schema for logs (time-bucketed partitions, an SAI index on the
  body) can do; the question here was the standard path from OTLP logs into Cassandra, and it is
  the exporter's table.
- The version tested is the one in the Collector contrib image 0.166.0 (the exporter's stability is alpha
  for logs and traces).

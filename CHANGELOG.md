# Changelog

What changes from one release of NightsWatchDB to the next. Versions follow
semantic versioning. Before 1.0, a minor version may change flags and the HTTP and
SQL interfaces. Stored data stays readable from 0.1.0 on (see Compatibility in the
README).

## Unreleased

What an existing deployment notices:

- **The container image does not start without credentials.** It listens on every interface of the container, so every `docker run` of the documents of 0.1.0 now ends with exit code 2. Set `NWDB_NO_AUTH=1` to serve everybody as before, or give credentials (`NWDB_AUTH_FILE` or `NWDB_TOKEN`). The same holds for the binary with an address that is not on loopback; `--no-auth` is the flag. The binary with its default addresses starts as before.
- **A data directory with less than 2 GiB free can refuse data after the upgrade.** With less than 1 GiB free (the floor) the server starts and answers queries but takes no data: it refuses exports, Arrow batches and annotations, and says so on standard error. With less than about 2 GiB free it takes data more slowly under load. A request needs the floor and twice the bytes that are accepted and in no part yet, which is 2 GiB for a full buffer of 512 MiB (calculated from the default limits). When the server refuses a request for what is buffered it flushes at once, and it takes data again while the floor is free: data is taken in smaller steps and makes more and smaller parts. What is refused is lost unless the sender keeps it and sends it again. A merge does not start while less is free than the floor and the bytes of the parts it reads. Queries go on in every case. Nothing is removed to make room, and old data is removed only if `--retention` is set. Free some space before the upgrade, or set the floor with `--min-free-bytes` (`NWDB_MIN_FREE_BYTES`); `0` turns the check off. A floor far below the default is not safe: the section "A full disk" of the server README says why.
- **The cap on metric series is on by default.** The server stores the points of at most 1,000,000 series over two periods of two hours, and of at most a quarter of them for one metric name. Points of further new series are not stored; the sender is told with a partial success, and `metric_points_over_series_cap` in `/api/v1/stats` counts them. `--max-series 0` turns the cap off.
- **The head of an API request has at most 128 KiB.** A larger one is answered with 431. Before, the limit was about 408 KiB.
- **Lines on standard error can be lost.** They go through a queue of 256 lines, so that nobody who is slow to read them holds the server. Lost lines are counted (`operator_lines_dropped`). A line is cut at 8 KiB.

New:

- **Tokens.** A credentials file (`--auth-file`) with a name, rights (`ingest`, `read` or both) and a token for each client, or one token in `NWDB_TOKEN`. They are checked on all three listeners: OTLP and OpenTelemetry Arrow, the HTTP API (as a bearer token or as the password of HTTP Basic) and SQL (as the password). Refusals are counted for each listener.
- **TLS** on all three listeners with one certificate (`--tls-cert`, `--tls-key`).
- **Changes without a restart.** The credentials file, the certificate and the key are read again every 30 seconds. A removed token ends open streams, sessions and connections as well; the README of the server gives the times.
- **Limits for connections without a valid token.** With credentials, a connection to the OTLP port or the API is closed after 10 seconds without an accepted request, and only a part of the places can be taken by such connections.
- **Compatibility.** Every release opens a data directory or a bucket that any earlier release back to 0.1.0 wrote, with no flag for it and no migration step. The repository keeps small ones that 0.1.0 wrote, with its answers, and the test run opens copies of them with every build. Going back to an older release is not promised.
- **A full disk.** The server refuses new data before its disk is full, goes on answering queries, and takes data again without a restart when there is space. Before, it wrote until a write of the log failed and then ended with exit code 1. That can still happen when another program fills the disk faster than the server notices, or with the check off. New in `/api/v1/stats`: `disk_free_bytes`, `min_free_bytes`, `ingest_refused_disk` and `flush_failures`.
- **Backup and restore.** `docs/BACKUP.md` has the commands for a stopped server, on a host and in a container, and says what a start on a damaged copy refuses and what it does not notice. A copy of a running server is not supported yet.
- **Limits known.** A `read` token reads everything that is stored and may be able to end the server process with a SQL statement. No users, no rights for one service or table, no client certificates, no SCRAM, and no encryption of what is stored.

## 0.1.0

The first release. NightsWatchDB is in early development and is not ready for
production: no listener has authentication or TLS.

- **Ingest.** Traces, logs, metrics and profiles over OTLP gRPC; the first three also over OpenTelemetry Arrow, on the same port.
- **Storage.** A write-ahead log synced before a request is acknowledged, and immutable parts on local disk. Large text is kept once for each distinct piece. Parts are merged in the background and retention removes old data.
- **Queries over HTTP.** Open and list traces, token totals, full-text search of message text, scores and annotations on traces and spans, log listing and search, metric queries with exemplars, and the graph of which services, models, tools and databases call which.
- **SQL.** A read-only endpoint over the PostgreSQL wire protocol with seven tables. Names that OpenTelemetry renamed find each other at query time.
- **Object store.** With `--object-store` the manifest and the parts are kept in a bucket. Only the Azure emulator has been run; S3, Google Cloud Storage and real Azure have not.
- **Profiles.** The development version of OTLP profiles, read as sample types, flame graphs (also of one trace or span) and SQL.
- **Limits known.** One process and one writer. No PromQL. The write-ahead log is on the local disk only, also with a bucket. A SQL filter other than time or `trace_id` on spans reads every row of the table.

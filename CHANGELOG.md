# Changelog

What changes from one release of NightsWatchDB to the next. Versions follow
semantic versioning. Before 1.0, a minor version may change formats and flags.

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

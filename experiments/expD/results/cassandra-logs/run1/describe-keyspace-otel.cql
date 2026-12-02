
CREATE KEYSPACE otel WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'}  AND durable_writes = true;

CREATE TYPE otel.events (
    timestamp date,
    name text,
    attributes map<text, text>
);

CREATE TYPE otel.links (
    traceid text,
    spanid text,
    tracestate text,
    attributes map<text, text>
);

CREATE TABLE otel.otel_logs (
    spanid text,
    severitynumber int,
    body text,
    severitytext text,
    timestamp timestamp,
    traceflags int,
    traceid text,
    logattributes map<text, text>,
    resourceattributes map<text, text>,
    PRIMARY KEY (spanid, severitynumber)
) WITH CLUSTERING ORDER BY (severitynumber ASC)
    AND additional_write_policy = '99p'
    AND allow_auto_snapshot = true
    AND bloom_filter_fp_chance = 0.01
    AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'}
    AND cdc = false
    AND comment = ''
    AND compaction = {'class': 'org.apache.cassandra.db.compaction.SizeTieredCompactionStrategy', 'max_threshold': '32', 'min_threshold': '4'}
    AND compression = {'chunk_length_in_kb': '16', 'class': 'org.apache.cassandra.io.compress.LZ4Compressor'}
    AND memtable = 'default'
    AND crc_check_chance = 1.0
    AND default_time_to_live = 0
    AND extensions = {}
    AND gc_grace_seconds = 864000
    AND incremental_backups = true
    AND max_index_interval = 2048
    AND memtable_flush_period_in_ms = 0
    AND min_index_interval = 128
    AND read_repair = 'BLOCKING'
    AND speculative_retry = '99p';

CREATE TABLE otel.otel_spans (
    spanid text PRIMARY KEY,
    duration int,
    events frozen<events>,
    links frozen<links>,
    parentspanid text,
    spankind text,
    spanname text,
    statuscode text,
    statusmessage text,
    timestamp date,
    traceid text,
    tracestate text,
    resourceattributes map<text, text>,
    spanattributes map<text, text>
) WITH additional_write_policy = '99p'
    AND allow_auto_snapshot = true
    AND bloom_filter_fp_chance = 0.01
    AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'}
    AND cdc = false
    AND comment = ''
    AND compaction = {'class': 'org.apache.cassandra.db.compaction.SizeTieredCompactionStrategy', 'max_threshold': '32', 'min_threshold': '4'}
    AND compression = {'chunk_length_in_kb': '16', 'class': 'org.apache.cassandra.io.compress.LZ4Compressor'}
    AND memtable = 'default'
    AND crc_check_chance = 1.0
    AND default_time_to_live = 0
    AND extensions = {}
    AND gc_grace_seconds = 864000
    AND incremental_backups = true
    AND max_index_interval = 2048
    AND memtable_flush_period_in_ms = 0
    AND min_index_interval = 128
    AND read_repair = 'BLOCKING'
    AND speculative_retry = '99p';

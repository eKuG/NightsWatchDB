//! Shared types for NightsWatchDB.
//!
//! This is layer 0 of the workspace: every other crate may depend on it and it
//! depends on no other workspace crate.
//!
//! # What belongs here
//!
//! - Identifiers ([`TraceId`], [`SpanId`]) and the one error type
//!   ([`Error`]) that every crate returns.
//! - Pure arithmetic and constants shared by writers and readers: time
//!   windows ([`window_start`]) and buffer limits ([`BatchLimits`]).
//! - The definition of the span table ([`span_schema`], [`SpanRecord`]), the
//!   way to build a batch of it ([`SpanBatchBuilder`], which stores each
//!   distinct origin value once per batch: [`Origin`], [`OriginKeys`]) and the
//!   way to read one back ([`SpanColumns`]).
//! - The definition of the log table ([`log_schema`], [`LogRecord`]), its
//!   builder ([`LogBatchBuilder`]), which shares the origin dictionaries with
//!   the span builder, its reader ([`LogColumns`]) and the way to tell the
//!   tables apart ([`table_of`]).
//! - The Arrow schema of an annotation row ([`annotation_schema`]).
//! - The definition of the metric tables ([`metric_schema`], the buffer, and
//!   [`series_schema`] and [`points_schema`], the two tables of a metric
//!   part), the buffer's builder ([`MetricBatchBuilder`]) and reader
//!   ([`MetricColumns`]), and the width of a metric window
//!   ([`METRIC_WINDOW_NS`]).
//! - The definition of the profile buffer table ([`profile_schema`]), its
//!   builder ([`ProfileBatchBuilder`]) and reader ([`ProfileColumns`]), the
//!   encoding and identity of frames and stacks ([`Frame`], [`frame_id`],
//!   [`stack_id`]) with the rules derived from them, and the width and caps of
//!   a profile part ([`PROFILE_WINDOW_NS`]).
//! - The per-trace summary ([`TraceSummary`], [`SummaryBuilder`],
//!   [`summary_schema`]) and its batch form ([`SummaryBatchBuilder`],
//!   [`SummaryColumns`]).
//! - Two small helpers several crates need: [`put_varint`] and [`lock`].
//! - The metadata record that describes one immutable part ([`PartMeta`]).
//! - The interface between ingest doors and the engine for replaying the
//!   write-ahead log ([`RecordDecoder`]).
//! - The interface between the part writer and the OTLP crate for storing
//!   large text out of line ([`PayloadSplitter`], [`RawColumn`],
//!   [`PayloadTotals`]).
//!
//! # What does not belong here
//!
//! - File or network I/O, `async`, threads. Crates that touch the disk or the
//!   network build on these types. The one piece of I/O here is the way to
//!   read a part's files ([`ReadAt`], [`PartFiles`], [`DirFiles`]), so that
//!   every part reader can be given a source other than a local file.
//! - Protobuf or OTLP decoding. The raw columns of the span table hold OTLP
//!   messages as bytes; core never parses them.
//! - Parquet, the write-ahead log, the manifest, compaction policy, query
//!   execution: each has its own crate.
//! - Anything with only one user. A type moves here when a second crate needs
//!   it.

mod builder;
mod columns;
mod decoder;
mod error;
mod hex;
mod id;
mod limits;
mod log;
mod metric;
mod origin;
mod part;
mod payload;
mod profile;
mod record;
mod schema;
mod source;
mod summary;
mod summary_batch;
mod util;
mod window;

pub use builder::SpanBatchBuilder;
pub use columns::SpanColumns;
pub use decoder::RecordDecoder;
pub use error::{Error, Result};
pub use id::{SpanId, TraceId};
pub use limits::BatchLimits;
pub use log::{LogBatchBuilder, LogColumns, LogRecord, LogReserve};
pub use metric::{
    MetricBatchBuilder, MetricColumns, MetricRecord, MetricReserve, metric_schema, points_schema,
    series_schema,
};
pub use origin::{Origin, OriginKeys};
pub use part::{PartKind, PartMeta, part_dir_name};
pub use payload::{PayloadSplitter, PayloadTotals, RawColumn};
pub use profile::{
    AttrsKey, FRAME_ENTRY_BYTES, Frame, FrameKey, Link, LinkKey, ProfileBatchBuilder,
    ProfileColumns, ProfileKey, ProfileRecord, ProfileRow, StackKey, build_id, frame_id, frame_key,
    frame_label, normalise_address, profile_schema, stack_id, value_is_additive,
};
pub use record::SpanRecord;
pub use schema::{Table, annotation_schema, col, log_schema, span_schema, table_of};
pub use source::{DirFiles, PartFiles, ReadAt, Unavailable, is_unavailable, unavailable_in};
pub use summary::{SummaryBuilder, TraceSummary, summary_schema};
pub use summary_batch::{SummaryBatchBuilder, SummaryColumns};
pub use util::{lock, put_varint};
pub use window::{
    DEFAULT_WINDOW_NS, MAX_PROFILE_PART_FRAMES, MAX_PROFILE_PART_SAMPLES, MAX_PROFILE_PART_STACKS,
    METRIC_WINDOW_NS, PROFILE_WINDOW_NS, window_start,
};

//! The storage engine of NightsWatchDB.
//!
//! The engine wires the lower crates together: a request is logged
//! ([`nwdb_wal`]), acknowledged once durable, made visible to queries in a
//! memory buffer, later written into immutable parts ([`nwdb_segment`]) whose
//! set is published by the manifest ([`nwdb_manifest`]), and it survives a
//! crash at any point. The README of this crate describes the life of a
//! request, start-up, the threads, the flush procedure and what a crash at
//! each step leaves behind.
//!
//! # Duplicates
//!
//! A sender that retries after an error whose outcome was unknown can deliver
//! the same span twice. Every row records the log record it arrived in (its
//! `arrival`), and of a span stored more than once the copy with the smallest
//! `arrival` is the one shown: in a flush, in a merge, in
//! [`Snapshot::get_trace`], in [`Snapshot::search`] and in
//! [`Snapshot::scan_spans`], before and after any merge. Copies that landed in different parts are still counted by
//! [`Snapshot::list_traces`] and [`Snapshot::aggregate_tokens`] until the parts
//! are merged (see [`CompactionOptions`]); a merge keeps one copy.

#![cfg_attr(
    not(test),
    deny(clippy::print_stderr, clippy::print_stdout, clippy::dbg_macro)
)]

mod bucket;
mod compaction;
mod engine;
mod flush;
mod logs;
mod maintenance;
pub mod metric_math;
mod metric_read;
mod profile_read;
mod query;
mod rivals;
mod rows;
mod scan;
mod search;
mod split;
mod whole;

#[cfg(test)]
extern crate self as nwdb_engine;
#[cfg(test)]
mod log_regression_tests;
#[cfg(test)]
mod log_tests;
#[cfg(test)]
mod profile_tests;
#[cfg(test)]
mod replace_tests;
#[cfg(test)]
mod scan_tests;
#[cfg(test)]
mod search_tests;

pub use bucket::StoreOptions;
pub use compaction::CompactionOptions;
pub use engine::{
    ANNOTATION_RECORD_TAG, Annotated, Clock, Engine, EngineOptions, EngineStats, FreeBytes, Stage,
    StageHook,
};
pub use logs::{LogKey, LogListStats, LogPage, LogQuery, MAX_LOG_LIMIT};
pub use metric_read::{
    ExemplarItem, ExemplarPage, ExemplarQuery, MetricAnswer, MetricFn, MetricQuery,
    MetricReadStats, SeriesItem, SeriesPage, SeriesQuery, SeriesView, StreamInfo, StreamSel,
};
pub use nwdb_segment::{Annotation, StreamEntry};
pub use profile_read::{
    FlameGraph, FlameNode, FlameQuery, PROFILE_DEFAULT_NODES, PROFILE_MAX_NODES, ProfileChoice,
    ProfileError, ProfileLimits, ProfileType, ProfileTypesQuery,
};
pub use query::{
    AggQuery, AnnotationFilter, AnnotationStats, ListQuery, ListStats, Snapshot, TokenAgg,
};
pub use scan::{ProfileScan, ProfileScanReads, ScanLimits, profile_scan_empty};
pub use search::{SearchHit, SearchQuery, SearchResults, SearchStats};
pub use whole::{PARTS_LEFT, WholeLimits, WholeStats, WholeTrace};

/// Limits of a search. `max_confirm_bytes` is one budget for all the parts of
/// one engine search.
pub use nwdb_segment::SearchLimits;
/// The full-text query model: [`textindex::Query`] and [`textindex::parse`].
pub use nwdb_textindex as textindex;

// No code holding the engine's locks leaves its data half updated, and a
// panic in a caller's callback must not wedge the engine.
pub(crate) use nwdb_core::lock;

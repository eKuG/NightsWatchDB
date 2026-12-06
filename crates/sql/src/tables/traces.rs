//! The `traces` table: one summary row per trace.

use std::sync::atomic::Ordering;

use nwdb_core::summary_schema;
use nwdb_engine::{ScanLimits, Snapshot};

use super::convert::Conv::*;
use super::{Col, EngineIter, ReadStats, Spec, col, range, twin};
use crate::ScanRequest;

pub(super) static SPEC: Spec = Spec::new(
    "traces",
    COLUMNS,
    summary_schema,
    Some(("start_ns", "start_time")),
    None,
    scan,
);

const COLUMNS: &[Col] = &[
    col("trace_id", Hex),
    col("start_ns", Copy),
    twin("start_time", "start_ns"),
    col("end_ns", Copy),
    twin("end_time", "end_ns"),
    col("root_service", Copy),
    col("root_name", Copy),
    col("span_count", Unsigned),
    col("error", Copy),
    col("input_tokens", Copy),
    col("output_tokens", Copy),
    col("models", Copy),
    col("session_id", Copy),
    col("user_id", Copy),
];

fn scan(
    snap: &Snapshot,
    request: &ScanRequest,
    names: &[&'static str],
    limits: ScanLimits,
    stats: &ReadStats,
) -> nwdb_core::Result<EngineIter> {
    stats.scans.fetch_add(1, Ordering::SeqCst);
    let (from, to) = range(request);
    Ok(Box::new(snap.clone().scan_traces(from, to, names, limits)?))
}

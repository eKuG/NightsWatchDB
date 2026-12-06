//! The `logs` table: one row per log record.

use std::sync::atomic::Ordering;

use nwdb_core::log_schema;
use nwdb_engine::{ScanLimits, Snapshot};

use super::convert::{Conv::*, Render};
use super::{Col, EngineIter, ReadStats, Spec, col, range, twin};
use crate::ScanRequest;

pub(super) static SPEC: Spec = Spec::new(
    "logs",
    COLUMNS,
    log_schema,
    Some(("time_ns", "time")),
    None,
    scan,
);

const COLUMNS: &[Col] = &[
    col("trace_id", Hex),
    col("span_id", Hex),
    col("time_ns", Copy),
    twin("time", "time_ns"),
    col("time_unix_nano", Copy),
    col("observed_time_unix_nano", Copy),
    twin("observed_time", "observed_time_unix_nano"),
    col("severity_number", Copy),
    col("severity_text", Copy),
    col("body", Json(Render::Any)),
    col("attrs", Json(Render::Attrs)),
    col("dropped_attributes_count", Unsigned),
    col("flags", Unsigned),
    col("event_name", Copy),
    col("service_name", Dict),
    col("scope_name", Dict),
    col("scope_version", Dict),
    col("resource_schema_url", Dict),
    col("scope_schema_url", Dict),
    col("resource", Json(Render::Resource)),
    col("scope", Json(Render::Scope)),
    col("arrival", Unsigned),
    col("seq", Unsigned),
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
    Ok(Box::new(snap.clone().scan_logs(from, to, names, limits)?))
}

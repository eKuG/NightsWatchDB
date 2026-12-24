//! The `profile_samples` table: one row per profile sample, with the frames of its stack as parallel
//! lists, leaf first. The engine reads stacks and frames only when a column made from them is asked for.

use std::sync::atomic::Ordering;

use arrow_schema::SchemaRef;
use nwdb_engine::{ScanLimits, Snapshot, profile_scan_empty};

use super::convert::{Conv::*, Render};
use super::{Col, EngineIter, ReadStats, Spec, col, range, twin};
use crate::ScanRequest;

pub(super) static SPEC: Spec = Spec::new(
    "profile_samples",
    COLUMNS,
    core,
    Some(("time_ns", "time")),
    Some("service_name"),
    scan,
)
.second_key("sample_type")
// The scan shows the frames of a shared stack again at every row.
.long(&[
    "functions",
    "system_names",
    "files",
    "lines",
    "addresses",
    "mapping_files",
    "build_ids",
    "frame_types",
]);

const COLUMNS: &[Col] = &[
    twin("time", "time_ns"),
    col("time_ns", Copy),
    col("value", Copy),
    col("value_kind", Copy),
    col("sample_type", Copy),
    col("sample_unit", Copy),
    col("period_type", Copy),
    col("period_unit", Copy),
    col("period", Copy),
    col("profile_id", Hex),
    twin("profile_start", "profile_start_ns"),
    col("duration_ns", Copy),
    col("service_name", Dict),
    col("resource", Json(Render::Resource)),
    col("scope", Json(Render::Scope)),
    col("attrs", Json(Render::Attrs)),
    col("profile_attrs", Json(Render::Attrs)),
    col("trace_id", Hex),
    col("span_id", Hex),
    col("stack_id", Hex),
    col("timestamps", Copy),
    col("values", Copy),
    col("function", Copy),
    col("functions", Copy),
    col("system_names", Copy),
    col("files", Copy),
    col("lines", Copy),
    // Hex text already: a kernel address does not fit a signed 64-bit integer.
    col("addresses", Copy),
    col("mapping_files", Copy),
    col("build_ids", Copy),
    col("frame_types", Copy),
];

fn core() -> SchemaRef {
    profile_scan_empty().schema()
}

fn scan(
    snap: &Snapshot,
    request: &ScanRequest,
    names: &[&'static str],
    limits: ScanLimits,
    stats: &ReadStats,
) -> nwdb_core::Result<EngineIter> {
    stats.scans.fetch_add(1, Ordering::SeqCst);
    let (from, to) = range(request);
    // Every `equals` entry must hold, so the first one of a column is a valid hint.
    let equal = |name: &str| {
        let found = request
            .equals
            .iter()
            .find(|(i, _)| COLUMNS[*i].name == name);
        found.map(|(_, value)| value.as_str())
    };
    Ok(Box::new(snap.clone().scan_profile_samples(
        from,
        to,
        equal("service_name"),
        equal("sample_type"),
        names,
        limits,
    )?))
}

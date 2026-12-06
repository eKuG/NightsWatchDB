//! The `annotations` table: one row per annotation shown. It takes no time hint: a newer record replaces
//! or deletes an older one whatever its time, so pruning by time could show a replaced annotation again.

use std::sync::atomic::Ordering;

use nwdb_core::annotation_schema;
use nwdb_engine::{ScanLimits, Snapshot};

use super::convert::Conv::*;
use super::{Col, EngineIter, ReadStats, Spec, col, twin};
use crate::ScanRequest;

pub(super) static SPEC: Spec =
    Spec::new("annotations", COLUMNS, annotation_schema, None, None, scan);

const COLUMNS: &[Col] = &[
    col("trace_id", Hex),
    col("span_id", Hex),
    col("time_ns", Copy),
    twin("time", "time_ns"),
    col("name", Copy),
    col("source", Copy),
    col("value", Copy),
    col("label", Copy),
    col("comment", Copy),
    col("arrival", Unsigned),
];

fn scan(
    snap: &Snapshot,
    _request: &ScanRequest,
    names: &[&'static str],
    limits: ScanLimits,
    stats: &ReadStats,
) -> nwdb_core::Result<EngineIter> {
    stats.scans.fetch_add(1, Ordering::SeqCst);
    Ok(Box::new(snap.clone().scan_annotations(names, limits)?))
}

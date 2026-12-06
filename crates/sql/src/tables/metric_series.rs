//! The `metric_series` table: one row per series.

use std::sync::atomic::Ordering;

use nwdb_core::series_schema;
use nwdb_engine::{ScanLimits, Snapshot};

use super::convert::{Conv::*, Render};
use super::{Col, EngineIter, ReadStats, Spec, col};
use crate::ScanRequest;

pub(super) static SPEC: Spec = Spec::new("metric_series", COLUMNS, series_schema, None, None, scan);

const COLUMNS: &[Col] = &[
    col("series_id", Hex),
    col("name", Dict),
    col("kind", Unsigned),
    col("temporality", Unsigned),
    col("monotonic", Copy),
    col("unit", Dict),
    col("description", Dict),
    col("metadata", Json(Render::Attrs)),
    col("service_name", Dict),
    col("scope_name", Dict),
    col("scope_version", Dict),
    col("resource_schema_url", Dict),
    col("scope_schema_url", Dict),
    col("resource", Json(Render::Resource)),
    col("scope", Json(Render::Scope)),
    col("attrs", Json(Render::Attrs)),
];

fn scan(
    snap: &Snapshot,
    _request: &ScanRequest,
    names: &[&'static str],
    limits: ScanLimits,
    stats: &ReadStats,
) -> nwdb_core::Result<EngineIter> {
    stats.scans.fetch_add(1, Ordering::SeqCst);
    Ok(Box::new(snap.clone().scan_metric_series(names, limits)?))
}

//! The `metric_points` table: one row per data point, joined to `metric_series` on `series_id`.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use arrow_schema::{DataType, Field, Schema, SchemaRef};
use nwdb_core::{col as core_col, points_schema};
use nwdb_engine::{ScanLimits, Snapshot};

use super::convert::{Conv::*, Render};
use super::{Col, EngineIter, ReadStats, Spec, col, range, twin};
use crate::ScanRequest;

pub(super) static SPEC: Spec = Spec::new(
    "metric_points",
    COLUMNS,
    core,
    Some(("time_ns", "time")),
    None,
    scan,
);

const COLUMNS: &[Col] = &[
    col("series_id", Hex),
    col("time_ns", Copy),
    twin("time", "time_ns"),
    col("start_ns", Copy),
    twin("start_time", "start_ns"),
    col("flags", Unsigned),
    col("int_value", Copy),
    col("double_value", Copy),
    col("count", Unsigned),
    col("sum", Copy),
    col("min", Copy),
    col("max", Copy),
    col("bounds", Copy),
    col("bucket_counts", Unsigned),
    col("scale", Copy),
    col("zero_count", Unsigned),
    col("zero_threshold", Copy),
    col("positive_offset", Copy),
    col("negative_offset", Copy),
    col("positive_counts", Unsigned),
    col("negative_counts", Unsigned),
    col("quantiles", Copy),
    col("quantile_values", Copy),
    col("exemplars", Json(Render::Exemplars)),
];

/// The columns a points scan can return: the point columns and `series_id`.
fn core() -> SchemaRef {
    let mut fields = vec![Arc::new(Field::new(
        core_col::SERIES_ID,
        DataType::FixedSizeBinary(16),
        false,
    ))];
    fields.extend(points_schema().fields().iter().cloned());
    Arc::new(Schema::new(fields))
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
    Ok(Box::new(
        snap.clone().scan_metric_points(from, to, names, limits)?,
    ))
}

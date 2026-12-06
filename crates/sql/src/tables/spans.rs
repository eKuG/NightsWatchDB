//! The `spans` table: one row per span, one copy of a span stored more than once.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::RecordBatch;
use nwdb_core::{Error, TraceId, span_schema};
use nwdb_engine::{ScanLimits, Snapshot};

use super::convert::{Conv::*, Render};
use super::{Col, EngineIter, ReadStats, Spec, col, range, twin};
use crate::ScanRequest;

pub(super) static SPEC: Spec = Spec::new(
    "spans",
    COLUMNS,
    span_schema,
    Some(("start_ns", "start_time")),
    Some("trace_id"),
    scan,
);

const COLUMNS: &[Col] = &[
    col("trace_id", Hex),
    col("span_id", Hex),
    col("parent_span_id", Hex),
    col("start_ns", Copy),
    twin("start_time", "start_ns"),
    col("end_ns", Copy),
    twin("end_time", "end_ns"),
    col("name", Copy),
    col("kind", Copy),
    col("status_code", Copy),
    col("status_message", Copy),
    col("trace_state", Copy),
    col("flags", Unsigned),
    col("service_name", Dict),
    col("scope_name", Dict),
    col("scope_version", Dict),
    col("resource_schema_url", Dict),
    col("scope_schema_url", Dict),
    col("operation", Copy),
    col("provider", Copy),
    col("request_model", Copy),
    col("response_model", Copy),
    col("input_tokens", Copy),
    col("output_tokens", Copy),
    col("conversation_id", Copy),
    col("session_id", Copy),
    col("user_id", Copy),
    col("agent_name", Copy),
    col("tool_name", Copy),
    col("error_type", Copy),
    col("resource", Json(Render::Resource)),
    col("scope", Json(Render::Scope)),
    col("attrs", Json(Render::Attrs)),
    col("events", Json(Render::Events)),
    col("links", Json(Render::Links)),
    col("dropped_attributes_count", Unsigned),
    col("dropped_events_count", Unsigned),
    col("dropped_links_count", Unsigned),
    col("arrival", Unsigned),
];

/// A scan, or, for `trace_id = '<32 lower-case hex digits>'`, one lookup through the trace index.
fn scan(
    snap: &Snapshot,
    request: &ScanRequest,
    names: &[&'static str],
    limits: ScanLimits,
    stats: &ReadStats,
) -> nwdb_core::Result<EngineIter> {
    // Every `equals` entry of this table is on `trace_id` and must hold, so the first one decides.
    if let Some((_, value)) = request.equals.first() {
        return match canonical_trace_id(value) {
            Some(id) => lookup(snap, id, names, &limits, stats),
            // The SQL column holds exactly 32 lower-case hex digits and `=` on text compares bytes: no row
            // equals any other text.
            None => Ok(Box::new(std::iter::empty())),
        };
    }
    stats.scans.fetch_add(1, Ordering::SeqCst);
    let (from, to) = range(request);
    Ok(Box::new(snap.clone().scan_spans(from, to, names, limits)?))
}

/// The id of a text of exactly 32 digits of `0-9a-f`.
fn canonical_trace_id(text: &str) -> Option<TraceId> {
    let canonical =
        text.len() == 32 && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    canonical.then(|| text.parse().ok()).flatten()
}

fn lookup(
    snap: &Snapshot,
    id: TraceId,
    names: &[&'static str],
    limits: &ScanLimits,
    stats: &ReadStats,
) -> nwdb_core::Result<EngineIter> {
    check_stop(&limits.stop)?;
    stats.trace_lookups.fetch_add(1, Ordering::SeqCst);
    let batches = snap.get_trace(id)?.unwrap_or_default();
    // The trace is already in memory: what it takes is the state of this scan.
    let held: usize = batches.iter().map(RecordBatch::get_array_memory_size).sum();
    if held > limits.state_bytes {
        return Err(Error::invalid_argument(format!(
            "the trace needs {held} bytes of state, over the limit of {}",
            limits.state_bytes
        )));
    }
    let schema = span_schema();
    let at = names
        .iter()
        .map(|n| schema.index_of(n))
        .collect::<Result<Vec<_>, _>>()?;
    let projected = batches
        .iter()
        .map(|b| b.project(&at).map_err(Error::from))
        .collect::<Vec<_>>();
    Ok(Box::new(projected.into_iter()))
}

fn check_stop(stop: &Arc<AtomicBool>) -> nwdb_core::Result<()> {
    if stop.load(Ordering::SeqCst) {
        return Err(Error::unavailable("the scan was stopped"));
    }
    Ok(())
}

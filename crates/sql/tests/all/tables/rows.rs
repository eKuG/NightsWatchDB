//! `SELECT *` of each table is what the engine's product reads return, converted by the documented rules.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use arrow_array::builder::{FixedSizeBinaryBuilder, Float64Builder, StringBuilder, UInt64Builder};
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use nwdb_core::{SummaryBatchBuilder, annotation_schema, points_schema, series_schema};
use nwdb_engine::{Annotation, ScanLimits, Snapshot};

use super::data::{self, TRACES};
use super::reference::{self, C, expected, sorted};
use super::world::*;
use super::{common, query, run_sql};

fn limits() -> ScanLimits {
    ScanLimits {
        stop: Arc::new(AtomicBool::new(false)),
        state_bytes: 1 << 26,
    }
}

/// The span batches `get_trace` returns for every trace.
fn trace_batches(snap: &Snapshot) -> Vec<RecordBatch> {
    TRACES
        .iter()
        .flat_map(|t| {
            snap.get_trace(tid(data::id(*t)))
                .unwrap()
                .expect("the trace is known")
        })
        .collect()
}

fn log_batches(snap: &Snapshot) -> Vec<RecordBatch> {
    let mut out = Vec::new();
    let mut q = common::all_logs();
    loop {
        let page = snap.list_logs(&q).unwrap();
        out.extend(page.batches);
        match page.next {
            Some(k) => q.before = Some(k),
            None => return out,
        }
    }
}

fn summary_batch(snap: &Snapshot) -> RecordBatch {
    let mut b = SummaryBatchBuilder::new();
    for s in snap.list_traces(&common::list_all()).unwrap() {
        b.append(&s);
    }
    b.finish()
}

fn annotation_batch(rows: &[Annotation]) -> RecordBatch {
    let mut trace = FixedSizeBinaryBuilder::new(16);
    let mut span = FixedSizeBinaryBuilder::new(8);
    let (mut name, mut source) = (StringBuilder::new(), StringBuilder::new());
    let (mut label, mut comment) = (StringBuilder::new(), StringBuilder::new());
    let mut value = Float64Builder::new();
    let mut arrival = UInt64Builder::new();
    let mut time = Vec::new();
    for a in rows {
        trace.append_value(a.trace_id.0).unwrap();
        match a.span_id {
            Some(s) => span.append_value(s.0).unwrap(),
            None => span.append_null(),
        }
        name.append_value(&a.name);
        source.append_value(&a.source);
        label.append_option(a.label.as_deref());
        comment.append_option(a.comment.as_deref());
        value.append_option(a.value);
        arrival.append_value(a.arrival);
        time.push(a.time_ns);
    }
    let columns: Vec<ArrayRef> = vec![
        Arc::new(trace.finish()),
        Arc::new(span.finish()),
        Arc::new(name.finish()),
        Arc::new(source.finish()),
        Arc::new(Int64Array::from(time)),
        Arc::new(value.finish()),
        Arc::new(label.finish()),
        Arc::new(comment.finish()),
        Arc::new(arrival.finish()),
    ];
    RecordBatch::try_new(annotation_schema(), columns).unwrap()
}

/// The names of the columns of a SQL result.
fn result_names(w: &World, text: &str) -> Vec<String> {
    let batches = run_sql(w, text).unwrap();
    batches[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

fn check(w: &World, table: &str, columns: &[C], raws: &[RecordBatch]) {
    let want = sorted(expected(columns, raws));
    let got = sorted(query(w, &format!("SELECT * FROM {table}")));
    assert_eq!(
        result_names(w, &format!("SELECT * FROM {table}")),
        reference::names(columns),
        "{table}: columns"
    );
    assert!(!want.is_empty(), "{table}: the data set has no rows");
    assert_eq!(got.len(), want.len(), "{table}: row count");
    for (g, w) in got.iter().zip(&want) {
        assert_eq!(g, w, "{table}");
    }
}

fn world() -> World {
    let mut w = World::open();
    data::rich(&mut w);
    w
}

#[test]
fn spans_are_what_get_trace_returns_for_every_trace() {
    let w = world();
    let snap = w.engine.snapshot();
    // The data set has copies of spans and a trace in several parts and in the buffers.
    assert!(!snap.split_traces().is_empty(), "no trace is split");
    check(&w, "spans", &reference::spans(), &trace_batches(&snap));
}

#[test]
fn traces_are_what_list_traces_returns() {
    let w = world();
    let snap = w.engine.snapshot();
    check(&w, "traces", &reference::traces(), &[summary_batch(&snap)]);
}

#[test]
fn logs_are_what_list_logs_returns() {
    let w = world();
    let snap = w.engine.snapshot();
    check(&w, "logs", &reference::logs(), &log_batches(&snap));
}

#[test]
fn annotations_are_what_the_snapshot_shows_for_every_trace() {
    let w = world();
    let snap = w.engine.snapshot();
    let mut shown = Vec::new();
    for t in TRACES {
        let (rows, more) = snap.annotations(tid(data::id(t)), usize::MAX).unwrap();
        assert!(!more);
        shown.extend(rows);
    }
    // Deleted and replaced annotations are not rows.
    assert!(shown.iter().all(|a| !a.delete));
    check(
        &w,
        "annotations",
        &reference::annotations(),
        &[annotation_batch(&shown)],
    );
}

fn all_names(schema: arrow_schema::SchemaRef, skip: &[&str], extra: &[&str]) -> Vec<String> {
    let mut v: Vec<String> = extra.iter().map(|s| (*s).to_string()).collect();
    v.extend(
        schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .filter(|n| !skip.contains(&n.as_str())),
    );
    v
}

fn scan_all(names: &[String], f: impl FnOnce(&[&str]) -> Vec<RecordBatch>) -> Vec<RecordBatch> {
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    f(&refs)
}

#[test]
fn metric_series_and_points_are_what_the_scans_return() {
    let w = world();
    let snap = w.engine.snapshot();
    let names = all_names(series_schema(), &["first_point", "points"], &[]);
    let raw = scan_all(&names, |n| {
        snap.clone()
            .scan_metric_series(n, limits())
            .unwrap()
            .map(Result::unwrap)
            .collect()
    });
    check(&w, "metric_series", &reference::series(), &raw);

    let names = all_names(points_schema(), &[], &["series_id"]);
    let raw = scan_all(&names, |n| {
        snap.clone()
            .scan_metric_points(i64::MIN, i64::MAX, n, limits())
            .unwrap()
            .map(Result::unwrap)
            .collect()
    });
    check(&w, "metric_points", &reference::points(), &raw);
}

#[test]
fn metric_series_and_points_agree_with_the_product_metric_reads() {
    let w = world();
    let snap = w.engine.snapshot();
    // The series the metric API lists for a stream, as the API renders their attributes.
    let page = snap
        .metric_series(&nwdb_engine::SeriesQuery {
            stream: common::sel("m.cpu"),
            from_ns: i64::MIN,
            to_ns: i64::MAX,
            after: None,
            limit: 100,
            max_bytes: usize::MAX,
            filter: &|_| true,
        })
        .unwrap();
    let mut want: Vec<Vec<Option<String>>> = page
        .series
        .iter()
        .map(|s| {
            vec![
                Some(s.series_id.iter().map(|b| format!("{b:02x}")).collect()),
                Some(reference::rendered(reference::J::Attrs, &s.attrs)),
                s.resource
                    .as_ref()
                    .map(|r| reference::rendered(reference::J::Resource, r)),
                s.scope
                    .as_ref()
                    .map(|r| reference::rendered(reference::J::Scope, r)),
            ]
        })
        .collect();
    want.sort();
    assert!(want.len() >= 3);
    let got = sorted(query(
        &w,
        "SELECT series_id, attrs, resource, scope FROM metric_series WHERE name = 'm.cpu'",
    ));
    assert_eq!(got, want);
}

fn exemplar_members(message: &[u8]) -> String {
    let mut out = Vec::new();
    nwdb_otlp::write_exemplar_members(&mut out, message).unwrap();
    String::from_utf8(out).unwrap()
}

#[test]
fn exemplars_are_what_the_metric_api_reads() {
    let w = world();
    let snap = w.engine.snapshot();
    let exemplars = common::exemplars_of(&snap, "m.lat", 0, 1_000);
    assert_eq!(exemplars.len(), 1);
    let got = query(
        &w,
        "SELECT time_ns, exemplars FROM metric_points WHERE exemplars IS NOT NULL",
    );
    assert_eq!(
        got,
        vec![vec![
            Some(exemplars[0].0.to_string()),
            // One exemplar of the column: the API writes its members, SQL the array of objects.
            Some(format!("[{{{}}}]", exemplar_members(&exemplars[0].1))),
        ]]
    );
}

//! `Snapshot::scan_metric_points` and `Snapshot::scan_metric_series`: every
//! visible point once (the first copy of a duplicate), every series once, in
//! a time range hint, with the columns asked for, whatever state they are in.

mod common;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int32Type, Int64Type, UInt8Type, UInt32Type, UInt64Type};
use arrow_array::{Array, ArrayAccessor, ArrayRef, RecordBatch, StringArray};
use arrow_schema::DataType;
use common::*;
use nwdb_core::{
    BatchLimits, Error, METRIC_WINDOW_NS, col, metric_schema, points_schema, series_schema,
};
use nwdb_engine::{Engine, MetricFn, ScanLimits, Snapshot, Stage};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

const W: i64 = METRIC_WINDOW_NS;

type Key = ([u8; 16], i64);

fn limits() -> ScanLimits {
    ScanLimits {
        stop: Arc::new(AtomicBool::new(false)),
        state_bytes: 16 << 20,
    }
}

/// The columns a point row is compared on.
const POINT_COLS: [&str; 15] = [
    col::SERIES_ID,
    col::TIME_NS,
    col::START_NS,
    col::FLAGS,
    col::INT_VALUE,
    col::DOUBLE_VALUE,
    col::COUNT,
    col::BOUNDS,
    col::BUCKET_COUNTS,
    col::SCALE,
    col::ZERO_COUNT,
    col::ZERO_THRESHOLD,
    col::POSITIVE_OFFSET,
    col::POSITIVE_COUNTS,
    col::EXEMPLARS,
];

/// A point of kind `k` (gauge, sum, delta sum, histogram, exponential
/// histogram or summary) of series `series`.
fn pt(k: usize, series: usize, time: i64, v: i64) -> TMetric {
    let a = format!("s{series}");
    let mut m = match k % 6 {
        0 => TMetric::gauge("g", &a, time, v),
        1 => TMetric::counter("c", &a, 0, time, v),
        2 => TMetric::delta("d", &a, time.saturating_sub(1), time, v),
        3 => TMetric::histogram("h", &a, 0, time, &[1.0, 2.0], &[v as u64, 1, 2]),
        4 => TMetric::exponential("x", &a, time, 0, 1, &[v as u64, 1]),
        _ => TMetric {
            kind: 11,
            temporality: 0,
            int: None,
            double: Some(v as f64),
            count: Some(v as u64),
            ..TMetric::gauge("m", &a, time, v)
        },
    };
    m.description = Some(format!("{}/{a}", m.name));
    m
}

fn opt<T: arrow_array::ArrowPrimitiveType>(a: &ArrayRef, i: usize) -> Option<T::Native> {
    let p = a.as_primitive::<T>();
    p.is_valid(i).then(|| p.value(i))
}

fn list<T: arrow_array::ArrowPrimitiveType>(a: &ArrayRef, i: usize) -> Option<Vec<T::Native>> {
    let l = a.as_list::<i32>();
    l.is_valid(i)
        .then(|| l.value(i).as_primitive::<T>().values().to_vec())
}

/// What a point is compared on besides its key, as text.
#[allow(clippy::too_many_arguments)]
fn text(
    start: i64,
    flags: u32,
    int: Option<i64>,
    double: Option<f64>,
    count: Option<u64>,
    bounds: Option<Vec<f64>>,
    buckets: Option<Vec<u64>>,
    scale: Option<i32>,
    zero_count: Option<u64>,
    zero_threshold: Option<f64>,
    pos_offset: Option<i32>,
    pos_counts: Option<Vec<u64>>,
    exemplars: Option<Vec<u8>>,
) -> String {
    format!(
        "{:?}",
        (
            (start, flags, int, double, count, bounds, buckets),
            (
                scale,
                zero_count,
                zero_threshold,
                pos_offset,
                pos_counts,
                exemplars
            ),
        )
    )
}

fn model_text(m: &TMetric) -> String {
    text(
        m.start,
        m.flags,
        m.int,
        m.double,
        m.count,
        m.bounds.clone(),
        m.bucket_counts.clone(),
        m.scale,
        m.zero_count,
        m.zero_threshold,
        m.positive_offset,
        m.positive_counts.clone(),
        m.exemplars.clone(),
    )
}

/// The points the model says are visible: the first copy ingested of each
/// (series, time), which is the first in snapshot order.
fn expected(rows: &[TMetric]) -> Vec<(Key, String)> {
    let mut m: BTreeMap<Key, String> = BTreeMap::new();
    for r in rows {
        m.entry((r.series_id(), r.time))
            .or_insert_with(|| model_text(r));
    }
    m.into_iter().collect()
}

fn collect(snap: &Snapshot, from: i64, to: i64, cols: &[&str]) -> Vec<RecordBatch> {
    snap.clone()
        .scan_metric_points(from, to, cols, limits())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

/// The rows a scan returned, as (key, text), in the order returned.
fn scan_points(snap: &Snapshot, from: i64, to: i64) -> Vec<(Key, String)> {
    let mut out = Vec::new();
    for b in collect(snap, from, to, &POINT_COLS) {
        let c = |i: usize| b.column(i);
        for i in 0..b.num_rows() {
            let sid: [u8; 16] = c(0).as_fixed_size_binary().value(i).try_into().unwrap();
            let t = c(1).as_primitive::<Int64Type>().value(i);
            let ex = c(14).as_binary::<i64>();
            out.push((
                (sid, t),
                text(
                    c(2).as_primitive::<Int64Type>().value(i),
                    c(3).as_primitive::<UInt32Type>().value(i),
                    opt::<Int64Type>(c(4), i),
                    opt::<Float64Type>(c(5), i),
                    opt::<UInt64Type>(c(6), i),
                    list::<Float64Type>(c(7), i),
                    list::<UInt64Type>(c(8), i),
                    opt::<Int32Type>(c(9), i),
                    opt::<UInt64Type>(c(10), i),
                    opt::<Float64Type>(c(11), i),
                    opt::<Int32Type>(c(12), i),
                    list::<UInt64Type>(c(13), i),
                    ex.is_valid(i).then(|| ex.value(i).to_vec()),
                ),
            ));
        }
    }
    out
}

/// The scan of everything is exactly the model: each visible point once, the
/// first copy.
fn assert_all(snap: &Snapshot, rows: &[TMetric], what: &str) {
    let mut got = scan_points(snap, i64::MIN, i64::MAX);
    got.sort();
    assert_eq!(got, expected(rows), "{what}");
}

/// Every point of the model in `from..=to` is returned as the model has it,
/// nothing is returned twice, and nothing that is not in the model.
fn assert_range(snap: &Snapshot, rows: &[TMetric], from: i64, to: i64) {
    let all: BTreeMap<Key, String> = expected(rows).into_iter().collect();
    let mut got: BTreeMap<Key, String> = BTreeMap::new();
    for (k, v) in scan_points(snap, from, to) {
        assert_eq!(all.get(&k), Some(&v), "range {from}..={to}: a wrong row");
        assert!(got.insert(k, v).is_none(), "range {from}..={to}: a repeat");
    }
    for (k, v) in &all {
        if (from..=to).contains(&k.1) {
            assert_eq!(got.get(k), Some(v), "range {from}..={to}: lost {}", k.1);
        }
    }
}

fn ingest(e: &Engine, rows: &mut Vec<TMetric>, new: Vec<TMetric>, per_batch: usize) {
    ingest_metrics(e, &new, per_batch).unwrap();
    rows.extend(new);
}

/// Points of every kind in `windows` windows: `n` series each, at a few times.
fn spread(windows: i64, series: usize, salt: i64) -> Vec<TMetric> {
    spread_at(windows, series, salt, 0)
}

/// [`spread`] with every time `shift` later: other points, unless `shift` is 0.
fn spread_at(windows: i64, series: usize, salt: i64, shift: i64) -> Vec<TMetric> {
    let mut out = Vec::new();
    for w in 0..windows {
        for s in 0..series {
            for (j, off) in [5i64, 17, 90_000].iter().enumerate() {
                let t = w * W + off + shift;
                out.push(pt(s + w as usize, s, t, salt + (s * 10 + j) as i64));
            }
        }
    }
    out
}

#[test]
fn parts_only() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut rows = Vec::new();
    ingest(&e, &mut rows, spread(2, 12, 0), 5);
    e.flush().unwrap();
    ingest(&e, &mut rows, spread(2, 12, 1_000), 7);
    e.flush().unwrap();
    assert!(e.stats().metric_parts >= 4 && e.stats().metrics_buffered == 0);
    assert_all(&e.snapshot(), &rows, "parts only");
    // Every kind is there.
    let kinds: std::collections::BTreeSet<_> = rows.iter().map(|r| r.kind).collect();
    assert_eq!(
        kinds.len(),
        5,
        "gauge, sum, histogram, exponential, summary"
    );
    e.shutdown().unwrap();
}

#[test]
fn active_buffer_only() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut rows = Vec::new();
    ingest(&e, &mut rows, spread(3, 12, 0), 4);
    assert_eq!(e.stats().metric_parts, 0);
    assert_all(&e.snapshot(), &rows, "active only");
    e.shutdown().unwrap();
}

#[test]
fn parts_and_buffers_together() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut rows = Vec::new();
    ingest(&e, &mut rows, spread(3, 8, 0), 6);
    e.flush().unwrap();
    ingest(&e, &mut rows, spread(2, 8, 500), 6);
    assert!(e.stats().metric_parts > 0 && e.stats().metrics_buffered > 0);
    assert_all(&e.snapshot(), &rows, "parts and active");
    e.shutdown().unwrap();
}

#[test]
fn the_frozen_buffer_the_active_buffer_and_parts_are_each_seen_once() {
    let dir = tempfile::tempdir().unwrap();
    let seen: Arc<Mutex<Vec<(Stage, Snapshot)>>> = Arc::default();
    let engine: Arc<Mutex<Option<Engine>>> = Arc::default();
    // Ingested while the first buffer is frozen: some copy points of it.
    let extra: Vec<TMetric> = (0..6)
        .map(|i| pt(i, i, 7 + i as i64, 4_000 + i as i64))
        .collect();
    let mut o = opts(dir.path());
    let (s, en, ex) = (seen.clone(), engine.clone(), extra.clone());
    o.stage_hook = Some(Arc::new(move |stage| {
        let e = en.lock().unwrap().clone();
        if let Some(e) = e {
            if stage == Stage::FlushFrozen {
                ingest_metrics(&e, &ex, 0).unwrap();
            }
            s.lock().unwrap().push((stage, e.snapshot()));
        }
        Ok(())
    }));
    let e = open(o);
    let mut rows = Vec::new();
    ingest(&e, &mut rows, spread(2, 6, 0), 5);
    e.flush().unwrap();
    *engine.lock().unwrap() = Some(e.clone());
    ingest(&e, &mut rows, spread_at(2, 6, 100, 3), 5);
    e.flush().unwrap();
    rows.extend(extra.iter().cloned());
    *engine.lock().unwrap() = None;

    let seen = seen.lock().unwrap();
    let stages: Vec<Stage> = seen.iter().map(|s| s.0).collect();
    assert!(stages.contains(&Stage::FlushFrozen) && stages.contains(&Stage::Committed));
    for (stage, snap) in seen.iter() {
        // The extra points arrive during the flush: the snapshots before the
        // hook ingested them do not have them, the others do.
        let have_extra =
            snap.clone()
                .scan_metric_points(i64::MIN, i64::MAX, &[col::TIME_NS], limits());
        let n: usize = have_extra.unwrap().map(|b| b.unwrap().num_rows()).sum();
        let with = expected(&rows).len();
        let without = expected(&rows[..rows.len() - extra.len()]).len();
        assert!(n == with || n == without, "{stage:?}: {n} rows");
        let model = if n == with {
            &rows[..]
        } else {
            &rows[..rows.len() - extra.len()]
        };
        assert_all(snap, model, &format!("{stage:?}"));
    }
    assert_all(&e.snapshot(), &rows, "after the flush");
    e.shutdown().unwrap();
}

#[test]
fn after_a_merge() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(compact_opts(dir.path()));
    let mut rows = Vec::new();
    for i in 0..6 {
        ingest(&e, &mut rows, spread(1, 6, i * 100), 6);
        e.flush().unwrap();
    }
    let before = e.stats().metric_parts;
    compact_fully(&e);
    assert!(e.stats().metric_parts < before, "nothing was merged");
    assert_all(&e.snapshot(), &rows, "after a merge");
    e.shutdown().unwrap();
}

#[test]
fn across_many_windows() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut rows = Vec::new();
    for w in 0..40i64 {
        ingest(&e, &mut rows, vec![pt(w as usize, 1, w * W + 3, w)], 0);
        if w % 3 == 0 && w < 39 {
            e.flush().unwrap();
        }
    }
    assert!(e.stats().metric_parts >= 10 && e.stats().metrics_buffered > 0);
    assert_all(&e.snapshot(), &rows, "many windows");
    e.shutdown().unwrap();
}

/// The value the product query keeps for the one point of series "s" at `t`.
fn product_value(s: &Snapshot, t: i64) -> f64 {
    let a = query_all(s, "g", (t - 1, t, 1), MetricFn::Last).unwrap();
    a.cells[0].expect("a valued point")
}

fn scan_values(s: &Snapshot) -> Vec<(i64, i64)> {
    let mut out = Vec::new();
    for b in collect(s, i64::MIN, i64::MAX, &[col::TIME_NS, col::INT_VALUE]) {
        let (t, v) = (
            b.column(0).as_primitive::<Int64Type>(),
            b.column(1).as_primitive::<Int64Type>(),
        );
        out.extend((0..b.num_rows()).map(|i| (t.value(i), v.value(i))));
    }
    out.sort();
    out
}

/// The same (series, time) ingested as copies 1, 2 and 3, with flushes (`F`)
/// and merges (`C`) between, as the layout says: one row, the first copy,
/// which is what the product query keeps. A second point beside it is there
/// once.
#[test]
fn a_duplicate_is_one_row_and_the_first_copy() {
    let t = 1_000;
    for layout in [
        "123", "1F23", "1F2F3", "123F", "1F2F3F", "1F2F3FC", "12F3", "1F23F", "1F2F3F4",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let e = open(compact_opts(dir.path()));
        for op in layout.chars() {
            match op {
                'F' => e.flush().unwrap(),
                'C' => {
                    compact_fully(&e);
                }
                d => {
                    let v = d.to_digit(10).unwrap() as i64;
                    let rows = [
                        TMetric::gauge("g", "a", t, v),
                        TMetric::gauge("g", "a", t + 50, 10 * v),
                    ];
                    ingest_metrics(&e, &rows, 0).unwrap();
                }
            }
        }
        let s = e.snapshot();
        let got = scan_values(&s);
        assert_eq!(got, [(t, 1), (t + 50, 10)], "{layout}");
        assert_eq!(product_value(&s, t), 1.0, "{layout}");
        assert_eq!(product_value(&s, t + 50), 10.0, "{layout}");
        e.shutdown().unwrap();
    }
}

/// A later copy in a part the range leaves out cannot hide the first copy,
/// and the first copy wins in every range that contains the point; the row
/// is the one the product query keeps.
#[test]
fn the_first_copy_wins_in_every_range() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let g = |t, v| TMetric::gauge("g", "a", t, v);
    // Part 1: times 10, 20. Part 2: 20, 30 (copy of 20). Part 3: 10, 40
    // (copy of 10). Buffer: 30, 40, 50 (copies of 30 and 40).
    for rows in [
        vec![g(10, 1), g(20, 1)],
        vec![g(20, 2), g(30, 2)],
        vec![g(10, 3), g(40, 3)],
    ] {
        ingest_metrics(&e, &rows, 0).unwrap();
        e.flush().unwrap();
    }
    ingest_metrics(&e, &[g(30, 4), g(40, 4), g(50, 4)], 0).unwrap();
    let want: BTreeMap<i64, i64> = [(10, 1), (20, 1), (30, 2), (40, 3), (50, 4)]
        .into_iter()
        .collect();
    let s = e.snapshot();
    for from in [i64::MIN, 0, 10, 11, 20, 21, 30, 31, 40, 41, 50, 51] {
        for to in [i64::MIN, 9, 10, 19, 20, 30, 39, 40, 50, i64::MAX] {
            let mut got: Vec<(i64, i64)> = Vec::new();
            for b in collect(&s, from, to, &[col::TIME_NS, col::INT_VALUE]) {
                let (t, v) = (
                    b.column(0).as_primitive::<Int64Type>(),
                    b.column(1).as_primitive::<Int64Type>(),
                );
                got.extend((0..b.num_rows()).map(|i| (t.value(i), v.value(i))));
            }
            got.sort();
            for (t, v) in &want {
                if (from..=to).contains(t) {
                    assert!(got.contains(&(*t, *v)), "{from}..={to}: {t} is {got:?}");
                }
            }
            for (t, v) in &got {
                assert_eq!(want.get(t), Some(v), "{from}..={to}: {got:?}");
            }
            let mut times: Vec<i64> = got.iter().map(|r| r.0).collect();
            times.dedup();
            assert_eq!(times.len(), got.len(), "{from}..={to}: a repeat in {got:?}");
        }
    }
    for (t, v) in &want {
        assert_eq!(product_value(&s, *t), *v as f64, "the product keeps {t}");
    }
    e.shutdown().unwrap();
}

/// Rows flagged "no recorded value" are returned, with their flags.
#[test]
fn flagged_points_are_returned_like_any_other() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut rows = Vec::new();
    ingest(
        &e,
        &mut rows,
        vec![
            pt(0, 1, 10, 1).flagged(),
            pt(0, 1, 20, 2),
            pt(1, 2, 10, 3).flagged(),
        ],
        0,
    );
    e.flush().unwrap();
    ingest(&e, &mut rows, vec![pt(0, 1, 30, 4).flagged()], 0);
    assert_all(&e.snapshot(), &rows, "flagged");
    let flags: usize = collect(&e.snapshot(), i64::MIN, i64::MAX, &[col::FLAGS])
        .iter()
        .map(|b| {
            let f = b.column(0).as_primitive::<UInt32Type>();
            (0..b.num_rows()).filter(|&i| f.value(i) & 1 == 1).count()
        })
        .sum();
    assert_eq!(flags, 3);
    e.shutdown().unwrap();
}

/// A snapshot keeps returning what it saw, after a flush, a merge and a
/// retention pass have replaced and removed the parts under it.
#[test]
fn a_snapshot_is_unchanged_by_flush_merge_and_retention() {
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(0));
    let mut o = compact_opts(dir.path());
    o.retention = Some(Duration::from_nanos(10_000));
    let n = now.clone();
    o.clock = Some(Arc::new(move || n.load(Ordering::SeqCst)));
    let e = open(o);
    let mut rows = Vec::new();
    for i in 0..3 {
        ingest(&e, &mut rows, spread(2, 5, i * 100), 5);
        e.flush().unwrap();
    }
    ingest(&e, &mut rows, spread(2, 5, 7), 5);
    let before = e.snapshot();
    let model = rows.clone();
    assert_all(&before, &model, "before");

    e.flush().unwrap();
    assert_all(&before, &model, "after the flush");
    ingest(&e, &mut rows, spread(2, 5, 9_000), 5);
    e.flush().unwrap();
    compact_fully(&e);
    assert_all(&before, &model, "after the merge");
    now.store(100 * W, Ordering::SeqCst);
    e.run_maintenance().unwrap();
    assert_eq!(e.stats().metric_parts, 0, "retention removed nothing");
    assert_all(&before, &model, "after retention");
    assert_all(&e.snapshot(), &[], "a new snapshot has nothing left");
    e.shutdown().unwrap();
}

/// Boundaries on a point's time, on a part's first and last time, on the
/// ends of a window and at the ends of `i64`, with parts and the buffer.
#[test]
fn a_range_never_loses_a_point_inside_it() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut rows = Vec::new();
    let times = [i64::MIN, 0, 1, W - 1, W, W + 1, 3 * W - 1, 3 * W, i64::MAX];
    for (i, &t) in times.iter().enumerate() {
        ingest(&e, &mut rows, vec![pt(i, i % 2, t, i as i64)], 0);
        if i % 2 == 0 {
            e.flush().unwrap();
        }
    }
    ingest(&e, &mut rows, vec![pt(0, 0, W, 99)], 0);
    let s = e.snapshot();
    let mut edges: Vec<i64> = times.to_vec();
    edges.extend(times.iter().filter_map(|t| t.checked_add(1)));
    edges.extend(times.iter().filter_map(|t| t.checked_sub(1)));
    for &from in &edges {
        for &to in &edges {
            assert_range(&s, &rows, from, to);
        }
    }
    assert!(scan_points(&s, 5, 4).is_empty(), "from > to is nothing");
    e.shutdown().unwrap();
}

fn strings(c: &ArrayRef) -> Vec<Option<String>> {
    let d = c
        .as_dictionary::<Int32Type>()
        .downcast_dict::<StringArray>()
        .unwrap();
    (0..c.len())
        .map(|i| c.is_valid(i).then(|| d.value(i).to_string()))
        .collect()
}

/// A series as the tests tell it apart.
type Srow = (
    [u8; 16],
    String,
    u8,
    u8,
    bool,
    String,
    Option<String>,
    Vec<u8>,
);

const SERIES_COLS: [&str; 8] = [
    col::SERIES_ID,
    col::NAME,
    col::KIND,
    col::TEMPORALITY,
    col::MONOTONIC,
    col::UNIT,
    col::DESCRIPTION,
    col::ATTRS,
];

fn series_batches(snap: &Snapshot, cols: &[&str]) -> Vec<RecordBatch> {
    snap.clone()
        .scan_metric_series(cols, limits())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

/// The series a scan returned, in the order returned.
fn scan_series(snap: &Snapshot) -> Vec<Srow> {
    let mut out = Vec::new();
    for b in series_batches(snap, &SERIES_COLS) {
        let name = strings(b.column(1));
        let unit = strings(b.column(5));
        let desc = strings(b.column(6));
        let attrs = b.column(7).as_binary::<i64>();
        for i in 0..b.num_rows() {
            out.push((
                b.column(0)
                    .as_fixed_size_binary()
                    .value(i)
                    .try_into()
                    .unwrap(),
                name[i].clone().unwrap(),
                b.column(2).as_primitive::<UInt8Type>().value(i),
                b.column(3).as_primitive::<UInt8Type>().value(i),
                b.column(4).as_boolean().value(i),
                unit[i].clone().unwrap(),
                desc[i].clone(),
                attrs.value(i).to_vec(),
            ));
        }
    }
    out
}

/// The series of the model, each as its first copy has it.
fn expected_series(rows: &[TMetric]) -> Vec<Srow> {
    let mut m: BTreeMap<[u8; 16], Srow> = BTreeMap::new();
    for r in rows {
        m.entry(r.series_id()).or_insert_with(|| {
            (
                r.series_id(),
                r.name.clone(),
                r.kind,
                r.temporality,
                r.monotonic,
                r.unit.clone(),
                r.description.clone(),
                r.attrs.clone(),
            )
        });
    }
    m.into_values().collect()
}

fn assert_series(snap: &Snapshot, rows: &[TMetric], what: &str) {
    let mut got = scan_series(snap);
    got.sort();
    assert_eq!(got, expected_series(rows), "{what}");
}

/// Joining the points to the series on `series_id` gives each point its
/// metric name and its attributes.
#[test]
fn a_points_series_id_joins_to_its_series() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut rows = Vec::new();
    ingest(&e, &mut rows, spread(3, 10, 0), 8);
    e.flush().unwrap();
    ingest(&e, &mut rows, spread(3, 10, 300), 8);
    e.flush().unwrap();
    ingest(&e, &mut rows, spread(2, 10, 700), 8);
    let s = e.snapshot();
    let by_id: BTreeMap<[u8; 16], (String, Vec<u8>)> = scan_series(&s)
        .into_iter()
        .map(|r| (r.0, (r.1, r.7)))
        .collect();
    let mut joined = Vec::new();
    for b in collect(&s, i64::MIN, i64::MAX, &[col::SERIES_ID, col::TIME_NS]) {
        for i in 0..b.num_rows() {
            let sid: [u8; 16] = b
                .column(0)
                .as_fixed_size_binary()
                .value(i)
                .try_into()
                .unwrap();
            let t = b.column(1).as_primitive::<Int64Type>().value(i);
            let (name, attrs) = by_id
                .get(&sid)
                .expect("a point of an unknown series")
                .clone();
            joined.push((name, attrs, t));
        }
    }
    joined.sort();
    let mut want: Vec<(String, Vec<u8>, i64)> = expected(&rows)
        .into_iter()
        .map(|(k, _)| {
            let r = rows
                .iter()
                .find(|r| (r.series_id(), r.time) == k)
                .expect("a model point");
            (r.name.clone(), r.attrs.clone(), r.time)
        })
        .collect();
    want.sort();
    assert_eq!(joined, want);
    // And each point's id is the id of the series of its row.
    let mut got = scan_points(&s, i64::MIN, i64::MAX);
    got.sort();
    assert_eq!(got, expected(&rows));
    e.shutdown().unwrap();
}

/// One row per series however many parts and buffers hold it.
#[test]
fn a_series_in_many_parts_and_buffers_is_one_row() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut rows = Vec::new();
    for i in 0..30 {
        ingest(&e, &mut rows, spread(2, 9, i * 10), 9);
        e.flush().unwrap();
    }
    ingest(&e, &mut rows, spread(1, 12, 5), 9);
    e.flush().unwrap();
    ingest(&e, &mut rows, spread(2, 14, 6), 9);
    assert!(e.stats().metric_parts >= 60);
    assert_series(&e.snapshot(), &rows, "many parts and the buffer");
    let n = scan_series(&e.snapshot()).len();
    assert_eq!(n, expected_series(&rows).len());
    e.shutdown().unwrap();
}

/// A series' fields are those of the first input that holds it. Descriptions
/// are not part of identity, so copies of a series can differ between parts.
#[test]
fn a_series_has_the_fields_of_the_first_input_that_holds_it() {
    for merge in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let e = open(compact_opts(dir.path()));
        let mut rows = Vec::new();
        let with = |t: i64, d: &str| {
            let mut m = TMetric::gauge("g", "x", t, t);
            m.description = Some(d.into());
            m
        };
        for (i, d) in ["first", "second", "third"].iter().enumerate() {
            ingest(&e, &mut rows, vec![with(10 + i as i64, d)], 0);
            e.flush().unwrap();
        }
        // In the buffer: a later copy of x, and a series that is only there.
        ingest(&e, &mut rows, vec![with(99, "buffer")], 0);
        let mut y = TMetric::gauge("g", "y", 500, 1);
        y.description = Some("late point".into());
        let mut y_early = TMetric::gauge("g", "y", 100, 2);
        y_early.description = Some("early point".into());
        ingest(&e, &mut rows, vec![y, y_early], 0);
        if merge {
            compact_fully(&e);
        }
        let got = scan_series(&e.snapshot());
        let desc = |attrs: &str| {
            got.iter()
                .filter(|r| r.7 == attrs.as_bytes())
                .map(|r| r.6.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(desc("x"), [Some("first".to_string())], "merge: {merge}");
        // The first buffered input is the series' earliest buffered point.
        assert_eq!(
            desc("y"),
            [Some("early point".to_string())],
            "merge: {merge}"
        );
        let b = e.snapshot();
        e.flush().unwrap();
        assert_eq!(scan_series(&b), got, "a snapshot is unchanged by the flush");
        let after = scan_series(&e.snapshot());
        assert_eq!(after, got, "the flush keeps the fields");
        e.shutdown().unwrap();
    }
}

fn names(b: &RecordBatch) -> Vec<String> {
    b.schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

fn mixed(dir: &std::path::Path) -> (Engine, Vec<TMetric>) {
    let e = open(opts(dir));
    let mut rows = Vec::new();
    ingest(&e, &mut rows, spread(3, 6, 0), 5);
    e.flush().unwrap();
    ingest(&e, &mut rows, spread(2, 6, 50), 5);
    (e, rows)
}

fn points_columns() -> Vec<String> {
    let mut v: Vec<String> = points_schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    v.push(col::SERIES_ID.into());
    v
}

fn series_columns() -> Vec<String> {
    series_schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .filter(|n| n != col::FIRST_POINT && n != col::POINTS)
        .collect()
}

#[test]
fn point_columns_follow_the_request_in_order_and_type() {
    let dir = tempfile::tempdir().unwrap();
    let (e, rows) = mixed(dir.path());
    let all = points_columns();
    let mut ask: Vec<&str> = all.iter().map(String::as_str).collect();
    ask.reverse();
    let metric = metric_schema();
    for ask in [
        ask.clone(),
        vec![col::TIME_NS],
        vec![col::SERIES_ID, col::EXEMPLARS],
    ] {
        let batches = collect(&e.snapshot(), i64::MIN, i64::MAX, &ask);
        assert!(!batches.is_empty());
        for b in &batches {
            assert_eq!(names(b), ask);
            for (i, n) in ask.iter().enumerate() {
                let f = metric.field_with_name(n).unwrap();
                assert_eq!(b.schema().field(i).data_type(), f.data_type(), "{n}");
                if !f.is_nullable() {
                    assert_eq!(b.column(i).null_count(), 0, "{n}");
                }
            }
        }
    }
    assert_eq!(
        metric.field_with_name(col::SERIES_ID).unwrap().data_type(),
        &DataType::FixedSizeBinary(16)
    );
    let n: usize = collect(&e.snapshot(), i64::MIN, i64::MAX, &[])
        .iter()
        .map(|b| {
            assert_eq!(b.num_columns(), 0);
            b.num_rows()
        })
        .sum();
    assert_eq!(n, expected(&rows).len());
    let refuse = |cols: &[&str]| {
        e.snapshot()
            .scan_metric_points(i64::MIN, i64::MAX, cols, limits())
            .map(|_| ())
            .unwrap_err()
    };
    for bad in [
        vec!["nope"],
        vec![col::NAME],
        vec![col::TIME_NS, col::TIME_NS],
        vec![col::SERIES_ID, col::FLAGS, col::SERIES_ID],
    ] {
        assert!(matches!(refuse(&bad), Error::InvalidArgument(_)), "{bad:?}");
    }
    e.shutdown().unwrap();
}

#[test]
fn series_columns_follow_the_request_in_order_and_type() {
    let dir = tempfile::tempdir().unwrap();
    let (e, rows) = mixed(dir.path());
    let all = series_columns();
    assert_eq!(all.len(), 16);
    let mut ask: Vec<&str> = all.iter().map(String::as_str).collect();
    ask.reverse();
    let schema = series_schema();
    for ask in [
        ask.clone(),
        vec![col::NAME],
        vec![col::METADATA, col::SERIES_ID, col::ATTRS],
    ] {
        let batches = series_batches(&e.snapshot(), &ask);
        assert!(!batches.is_empty());
        for b in &batches {
            assert_eq!(names(b), ask);
            for (i, n) in ask.iter().enumerate() {
                let f = schema.field_with_name(n).unwrap();
                assert_eq!(b.schema().field(i).data_type(), f.data_type(), "{n}");
                if !f.is_nullable() {
                    assert_eq!(b.column(i).null_count(), 0, "{n}");
                }
            }
        }
    }
    let n: usize = series_batches(&e.snapshot(), &[])
        .iter()
        .map(|b| {
            assert_eq!(b.num_columns(), 0);
            b.num_rows()
        })
        .sum();
    assert_eq!(n, expected_series(&rows).len());
    let refuse = |cols: &[&str]| {
        e.snapshot()
            .scan_metric_series(cols, limits())
            .map(|_| ())
            .unwrap_err()
    };
    for bad in [
        vec!["nope"],
        vec![col::FIRST_POINT],
        vec![col::POINTS],
        vec![col::TIME_NS],
        vec![col::NAME, col::NAME],
    ] {
        assert!(matches!(refuse(&bad), Error::InvalidArgument(_)), "{bad:?}");
    }
    e.shutdown().unwrap();
}

#[test]
fn the_iterators_are_send_and_static() {
    fn assert_send_static<T: Send + 'static>(_: &T) {}
    let dir = tempfile::tempdir().unwrap();
    let (e, rows) = mixed(dir.path());
    let points = e
        .snapshot()
        .scan_metric_points(i64::MIN, i64::MAX, &[col::TIME_NS], limits())
        .unwrap();
    let series = e
        .snapshot()
        .scan_metric_series(&[col::NAME], limits())
        .unwrap();
    assert_send_static(&points);
    assert_send_static(&series);
    // They own the snapshot: they run on another thread after the engine is
    // gone from this one.
    drop(e);
    let n = std::thread::spawn(move || points.map(|b| b.unwrap().num_rows()).sum::<usize>())
        .join()
        .unwrap();
    assert_eq!(n, expected(&rows).len());
    let n = std::thread::spawn(move || series.map(|b| b.unwrap().num_rows()).sum::<usize>())
        .join()
        .unwrap();
    assert_eq!(n, expected_series(&rows).len());
}

fn small_batches(dir: &std::path::Path, max_rows: usize) -> Engine {
    let mut o = opts(dir);
    o.batch_limits = BatchLimits {
        max_rows,
        max_bytes: BatchLimits::DEFAULT.max_bytes,
    };
    open(o)
}

#[test]
fn a_stop_before_the_first_batch_ends_both_scans() {
    let dir = tempfile::tempdir().unwrap();
    let (e, _) = mixed(dir.path());
    let l = limits();
    let stop = l.stop.clone();
    let mut it = e
        .snapshot()
        .scan_metric_points(i64::MIN, i64::MAX, &[col::TIME_NS], l)
        .unwrap();
    stop.store(true, Ordering::SeqCst);
    assert!(matches!(it.next(), Some(Err(Error::Unavailable(_)))));
    assert!(it.next().is_none());
    let l = limits();
    let stop = l.stop.clone();
    let mut it = e.snapshot().scan_metric_series(&[col::NAME], l).unwrap();
    stop.store(true, Ordering::SeqCst);
    assert!(matches!(it.next(), Some(Err(Error::Unavailable(_)))));
    assert!(it.next().is_none());
}

/// Batches are cut inside a series and a stream, and a stop between two of
/// them ends the scan; without one the batches add up to every point.
#[test]
fn a_stop_between_batches_ends_the_scan_and_batches_stay_within_the_row_limit() {
    for flushed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let e = small_batches(dir.path(), 10);
        let mut rows = Vec::new();
        // One series of 200 points, then others.
        ingest(
            &e,
            &mut rows,
            (0..200).map(|i| pt(0, 1, 100 + i, i)).collect(),
            0,
        );
        ingest(&e, &mut rows, spread(2, 8, 0), 0);
        if flushed {
            e.flush().unwrap();
        }
        let s = e.snapshot();
        let total: Vec<RecordBatch> = collect(&s, i64::MIN, i64::MAX, &[col::TIME_NS]);
        assert!(
            total.iter().all(|b| b.num_rows() <= 10),
            "flushed {flushed}"
        );
        assert_eq!(
            total.iter().map(|b| b.num_rows()).sum::<usize>(),
            expected(&rows).len()
        );
        assert_all(&s, &rows, "small batches");
        let l = limits();
        let stop = l.stop.clone();
        let mut it = s
            .clone()
            .scan_metric_points(i64::MIN, i64::MAX, &[col::TIME_NS], l)
            .unwrap();
        assert!(matches!(it.next(), Some(Ok(_))));
        assert!(matches!(it.next(), Some(Ok(_))));
        stop.store(true, Ordering::SeqCst);
        assert!(
            matches!(it.next(), Some(Err(Error::Unavailable(_)))),
            "flushed: {flushed}"
        );
        assert!(it.next().is_none());

        let sb = series_batches(&s, &[col::SERIES_ID]);
        assert!(sb.iter().all(|b| b.num_rows() <= 10));
        let l = limits();
        let stop = l.stop.clone();
        let mut it = s.scan_metric_series(&[col::SERIES_ID], l).unwrap();
        assert!(matches!(it.next(), Some(Ok(_))));
        stop.store(true, Ordering::SeqCst);
        assert!(
            matches!(it.next(), Some(Err(Error::Unavailable(_)))),
            "flushed: {flushed}"
        );
        assert!(it.next().is_none());
        e.shutdown().unwrap();
    }
}

#[test]
fn state_over_the_limit_is_an_error_not_growth() {
    let dir = tempfile::tempdir().unwrap();
    let (e, _) = mixed(dir.path());
    let tiny = |bytes| ScanLimits {
        stop: Arc::new(AtomicBool::new(false)),
        state_bytes: bytes,
    };
    let ends_in_one_error = |results: Vec<Result<RecordBatch, Error>>| {
        assert!(matches!(
            results.last(),
            Some(Err(Error::InvalidArgument(_)))
        ));
        assert_eq!(results.iter().filter(|r| r.is_err()).count(), 1);
    };
    for flushed in [false, true] {
        if flushed {
            // Parts only: the stream directory is charged.
            e.flush().unwrap();
        }
        let s = e.snapshot();
        ends_in_one_error(
            s.clone()
                .scan_metric_points(i64::MIN, i64::MAX, &[col::TIME_NS], tiny(0))
                .unwrap()
                .collect(),
        );
        ends_in_one_error(
            s.clone()
                .scan_metric_series(&[col::NAME], tiny(0))
                .unwrap()
                .collect(),
        );
    }
    e.shutdown().unwrap();
}

/// The buffered keys are charged: 40 bytes for each point in range.
#[test]
fn buffered_points_are_charged_40_bytes_each() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut rows = Vec::new();
    ingest(
        &e,
        &mut rows,
        (0..500).map(|i| pt(0, 1, 100 + i, i)).collect(),
        0,
    );
    let s = e.snapshot();
    let run = |bytes: usize, from: i64, to: i64| {
        let l = ScanLimits {
            stop: Arc::new(AtomicBool::new(false)),
            state_bytes: bytes,
        };
        s.clone()
            .scan_metric_points(from, to, &[col::TIME_NS], l)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
    };
    assert!(matches!(
        run(500 * 40 - 1, i64::MIN, i64::MAX),
        Err(Error::InvalidArgument(_))
    ));
    assert!(run(500 * 40 + 64 * 1024, i64::MIN, i64::MAX).is_ok());
    // Only the points in range are keyed.
    assert!(run(100 * 40 + 64 * 1024, 100, 199).is_ok());
    e.shutdown().unwrap();
}

#[test]
fn random_operations_agree_with_the_model() {
    let points = points_columns();
    for seed in [1u64, 2, 3, 4] {
        let mut rng = StdRng::seed_from_u64(seed);
        let dir = tempfile::tempdir().unwrap();
        let mut o = compact_opts(dir.path());
        o.batch_limits = BatchLimits {
            max_rows: 1 + rng.random_range(0..64),
            max_bytes: BatchLimits::DEFAULT.max_bytes,
        };
        let e = open(o);
        let mut rows: Vec<TMetric> = Vec::new();
        let mut old: Vec<(Snapshot, Vec<TMetric>)> = Vec::new();
        for step in 0..100 {
            match rng.random_range(0..10) {
                0..=4 => {
                    // Few series and times, so copies are common and differ
                    // in value.
                    let n = rng.random_range(1..30);
                    let new: Vec<TMetric> = (0..n)
                        .map(|_| {
                            let t = match rng.random_range(0..20) {
                                0 => i64::MIN,
                                1 => i64::MAX,
                                _ => rng.random_range(0..4) * W + rng.random_range(0..6),
                            };
                            pt(
                                rng.random_range(0..6),
                                rng.random_range(0..4),
                                t,
                                rng.random_range(0..1_000),
                            )
                        })
                        .collect();
                    ingest(&e, &mut rows, new, rng.random_range(0..9));
                }
                5 => e.flush().unwrap(),
                6 => {
                    e.run_maintenance().unwrap();
                }
                7 => old.push((e.snapshot(), rows.clone())),
                _ => {
                    let snap = e.snapshot();
                    let pick = |rng: &mut StdRng| match rng.random_range(0..6) {
                        0 => i64::MIN,
                        1 => i64::MAX,
                        2 => W - 1,
                        _ => rng.random_range(0..4) * W + rng.random_range(0..7),
                    };
                    let (a, b) = (pick(&mut rng), pick(&mut rng));
                    let (from, to) = match rng.random_range(0..4) {
                        0 => (i64::MIN, i64::MAX),
                        1 => (a.min(b), a.max(b)),
                        2 => (a, a),
                        _ => (a.min(b), i64::MAX),
                    };
                    let mut ask: Vec<&str> = points.iter().map(String::as_str).collect();
                    for i in (1..ask.len()).rev() {
                        ask.swap(i, rng.random_range(0..=i));
                    }
                    ask.truncate(rng.random_range(0..6));
                    for b in collect(&snap, from, to, &ask) {
                        assert_eq!(names(&b), ask);
                    }
                    assert_range(&snap, &rows, from, to);
                    assert_series(&snap, &rows, &format!("seed {seed} step {step}"));
                }
            }
        }
        assert_all(&e.snapshot(), &rows, &format!("seed {seed} at the end"));
        assert_series(
            &e.snapshot(),
            &rows,
            &format!("seed {seed} series at the end"),
        );
        for (snap, model) in &old {
            assert_all(snap, model, &format!("seed {seed}, an old snapshot"));
            assert_series(snap, model, &format!("seed {seed}, an old snapshot"));
        }
        e.shutdown().unwrap();
    }
}

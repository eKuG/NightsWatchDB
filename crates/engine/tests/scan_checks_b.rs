//! Properties of the metric and annotation scans: what they cost against
//! what they return, how soon a stop ends them, the state they hold against
//! their limit, the fields of a series in every state, and every column of
//! every kind of point.
//!
//! Every test runs alone (the allocation counters and the clock are shared)
//! and on a thread of its own with a time bound, so a hang is a failure.

mod common;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, ArrayAccessor, RecordBatch, StringArray};
use common::*;
use nwdb_core::{
    BatchLimits, Error, METRIC_WINDOW_NS, MetricBatchBuilder, MetricRecord, Origin, col,
    points_schema,
};
use nwdb_engine::{Annotation, Engine, MetricFn, ScanLimits, Snapshot, Stage};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};

#[global_allocator]
static ALLOC: Counting = Counting;

static SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

const W: i64 = METRIC_WINDOW_NS;
const MIB: usize = 1 << 20;

fn limits() -> ScanLimits {
    with_state(1 << 30)
}

fn with_state(state_bytes: usize) -> ScanLimits {
    ScanLimits {
        stop: Arc::new(AtomicBool::new(false)),
        state_bytes,
    }
}

/// Runs `body` on a thread of its own and fails if it has not finished
/// within `secs` seconds.
fn within<T: Send + 'static>(secs: u64, body: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(body());
    });
    match rx.recv_timeout(Duration::from_secs(secs)) {
        Ok(v) => v,
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("not finished within {secs} s"),
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            panic!("the test body failed: its message is above")
        }
    }
}

fn points(snap: &Snapshot, from: i64, to: i64, cols: &[&str]) -> Vec<RecordBatch> {
    snap.clone()
        .scan_metric_points(from, to, cols, limits())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

fn series(snap: &Snapshot, cols: &[&str]) -> Vec<RecordBatch> {
    snap.clone()
        .scan_metric_series(cols, limits())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

fn rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}

fn id_at(b: &RecordBatch, c: usize, i: usize) -> [u8; 16] {
    b.column(c)
        .as_fixed_size_binary()
        .value(i)
        .try_into()
        .unwrap()
}

/// Ingests one batch of the metric table as one record. The record itself
/// holds no point: these engines are never reopened, so it is never replayed.
fn ingest_batch(e: &Engine, b: RecordBatch) {
    let (tx, rx) = mpsc::channel();
    e.ingest(METRIC_FULL_TAG, encode_metrics(&[], 0), vec![b], move |r| {
        let _ = tx.send(r);
    })
    .unwrap();
    rx.recv_timeout(Duration::from_secs(60)).unwrap().unwrap();
}

/// `streams` gauge streams of `per` points each, one series each, in one
/// buffered batch, in one window.
fn buffered_streams(streams: usize, per: usize) -> (tempfile::TempDir, Engine) {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let rows: Vec<TMetric> = (0..streams)
        .flat_map(|s| {
            (0..per).map(move |k| TMetric::gauge(&format!("m{s:05}"), "a", 1 + k as i64, k as i64))
        })
        .collect();
    ingest_metrics(&e, &rows, 0).unwrap();
    (dir, e)
}

/// The fastest of two full scans of `snap`, and the rows it returned.
fn time_twice(snap: &Snapshot, scan: fn(&Snapshot) -> usize) -> (Duration, usize) {
    let mut best = Duration::MAX;
    let mut n = 0;
    for _ in 0..2 {
        let t = Instant::now();
        n = scan(snap);
        best = best.min(t.elapsed());
    }
    (best, n)
}

fn all_points(s: &Snapshot) -> usize {
    rows(&points(s, i64::MIN, i64::MAX, &[col::TIME_NS]))
}

fn all_series(s: &Snapshot) -> usize {
    rows(&series(s, &[col::NAME]))
}

/// Eight times the streams and eight times the points cost about eight
/// times as much, not sixty-four: the work of a scan of buffered points is
/// linear in the points, however many streams hold them.
#[test]
fn a_points_scan_of_the_buffer_grows_linearly_with_streams_and_points() {
    let _g = serial();
    within(900, || {
        let (_d1, small) = buffered_streams(500, 5);
        let (_d2, large) = buffered_streams(4_000, 5);
        let (t_small, n_small) = time_twice(&small.snapshot(), all_points);
        let (t_large, n_large) = time_twice(&large.snapshot(), all_points);
        assert_eq!((n_small, n_large), (2_500, 20_000));
        assert!(
            t_large < t_small * 16,
            "8x the streams and points took {:.1}x the time ({t_small:?} -> {t_large:?})",
            t_large.as_secs_f64() / t_small.as_secs_f64()
        );
        small.shutdown().unwrap();
        large.shutdown().unwrap();
    });
}

/// The same for the scan of series.
#[test]
fn a_series_scan_of_the_buffer_grows_linearly_with_streams_and_points() {
    let _g = serial();
    within(900, || {
        let (_d1, small) = buffered_streams(500, 5);
        let (_d2, large) = buffered_streams(4_000, 5);
        let (t_small, n_small) = time_twice(&small.snapshot(), all_series);
        let (t_large, n_large) = time_twice(&large.snapshot(), all_series);
        assert_eq!((n_small, n_large), (500, 4_000));
        assert!(
            t_large < t_small * 16,
            "8x the streams and points took {:.1}x the time ({t_small:?} -> {t_large:?})",
            t_large.as_secs_f64() / t_small.as_secs_f64()
        );
        small.shutdown().unwrap();
        large.shutdown().unwrap();
    });
}

/// A stop set while the scan is making ready its buffered points (counting,
/// keying and sorting them, before the first batch) ends the scan soon, not
/// when the preparation is over.
#[test]
fn a_stop_while_the_buffer_is_prepared_ends_the_scan_promptly() {
    let _g = serial();
    within(900, || {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        // 200,000 points of 1,000 series in batches of 1,000 rows.
        let rows: Vec<TMetric> = (0..200_000i64)
            .map(|i| TMetric::gauge("g", &format!("s{}", i % 1_000), 1 + i / 1_000, i))
            .collect();
        for chunk in rows.chunks(20_000) {
            ingest_metrics(&e, chunk, 1_000).unwrap();
        }
        let snap = e.snapshot();
        let first_batch = |l: ScanLimits| {
            let mut it = snap
                .clone()
                .scan_metric_points(i64::MIN, i64::MAX, &[col::TIME_NS], l)
                .unwrap();
            it.next()
        };
        let t = Instant::now();
        assert!(matches!(first_batch(limits()), Some(Ok(_))));
        let whole = t.elapsed();

        let l = limits();
        let stop = l.stop.clone();
        let at = whole * 2 / 5;
        let setter = std::thread::spawn(move || {
            std::thread::sleep(at);
            stop.store(true, Ordering::SeqCst);
            Instant::now()
        });
        let r = first_batch(l);
        let returned = Instant::now();
        let set = setter.join().unwrap();
        let late = returned.saturating_duration_since(set);
        assert!(
            matches!(r, Some(Err(Error::Unavailable(_)))),
            "the stopped scan returned {:?}",
            r.as_ref().map(|x| x.as_ref().map(RecordBatch::num_rows))
        );
        assert!(
            late < whole / 5 + Duration::from_millis(100),
            "the stop was seen {late:?} after it was set; the first batch takes {whole:?}"
        );
        e.shutdown().unwrap();
    });
}

/// Deterministic bytes that do not compress.
fn noise(seed: u64, n: usize) -> Vec<u8> {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..n)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

/// One gauge series in one part: `n` points at times 1..=n, each with
/// `exemplar` bytes of exemplars, and one point at time 1,000,000 with none.
fn part_with_exemplars(n: usize, exemplar: usize) -> (tempfile::TempDir, Engine) {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let ex: Vec<Vec<u8>> = (0..n).map(|i| noise(i as u64, exemplar)).collect();
    let mut b = MetricBatchBuilder::new(BatchLimits::DEFAULT);
    let id = [7u8; 16];
    for (i, x) in ex.iter().enumerate() {
        b.append(
            &MetricRecord {
                name: "g",
                unit: "1",
                kind: GAUGE,
                attrs: b"a",
                series_id: id,
                time_ns: 1 + i as i64,
                int_value: Some(i as i64),
                exemplars: (!x.is_empty()).then_some(x.as_slice()),
                ..MetricRecord::default()
            },
            &Origin::default(),
        );
    }
    b.append(
        &MetricRecord {
            name: "g",
            unit: "1",
            kind: GAUGE,
            attrs: b"a",
            series_id: id,
            time_ns: 1_000_000,
            int_value: Some(-1),
            ..MetricRecord::default()
        },
        &Origin::default(),
    );
    ingest_batch(&e, b.finish());
    drop(ex);
    e.flush().unwrap();
    assert_eq!(e.stats().metric_parts, 1);
    (dir, e)
}

/// The points a scan passes over on the way to its range are state: a scan
/// that returns one point holds no more than its state limit besides its
/// batch, or fails with `InvalidArgument`. Here the one series has 1,000
/// points of 30 KiB of exemplars before the range and one point in it.
#[test]
fn points_passed_before_the_range_count_against_the_state_limit() {
    let _g = serial();
    within(900, || {
        let (_d, e) = part_with_exemplars(1_000, 30 * 1024);
        let snap = e.snapshot();
        let state = MIB;
        let base = live();
        reset_peak();
        let result: Result<Vec<RecordBatch>, Error> = snap
            .clone()
            .scan_metric_points(1_000_000, 1_000_000, &[col::TIME_NS], with_state(state))
            .unwrap()
            .collect();
        let held = (peak() - base).max(0) as usize;
        match result {
            Err(Error::InvalidArgument(_)) => {}
            Err(other) => panic!("unexpected error {other}"),
            Ok(batches) => {
                assert_eq!(rows(&batches), 1);
                assert!(
                    held < state + 4 * MIB,
                    "a scan limited to {state} bytes of state returned one point and held \
                     {held} bytes at its peak, without an error"
                );
            }
        }
        e.shutdown().unwrap();
    });
}

/// A scan that asks for `series_id` and `time_ns` costs about the same
/// whether or not the points carry exemplars it does not return.
#[test]
fn a_scan_of_ids_and_times_costs_the_same_whatever_the_columns_it_leaves_out() {
    let _g = serial();
    within(900, || {
        let (_d1, plain) = part_with_exemplars(2_000, 0);
        let (_d2, heavy) = part_with_exemplars(2_000, 16 * 1024);
        fn ids_and_times(s: &Snapshot) -> usize {
            rows(&points(
                s,
                i64::MIN,
                i64::MAX,
                &[col::SERIES_ID, col::TIME_NS],
            ))
        }
        let (t_plain, n_plain) = time_twice(&plain.snapshot(), ids_and_times);
        let (t_heavy, n_heavy) = time_twice(&heavy.snapshot(), ids_and_times);
        assert_eq!((n_plain, n_heavy), (2_001, 2_001));
        assert!(
            t_heavy < t_plain * 3,
            "the same ids and times took {:.1}x as long with 32 MB of exemplars not asked for \
             ({t_plain:?} -> {t_heavy:?})",
            t_heavy.as_secs_f64() / t_plain.as_secs_f64()
        );
        plain.shutdown().unwrap();
        heavy.shutdown().unwrap();
    });
}

fn dict_strings(b: &RecordBatch, c: usize) -> Vec<Option<String>> {
    let a = b.column(c);
    let d = a
        .as_dictionary::<Int32Type>()
        .downcast_dict::<StringArray>()
        .unwrap();
    (0..a.len())
        .map(|i| a.is_valid(i).then(|| d.value(i).to_string()))
        .collect()
}

/// (series id, description) of every series a scan returns.
fn descriptions(snap: &Snapshot) -> BTreeMap<[u8; 16], Option<String>> {
    let mut out = BTreeMap::new();
    for b in series(snap, &[col::SERIES_ID, col::DESCRIPTION]) {
        let d = dict_strings(&b, 1);
        for (i, d) in d.into_iter().enumerate() {
            assert!(out.insert(id_at(&b, 0, i), d).is_none(), "a series twice");
        }
    }
    out
}

/// A series' fields come from the first input that holds it in snapshot
/// order, and the frozen buffer comes before the active one: they are the
/// same while the flush of the frozen buffer runs and after it ends.
#[test]
fn a_series_keeps_its_fields_when_the_flush_that_was_running_ends() {
    let _g = serial();
    within(300, || {
        let dir = tempfile::tempdir().unwrap();
        let seen: Arc<Mutex<Vec<Snapshot>>> = Arc::default();
        let engine: Arc<Mutex<Option<Engine>>> = Arc::default();
        let with = |t: i64, d: &str| TMetric {
            description: Some(d.into()),
            ..TMetric::gauge("g", "x", t, t)
        };
        let late = with(100, "arrived while frozen");
        let mut o = opts(dir.path());
        let (s, en, l) = (seen.clone(), engine.clone(), late.clone());
        o.stage_hook = Some(Arc::new(move |stage| {
            let e = en.lock().unwrap().clone();
            if let Some(e) = e
                && stage == Stage::FlushFrozen
            {
                ingest_metrics(&e, std::slice::from_ref(&l), 0).unwrap();
                s.lock().unwrap().push(e.snapshot());
            }
            Ok(())
        }));
        let e = open(o);
        ingest_metrics(&e, &[with(200, "frozen first")], 0).unwrap();
        *engine.lock().unwrap() = Some(e.clone());
        e.flush().unwrap();
        *engine.lock().unwrap() = None;
        let during = descriptions(&seen.lock().unwrap()[0]);
        let after = descriptions(&e.snapshot());
        assert_eq!(during.len(), 1);
        assert_eq!(
            during, after,
            "the series' description while the flush ran, then after it"
        );
        e.shutdown().unwrap();
    });
}

/// One row of a batch, every column, as text.
fn row_text(b: &RecordBatch, i: usize) -> String {
    (0..b.num_columns())
        .map(|c| format!("{:?}", b.column(c).slice(i, 1)))
        .collect::<Vec<_>>()
        .join("|")
}

fn texts(batches: &[RecordBatch]) -> Vec<String> {
    let mut out: Vec<String> = batches
        .iter()
        .flat_map(|b| (0..b.num_rows()).map(move |i| row_text(b, i)))
        .collect();
    out.sort();
    out
}

/// Every kind with every column it can hold, as the buffer's builder makes
/// it; `v` changes the values, not the identities.
fn every_kind(v: f64) -> Vec<MetricRecord<'static>> {
    let leak_f = |x: Vec<f64>| -> &'static [f64] { Box::leak(x.into_boxed_slice()) };
    let leak_u = |x: Vec<u64>| -> &'static [u64] { Box::leak(x.into_boxed_slice()) };
    let leak_b = |x: Vec<u8>| -> &'static [u8] { Box::leak(x.into_boxed_slice()) };
    let base = |kind: u8, temporality: u8, s: u8, t: i64| MetricRecord {
        name: "k",
        unit: "u",
        kind,
        temporality,
        attrs: b"x",
        series_id: [kind, s, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14],
        time_ns: t,
        start_ns: t - 3,
        ..MetricRecord::default()
    };
    let mut out = Vec::new();
    for (s, t) in [(1u8, 10i64), (2, W + 20), (3, -5)] {
        out.push(MetricRecord {
            int_value: Some(v as i64),
            exemplars: Some(leak_b(vec![s, 2, 3, v as u8])),
            ..base(5, 0, s, t)
        });
        out.push(MetricRecord {
            monotonic: true,
            double_value: Some(v + 0.5),
            flags: u32::from(s == 2),
            ..base(7, 2, s, t)
        });
        out.push(MetricRecord {
            count: Some(9),
            sum: Some(v * 2.0),
            min: Some(-v),
            max: Some(v * 3.0),
            bounds: Some(leak_f(vec![1.0, 2.5])),
            bucket_counts: Some(leak_u(vec![2, 3, v as u64])),
            ..base(9, 2, s, t)
        });
        out.push(MetricRecord {
            count: Some(11),
            sum: Some(v),
            min: Some(-1.0),
            max: Some(v),
            scale: Some(-2),
            zero_count: Some(1),
            zero_threshold: Some(0.25),
            positive_offset: Some(-3),
            negative_offset: Some(4),
            positive_counts: Some(leak_u(vec![1, v as u64])),
            negative_counts: Some(leak_u(vec![5, 6, 7])),
            ..base(10, 1, s, t)
        });
        out.push(MetricRecord {
            count: Some(4),
            sum: Some(v + 1.0),
            quantiles: Some(leak_f(vec![0.0, 0.5, 1.0])),
            quantile_values: Some(leak_f(vec![-v, v, v * 2.0])),
            ..base(11, 0, s, t)
        });
    }
    out
}

fn batch_of(records: &[MetricRecord<'_>]) -> RecordBatch {
    let mut b = MetricBatchBuilder::new(BatchLimits::DEFAULT);
    for r in records {
        b.append(r, &Origin::default());
    }
    b.finish()
}

fn point_columns() -> Vec<String> {
    let mut v = vec![col::SERIES_ID.to_string()];
    v.extend(points_schema().fields().iter().map(|f| f.name().clone()));
    v
}

/// Every column of every kind (sum, min, max, negative buckets, quantiles
/// and the rest) comes out of the scan as it went in, from the buffer, from
/// parts, and after a merge, and of copies the first.
#[test]
fn every_column_of_every_kind_survives_the_scan_in_every_state() {
    let _g = serial();
    within(300, || {
        let dir = tempfile::tempdir().unwrap();
        let e = open(compact_opts(dir.path()));
        let first = every_kind(3.0);
        let names = point_columns();
        let cols: Vec<&str> = names.iter().map(String::as_str).collect();
        let metric = nwdb_core::metric_schema();
        let at: Vec<usize> = cols.iter().map(|n| metric.index_of(n).unwrap()).collect();
        let want = texts(&[batch_of(&first).project(&at).unwrap()]);
        let check = |what: &str| {
            let got = texts(&points(&e.snapshot(), i64::MIN, i64::MAX, &cols));
            assert_eq!(got, want, "{what}");
        };
        ingest_batch(&e, batch_of(&first));
        check("in the buffer");
        ingest_batch(&e, batch_of(&every_kind(8.0)));
        check("copies in the buffer");
        e.flush().unwrap();
        check("in a part");
        ingest_batch(&e, batch_of(&every_kind(9.0)));
        check("in a part and copies in the buffer");
        e.flush().unwrap();
        compact_fully(&e);
        check("after a merge");
        e.shutdown().unwrap();
    });
}

/// A series as `details` tells it: id, description and metadata.
type Detail = ([u8; 16], Option<String>, Option<Vec<u8>>);

/// (series id, description, metadata) of every series a scan returns.
fn details(snap: &Snapshot) -> Vec<Detail> {
    let mut out = Vec::new();
    for b in series(snap, &[col::METADATA, col::SERIES_ID, col::DESCRIPTION]) {
        assert_eq!(
            b.schema().field(0).data_type(),
            &arrow_schema::DataType::LargeBinary
        );
        let m = b.column(0).as_binary::<i64>();
        for (i, d) in dict_strings(&b, 2).into_iter().enumerate() {
            out.push((
                id_at(&b, 1, i),
                d,
                m.is_valid(i).then(|| m.value(i).to_vec()),
            ));
        }
    }
    out.sort();
    out
}

/// `metadata` holds the bytes the first input has, also when they are null,
/// in the buffer, in parts and after a merge.
#[test]
fn the_metadata_of_a_series_is_the_first_inputs_bytes() {
    let _g = serial();
    within(300, || {
        let dir = tempfile::tempdir().unwrap();
        let e = open(compact_opts(dir.path()));
        let rec = |s: u8, t: i64, meta: Option<&'static [u8]>, d: &'static str| MetricRecord {
            name: "g",
            unit: "1",
            kind: GAUGE,
            attrs: b"a",
            series_id: [s; 16],
            time_ns: t,
            int_value: Some(t),
            description: Some(d),
            metadata: meta,
            ..MetricRecord::default()
        };
        ingest_batch(
            &e,
            batch_of(&[
                rec(1, 10, Some(&b"\x00meta one\xff"[..]), "one"),
                rec(2, 10, None, "two"),
                rec(3, 10, Some(&b""[..]), "three"),
            ]),
        );
        let want = vec![
            (
                [1; 16],
                Some("one".into()),
                Some(b"\x00meta one\xff".to_vec()),
            ),
            ([2; 16], Some("two".into()), None),
            ([3; 16], Some("three".into()), Some(Vec::new())),
        ];
        assert_eq!(details(&e.snapshot()), want, "in the buffer");
        ingest_batch(
            &e,
            batch_of(&[
                rec(1, 20, Some(&b"later"[..]), "later"),
                rec(2, 20, Some(&b"later"[..]), "later"),
                rec(3, 20, None, "later"),
            ]),
        );
        assert_eq!(details(&e.snapshot()), want, "with later points");
        e.flush().unwrap();
        assert_eq!(details(&e.snapshot()), want, "in a part");
        ingest_batch(&e, batch_of(&[rec(1, 30, Some(&b"x"[..]), "x")]));
        e.flush().unwrap();
        compact_fully(&e);
        assert_eq!(details(&e.snapshot()), want, "after a merge");
        e.shutdown().unwrap();
    });
}

/// (series id, time, int value) of every point a scan returns.
fn id_time_value(batches: &[RecordBatch]) -> Vec<([u8; 16], i64, i64)> {
    let mut out = Vec::new();
    for b in batches {
        let (t, v) = (
            b.column(1).as_primitive::<Int64Type>(),
            b.column(2).as_primitive::<Int64Type>(),
        );
        for i in 0..b.num_rows() {
            out.push((id_at(b, 0, i), t.value(i), v.value(i)));
        }
    }
    out
}

/// Series rows cut in chunks of a share of 8,192 by several parts, a stream
/// of 8,193 series, copies in the buffer, and streams that differ only in
/// unit, kind, temporality or monotonic flag: each point once, the first
/// copy, with the id of its series.
#[test]
fn chunk_edges_and_near_identical_streams_keep_every_point_once() {
    let _g = serial();
    within(600, || {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        let mut model: BTreeMap<([u8; 16], i64), i64> = BTreeMap::new();
        let mut put = |e: &Engine, rows: Vec<TMetric>| {
            for r in &rows {
                model
                    .entry((r.series_id(), r.time))
                    .or_insert(r.int.unwrap());
            }
            ingest_metrics(e, &rows, 0).unwrap();
        };
        let many = |t: i64, v: i64| -> Vec<TMetric> {
            (0..8_193)
                .map(|s| TMetric::gauge("g", &format!("s{s:05}"), t, v))
                .collect()
        };
        put(&e, many(10, 1));
        e.flush().unwrap();
        put(&e, many(10, 2));
        put(&e, many(20, 2));
        e.flush().unwrap();
        let mut twins = Vec::new();
        for (kind, temporality, monotonic, unit) in [
            (GAUGE, 0, false, "1"),
            (GAUGE, 0, false, "s"),
            (SUM, 1, false, "1"),
            (SUM, 2, false, "1"),
            (SUM, 2, true, "1"),
        ] {
            twins.push(TMetric {
                kind,
                temporality,
                monotonic,
                unit: unit.into(),
                ..TMetric::gauge("g", "s00000", 10, 3)
            });
        }
        put(&e, twins.clone());
        e.flush().unwrap();
        put(&e, many(20, 4));
        put(&e, twins);
        let snap = e.snapshot();
        let mut got = id_time_value(&points(
            &snap,
            i64::MIN,
            i64::MAX,
            &[col::SERIES_ID, col::TIME_NS, col::INT_VALUE],
        ));
        got.sort();
        let want: Vec<_> = model.iter().map(|(k, v)| (k.0, k.1, *v)).collect();
        assert_eq!(got.len(), want.len());
        assert_eq!(got, want);
        // Each id joins to exactly one series row.
        let ids: Vec<[u8; 16]> = series(&snap, &[col::SERIES_ID])
            .iter()
            .flat_map(|b| (0..b.num_rows()).map(move |i| id_at(b, 0, i)))
            .collect();
        let mut unique = ids.clone();
        unique.sort();
        unique.dedup();
        assert_eq!(unique.len(), ids.len());
        let point_ids: std::collections::BTreeSet<_> = got.iter().map(|r| r.0).collect();
        assert_eq!(point_ids.into_iter().collect::<Vec<_>>(), unique);
        e.shutdown().unwrap();
    });
}

/// The window of `i64::MIN` is cut short by saturation and overlaps the next
/// one; copies across them and ranges at their edges keep every point once.
#[test]
fn the_lowest_window_and_its_neighbour_keep_every_point_once() {
    let _g = serial();
    within(300, || {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        let real = (i64::MIN / W) * W; // the first window start above i64::MIN
        let times = [
            i64::MIN,
            i64::MIN + 1,
            real - 1,
            real,
            real + 1,
            i64::MIN + W - 1,
        ];
        let mut model: BTreeMap<i64, i64> = BTreeMap::new();
        for (k, chunk) in [&times[..2], &times[2..4], &times[4..]].iter().enumerate() {
            let rows: Vec<TMetric> = chunk
                .iter()
                .map(|&t| TMetric::gauge("g", "a", t, k as i64))
                .collect();
            for r in &rows {
                model.entry(r.time).or_insert(k as i64);
            }
            ingest_metrics(&e, &rows, 0).unwrap();
            e.flush().unwrap();
        }
        // Copies of every time in the buffer.
        let copies: Vec<TMetric> = times
            .iter()
            .map(|&t| TMetric::gauge("g", "a", t, 9))
            .collect();
        ingest_metrics(&e, &copies, 0).unwrap();
        let snap = e.snapshot();
        let mut edges: Vec<i64> = times.to_vec();
        edges.extend(times.iter().filter_map(|t| t.checked_add(1)));
        edges.extend(times.iter().filter_map(|t| t.checked_sub(1)));
        edges.push(i64::MAX);
        for &from in &edges {
            for &to in &edges {
                let got = id_time_value(&points(
                    &snap,
                    from,
                    to,
                    &[col::SERIES_ID, col::TIME_NS, col::INT_VALUE],
                ));
                let mut seen = BTreeMap::new();
                for (_, t, v) in got {
                    assert_eq!(model.get(&t), Some(&v), "{from}..={to}: {t}");
                    assert!(seen.insert(t, v).is_none(), "{from}..={to}: {t} twice");
                }
                for t in model.keys() {
                    if (from..=to).contains(t) {
                        assert!(seen.contains_key(t), "{from}..={to}: {t} lost");
                    }
                }
            }
        }
        e.shutdown().unwrap();
    });
}

/// An engine with nothing returns no batch and no error from either scan.
#[test]
fn an_empty_engine_gives_no_batch() {
    let _g = serial();
    within(60, || {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        let s = e.snapshot();
        assert!(points(&s, i64::MIN, i64::MAX, &[]).is_empty());
        assert!(points(&s, 0, 0, &[col::SERIES_ID]).is_empty());
        assert!(series(&s, &[col::NAME]).is_empty());
        e.shutdown().unwrap();
    });
}

/// The rows of an annotation scan of every column, as annotations.
fn scanned(snap: &Snapshot) -> Vec<Annotation> {
    let names: Vec<String> = nwdb_core::annotation_schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let cols: Vec<&str> = names.iter().map(String::as_str).collect();
    let mut out = Vec::new();
    for b in snap
        .clone()
        .scan_annotations(&cols, limits())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
    {
        let span = b.column(1).as_fixed_size_binary();
        let value = b
            .column(5)
            .as_primitive::<arrow_array::types::Float64Type>();
        let label = b.column(6).as_string::<i32>();
        let comment = b.column(7).as_string::<i32>();
        for i in 0..b.num_rows() {
            out.push(Annotation {
                trace_id: nwdb_core::TraceId(id_at(&b, 0, i)),
                span_id: span
                    .is_valid(i)
                    .then(|| nwdb_core::SpanId(span.value(i).try_into().unwrap())),
                name: b.column(2).as_string::<i32>().value(i).to_owned(),
                source: b.column(3).as_string::<i32>().value(i).to_owned(),
                time_ns: b.column(4).as_primitive::<Int64Type>().value(i),
                value: value.is_valid(i).then(|| value.value(i)),
                label: label.is_valid(i).then(|| label.value(i).to_owned()),
                comment: comment.is_valid(i).then(|| comment.value(i).to_owned()),
                delete: false,
                arrival: b
                    .column(8)
                    .as_primitive::<arrow_array::types::UInt64Type>()
                    .value(i),
            });
        }
    }
    out
}

fn shown_all(snap: &Snapshot, traces: &[u128]) -> Vec<Annotation> {
    let mut out = Vec::new();
    for &t in traces {
        let (v, more) = snap.annotations(tid(t), usize::MAX).unwrap();
        assert!(!more);
        out.extend(v);
    }
    out
}

/// Trace-level and span-level annotations of one name and source, deletes
/// of nothing, re-creations, updates far in time from what they replace,
/// records in parts of two windows, in the frozen and in the active buffer
/// at once: the scan shows for every trace what `annotations` shows.
#[test]
fn annotations_agree_with_the_product_in_every_state() {
    let _g = serial();
    within(300, || {
        let dir = tempfile::tempdir().unwrap();
        let seen: Arc<Mutex<Vec<Snapshot>>> = Arc::default();
        let engine: Arc<Mutex<Option<Engine>>> = Arc::default();
        let mut o = compact_opts(dir.path());
        let (s, en) = (seen.clone(), engine.clone());
        o.stage_hook = Some(Arc::new(move |stage| {
            let e = en.lock().unwrap().clone();
            if let Some(e) = e
                && stage == Stage::FlushFrozen
            {
                annotate(
                    &e,
                    vec![
                        score(1, Some(1), "q", "s", 40.0),
                        delete(2, None, "q", "s"),
                        score(3, None, "new", "s", 41.0),
                    ],
                );
                s.lock().unwrap().push(e.snapshot());
            }
            Ok(())
        }));
        let e = open(o);
        let traces = [1u128, 2, 3];
        for t in traces {
            ingest(&e, &[TSpan::new(t, 1, 100 + t as i64)]).unwrap();
        }
        let far = |mut a: Annotation, t: i64| {
            a.time_ns = t;
            a
        };
        let check = |e: &Engine, what: &str| {
            let snap = e.snapshot();
            assert_eq!(scanned(&snap), shown_all(&snap, &traces), "{what}");
        };
        annotate(
            &e,
            vec![
                score(1, None, "q", "s", 1.0),
                score(1, Some(1), "q", "s", 2.0),
                score(1, Some(2), "q", "", 3.0),
                delete(1, None, "never", "s"),
                score(2, None, "q", "s", 4.0),
                Annotation {
                    comment: Some("c".repeat(4_096)),
                    label: Some("l".repeat(256)),
                    ..score(3, Some(u64::MAX), &"n".repeat(128), &"s".repeat(128), 5.0)
                },
            ],
        );
        check(&e, "in the buffer");
        e.flush().unwrap();
        check(&e, "in a part");
        for t in traces {
            ingest(&e, &[TSpan::new(t, 9, 7_100 + t as i64)]).unwrap();
        }
        annotate(&e, vec![delete(1, Some(1), "q", "s")]);
        annotate(
            &e,
            vec![
                far(score(1, None, "q", "s", 6.0), i64::MIN),
                far(score(2, None, "q", "s", 7.0), i64::MAX),
            ],
        );
        check(&e, "deletes and updates in the buffer");
        *engine.lock().unwrap() = Some(e.clone());
        e.flush().unwrap();
        *engine.lock().unwrap() = None;
        let during = seen.lock().unwrap()[0].clone();
        assert_eq!(
            scanned(&during),
            shown_all(&during, &traces),
            "while a flush runs"
        );
        check(&e, "parts of two windows and the buffer");
        annotate(&e, vec![score(2, None, "q", "s", 8.0)]);
        e.flush().unwrap();
        compact_fully(&e);
        check(&e, "after merges");
        e.shutdown().unwrap();
    });
}

/// The product's metric queries keep their read range `(from, to]`: a point
/// at exactly `from` is not counted and one at exactly `to` is, a point at a
/// bucket's upper edge is in that bucket, of copies the first counts once,
/// a first copy flagged "no recorded value" counts as nothing, and so it is
/// with points in parts, in the buffer and after a merge.
#[test]
fn product_counts_and_maxima_keep_their_exclusive_lower_bound_and_first_copies() {
    let _g = serial();
    within(300, || {
        let dir = tempfile::tempdir().unwrap();
        let e = open(compact_opts(dir.path()));
        let (from, to, step) = (1_000i64, 1_400i64, 100i64);
        let times = [
            999i64, 1_000, 1_001, 1_100, 1_101, 1_200, 1_350, 1_400, 1_401,
        ];
        let mut kept: BTreeMap<([u8; 16], i64), Option<i64>> = BTreeMap::new();
        let mut put = |e: &Engine, v: i64, flag_every: usize| {
            let mut rows = Vec::new();
            for (k, &t) in times.iter().enumerate() {
                for a in ["a", "bb", "ccc"] {
                    let mut m = TMetric::gauge("p", a, t, v * 10 + k as i64);
                    if flag_every > 0 && (k + a.len()) % flag_every == 0 {
                        m = m.flagged();
                    }
                    kept.entry((m.series_id(), t)).or_insert(m.int);
                    rows.push(m);
                }
            }
            ingest_metrics(e, &rows, 4).unwrap();
            kept.clone()
        };
        let check = |e: &Engine, kept: &BTreeMap<([u8; 16], i64), Option<i64>>, what: &str| {
            let s = e.snapshot();
            let count = query_all(&s, "p", (from, to, step), MetricFn::Count).unwrap();
            let max = query_all(&s, "p", (from, to, step), MetricFn::Max).unwrap();
            let mut want_count = [0.0; 4];
            let mut want_max: [Option<f64>; 4] = [None; 4];
            for ((_, t), v) in kept {
                if let (true, Some(v)) = (*t > from && *t <= to, v) {
                    let b = ((t - from - 1) / step) as usize;
                    want_count[b] += 1.0;
                    want_max[b] = Some(want_max[b].map_or(*v as f64, |m: f64| m.max(*v as f64)));
                }
            }
            let got: Vec<f64> = count.cells.iter().map(|c| c.unwrap_or(0.0)).collect();
            assert_eq!(got, want_count, "{what}: count");
            assert_eq!(max.cells, want_max, "{what}: max");
        };
        let k = put(&e, 1, 4);
        check(&e, &k, "in the buffer");
        e.flush().unwrap();
        let k = put(&e, 2, 3);
        check(&e, &k, "a part and copies in the buffer");
        e.flush().unwrap();
        let k = put(&e, 3, 0);
        check(&e, &k, "two parts and copies in the buffer");
        e.flush().unwrap();
        compact_fully(&e);
        check(&e, &k, "after a merge");
        e.shutdown().unwrap();
    });
}

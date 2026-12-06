//! `Snapshot::scan_logs`: every visible log record once, in a time range hint,
//! with the columns asked for, whatever state the records are in.

mod common;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, UInt32Type, UInt64Type};
use arrow_array::{Array, RecordBatch};
use common::*;
use nwdb_core::{BatchLimits, Error, col, log_schema};
use nwdb_engine::{Engine, ScanLimits, Snapshot, Stage};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

/// A row as the tests tell it apart: its time and its body, which is unique
/// unless a test makes two rows equal on purpose.
type Row = (i64, Vec<u8>);

fn limits() -> ScanLimits {
    ScanLimits {
        stop: Arc::new(AtomicBool::new(false)),
        state_bytes: 1 << 20,
    }
}

/// A log row at `time` whose body is unique to `id`, long enough to be cut
/// into several pieces by the test splitter.
fn row(id: u64, time: i64) -> TLog {
    let mut r = TLog::new(time);
    r.body = format!("row {id} at {time} {}", "y".repeat(120)).into_bytes();
    r
}

fn key(r: &TLog) -> Row {
    (r.time, r.body.clone())
}

/// What was ingested: the rows acknowledged so far.
#[derive(Default)]
struct Gen {
    next: u64,
    model: Vec<Row>,
}

impl Gen {
    /// Ingests one record with a row at each of `times`.
    fn ingest(&mut self, e: &Engine, times: &[i64], per_batch: usize) {
        let rows: Vec<TLog> = times
            .iter()
            .map(|&t| {
                self.next += 1;
                row(self.next, t)
            })
            .collect();
        ingest_logs(e, &rows, per_batch).unwrap();
        self.model.extend(rows.iter().map(key));
    }
}

fn collect(snap: &Snapshot, from: i64, to: i64, cols: &[&str]) -> Vec<RecordBatch> {
    snap.clone()
        .scan_logs(from, to, cols, limits())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

/// What a scan of `time_ns`, `body`, `arrival` and `seq` returned.
fn scan_rows(snap: &Snapshot, from: i64, to: i64) -> Vec<(Row, (u64, u32))> {
    let cols = [col::TIME_NS, col::BODY, col::ARRIVAL, col::SEQ];
    let mut out = Vec::new();
    for b in collect(snap, from, to, &cols) {
        let t = b.column(0).as_primitive::<Int64Type>();
        let body = b.column(1).as_binary::<i64>();
        let a = b.column(2).as_primitive::<UInt64Type>();
        let s = b.column(3).as_primitive::<UInt32Type>();
        for i in 0..b.num_rows() {
            out.push((
                (t.value(i), body.value(i).to_vec()),
                (a.value(i), s.value(i)),
            ));
        }
    }
    out
}

fn counts(rows: impl IntoIterator<Item = Row>) -> BTreeMap<Row, i64> {
    let mut m = BTreeMap::new();
    for r in rows {
        *m.entry(r).or_insert(0) += 1;
    }
    m
}

/// The scan of everything is exactly the model, as multisets, and no record
/// is returned twice (by its place in the log).
fn assert_all(snap: &Snapshot, model: &[Row], what: &str) {
    let got = scan_rows(snap, i64::MIN, i64::MAX);
    let places: std::collections::BTreeSet<_> = got.iter().map(|r| r.1).collect();
    assert_eq!(places.len(), got.len(), "{what}: a record came twice");
    assert_eq!(
        counts(got.into_iter().map(|r| r.0)),
        counts(model.iter().cloned()),
        "{what}"
    );
}

/// Every record of the model in `from..=to` is returned, and nothing that is
/// not in the model.
fn assert_range(snap: &Snapshot, model: &[Row], from: i64, to: i64) {
    let got = counts(scan_rows(snap, from, to).into_iter().map(|r| r.0));
    let all = counts(model.iter().cloned());
    let want = counts(model.iter().filter(|r| (from..=to).contains(&r.0)).cloned());
    for (r, n) in &want {
        assert!(
            got.get(r).copied().unwrap_or(0) >= *n,
            "range {from}..={to}: record at {} is missing",
            r.0
        );
    }
    for (r, n) in &got {
        assert!(
            *n <= all.get(r).copied().unwrap_or(0),
            "range {from}..={to}: a record at {} that was never ingested, or twice",
            r.0
        );
    }
}

/// Times in many windows (the test windows are 1,000 ns wide).
fn spread(n: i64) -> Vec<i64> {
    (0..n).map(|i| (i % 7) * 1_000 + i * 13 % 997).collect()
}

#[test]
fn parts_only() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut g = Gen::default();
    for k in 0..4 {
        g.ingest(&e, &spread(30 + k), 7);
        e.flush().unwrap();
    }
    assert!(e.stats().log_parts >= 4);
    assert_eq!(e.stats().logs_buffered, 0);
    assert_all(&e.snapshot(), &g.model, "parts only");
}

#[test]
fn active_buffer_only() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut g = Gen::default();
    g.ingest(&e, &spread(40), 9);
    g.ingest(&e, &[5, 5, 5], 0);
    assert_eq!(e.stats().log_parts, 0);
    assert_all(&e.snapshot(), &g.model, "active only");
}

#[test]
fn equal_records_are_not_merged_into_one() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let same = row(1, 50);
    ingest_logs(&e, &[same.clone(), same.clone()], 0).unwrap();
    e.flush().unwrap();
    ingest_logs(&e, std::slice::from_ref(&same), 0).unwrap();
    let model = vec![key(&same); 3];
    assert_all(&e.snapshot(), &model, "three equal records");
}

/// A flush held open at each of its stages, with records arriving meanwhile:
/// the snapshot sees parts, the frozen buffer and the active buffer, each
/// record once, however far the flush has got.
#[test]
fn frozen_active_and_parts_are_each_seen_once() {
    let dir = tempfile::tempdir().unwrap();
    let seen: Arc<Mutex<Vec<(Stage, Snapshot)>>> = Arc::default();
    let engine: Arc<Mutex<Option<Engine>>> = Arc::default();
    let extra: Vec<TLog> = (0..5).map(|i| row(10_000 + i, 2_000 + i as i64)).collect();
    let mut o = opts(dir.path());
    let (s, en, ex) = (seen.clone(), engine.clone(), extra.clone());
    o.stage_hook = Some(Arc::new(move |stage| {
        let e = en.lock().unwrap().clone();
        if let Some(e) = e {
            if stage == Stage::FlushFrozen {
                ingest_logs(&e, &ex, 0).unwrap();
            }
            s.lock().unwrap().push((stage, e.snapshot()));
        }
        Ok(())
    }));
    let e = open(o);
    let mut g = Gen::default();
    g.ingest(&e, &spread(20), 5);
    e.flush().unwrap();
    *engine.lock().unwrap() = Some(e.clone());
    g.ingest(&e, &spread(25), 5);
    e.flush().unwrap();
    g.model.extend(extra.iter().map(key));
    *engine.lock().unwrap() = None;

    let seen = seen.lock().unwrap();
    let stages: Vec<Stage> = seen.iter().map(|s| s.0).collect();
    assert!(stages.contains(&Stage::FlushFrozen) && stages.contains(&Stage::Committed));
    for (stage, snap) in seen.iter() {
        assert_all(snap, &g.model, &format!("{stage:?}"));
    }
    assert_all(&e.snapshot(), &g.model, "after the flush");
    e.shutdown().unwrap();
}

#[test]
fn parts_and_buffers_together() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut g = Gen::default();
    g.ingest(&e, &spread(30), 4);
    e.flush().unwrap();
    g.ingest(&e, &spread(17), 4);
    assert!(e.stats().log_parts > 0 && e.stats().logs_buffered > 0);
    assert_all(&e.snapshot(), &g.model, "parts and active");
}

#[test]
fn after_a_merge() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(compact_opts(dir.path()));
    let mut g = Gen::default();
    for _ in 0..5 {
        g.ingest(&e, &spread(30), 6);
        e.flush().unwrap();
    }
    let before = e.stats().log_parts;
    compact_fully(&e);
    assert!(e.stats().log_parts < before, "nothing was merged");
    assert_all(&e.snapshot(), &g.model, "after a merge");
}

#[test]
fn across_many_windows() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut g = Gen::default();
    for w in 0..60i64 {
        g.ingest(&e, &[w * 1_000, w * 1_000 + 999, w * 1_000 + 500], 0);
        if w % 4 == 0 {
            e.flush().unwrap();
        }
    }
    assert!(e.stats().log_parts >= 10);
    assert_all(&e.snapshot(), &g.model, "many windows");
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
    let mut g = Gen::default();
    for _ in 0..3 {
        g.ingest(&e, &spread(20), 5);
        e.flush().unwrap();
    }
    g.ingest(&e, &spread(10), 5);
    let before = e.snapshot();
    let model = g.model.clone();
    assert_all(&before, &model, "before");

    e.flush().unwrap();
    assert_all(&before, &model, "after the flush");
    g.ingest(&e, &spread(10), 5);
    e.flush().unwrap();
    compact_fully(&e);
    assert_all(&before, &model, "after the merge");
    now.store(1_000_000, Ordering::SeqCst);
    e.run_maintenance().unwrap();
    assert!(e.stats().retention_parts_removed > 0);
    assert_all(&before, &model, "after retention");
    assert_all(&e.snapshot(), &[], "a new snapshot has nothing left");
}

/// Boundaries exactly on a record's time, on a part's first and last time and
/// at the ends of `i64`, with parts and the buffer.
#[test]
fn a_range_never_loses_a_record_inside_it() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut g = Gen::default();
    g.ingest(&e, &[i64::MIN, i64::MIN + 1, -1_001, -1_000, -1], 0);
    g.ingest(&e, &[0, 1, 500, 999, 1_000, 1_001, 1_999], 0);
    e.flush().unwrap();
    g.ingest(&e, &[3_000, 3_500, 3_999, 4_000], 0);
    e.flush().unwrap();
    g.ingest(&e, &[i64::MAX - 1, i64::MAX], 0);
    e.flush().unwrap();
    g.ingest(&e, &[2_000, 2_001, i64::MAX], 0);
    let snap = e.snapshot();
    let mut bounds: Vec<i64> = vec![i64::MIN, i64::MAX, i64::MIN + 1, i64::MAX - 1];
    for r in &g.model {
        bounds.extend([r.0.saturating_sub(1), r.0, r.0.saturating_add(1)]);
    }
    bounds.sort();
    bounds.dedup();
    for &from in &bounds {
        for &to in &bounds {
            if from <= to {
                assert_range(&snap, &g.model, from, to);
            }
        }
    }
    // An empty range returns nothing it must not, and the ends alone work.
    assert_range(&snap, &g.model, 5, 4);
    assert_range(&snap, &g.model, i64::MAX, i64::MAX);
    assert_range(&snap, &g.model, i64::MIN, i64::MIN);
}

#[test]
fn parts_outside_the_range_are_not_read() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut g = Gen::default();
    for w in 0..6i64 {
        g.ingest(&e, &[w * 1_000 + 10, w * 1_000 + 20, w * 1_000 + 30], 0);
        e.flush().unwrap();
    }
    let snap = e.snapshot();
    // Exactly the third part's span.
    let got = scan_rows(&snap, 2_010, 2_030);
    assert_eq!(got.len(), 3, "only the part that overlaps was read");
    assert_all(&snap, &g.model, "everything");
    assert!(scan_rows(&snap, 20_000, 30_000).is_empty());
    assert!(scan_rows(&snap, -5, 5).is_empty());
}

#[test]
fn row_groups_outside_the_range_are_not_read() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    // One window, so that one part holds three row groups of 16,384 rows.
    o.window_ns = 1 << 40;
    let e = open(o);
    let mut g = Gen::default();
    let times: Vec<i64> = (0..40_000).collect();
    g.ingest(&e, &times, 8_192);
    e.flush().unwrap();
    let snap = e.snapshot();
    assert_range(&snap, &g.model, 16_384, 20_000);
    // The second group is 16,384..32,768: the first is wholly below, the
    // third wholly above.
    assert_eq!(scan_rows(&snap, 16_384, 20_000).len(), 16_384);
    // The last time of the first group is in it, and only it is read.
    assert_eq!(scan_rows(&snap, 16_383, 16_383).len(), 16_384);
    // A range in the last group alone reads that group alone.
    assert_range(&snap, &g.model, 39_000, 39_999);
    assert_eq!(scan_rows(&snap, 39_000, 39_999).len(), 40_000 - 32_768);
    assert_all(&snap, &g.model, "all groups");
}

fn names(b: &RecordBatch) -> Vec<String> {
    b.schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

/// The engine in three states: parts, a frozen-less buffer and both.
fn mixed(dir: &std::path::Path) -> (Engine, Gen) {
    let e = open(opts(dir));
    let mut g = Gen::default();
    g.ingest(&e, &spread(30), 8);
    e.flush().unwrap();
    g.ingest(&e, &spread(12), 8);
    (e, g)
}

#[test]
fn projection_order_and_types_follow_the_request() {
    let dir = tempfile::tempdir().unwrap();
    let (e, g) = mixed(dir.path());
    let snap = e.snapshot();
    let schema = log_schema();
    let all: Vec<&str> = schema
        .fields()
        .iter()
        .rev()
        .map(|f| f.name().as_str())
        .collect();
    let mut asks: Vec<Vec<&str>> = vec![
        all,
        vec![col::BODY],
        vec![col::SEQ, col::SERVICE_NAME, col::TIME_NS],
        vec![col::ATTRS, col::RESOURCE, col::BODY, col::TRACE_ID],
    ];
    asks.push(schema.fields().iter().map(|f| f.name().as_str()).collect());
    for ask in asks {
        let batches = collect(&snap, i64::MIN, i64::MAX, &ask);
        let mut rows = 0;
        for b in &batches {
            assert_eq!(names(b), ask);
            for (i, name) in ask.iter().enumerate() {
                let want = schema.field_with_name(name).unwrap().data_type();
                assert_eq!(b.column(i).data_type(), want, "{name}");
            }
            rows += b.num_rows();
        }
        assert_eq!(rows, g.model.len(), "{ask:?}");
    }
    // The values are the right ones in the order asked.
    let mut got = Vec::new();
    for b in collect(&snap, i64::MIN, i64::MAX, &[col::BODY, col::TIME_NS]) {
        let (body, t) = (
            b.column(0).as_binary::<i64>(),
            b.column(1).as_primitive::<Int64Type>(),
        );
        for i in 0..b.num_rows() {
            got.push((t.value(i), body.value(i).to_vec()));
        }
    }
    assert_eq!(counts(got), counts(g.model.iter().cloned()));
}

#[test]
fn an_empty_projection_has_no_columns_and_all_the_rows() {
    let dir = tempfile::tempdir().unwrap();
    let (e, g) = mixed(dir.path());
    let batches = collect(&e.snapshot(), i64::MIN, i64::MAX, &[]);
    assert!(batches.iter().all(|b| b.num_columns() == 0));
    assert_eq!(
        batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        g.model.len()
    );
    // Parts alone, and the buffer alone.
    e.flush().unwrap();
    let batches = collect(&e.snapshot(), i64::MIN, i64::MAX, &[]);
    assert_eq!(
        batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        g.model.len()
    );
}

#[test]
fn unknown_and_repeated_names_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (e, _) = mixed(dir.path());
    for ask in [
        vec!["nope"],
        vec![col::BODY, "nope"],
        vec![col::BODY, col::TIME_NS, col::BODY],
        vec![""],
    ] {
        match e.snapshot().scan_logs(0, 1, &ask, limits()) {
            Err(Error::InvalidArgument(_)) => {}
            Err(other) => panic!("{ask:?}: {other}"),
            Ok(_) => panic!("{ask:?} was accepted"),
        }
    }
}

#[test]
fn the_iterator_is_send_and_static() {
    fn assert_send_static<T: Send + 'static>(_: &T) {}
    let dir = tempfile::tempdir().unwrap();
    let (e, g) = mixed(dir.path());
    let it = e
        .snapshot()
        .scan_logs(i64::MIN, i64::MAX, &[col::TIME_NS], limits())
        .unwrap();
    assert_send_static(&it);
    // It owns the snapshot: it runs on another thread after the engine is
    // gone from this one.
    drop(e);
    let n = std::thread::spawn(move || it.map(|b| b.unwrap().num_rows()).sum::<usize>())
        .join()
        .unwrap();
    assert_eq!(n, g.model.len());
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
fn a_stop_before_the_first_batch_ends_the_scan() {
    let dir = tempfile::tempdir().unwrap();
    let (e, _) = mixed(dir.path());
    let l = limits();
    let stop = l.stop.clone();
    let mut it = e
        .snapshot()
        .scan_logs(i64::MIN, i64::MAX, &[col::TIME_NS], l)
        .unwrap();
    stop.store(true, Ordering::SeqCst);
    assert!(matches!(it.next(), Some(Err(Error::Unavailable(_)))));
    assert!(it.next().is_none());
}

#[test]
fn a_stop_between_batches_ends_the_scan() {
    for flushed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let e = small_batches(dir.path(), 10);
        let mut g = Gen::default();
        g.ingest(&e, &spread(200), 0);
        if flushed {
            e.flush().unwrap();
        }
        let l = limits();
        let stop = l.stop.clone();
        let mut it = e
            .snapshot()
            .scan_logs(i64::MIN, i64::MAX, &[col::TIME_NS], l)
            .unwrap();
        assert!(matches!(it.next(), Some(Ok(_))));
        assert!(matches!(it.next(), Some(Ok(_))));
        stop.store(true, Ordering::SeqCst);
        assert!(
            matches!(it.next(), Some(Err(Error::Unavailable(_)))),
            "flushed: {flushed}"
        );
        assert!(it.next().is_none());
    }
}

/// A stop is seen after a part that matched, with parts still to walk past.
#[test]
fn a_stop_is_seen_while_skipping_parts() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut g = Gen::default();
    for w in 0..20i64 {
        g.ingest(&e, &[w * 1_000], 0);
        e.flush().unwrap();
    }
    let l = limits();
    let stop = l.stop.clone();
    let mut it = e.snapshot().scan_logs(5_000, 5_000, &[], l).unwrap();
    assert!(matches!(it.next(), Some(Ok(_))));
    stop.store(true, Ordering::SeqCst);
    assert!(matches!(it.next(), Some(Err(Error::Unavailable(_)))));
}

#[test]
fn state_over_the_limit_is_an_error_not_growth() {
    let dir = tempfile::tempdir().unwrap();
    let (e, _) = mixed(dir.path());
    let tiny = || ScanLimits {
        stop: Arc::new(AtomicBool::new(false)),
        state_bytes: 0,
    };
    let it = e
        .snapshot()
        .scan_logs(i64::MIN, i64::MAX, &[col::TIME_NS], tiny())
        .unwrap();
    let results: Vec<_> = it.collect();
    assert!(matches!(
        results.last(),
        Some(Err(Error::InvalidArgument(_)))
    ));
    // After the error the iterator ends.
    assert!(results.iter().filter(|r| r.is_err()).count() == 1);
}

#[test]
fn batches_stay_within_the_row_limit() {
    let dir = tempfile::tempdir().unwrap();
    let e = small_batches(dir.path(), 100);
    let mut g = Gen::default();
    g.ingest(&e, &spread(1_000), 0);
    e.flush().unwrap();
    g.ingest(&e, &spread(450), 0);
    let batches = collect(&e.snapshot(), i64::MIN, i64::MAX, &[col::BODY]);
    assert!(batches.iter().all(|b| b.num_rows() <= 100));
    assert!(batches.len() >= 14);
    assert_all(&e.snapshot(), &g.model, "small batches");
    let none = collect(&e.snapshot(), i64::MIN, i64::MAX, &[]);
    assert!(none.iter().all(|b| b.num_rows() <= 100));
}

fn body_bytes(b: &RecordBatch) -> usize {
    b.column_by_name(col::BODY).map_or(0, |c| {
        let a = c.as_binary::<i64>();
        (0..a.len()).map(|i| a.value(i).len()).sum()
    })
}

/// Large bodies: a batch of the buffer holds at most the engine's byte bound
/// (a row larger than it is a batch alone), and a batch of a part at most the
/// reader's bound of 32 MiB.
#[test]
fn batches_stay_within_the_byte_limit_with_large_bodies() {
    // Buffered: 24 rows of 300 KB (7 MB) under a bound of 1 MiB.
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.batch_limits = BatchLimits {
        max_rows: 1_000,
        max_bytes: 1 << 20,
    };
    let e = open(o);
    let rows: Vec<TLog> = (0..24)
        .map(|i| {
            let mut r = TLog::new(i);
            r.body = vec![b'a' + (i % 26) as u8; 300_000];
            r
        })
        .collect();
    ingest_logs(&e, &rows, 0).unwrap();
    let batches = collect(
        &e.snapshot(),
        i64::MIN,
        i64::MAX,
        &[col::TIME_NS, col::BODY],
    );
    assert!(batches.len() >= 8, "{} batches", batches.len());
    for b in &batches {
        assert!(body_bytes(b) <= 1 << 20 || b.num_rows() == 1);
    }
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 24);
    // A row over the bound alone is a batch alone.
    let big = vec![TLog {
        body: vec![b'z'; 3 << 20],
        ..TLog::new(100)
    }];
    ingest_logs(&e, &big, 0).unwrap();
    let batches = collect(&e.snapshot(), i64::MIN, i64::MAX, &[col::BODY]);
    assert!(
        batches
            .iter()
            .any(|b| b.num_rows() == 1 && body_bytes(b) == 3 << 20)
    );
    e.shutdown().unwrap();

    // In a part: 40 rows of 1 MiB (40 MiB) are more than one batch of 32 MiB.
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let rows: Vec<TLog> = (0..40)
        .map(|i| {
            let mut r = TLog::new(i);
            let mut body = vec![b'a' + (i % 26) as u8; 1 << 20];
            body[..8].copy_from_slice(&(i as u64).to_le_bytes());
            r.body = body;
            r
        })
        .collect();
    for chunk in rows.chunks(10) {
        ingest_logs(&e, chunk, 0).unwrap();
    }
    e.flush().unwrap();
    assert_eq!(e.stats().logs_buffered, 0);
    let batches = collect(&e.snapshot(), i64::MIN, i64::MAX, &[col::BODY]);
    assert!(batches.len() >= 2, "{} batches", batches.len());
    for b in &batches {
        assert!(body_bytes(b) <= 32 << 20, "{} bytes", body_bytes(b));
    }
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 40);
    e.shutdown().unwrap();
}

/// Ingests, flushes, merges and scans at random, against the model.
#[test]
fn random_operations_agree_with_the_model() {
    let all: Vec<String> = log_schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    for seed in [1u64, 2, 3] {
        let mut rng = StdRng::seed_from_u64(seed);
        let dir = tempfile::tempdir().unwrap();
        let mut o = compact_opts(dir.path());
        o.batch_limits = BatchLimits {
            max_rows: 1 + rng.random_range(0..64),
            max_bytes: BatchLimits::DEFAULT.max_bytes,
        };
        let e = open(o);
        let mut g = Gen::default();
        let mut old: Vec<(Snapshot, Vec<Row>)> = Vec::new();
        for step in 0..120 {
            match rng.random_range(0..10) {
                0..=4 => {
                    let n = rng.random_range(1..40);
                    let times: Vec<i64> = (0..n)
                        .map(|_| match rng.random_range(0..20) {
                            0 => i64::MIN,
                            1 => i64::MAX,
                            _ => rng.random_range(0..12_000),
                        })
                        .collect();
                    g.ingest(&e, &times, rng.random_range(0..9));
                }
                5 => e.flush().unwrap(),
                6 => {
                    e.run_maintenance().unwrap();
                }
                7 => old.push((e.snapshot(), g.model.clone())),
                _ => {
                    let snap = e.snapshot();
                    let (a, b) = (
                        rng.random_range(-500..13_000),
                        rng.random_range(-500..13_000),
                    );
                    let (from, to) = match rng.random_range(0..4) {
                        0 => (i64::MIN, i64::MAX),
                        1 => (a.min(b), a.max(b)),
                        2 => (a, a),
                        _ => (a.min(b), i64::MAX),
                    };
                    let mut ask: Vec<&str> = all.iter().map(String::as_str).collect();
                    for i in (1..ask.len()).rev() {
                        ask.swap(i, rng.random_range(0..=i));
                    }
                    ask.truncate(rng.random_range(0..6));
                    let batches = collect(&snap, from, to, &ask);
                    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                    let inside = g
                        .model
                        .iter()
                        .filter(|r| (from..=to).contains(&r.0))
                        .count();
                    assert!(
                        (inside..=g.model.len()).contains(&rows),
                        "seed {seed} step {step}: {rows} rows, {inside} in range of {}",
                        g.model.len()
                    );
                    for b in &batches {
                        assert_eq!(names(b), ask);
                    }
                    assert_range(&snap, &g.model, from, to);
                }
            }
        }
        assert_all(&e.snapshot(), &g.model, &format!("seed {seed} at the end"));
        for (snap, model) in &old {
            assert_all(snap, model, &format!("seed {seed}, an old snapshot"));
        }
        e.shutdown().unwrap();
    }
}

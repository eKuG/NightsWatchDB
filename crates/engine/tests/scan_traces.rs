//! `Snapshot::scan_traces`: one summary row per visible trace, the listing's
//! rows, with a time range hint and the columns asked for, whatever state the
//! spans are in.

mod common;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Array, RecordBatch};
use common::*;
use nwdb_core::{BatchLimits, Error, SummaryColumns, TraceId, TraceSummary, summary_schema};
use nwdb_engine::{Engine, ScanLimits, Snapshot, Stage};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

fn limits() -> ScanLimits {
    ScanLimits {
        stop: Arc::new(AtomicBool::new(false)),
        state_bytes: 1 << 24,
    }
}

fn all_columns() -> Vec<String> {
    summary_schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

fn collect_range(snap: &Snapshot, from: i64, to: i64, cols: &[&str]) -> Vec<RecordBatch> {
    snap.clone()
        .scan_traces(from, to, cols, limits())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

fn collect(snap: &Snapshot, cols: &[&str]) -> Vec<RecordBatch> {
    collect_range(snap, i64::MIN, i64::MAX, cols)
}

/// The rows of a scan of every column, as summaries.
fn scanned(snap: &Snapshot, from: i64, to: i64) -> Vec<TraceSummary> {
    let names = all_columns();
    let cols: Vec<&str> = names.iter().map(String::as_str).collect();
    let mut out = Vec::new();
    for b in collect_range(snap, from, to, &cols) {
        let c = SummaryColumns::try_new(&b).unwrap();
        out.extend((0..c.len()).map(|r| c.summary(r)));
    }
    out
}

/// What the listing returns for every trace.
fn listed(snap: &Snapshot) -> BTreeMap<TraceId, TraceSummary> {
    snap.list_traces(&list_all())
        .unwrap()
        .into_iter()
        .map(|s| (s.trace_id, s))
        .collect()
}

/// Each trace once, as a map; fails on a repeated trace.
fn by_trace(rows: Vec<TraceSummary>, what: &str) -> BTreeMap<TraceId, TraceSummary> {
    let n = rows.len();
    let map: BTreeMap<_, _> = rows.into_iter().map(|s| (s.trace_id, s)).collect();
    assert_eq!(map.len(), n, "{what}: a trace was returned twice");
    map
}

/// The scan returns exactly the listing's summaries, one row per trace.
fn assert_agrees(snap: &Snapshot, what: &str) -> usize {
    let got = by_trace(scanned(snap, i64::MIN, i64::MAX), what);
    assert_eq!(got, listed(snap), "{what}");
    got.len()
}

/// A scan of a range returns every trace whose merged start is in it, and
/// every row it returns is the whole trace's summary.
fn assert_range(snap: &Snapshot, from: i64, to: i64, what: &str) {
    let full = listed(snap);
    let got = by_trace(scanned(snap, from, to), what);
    for (id, row) in &got {
        assert_eq!(Some(row), full.get(id), "{what}: {from}..={to}, trace {id}");
    }
    for (id, s) in &full {
        if (from..=to).contains(&s.start_ns) {
            assert!(
                got.contains_key(id),
                "{what}: {from}..={to} lost trace {id} (merged start {})",
                s.start_ns
            );
        }
    }
}

fn t(n: u128, span: u64, start: i64) -> TSpan {
    let mut s = TSpan::new(n, span, start);
    s.model = Some(format!("m{}", span % 3));
    s.input = Some(span as i64 * 10);
    s.output = Some(5);
    s.session = Some(format!("s{n}"));
    if span == 1 {
        s = s.root();
    }
    s
}

fn put(e: &Engine, spans: &[TSpan]) {
    ingest(e, spans).unwrap();
}

/// A varied history, calling `check` after each step that changes where the
/// traces are. The window is 1,000 ns.
fn scenario(e: &Engine, check: &dyn Fn(&Engine, &str)) {
    // In the buffer only.
    for n in 1..=6u128 {
        put(e, &[t(n, 1, 100 + n as i64), t(n, 2, 120 + n as i64)]);
    }
    check(e, "buffers only");
    e.flush().unwrap();
    check(e, "one part");

    // Late spans put traces 3 and 4 into two more windows, trace 5 into one.
    put(e, &[t(3, 10, 5_100), t(4, 10, 5_200), t(5, 10, 5_300)]);
    put(e, &[t(3, 11, 9_100), t(4, 11, 9_200)]);
    check(e, "late spans in the buffer");
    e.flush().unwrap();
    check(e, "split over parts");

    // New traces in the buffer, and spans of old traces: a trace with parts
    // and buffer, one whose buffered span is the earliest, one whose is the
    // latest.
    put(e, &[t(20, 1, 2_000), t(21, 1, 2_100), t(22, 1, 2_200)]);
    put(e, &[t(1, 12, 50), t(2, 12, 700), t(3, 12, 3_000)]);
    check(e, "parts and buffers");

    // The same span sent again after a flush, in the same window and in
    // another one.
    put(e, &[t(30, 1, 100), t(31, 1, 100)]);
    e.flush().unwrap();
    check(e, "after a flush with buffered traces");
    put(e, &[t(30, 1, 100), t(31, 1, 5_100)]);
    e.flush().unwrap();
    check(e, "duplicate copies in parts");
    put(e, &[t(30, 1, 100)]);
    check(e, "a duplicate in the buffer");
}

fn check_agrees(e: &Engine, what: &str) {
    assert_agrees(&e.snapshot(), what);
}

#[test]
fn agrees_with_the_listing_through_every_state() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    scenario(&e, &check_agrees);
    assert!(e.stats().parts >= 5, "traces must be split over parts");
    let snap = e.snapshot();
    let got = by_trace(scanned(&snap, i64::MIN, i64::MAX), "end");
    assert_eq!(got.len(), 6 + 3 + 2);
    e.shutdown().unwrap();
}

#[test]
fn agrees_after_merges() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(compact_opts(dir.path()));
    scenario(&e, &check_agrees);
    e.flush().unwrap();
    let before = e.stats().parts;
    compact_fully(&e);
    assert!(e.stats().parts < before, "nothing was merged");
    check_agrees(&e, "after a merge");
    e.shutdown().unwrap();
}

#[test]
fn agrees_while_the_buffer_is_being_flushed() {
    let dir = tempfile::tempdir().unwrap();
    let seen: Arc<Mutex<Vec<(Stage, Snapshot)>>> = Arc::default();
    let engine: Arc<Mutex<Option<Engine>>> = Arc::default();
    let mut o = opts(dir.path());
    let (s, en) = (seen.clone(), engine.clone());
    o.stage_hook = Some(Arc::new(move |stage| {
        let e = en.lock().unwrap().clone();
        if let Some(e) = e {
            if stage == Stage::FlushFrozen {
                // Active buffer: a span of a trace that is in the frozen
                // buffer and of one that is in a part, and a new trace.
                put(&e, &[t(1, 7, 60), t(2, 7, 8_000), t(9, 1, 400)]);
            }
            s.lock().unwrap().push((stage, e.snapshot()));
        }
        Ok(())
    }));
    let e = open(o);
    put(&e, &[t(2, 1, 200), t(3, 1, 300)]);
    e.flush().unwrap();
    put(&e, &[t(1, 1, 100), t(2, 2, 250), t(4, 1, 5_400)]);
    *engine.lock().unwrap() = Some(e.clone());
    e.flush().unwrap();
    *engine.lock().unwrap() = None;

    let seen = seen.lock().unwrap();
    let frozen = seen
        .iter()
        .find(|(s, _)| *s == Stage::FlushFrozen)
        .expect("a frozen buffer was seen");
    // Part, frozen and active together.
    let got = by_trace(scanned(&frozen.1, i64::MIN, i64::MAX), "frozen");
    assert_eq!(got[&tid(2)].span_count, 3);
    for (stage, snap) in seen.iter() {
        assert_agrees(snap, &format!("{stage:?}"));
    }
    assert_agrees(&e.snapshot(), "after the flush");
    e.shutdown().unwrap();
}

/// A span stored twice is counted twice until the parts are merged, as the
/// listing counts it.
#[test]
fn a_duplicated_span_is_counted_as_the_listing_counts_it() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(compact_opts(dir.path()));
    // In one window, in two windows, and in a part and the buffer.
    put(&e, &[t(1, 1, 100), t(2, 1, 100), t(3, 1, 100)]);
    e.flush().unwrap();
    put(&e, &[t(1, 1, 100), t(2, 1, 5_100)]);
    e.flush().unwrap();
    put(&e, &[t(3, 1, 100)]);
    let count = |snap: &Snapshot, n: u128| -> u32 {
        by_trace(scanned(snap, i64::MIN, i64::MAX), "dup")[&tid(n)].span_count
    };
    let snap = e.snapshot();
    assert_agrees(&snap, "before a merge");
    assert_eq!(
        (count(&snap, 1), count(&snap, 2), count(&snap, 3)),
        (2, 2, 2)
    );
    e.flush().unwrap();
    compact_fully(&e);
    let snap = e.snapshot();
    assert_agrees(&snap, "after a merge");
    // Copies in one window become one; copies in two windows stay two.
    assert_eq!(
        (count(&snap, 1), count(&snap, 2), count(&snap, 3)),
        (1, 2, 1)
    );
    e.shutdown().unwrap();
}

/// A trace with many holders is one row, however many parts and buffers hold
/// it.
#[test]
fn a_trace_is_returned_once_however_many_holders_it_has() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    for w in 0..6i64 {
        put(
            &e,
            &[
                t(1, 1 + w as u64, w * 1_000 + 100),
                t(2 + w as u128, 1, w * 1_000 + 500),
            ],
        );
        e.flush().unwrap();
    }
    put(&e, &[t(1, 50, 77)]);
    assert!(e.stats().parts >= 6);
    let snap = e.snapshot();
    let rows = scanned(&snap, i64::MIN, i64::MAX);
    assert_eq!(rows.iter().filter(|r| r.trace_id == tid(1)).count(), 1);
    assert_eq!(rows.len(), 1 + 6);
    let one = rows.iter().find(|r| r.trace_id == tid(1)).unwrap();
    assert_eq!((one.span_count, one.start_ns), (7, 77));
    assert_agrees(&snap, "six windows and the buffer");
    // Without the buffer's span the holders are the six parts.
    e.flush().unwrap();
    assert_agrees(&e.snapshot(), "seven parts");
    e.shutdown().unwrap();
}

/// The listing's order of merging: parts in order, the buffer last.
#[test]
fn partials_are_merged_in_the_listings_order() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    // Two roots in different parts and the buffer: the root of the merged
    // summary is the smallest name, whatever the order.
    let mut a = t(1, 1, 100);
    a.name = "m".into();
    let mut b = t(1, 2, 5_100).root();
    b.name = "c".into();
    let mut c = t(1, 3, 9_100).root();
    c.name = "z".into();
    put(&e, &[a]);
    e.flush().unwrap();
    put(&e, &[b]);
    e.flush().unwrap();
    put(&e, &[c]);
    let snap = e.snapshot();
    assert_agrees(&snap, "roots");
    assert_eq!(
        by_trace(scanned(&snap, i64::MIN, i64::MAX), "roots")[&tid(1)]
            .root_name
            .as_deref(),
        Some("c")
    );
    e.shutdown().unwrap();
}

/// The engine of the range tests: a trace one of whose partials starts
/// outside a range that holds its merged start, and the reverse, with the
/// buffer as a holder in both ways.
fn ranged(dir: &std::path::Path) -> (Engine, Vec<i64>) {
    let e = open(opts(dir));
    put(
        &e,
        &[
            t(1, 1, 100),
            t(2, 1, 900),
            t(4, 1, 120),
            t(7, 1, 7),
            t(8, 1, 4_500),
        ],
    );
    put(&e, &[t(5, 1, 3_000)]);
    e.flush().unwrap();
    put(
        &e,
        &[
            t(1, 2, 5_100),
            t(2, 2, 5_100),
            t(3, 1, 5_100),
            t(7, 2, 9_000),
        ],
    );
    e.flush().unwrap();
    // The buffer: earlier than the part's partial, later than it, alone.
    put(
        &e,
        &[t(3, 2, 50), t(4, 2, 9_000), t(6, 1, 4_000), t(8, 2, 4_499)],
    );
    let mut points = vec![i64::MIN, i64::MAX, -1, 0];
    for s in listed(&e.snapshot()).values() {
        points.extend([s.start_ns - 1, s.start_ns, s.start_ns + 1]);
    }
    for p in [5_100, 9_000, 50, 4_999, 5_000, 6_000] {
        points.extend([p - 1, p, p + 1]);
    }
    points.sort_unstable();
    points.dedup();
    (e, points)
}

#[test]
fn a_range_never_loses_a_trace_whose_merged_start_is_inside_it() {
    let dir = tempfile::tempdir().unwrap();
    let (e, points) = ranged(dir.path());
    let snap = e.snapshot();
    assert_agrees(&snap, "the range engine");
    for &from in &points {
        for &to in &points {
            if from <= to {
                assert_range(&snap, from, to, "parts and buffer");
            }
        }
    }
    // The cases by name: the merged start is a partial of the other holder.
    let starts: BTreeMap<u128, i64> = listed(&snap)
        .values()
        .map(|s| (u128::from_be_bytes(s.trace_id.0), s.start_ns))
        .collect();
    assert_eq!(starts[&1], 100);
    assert_eq!(starts[&3], 50);
    assert_eq!(starts[&4], 120);
    for (n, start) in [(1u128, 100i64), (2, 900), (3, 50), (4, 120), (7, 7)] {
        let rows = scanned(&snap, start, start);
        assert!(
            rows.iter()
                .any(|r| r.trace_id == tid(n) && r.start_ns == start),
            "trace {n} at {start}"
        );
    }
    // After the buffer is flushed and merged away the answers are the same.
    e.flush().unwrap();
    let snap = e.snapshot();
    for &from in &points {
        for &to in &points {
            if from <= to {
                assert_range(&snap, from, to, "parts only");
            }
        }
    }
    assert!(scanned(&snap, 10, 9).is_empty());
    assert_eq!(scanned(&snap, i64::MIN, i64::MAX).len(), 8);
    e.shutdown().unwrap();
}

/// What the range certainly rules out is not returned: a trace whose merged
/// start is outside it, though one of its partials is inside, and traces of
/// parts the range does not touch. (The contract allows more rows; this pins
/// that the range is used where it is safe.)
#[test]
fn a_range_is_used_where_it_is_certainly_safe() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    for w in 0..10i64 {
        put(&e, &[t(w as u128 + 1, 1, w * 1_000 + 10)]);
        e.flush().unwrap();
    }
    // Three traces in one row group: a range inside it returns the one.
    put(&e, &[t(11, 1, 500), t(12, 1, 600), t(13, 1, 700)]);
    e.flush().unwrap();
    // Trace 1 also has a partial in window 5000, and trace 2 one in the
    // buffer: their merged starts stay 10 and 1,010.
    put(&e, &[t(1, 2, 5_100)]);
    e.flush().unwrap();
    put(&e, &[t(2, 2, 7_100)]);
    let snap = e.snapshot();
    let ids = |from: i64, to: i64| -> Vec<u128> {
        let mut v: Vec<u128> = scanned(&snap, from, to)
            .iter()
            .map(|s| u128::from_be_bytes(s.trace_id.0))
            .collect();
        v.sort_unstable();
        v
    };
    assert_eq!(ids(3_000, 3_999), [4]);
    assert_eq!(ids(20_000, 30_000), Vec::<u128>::new());
    assert_eq!(ids(-30_000, -20_000), Vec::<u128>::new());
    // The partial of trace 1 at 5,100 and of trace 2 at 7,100 are inside, and
    // the traces start earlier.
    assert_eq!(ids(5_000, 5_999), [6]);
    assert_eq!(ids(7_000, 7_999), [8]);
    assert_eq!(ids(10, 10), [1]);
    assert_eq!(ids(600, 650), [12]);
    e.shutdown().unwrap();
}

fn names(b: &RecordBatch) -> Vec<String> {
    b.schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

fn mixed(dir: &std::path::Path) -> Engine {
    let e = open(opts(dir));
    scenario(&e, &|_, _| {});
    e
}

#[test]
fn names_and_types_follow_the_request() {
    let dir = tempfile::tempdir().unwrap();
    let e = mixed(dir.path());
    let snap = e.snapshot();
    let want = listed(&snap);
    let schema = summary_schema();
    let all: Vec<&str> = schema
        .fields()
        .iter()
        .rev()
        .map(|f| f.name().as_str())
        .collect();
    let asks: Vec<Vec<&str>> = vec![
        all,
        vec!["models"],
        vec!["span_count", "trace_id", "error"],
        vec![
            "user_id",
            "start_ns",
            "root_service",
            "output_tokens",
            "session_id",
        ],
        schema.fields().iter().map(|f| f.name().as_str()).collect(),
    ];
    for ask in asks {
        let mut rows = 0;
        for b in collect(&snap, &ask) {
            assert_eq!(names(&b), ask);
            for (i, name) in ask.iter().enumerate() {
                let f = schema.field_with_name(name).unwrap();
                assert_eq!(b.column(i).data_type(), f.data_type(), "{name}");
                assert_eq!(b.schema().field(i).is_nullable(), f.is_nullable(), "{name}");
            }
            rows += b.num_rows();
        }
        assert_eq!(rows, want.len(), "{ask:?}");
    }
    // The values are the right ones, in the order asked.
    let mut got = BTreeMap::new();
    for b in collect(&snap, &["span_count", "trace_id", "input_tokens"]) {
        let counts = b
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::UInt32Array>()
            .unwrap();
        let ids = b
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::FixedSizeBinaryArray>()
            .unwrap();
        let tokens = b
            .column(2)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        for i in 0..b.num_rows() {
            got.insert(
                TraceId(ids.value(i).try_into().unwrap()),
                (counts.value(i), tokens.value(i)),
            );
        }
    }
    let want: BTreeMap<_, _> = want
        .iter()
        .map(|(id, s)| (*id, (s.span_count, s.input_tokens)))
        .collect();
    assert_eq!(got, want);
    e.shutdown().unwrap();
}

#[test]
fn an_empty_projection_has_no_columns_and_all_the_rows() {
    let dir = tempfile::tempdir().unwrap();
    let e = mixed(dir.path());
    let want = listed(&e.snapshot()).len();
    for flushed in [false, true] {
        if flushed {
            e.flush().unwrap();
        }
        let batches = collect(&e.snapshot(), &[]);
        assert!(batches.iter().all(|b| b.num_columns() == 0));
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), want);
    }
    e.shutdown().unwrap();
}

#[test]
fn unknown_and_repeated_names_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let e = mixed(dir.path());
    for ask in [
        vec!["nope"],
        vec!["span_count", "nope"],
        vec!["trace_id", "error", "trace_id"],
        vec![""],
    ] {
        match e.snapshot().scan_traces(0, 1, &ask, limits()) {
            Err(Error::InvalidArgument(_)) => {}
            Err(other) => panic!("{ask:?}: {other}"),
            Ok(_) => panic!("{ask:?} was accepted"),
        }
    }
    e.shutdown().unwrap();
}

#[test]
fn an_empty_engine_gives_no_batch() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    assert!(collect(&e.snapshot(), &["trace_id"]).is_empty());
    e.shutdown().unwrap();
}

#[test]
fn the_iterator_is_send_and_static() {
    fn assert_send_static<T: Send + 'static>(_: &T) {}
    let dir = tempfile::tempdir().unwrap();
    let e = mixed(dir.path());
    let want = listed(&e.snapshot()).len();
    let it = e
        .snapshot()
        .scan_traces(i64::MIN, i64::MAX, &["trace_id"], limits())
        .unwrap();
    assert_send_static(&it);
    // It owns the snapshot: it runs on another thread after the engine is
    // gone from this one, and a flush cannot take its parts away.
    e.flush().unwrap();
    e.shutdown().unwrap();
    drop(e);
    let n = std::thread::spawn(move || it.map(|b| b.unwrap().num_rows()).sum::<usize>())
        .join()
        .unwrap();
    assert_eq!(n, want);
}

/// Many traces, in small batches.
fn many(dir: &std::path::Path, max_rows: usize, flushed: bool) -> Engine {
    let mut o = opts(dir);
    o.batch_limits = BatchLimits {
        max_rows,
        max_bytes: BatchLimits::DEFAULT.max_bytes,
    };
    let e = open(o);
    let spans: Vec<TSpan> = (1..=200u128).map(|n| t(n, 1, 100 + n as i64)).collect();
    put(&e, &spans);
    if flushed {
        e.flush().unwrap();
        put(&e, &[t(1, 2, 150)]);
    }
    e
}

#[test]
fn a_stop_before_the_first_batch_ends_the_scan() {
    let dir = tempfile::tempdir().unwrap();
    let e = many(dir.path(), 10, true);
    let l = limits();
    let stop = l.stop.clone();
    let mut it = e
        .snapshot()
        .scan_traces(i64::MIN, i64::MAX, &["trace_id"], l)
        .unwrap();
    stop.store(true, Ordering::SeqCst);
    assert!(matches!(it.next(), Some(Err(Error::Unavailable(_)))));
    assert!(it.next().is_none());
}

#[test]
fn a_stop_between_batches_ends_the_scan() {
    for flushed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let e = many(dir.path(), 10, flushed);
        let l = limits();
        let stop = l.stop.clone();
        let mut it = e
            .snapshot()
            .scan_traces(i64::MIN, i64::MAX, &["trace_id"], l)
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

/// The least `state_bytes` that lets the scan finish.
fn least_state(snap: &Snapshot) -> usize {
    let runs = |state_bytes: usize| -> bool {
        snap.clone()
            .scan_traces(
                i64::MIN,
                i64::MAX,
                &["trace_id"],
                ScanLimits {
                    stop: Arc::new(AtomicBool::new(false)),
                    state_bytes,
                },
            )
            .unwrap()
            .all(|r| r.is_ok())
    };
    let (mut lo, mut hi) = (0usize, 1usize << 28);
    assert!(runs(hi));
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if runs(mid) {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    lo
}

#[test]
fn state_over_the_limit_is_an_error_not_growth() {
    for flushed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let e = many(dir.path(), 10, flushed);
        let results: Vec<_> = e
            .snapshot()
            .scan_traces(
                i64::MIN,
                i64::MAX,
                &["trace_id"],
                ScanLimits {
                    stop: Arc::new(AtomicBool::new(false)),
                    state_bytes: 0,
                },
            )
            .unwrap()
            .collect();
        assert!(matches!(
            results.last(),
            Some(Err(Error::InvalidArgument(_)))
        ));
        // After the error the iterator ends, and nothing came before it.
        assert_eq!(results.len(), 1, "flushed: {flushed}");
    }
}

/// What is charged follows what is held: the buffers' summaries, and the
/// partial summaries of a split trace.
#[test]
fn the_state_charge_follows_what_is_held() {
    let size = size_of::<TraceSummary>();
    // Buffered traces are held: 200 of them need at least their structs.
    let dir = tempfile::tempdir().unwrap();
    let e = many(dir.path(), 10, false);
    assert!(least_state(&e.snapshot()) >= 200 * size);
    // After a flush they are in a part: one summary row group instead.
    e.flush().unwrap();
    let in_part = least_state(&e.snapshot());
    assert!(in_part > 0, "{in_part}");

    // A trace with more holders needs more state to be merged.
    let need = |holders: i64| -> usize {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        for w in 0..holders {
            put(&e, &[t(1, 1 + w as u64, w * 1_000 + 100)]);
            e.flush().unwrap();
        }
        let n = least_state(&e.snapshot());
        e.shutdown().unwrap();
        n
    };
    let (two, six) = (need(2), need(6));
    assert!(six >= two + 3 * size, "{two} then {six}");
    e.shutdown().unwrap();
}

#[test]
fn batches_stay_within_the_row_and_byte_limits() {
    for flushed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let e = many(dir.path(), 16, flushed);
        let batches = collect(&e.snapshot(), &["trace_id"]);
        assert!(batches.iter().all(|b| b.num_rows() <= 16));
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 200);
        assert_eq!(batches.len(), 13);
    }

    // Large root names: a byte bound smaller than two of them.
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.batch_limits = BatchLimits {
        max_rows: 1_000,
        max_bytes: 5_000,
    };
    let e = open(o);
    let spans: Vec<TSpan> = (1..=20u128)
        .map(|n| {
            let mut s = t(n, 1, 100);
            s.name = "r".repeat(2_000);
            s
        })
        .collect();
    put(&e, &spans);
    for flushed in [false, true] {
        if flushed {
            e.flush().unwrap();
        }
        let batches = collect(&e.snapshot(), &["root_name"]);
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 20);
        for b in &batches {
            assert!(b.num_rows() <= 2, "{} rows", b.num_rows());
        }
        assert!(batches.len() >= 10);
    }
    e.shutdown().unwrap();
}

/// Retention removes windows: a trace that loses its older part is returned
/// as the listing returns it.
#[test]
fn agrees_after_retention_removed_some_windows() {
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(0));
    let mut o = compact_opts(dir.path());
    o.retention = Some(Duration::from_nanos(10_000));
    let n = now.clone();
    o.clock = Some(Arc::new(move || n.load(Ordering::SeqCst)));
    let e = open(o);
    scenario(&e, &|_, _| {});
    e.flush().unwrap();
    let before = listed(&e.snapshot()).len();
    now.store(12_000, Ordering::SeqCst);
    e.run_maintenance().unwrap();
    assert!(e.stats().retention_parts_removed > 0);
    let after = assert_agrees(&e.snapshot(), "after retention");
    assert!(after > 0 && after < before);
    e.shutdown().unwrap();
}

/// A snapshot keeps returning what it saw while parts are flushed, merged and
/// removed under it.
#[test]
fn a_snapshot_is_unchanged_by_flush_merge_and_retention() {
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(0));
    let mut o = compact_opts(dir.path());
    o.retention = Some(Duration::from_nanos(10_000));
    let n = now.clone();
    o.clock = Some(Arc::new(move || n.load(Ordering::SeqCst)));
    let e = open(o);
    scenario(&e, &|_, _| {});
    let snap = e.snapshot();
    let want = listed(&snap);
    assert!(!want.is_empty());
    let same = |what: &str| assert_eq!(by_trace(scanned(&snap, i64::MIN, i64::MAX), what), want);
    e.flush().unwrap();
    same("after the flush");
    compact_fully(&e);
    same("after the merge");
    now.store(1_000_000, Ordering::SeqCst);
    e.run_maintenance().unwrap();
    same("after retention");
    assert!(scanned(&e.snapshot(), i64::MIN, i64::MAX).is_empty());
    e.shutdown().unwrap();
}

#[test]
fn random_operations_agree_with_the_listing_and_the_model() {
    for seed in [1u64, 2, 3, 4] {
        // Odd seeds send spans again; the model counts a span once, so it is
        // compared whole only when nothing is sent twice.
        let dups = seed % 2 == 1;
        let mut rng = StdRng::seed_from_u64(seed);
        let dir = tempfile::tempdir().unwrap();
        let mut o = compact_opts(dir.path());
        o.batch_limits = BatchLimits {
            max_rows: 1 + rng.random_range(0..30),
            max_bytes: BatchLimits::DEFAULT.max_bytes,
        };
        let e = open(o);
        let mut model = Model::default();
        let mut sent: Vec<TSpan> = Vec::new();
        let mut old: Vec<(Snapshot, BTreeMap<TraceId, TraceSummary>)> = Vec::new();
        let mut next_trace = 1u128;
        let mut next_span = 0u64;
        for step in 0..120 {
            match rng.random_range(0..12) {
                0..=4 => {
                    let n = rng.random_range(1..6);
                    let spans: Vec<TSpan> = (0..n)
                        .map(|_| {
                            // A new trace, or a late span of an old one.
                            let trace = if sent.is_empty() || rng.random_range(0..3) == 0 {
                                next_trace += 1;
                                next_trace - 1
                            } else {
                                sent[rng.random_range(0..sent.len())].trace
                            };
                            let start = rng.random_range(0..10) * 1_000 + rng.random_range(0..900);
                            next_span += 1;
                            let mut s = t(trace, next_span, start);
                            if rng.random_range(0..9) == 0 {
                                s.status = 2;
                            }
                            s
                        })
                        .collect();
                    // Spans of one request are distinct, or the buffer's
                    // de-duplication would make the listing differ from the
                    // model's count of copies.
                    let mut spans = spans;
                    spans.sort_by_key(|s| (s.trace, s.span));
                    spans.dedup_by_key(|s| (s.trace, s.span));
                    put(&e, &spans);
                    model.add(&spans);
                    sent.extend(spans);
                }
                5 if dups && !sent.is_empty() => {
                    let s = sent[rng.random_range(0..sent.len())].clone();
                    put(&e, std::slice::from_ref(&s));
                    model.add(std::slice::from_ref(&s));
                }
                6 => e.flush().unwrap(),
                7 => {
                    e.run_maintenance().unwrap();
                }
                8 => old.push((e.snapshot(), listed(&e.snapshot()))),
                _ => {
                    let snap = e.snapshot();
                    let what = format!("seed {seed} step {step}");
                    assert_agrees(&snap, &what);
                    let (a, b) = (
                        rng.random_range(-500..11_000),
                        rng.random_range(-500..11_000),
                    );
                    let (from, to) = match rng.random_range(0..4) {
                        0 => (i64::MIN, i64::MAX),
                        1 => (a.min(b), a.max(b)),
                        2 => (a, a),
                        _ => (a.min(b), i64::MAX),
                    };
                    assert_range(&snap, from, to, &what);
                }
            }
        }
        let snap = e.snapshot();
        let what = format!("seed {seed} at the end");
        assert_agrees(&snap, &what);
        let got = by_trace(scanned(&snap, i64::MIN, i64::MAX), &what);
        let want = model.summaries();
        assert_eq!(got.len(), want.len(), "{what}: traces");
        for (id, w) in &want {
            let g = &got[&tid(*id)];
            if dups {
                // Copies are counted until a merge: at least the model's.
                assert!(g.span_count >= w.span_count, "{what}: {id}");
                assert_eq!((g.start_ns, g.end_ns), (w.start_ns, w.end_ns), "{what}");
            } else {
                assert_eq!(g, w, "{what}: trace {id}");
            }
        }
        compact_fully(&e);
        let snap = e.snapshot();
        assert_agrees(&snap, &format!("seed {seed} after merges"));
        if !dups {
            let got = by_trace(scanned(&snap, i64::MIN, i64::MAX), "merged");
            for (id, w) in &want {
                assert_eq!(&got[&tid(*id)], w, "seed {seed} merged: trace {id}");
            }
        }
        for (snap, want) in &old {
            assert_eq!(
                &by_trace(scanned(snap, i64::MIN, i64::MAX), "old"),
                want,
                "seed {seed}, an old snapshot"
            );
        }
        e.shutdown().unwrap();
    }
}

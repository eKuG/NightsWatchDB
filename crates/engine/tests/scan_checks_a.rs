//! Properties of `scan_spans`, `scan_traces` and `scan_logs` stated by their
//! contracts (the engine README and the doc comments), each as a plain check.
//!
//! The heap is counted (one test measures it), so the tests of this file run
//! one at a time, and each runs under a time bound: a hang fails the run.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, UInt64Type};
use arrow_schema::Schema;
use common::*;
use nwdb_core::{
    BatchLimits, PayloadSplitter, RawColumn, SummaryColumns, TraceId, TraceSummary, col,
    log_schema, span_schema, summary_schema,
};
use nwdb_engine::{Engine, ScanLimits, Snapshot};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};

#[global_allocator]
static ALLOC: Counting = Counting;

/// The heap counters are global: one test at a time.
static SERIAL: Mutex<()> = Mutex::new(());

const MIB: isize = 1 << 20;

/// Runs `body` on its own thread, one test at a time, and fails the whole run
/// if it takes longer than `secs`: a hang is a failure, not a stuck build.
fn bounded(secs: u64, body: impl FnOnce() + Send + 'static) {
    let _one = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (tx, rx) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        body();
        let _ = tx.send(());
    });
    match rx.recv_timeout(Duration::from_secs(secs)) {
        Ok(()) => worker.join().unwrap(),
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            if let Err(panic) = worker.join() {
                std::panic::resume_unwind(panic);
            }
        }
        Err(mpsc::RecvTimeoutError::Timeout) => {
            eprintln!("a test ran past its bound of {secs} s");
            std::process::abort();
        }
    }
}

fn limits() -> ScanLimits {
    ScanLimits {
        stop: Arc::new(AtomicBool::new(false)),
        state_bytes: 1 << 26,
    }
}

fn names_of(schema: &Schema) -> Vec<String> {
    schema.fields().iter().map(|f| f.name().clone()).collect()
}

fn spans_of(snap: &Snapshot, from: i64, to: i64, cols: &[&str]) -> Vec<RecordBatch> {
    snap.clone()
        .scan_spans(from, to, cols, limits())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

fn traces_of(snap: &Snapshot, from: i64, to: i64, cols: &[&str]) -> Vec<RecordBatch> {
    snap.clone()
        .scan_traces(from, to, cols, limits())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

fn logs_of(snap: &Snapshot, from: i64, to: i64, cols: &[&str]) -> Vec<RecordBatch> {
    snap.clone()
        .scan_logs(from, to, cols, limits())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

fn rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}

/// `(trace, span, name, arrival)` of every row of a span scan of those columns.
fn span_keys(batches: &[RecordBatch]) -> Vec<(Vec<u8>, Vec<u8>, String, u64)> {
    let mut out = Vec::new();
    for b in batches {
        let t = b.column(0).as_fixed_size_binary();
        let s = b.column(1).as_fixed_size_binary();
        let n = b.column(2).as_string::<i32>();
        let a = b.column(3).as_primitive::<UInt64Type>();
        for i in 0..b.num_rows() {
            out.push((
                t.value(i).to_vec(),
                s.value(i).to_vec(),
                n.value(i).to_owned(),
                a.value(i),
            ));
        }
    }
    out.sort();
    out
}

const SPAN_KEY_COLS: [&str; 4] = [col::TRACE_ID, col::SPAN_ID, col::NAME, col::ARRIVAL];

/// Every summary of a trace scan of every column.
fn summaries(batches: &[RecordBatch]) -> BTreeMap<TraceId, TraceSummary> {
    let mut out = BTreeMap::new();
    for b in batches {
        let c = SummaryColumns::try_new(b).unwrap();
        for r in 0..c.len() {
            let s = c.summary(r);
            assert!(out.insert(s.trace_id, s).is_none(), "a trace came twice");
        }
    }
    out
}

/// `(time, arrival, seq)` of every row of a log scan of those columns.
fn log_keys(batches: &[RecordBatch]) -> Vec<(i64, u64, u32)> {
    let mut out = Vec::new();
    for b in batches {
        let t = b.column(0).as_primitive::<Int64Type>();
        let a = b.column(1).as_primitive::<UInt64Type>();
        let s = b.column(2).as_primitive::<arrow_array::types::UInt32Type>();
        for i in 0..b.num_rows() {
            out.push((t.value(i), a.value(i), s.value(i)));
        }
    }
    out.sort();
    out
}

const LOG_KEY_COLS: [&str; 3] = [col::TIME_NS, col::ARRIVAL, col::SEQ];

/// A splitter that stores each raw value as one piece, as a splitter with
/// large pieces does: the row keeps a short reference whatever the value's
/// size.
struct Whole;

impl PayloadSplitter for Whole {
    fn cuts(&self, _: RawColumn, value: &[u8], cuts: &mut Vec<Range<usize>>) {
        if !value.is_empty() {
            cuts.push(0..value.len());
        }
    }
}

// ------------------------------------------------------------ batch size ---

/// The span scan promises "a batch holds at most the rows of the engine's
/// `batch_limits`". Rows of the buffer come out in runs of consecutive kept
/// rows of one buffered batch, and a buffered batch is as large as the
/// request that brought it.
#[test]
fn a_span_batch_from_the_buffer_holds_at_most_max_rows() {
    bounded(120, || {
        let dir = tempfile::tempdir().unwrap();
        let mut o = opts(dir.path());
        o.batch_limits = BatchLimits {
            max_rows: 10,
            max_bytes: BatchLimits::DEFAULT.max_bytes,
        };
        let e = open(o);
        let spans: Vec<TSpan> = (0..100).map(|i| TSpan::new(i + 1, 1, i as i64)).collect();
        ingest(&e, &spans).unwrap();
        let batches = spans_of(&e.snapshot(), i64::MIN, i64::MAX, &[col::NAME]);
        let sizes: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
        assert_eq!(sizes.iter().sum::<usize>(), 100);
        assert!(
            sizes.iter().all(|&n| n <= 10),
            "batches of {sizes:?} rows under a limit of 10"
        );
        e.shutdown().unwrap();
    });
}

/// The engine accepts a row limit of 0 (nothing validates it); the span scan
/// treats it as 1, the trace scan puts each summary alone in a batch, and the
/// log scan returns every record too.
#[test]
fn a_log_scan_of_a_part_returns_every_record_with_a_row_limit_of_zero() {
    bounded(120, || {
        let dir = tempfile::tempdir().unwrap();
        let mut o = opts(dir.path());
        o.batch_limits = BatchLimits {
            max_rows: 0,
            max_bytes: BatchLimits::DEFAULT.max_bytes,
        };
        let e = open(o);
        let logs: Vec<TLog> = (0..5).map(TLog::new).collect();
        ingest_logs(&e, &logs, 0).unwrap();
        e.flush().unwrap();
        assert_eq!(e.stats().logs_buffered, 0);
        let snap = e.snapshot();
        let got = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            rows(&logs_of(&snap, i64::MIN, i64::MAX, &[col::TIME_NS]))
        }));
        match got {
            Ok(n) => assert_eq!(n, 5),
            Err(p) => {
                let msg = p
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| p.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                    .unwrap_or_default();
                panic!("the log scan panicked: {msg}");
            }
        }
        e.shutdown().unwrap();
    });
}

// ---------------------------------------------------------------- memory ---

/// The log scan holds, besides the batch it is producing, a read-ahead of one
/// chunk of rows sized to the byte bound at the size of the rows as rebuilt.
/// The stored row holds a short reference to its pieces, not the body, so the
/// size of the stored row says little of what is held. 2,400 records of 64 KiB
/// (150 MiB of bodies) in one part: the first batch costs about a batch and a
/// read-ahead of 32 MiB each, not the row group.
#[test]
fn a_log_scan_of_a_part_holds_about_the_byte_bound_not_the_whole_row_group() {
    bounded(300, || {
        let dir = tempfile::tempdir().unwrap();
        let mut o = opts(dir.path());
        o.splitter = Some(Arc::new(Whole));
        o.window_ns = 1 << 50;
        let e = open(o);
        for k in 0..24i64 {
            let rows: Vec<TLog> = (0..100)
                .map(|i| {
                    let mut r = TLog::new(k * 100 + i);
                    r.body = vec![b'b'; 64 << 10];
                    r
                })
                .collect();
            ingest_logs(&e, &rows, 0).unwrap();
        }
        e.flush().unwrap();
        assert_eq!(e.stats().logs_buffered, 0);
        let snap = e.snapshot();
        let before = live();
        reset_peak();
        let mut it = snap
            .clone()
            .scan_logs(i64::MIN, i64::MAX, &[col::BODY], limits())
            .unwrap();
        let first = it.next().unwrap().unwrap();
        let grown = peak() - before;
        let bound = 96 * MIB;
        assert!(
            grown < bound,
            "the first batch ({} rows) cost {} MiB of heap, over {} MiB",
            first.num_rows(),
            grown / MIB,
            bound / MIB
        );
        drop(first);
        drop(it);
        e.shutdown().unwrap();
    });
}

// ---------------------------------------------------------------- schema ---

/// Every batch of one scan has the schema the request names: the core
/// schema's fields for the columns asked, in that order. Batches come from
/// parts and from the buffers; a consumer that reads them as one stream needs
/// one schema.
fn assert_schema(batches: &[RecordBatch], core: &Schema, asked: &[&str], what: &str) {
    let idx: Vec<usize> = asked.iter().map(|n| core.index_of(n).unwrap()).collect();
    let want = core.project(&idx).unwrap();
    assert!(!batches.is_empty(), "{what}: no batch");
    for b in batches {
        assert_eq!(
            b.schema().fields(),
            want.fields(),
            "{what}: the fields of a batch"
        );
    }
    let first = batches[0].schema();
    for b in batches {
        assert_eq!(b.schema(), first, "{what}: two batches of one scan differ");
    }
}

#[test]
fn every_batch_of_one_scan_has_the_schema_asked_for() {
    bounded(120, || {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        for k in 0..2u128 {
            let spans: Vec<TSpan> = (0..20)
                .map(|i| TSpan::new(k * 100 + i + 1, 1, i as i64))
                .collect();
            ingest(&e, &spans).unwrap();
            let logs: Vec<TLog> = (0..20i64).map(TLog::new).collect();
            ingest_logs(&e, &logs, 0).unwrap();
            if k == 0 {
                e.flush().unwrap();
            }
        }
        let snap = e.snapshot();
        let s = span_schema();
        let names = names_of(&s);
        let cols: Vec<&str> = names.iter().map(String::as_str).collect();
        assert_schema(
            &spans_of(&snap, i64::MIN, i64::MAX, &cols),
            &s,
            &cols,
            "spans",
        );
        let s = summary_schema();
        let names = names_of(&s);
        let cols: Vec<&str> = names.iter().map(String::as_str).collect();
        assert_schema(
            &traces_of(&snap, i64::MIN, i64::MAX, &cols),
            &s,
            &cols,
            "traces",
        );
        let s = log_schema();
        let names = names_of(&s);
        let cols: Vec<&str> = names.iter().map(String::as_str).collect();
        assert_schema(
            &logs_of(&snap, i64::MIN, i64::MAX, &cols),
            &s,
            &cols,
            "logs",
        );
        e.shutdown().unwrap();
    });
}

// ------------------------------------------------------------------ stop ---

/// Limits that never refuse for lack of state.
fn roomy() -> ScanLimits {
    ScanLimits {
        stop: Arc::new(AtomicBool::new(false)),
        state_bytes: 1 << 32,
    }
}

/// How long the first batch of a scan takes without a stop, and how long the
/// first call takes to return after a stop raised 20 ms into it. The call must
/// return `Unavailable`.
fn stop_delay<I>(make: impl Fn(ScanLimits) -> I) -> (Duration, Duration)
where
    I: Iterator<Item = nwdb_core::Result<RecordBatch>>,
{
    let t = Instant::now();
    let mut it = make(roomy());
    it.next().unwrap().unwrap();
    let unstopped = t.elapsed();
    drop(it);
    assert!(
        unstopped > Duration::from_millis(300),
        "setup: the first batch takes only {unstopped:?}"
    );
    let l = roomy();
    let stop = l.stop.clone();
    let mut it = make(l);
    let raised = Arc::new(Mutex::new(None::<Instant>));
    let r = raised.clone();
    let raiser = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(20));
        *r.lock().unwrap() = Some(Instant::now());
        stop.store(true, Ordering::SeqCst);
    });
    let got = it.next();
    let done = Instant::now();
    raiser.join().unwrap();
    assert!(
        matches!(got, Some(Err(nwdb_core::Error::Unavailable(_)))),
        "not stopped (the first batch takes {unstopped:?})"
    );
    let at = raised.lock().unwrap().expect("the stop was raised");
    (unstopped, done.saturating_duration_since(at))
}

/// A stop raised while the trace scan summarises a large buffer (300,000
/// buffered traces) ends the scan at once, as the span scan's stop does while
/// it indexes a buffer. The scan's first batch takes long enough without a
/// stop (the setup asserts it); the call that is stopped returns within a
/// third of that.
#[test]
fn a_stop_ends_a_trace_scan_promptly_while_the_buffer_is_summarised() {
    bounded(600, || {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        for k in 0..30u128 {
            let spans: Vec<TSpan> = (0..10_000u128)
                .map(|i| TSpan::new(k * 10_000 + i + 1, 1, (i % 900) as i64))
                .collect();
            ingest(&e, &spans).unwrap();
        }
        let snap = e.snapshot();
        let (unstopped, late) = stop_delay(|l| {
            snap.clone()
                .scan_traces(i64::MIN, i64::MAX, &[], l)
                .unwrap()
        });
        assert!(
            late * 3 < unstopped,
            "the scan returned {late:?} after the stop (a first batch takes {unstopped:?})"
        );
        drop(snap);
        e.shutdown().unwrap();
    });
}

// ---------------------------------------------------------- state memory ---

/// The trace scan charges to `state_bytes` what it keeps, and the partial of
/// another part that holds a split trace is read without decoding that part's
/// whole summary row group. Here the other part holds 16,000 summaries with
/// 1 KiB root names and is itself out of the range. Reading one row decodes
/// one data page of the widest column (up to 1 MiB, by the writer's page
/// size), which is not state the scan keeps, so the heap may pass the limit by
/// 2 MiB (a whole row group is 16 MiB and more).
#[test]
fn a_trace_scan_holds_no_more_than_its_state_limit_besides_its_batches() {
    bounded(300, || {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        ingest(&e, &[TSpan::new(1, 1, 100).root()]).unwrap();
        e.flush().unwrap();
        let mut late = vec![TSpan::new(1, 2, 600)];
        for t in 0..16_000u128 {
            let mut s = TSpan::new(1_000 + t, 1, 500 + (t % 400) as i64).root();
            s.name = format!("{t:06}{}", "r".repeat(1_000));
            late.push(s);
        }
        ingest(&e, &late).unwrap();
        drop(late);
        e.flush().unwrap();
        let snap = e.snapshot();
        assert_eq!(snap.split_traces().len(), 1);
        let state = 1usize << 20;
        let l = ScanLimits {
            stop: Arc::new(AtomicBool::new(false)),
            state_bytes: state,
        };
        let before = live();
        reset_peak();
        let batches: Vec<RecordBatch> = snap
            .clone()
            .scan_traces(100, 100, &[col::TRACE_ID, "span_count"], l)
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let grown = peak() - before;
        assert_eq!(rows(&batches), 1);
        let counts = batches[0]
            .column(1)
            .as_primitive::<arrow_array::types::UInt32Type>();
        assert_eq!(counts.value(0), 2, "the merged summary");
        let held: isize = batches
            .iter()
            .map(|b| b.get_array_memory_size() as isize)
            .sum();
        assert!(
            grown <= state as isize + held + 2 * MIB,
            "a scan limited to {} KiB of state grew the heap by {} KiB for one row",
            state >> 10,
            grown >> 10
        );
        drop(snap);
        e.shutdown().unwrap();
    });
}

// ----------------------------------------------------------------- speed ---

/// Where the two spans of each trace are.
#[derive(Clone, Copy, Debug)]
enum Layout {
    /// Both in one part.
    Whole,
    /// One in each of two parts: every trace is split.
    Split,
    /// One in a part, the other in the buffer.
    LateSpanBuffered,
}

/// `n` traces of two spans each, laid out as asked.
fn laid_out(dir: &std::path::Path, n: u128, layout: Layout) -> Engine {
    let e = open(opts(dir));
    let one = |trace: u128, span: u64| TSpan::new(trace, span, (trace % 500) as i64);
    let first: Vec<TSpan> = (1..=n).map(|t| one(t, 1)).collect();
    let second: Vec<TSpan> = (1..=n).map(|t| one(t, 2)).collect();
    match layout {
        Layout::Whole => {
            ingest(&e, &[first, second].concat()).unwrap();
            e.flush().unwrap();
        }
        Layout::Split => {
            ingest(&e, &first).unwrap();
            e.flush().unwrap();
            ingest(&e, &second).unwrap();
            e.flush().unwrap();
            assert_eq!(e.snapshot().split_traces().len(), n as usize);
        }
        Layout::LateSpanBuffered => {
            ingest(&e, &first).unwrap();
            e.flush().unwrap();
            ingest(&e, &second).unwrap();
        }
    }
    e
}

/// The best of three timed scans of everything over `n` traces laid out as
/// `layout`, in a fresh directory.
fn best_scan_time(
    layout: Layout,
    n: u128,
    scan: fn(&Snapshot) -> usize,
    rows_per_trace: usize,
) -> Duration {
    let dir = tempfile::tempdir().unwrap();
    let e = laid_out(dir.path(), n, layout);
    let snap = e.snapshot();
    let mut best = Duration::MAX;
    for _ in 0..3 {
        let t = Instant::now();
        let got = scan(&snap);
        best = best.min(t.elapsed());
        assert_eq!(got, n as usize * rows_per_trace, "{layout:?}");
    }
    drop(snap);
    e.shutdown().unwrap();
    best
}

/// The scan time over `4 * n` traces laid out as `layout` is at most eight
/// times the time over `n` of them, plus 5 ms for the timer. Growth in
/// proportion to the traces gives about four, growth with their square about
/// sixteen, whatever the speed of the machine. The time over the same traces
/// stored whole is printed, not bounded: a split trace costs more reads by
/// design.
fn assert_grows_in_proportion_to_the_traces(
    layout: Layout,
    scan: fn(&Snapshot) -> usize,
    rows_per_trace: usize,
    n: u128,
) {
    let small = best_scan_time(layout, n, scan, rows_per_trace);
    let large = best_scan_time(layout, 4 * n, scan, rows_per_trace);
    let whole = best_scan_time(Layout::Whole, n, scan, rows_per_trace);
    eprintln!(
        "{layout:?}: {n} traces {small:?}, {} traces {large:?} ({:.1}x); {n} traces whole {whole:?}",
        4 * n,
        large.as_secs_f64() / small.as_secs_f64()
    );
    assert!(
        large <= small * 8 + Duration::from_millis(5),
        "{layout:?}: {n} traces scanned in {small:?}, {} traces in {large:?}",
        4 * n
    );
}

/// The traces of the smaller run of the growth checks.
const N_TRACES: u128 = 2_000;

fn trace_rows(snap: &Snapshot) -> usize {
    rows(&traces_of(snap, i64::MIN, i64::MAX, &[col::TRACE_ID]))
}

fn span_rows(snap: &Snapshot) -> usize {
    rows(&spans_of(snap, i64::MIN, i64::MAX, &[col::NAME]))
}

/// The trace scan of a split trace reads the partial of each other holder as
/// one row, with the lookups of one holder sharing what they read, so four
/// times the split traces take about four times as long, not sixteen times
/// (which work per split trace that grows with the data would give).
#[test]
fn a_trace_scan_of_split_traces_grows_in_proportion_to_the_traces() {
    bounded(900, || {
        assert_grows_in_proportion_to_the_traces(Layout::Split, trace_rows, 1, N_TRACES)
    });
}

/// The same for traces whose late span is buffered: the part's partial is one
/// row of the part's summary.
#[test]
fn a_trace_scan_of_traces_with_buffered_late_spans_grows_in_proportion_to_the_traces() {
    bounded(900, || {
        assert_grows_in_proportion_to_the_traces(Layout::LateSpanBuffered, trace_rows, 1, N_TRACES)
    });
}

/// The span scan reads the copies of each split trace in every holder, and
/// four times the split traces take about four times as long.
#[test]
fn a_span_scan_of_split_traces_grows_in_proportion_to_the_traces() {
    bounded(900, || {
        assert_grows_in_proportion_to_the_traces(Layout::Split, span_rows, 2, N_TRACES)
    });
}

/// The span scan reads, for each buffered trace that a part holds, the
/// trace's copies in that part, and four times the traces take about four
/// times as long.
#[test]
fn a_span_scan_of_traces_with_buffered_late_spans_grows_in_proportion_to_the_traces() {
    bounded(900, || {
        assert_grows_in_proportion_to_the_traces(Layout::LateSpanBuffered, span_rows, 2, N_TRACES)
    });
}

// ------------------------------------------- what held: visibility, range ---

/// An empty engine and an empty range give no row and no error.
#[test]
fn an_empty_engine_or_an_empty_range_gives_no_row() {
    bounded(120, || {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        let snap = e.snapshot();
        assert_eq!(rows(&spans_of(&snap, i64::MIN, i64::MAX, &[])), 0);
        assert_eq!(rows(&traces_of(&snap, i64::MIN, i64::MAX, &[])), 0);
        assert_eq!(rows(&logs_of(&snap, i64::MIN, i64::MAX, &[])), 0);
        ingest(&e, &[TSpan::new(1, 1, 5)]).unwrap();
        ingest_logs(&e, &[TLog::new(5)], 0).unwrap();
        e.flush().unwrap();
        ingest(&e, &[TSpan::new(2, 1, 5)]).unwrap();
        ingest_logs(&e, &[TLog::new(5)], 0).unwrap();
        let snap = e.snapshot();
        assert_eq!(rows(&spans_of(&snap, 6, 5, &[])), 0);
        assert_eq!(rows(&traces_of(&snap, 6, 5, &[])), 0);
        assert_eq!(rows(&logs_of(&snap, 6, 5, &[])), 0);
        assert_eq!(rows(&spans_of(&snap, i64::MAX, i64::MIN, &[])), 0);
        e.shutdown().unwrap();
    });
}

/// Records at the extreme and boundary times, in a part and in the buffer, are
/// returned by a range that is exactly their time.
#[test]
fn a_log_at_an_extreme_time_is_in_the_range_of_exactly_its_time() {
    bounded(120, || {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        let times = [i64::MAX, i64::MIN, 0, -1, -1_000, 999, 1_000];
        let logs: Vec<TLog> = times.iter().map(|&t| TLog::new(t)).collect();
        ingest_logs(&e, &logs, 0).unwrap();
        e.flush().unwrap();
        ingest_logs(&e, &logs, 0).unwrap();
        let snap = e.snapshot();
        for &t in &times {
            let got = log_keys(&logs_of(&snap, t, t, &LOG_KEY_COLS));
            let n = got.iter().filter(|k| k.0 == t).count();
            assert_eq!(n, 2, "time {t}: {got:?}");
        }
        assert_eq!(rows(&logs_of(&snap, i64::MIN, i64::MAX, &[])), 14);
        e.shutdown().unwrap();
    });
}

/// Spans that start at the extreme times, in a part and in the buffer, are
/// returned by a range that is exactly their start, and so are their traces.
#[test]
fn a_span_and_its_trace_at_an_extreme_time_are_in_the_range_of_exactly_that_time() {
    bounded(120, || {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        let at = |trace: u128, start: i64| {
            let mut s = TSpan::new(trace, 1, 0).root();
            s.start = start;
            s.end = start;
            s
        };
        ingest(&e, &[at(1, i64::MIN), at(2, i64::MAX), at(3, 0)]).unwrap();
        e.flush().unwrap();
        ingest(&e, &[at(4, i64::MIN), at(5, i64::MAX), at(6, -1)]).unwrap();
        let snap = e.snapshot();
        for (trace, t) in [
            (1u128, i64::MIN),
            (2, i64::MAX),
            (3, 0),
            (4, i64::MIN),
            (5, i64::MAX),
            (6, -1),
        ] {
            let id = trace.to_be_bytes().to_vec();
            let spans = span_keys(&spans_of(&snap, t, t, &SPAN_KEY_COLS));
            assert!(
                spans.iter().any(|k| k.0 == id),
                "span of trace {trace} at {t}"
            );
            let names = names_of(&summary_schema());
            let cols: Vec<&str> = names.iter().map(String::as_str).collect();
            let traces = summaries(&traces_of(&snap, t, t, &cols));
            assert!(
                traces.contains_key(&TraceId(trace.to_be_bytes())),
                "trace {trace} at {t}"
            );
        }
        assert_eq!(rows(&spans_of(&snap, i64::MIN, i64::MAX, &[])), 6);
        assert_eq!(rows(&traces_of(&snap, i64::MIN, i64::MAX, &[])), 6);
        e.shutdown().unwrap();
    });
}

/// For every trace, a range that is exactly its merged start returns it, with
/// the summary `list_traces` has; traces whose buffered part starts earlier,
/// later or in another window than their parts' included.
#[test]
fn a_trace_is_in_the_range_of_exactly_its_merged_start() {
    bounded(180, || {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        let mk = |t: u128, s: u64, start: i64| {
            let mut x = TSpan::new(t, s, start);
            x.model = Some(format!("m{}", s % 3));
            x.input = Some(s as i64);
            if s == 1 {
                x = x.root();
            }
            x
        };
        ingest(
            &e,
            &(1..=8)
                .map(|t| mk(t, 1, 500 + t as i64))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        e.flush().unwrap();
        ingest(&e, &[mk(1, 2, 3_500), mk(2, 2, 7_100), mk(3, 2, 400)]).unwrap();
        e.flush().unwrap();
        // Buffered: earlier than every part, later, in between, and a copy.
        ingest(
            &e,
            &[
                mk(1, 3, -50),
                mk(2, 3, 9_000),
                mk(4, 2, 2_000),
                mk(5, 1, 505),
                mk(9, 1, 42),
            ],
        )
        .unwrap();
        let snap = e.snapshot();
        let listed: BTreeMap<TraceId, TraceSummary> = snap
            .list_traces(&list_all())
            .unwrap()
            .into_iter()
            .map(|s| (s.trace_id, s))
            .collect();
        let names = names_of(&summary_schema());
        let cols: Vec<&str> = names.iter().map(String::as_str).collect();
        assert_eq!(
            summaries(&traces_of(&snap, i64::MIN, i64::MAX, &cols)),
            listed
        );
        for (id, want) in &listed {
            let s = want.start_ns;
            for (from, to) in [(s, s), (s, i64::MAX), (i64::MIN, s)] {
                let got = summaries(&traces_of(&snap, from, to, &cols));
                assert_eq!(got.get(id), Some(want), "{from}..={to}");
                for (k, v) in &got {
                    assert_eq!(Some(v), listed.get(k), "a partial row in {from}..={to}");
                }
            }
        }
        e.shutdown().unwrap();
    });
}

/// For every span, a range that is exactly the start of its winning copy
/// returns that copy and never a losing one, with copies in parts of other
/// windows and in the buffers.
#[test]
fn a_span_is_in_the_range_of_exactly_its_winning_start() {
    bounded(180, || {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        let mk = |t: u128, s: u64, start: i64, tag: &str| {
            let mut x = TSpan::new(t, s, start);
            x.name = format!("{tag}-{t}-{s}");
            x
        };
        ingest(
            &e,
            &[mk(1, 1, 100, "a"), mk(1, 2, 200, "a"), mk(2, 1, 300, "a")],
        )
        .unwrap();
        e.flush().unwrap();
        // Later copies in other windows, earlier and later starts.
        ingest(
            &e,
            &[
                mk(1, 1, 5_100, "b"),
                mk(2, 1, -400, "b"),
                mk(2, 2, 2_000, "b"),
            ],
        )
        .unwrap();
        e.flush().unwrap();
        ingest(
            &e,
            &[mk(1, 2, 150, "c"), mk(2, 2, 2_000, "c"), mk(3, 1, 9, "c")],
        )
        .unwrap();
        let snap = e.snapshot();
        let everything = span_keys(&spans_of(&snap, i64::MIN, i64::MAX, &SPAN_KEY_COLS));
        let keys: BTreeSet<(Vec<u8>, Vec<u8>)> = everything
            .iter()
            .map(|k| (k.0.clone(), k.1.clone()))
            .collect();
        assert_eq!(keys.len(), everything.len(), "a span came twice");
        let winners: BTreeSet<&str> = everything.iter().map(|k| k.2.as_str()).collect();
        assert_eq!(
            winners,
            ["a-1-1", "a-1-2", "a-2-1", "b-2-2", "c-3-1"].into(),
            "the winning copies"
        );
        let start_of = |name: &str| match name {
            "a-1-1" => 100,
            "a-1-2" => 200,
            "a-2-1" => 300,
            "b-2-2" => 2_000,
            _ => 9,
        };
        for w in &winners {
            let s = start_of(w);
            let got = span_keys(&spans_of(&snap, s, s, &SPAN_KEY_COLS));
            let names: Vec<&str> = got.iter().map(|k| k.2.as_str()).collect();
            assert!(names.contains(w), "{w} at {s}: {names:?}");
            assert!(
                names.iter().all(|n| winners.contains(n)),
                "a losing copy at {s}: {names:?}"
            );
        }
        e.shutdown().unwrap();
    });
}

// ----------------------------------------------------------- concurrency ---

/// One snapshot scans the same rows while other threads ingest, flush, merge
/// and expire everything it holds, and the scans of fresh snapshots taken
/// meanwhile show each span and each trace once.
#[test]
fn a_snapshot_scans_the_same_rows_while_others_ingest_flush_merge_and_expire() {
    bounded(400, || {
        let dir = tempfile::tempdir().unwrap();
        let now = Arc::new(AtomicI64::new(0));
        let mut o = compact_opts(dir.path());
        o.retention = Some(Duration::from_nanos(50_000));
        let n = now.clone();
        o.clock = Some(Arc::new(move || n.load(Ordering::SeqCst)));
        let e = Arc::new(open(o));
        let wave = |e: &Engine, k: i64| {
            let spans: Vec<TSpan> = (0..40)
                .map(|i| {
                    let t = (i % 7) as u128 + 1;
                    let mut s = TSpan::new(t, (k * 100 + i) as u64 % 23 + 1, k * 1_000 + i);
                    s.name = format!("w{k}-{i}");
                    s
                })
                .collect();
            ingest(e, &spans).unwrap();
            let logs: Vec<TLog> = (0..30).map(|i| TLog::new(k * 1_000 + i)).collect();
            ingest_logs(e, &logs, 7).unwrap();
        };
        for k in 0..6 {
            wave(e.as_ref(), k);
            e.flush().unwrap();
        }
        wave(e.as_ref(), 6);
        let snap = e.snapshot();
        let span_cols = SPAN_KEY_COLS;
        let names = names_of(&summary_schema());
        let trace_cols: Vec<&str> = names.iter().map(String::as_str).collect();
        let want_spans = span_keys(&spans_of(&snap, i64::MIN, i64::MAX, &span_cols));
        let want_traces = summaries(&traces_of(&snap, i64::MIN, i64::MAX, &trace_cols));
        let want_logs = log_keys(&logs_of(&snap, i64::MIN, i64::MAX, &LOG_KEY_COLS));
        assert!(!want_spans.is_empty() && !want_logs.is_empty());

        let running = Arc::new(AtomicBool::new(true));
        let (e2, r2, now2) = (e.clone(), running.clone(), now.clone());
        let churn = std::thread::spawn(move || {
            let mut k = 7;
            while r2.load(Ordering::SeqCst) {
                wave(e2.as_ref(), k);
                e2.flush().unwrap();
                e2.run_maintenance().unwrap();
                now2.fetch_add(20_000, Ordering::SeqCst);
                k += 1;
            }
            k
        });
        let t = Instant::now();
        let mut rounds = 0;
        while t.elapsed() < Duration::from_secs(4) {
            assert_eq!(
                span_keys(&spans_of(&snap, i64::MIN, i64::MAX, &span_cols)),
                want_spans
            );
            assert_eq!(
                summaries(&traces_of(&snap, i64::MIN, i64::MAX, &trace_cols)),
                want_traces
            );
            assert_eq!(
                log_keys(&logs_of(&snap, i64::MIN, i64::MAX, &LOG_KEY_COLS)),
                want_logs
            );
            let fresh = e.snapshot();
            let got = span_keys(&spans_of(&fresh, i64::MIN, i64::MAX, &span_cols));
            let keys: BTreeSet<_> = got.iter().map(|k| (k.0.clone(), k.1.clone())).collect();
            assert_eq!(keys.len(), got.len(), "a span came twice");
            summaries(&traces_of(&fresh, i64::MIN, i64::MAX, &trace_cols));
            rounds += 1;
        }
        running.store(false, Ordering::SeqCst);
        let waves = churn.join().unwrap();
        assert!(rounds > 1 && waves > 8, "{rounds} rounds, {waves} waves");
        assert!(e.stats().retention_parts_removed > 0);
        drop(snap);
        Arc::try_unwrap(e).ok().unwrap().shutdown().unwrap();
    });
}

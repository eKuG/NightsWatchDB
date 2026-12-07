//! More properties of `scan_traces`, `scan_spans`, `scan_logs` and the metric
//! scans, each checked against the product's own reads or against a second
//! scan of the same snapshot, over generated and edge-case data.
//!
//! Every test runs alone and on a thread of its own under a time bound, so a
//! hang is a failure.
//!
//! Among them: the trace scan is never refused because of its cache (two
//! tests), does not grow the heap past its state limit before it refuses a
//! large buffer, sees a stop while it groups the buffered spans, costs about a
//! pass for split traces looked up in an unrelated order, and a series keeps
//! its fields when the parts of one of its windows are merged or a buffer of an
//! earlier window is flushed.

mod common;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, UInt64Type};
use arrow_array::{Array, ArrayAccessor, StringArray};
use common::*;
use nwdb_core::{
    BatchLimits, Error, METRIC_WINDOW_NS, SummaryColumns, TraceId, TraceSummary, col,
    summary_schema,
};
use nwdb_engine::{Engine, ScanLimits, Snapshot};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};

#[global_allocator]
static ALLOC: Counting = Counting;

/// The heap counters are global: one test at a time.
static SERIAL: Mutex<()> = Mutex::new(());

/// Runs `body` on its own thread, one test at a time, and fails the whole run
/// if it takes longer than `secs`.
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

fn lim(state_bytes: usize) -> ScanLimits {
    ScanLimits {
        stop: Arc::new(AtomicBool::new(false)),
        state_bytes,
    }
}

const ROOMY: usize = 1 << 32;

/// A small deterministic generator.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

fn rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}

// ---------------------------------------------------------------- traces ---

type Summaries = BTreeMap<TraceId, TraceSummary>;

/// The summaries of a trace scan of every column, or its error.
fn scanned(snap: &Snapshot, from: i64, to: i64, state: usize) -> nwdb_core::Result<Summaries> {
    let names: Vec<String> = summary_schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let cols: Vec<&str> = names.iter().map(String::as_str).collect();
    let mut out = BTreeMap::new();
    for b in snap.clone().scan_traces(from, to, &cols, lim(state))? {
        let b = b?;
        let c = SummaryColumns::try_new(&b).unwrap();
        for r in 0..c.len() {
            let s = c.summary(r);
            assert!(out.insert(s.trace_id, s).is_none(), "a trace came twice");
        }
    }
    Ok(out)
}

/// What `list_traces` gives for every trace.
fn listed(snap: &Snapshot) -> Summaries {
    snap.list_traces(&list_all())
        .unwrap()
        .into_iter()
        .map(|s| (s.trace_id, s))
        .collect()
}

fn in_range(m: &Summaries, from: i64, to: i64) -> Summaries {
    m.iter()
        .filter(|(_, s)| (from..=to).contains(&s.start_ns))
        .map(|(k, v)| (*k, v.clone()))
        .collect()
}

/// The first difference between a scan and the listing, if any.
fn first_difference(got: &Summaries, want: &Summaries) -> Option<String> {
    for (id, w) in want {
        match got.get(id) {
            None => return Some(format!("trace {id} is missing; listed as {w:?}")),
            Some(g) if g != w => return Some(format!("trace {id}: scanned {g:?}, listed {w:?}")),
            _ => {}
        }
    }
    got.keys()
        .find(|id| !want.contains_key(id))
        .map(|id| format!("trace {id} is scanned but not listed"))
}

/// Compares the trace scan with `list_traces` on everything, at several state
/// limits, and on ranges. A limit too small for the scan may refuse it with
/// `InvalidArgument`; any answer it gives must be the listing's.
fn check_traces(snap: &Snapshot, rng: &mut Rng, what: &str) {
    let want = listed(snap);
    let all = scanned(snap, i64::MIN, i64::MAX, ROOMY).unwrap();
    if let Some(d) = first_difference(&all, &want) {
        panic!("{what}, everything, roomy state: {d}");
    }
    for state in [4 << 20, 1 << 20, 256 << 10, 64 << 10, 16 << 10] {
        match scanned(snap, i64::MIN, i64::MAX, state) {
            Ok(got) => {
                if let Some(d) = first_difference(&got, &want) {
                    panic!("{what}, everything, state {state}: {d}");
                }
            }
            Err(Error::InvalidArgument(_)) => {}
            Err(e) => panic!("{what}, state {state}: {e}"),
        }
    }
    let starts: Vec<i64> = want.values().map(|s| s.start_ns).collect();
    if starts.is_empty() {
        return;
    }
    for _ in 0..4 {
        let a = starts[rng.below(starts.len())];
        let b = starts[rng.below(starts.len())];
        let (from, to) = (a.min(b), a.max(b));
        let got = in_range(&scanned(snap, from, to, ROOMY).unwrap(), from, to);
        if let Some(d) = first_difference(&got, &in_range(&want, from, to)) {
            panic!("{what}, range {from}..={to}: {d}");
        }
    }
}

fn pick_start(rng: &mut Rng) -> i64 {
    match rng.below(24) {
        0 => 0,
        1 => -(rng.below(3_000) as i64),
        2 => i64::MIN + rng.below(3) as i64,
        3 => i64::MAX - 20 - rng.below(3) as i64,
        _ => (rng.below(40) * 100) as i64,
    }
}

/// Generated worlds: traces spread over parts of several windows by late
/// spans, exact copies of spans sent again across flushes, merges, and late
/// spans left in the buffer. At every checkpoint the trace scan gives, for
/// every trace and at every state limit it accepts, the summary
/// `list_traces` gives.
#[test]
fn the_trace_scan_agrees_with_the_listing_over_generated_worlds() {
    bounded(900, || {
        for seed in 1..=8u64 {
            let dir = tempfile::tempdir().unwrap();
            let e = open(compact_opts(dir.path()));
            let mut rng = Rng(seed);
            let mut sent: Vec<TSpan> = Vec::new();
            let mut next_span: HashMap<u128, u64> = HashMap::new();
            for step in 0..70 {
                match rng.below(12) {
                    0..=6 => {
                        let n = 1 + rng.below(40);
                        let mut spans = Vec::with_capacity(n);
                        for _ in 0..n {
                            if !sent.is_empty() && rng.below(8) == 0 {
                                spans.push(sent[rng.below(sent.len())].clone());
                                continue;
                            }
                            let trace = 1 + rng.below(150) as u128;
                            let span = next_span.entry(trace).or_insert(0);
                            *span += 1;
                            let mut s = TSpan::new(trace, *span, pick_start(&mut rng));
                            if *span == 1 || rng.below(10) == 0 {
                                s = s.root();
                                s.name = format!("root-{}", rng.below(5));
                            }
                            if rng.below(6) == 0 {
                                s.status = 2;
                            }
                            if rng.below(4) == 0 {
                                s.model = Some(format!("m{}", rng.below(3)));
                                s.input = Some(rng.below(100) as i64);
                                s.output = Some(rng.below(100) as i64);
                            }
                            spans.push(s);
                        }
                        ingest(&e, &spans).unwrap();
                        sent.extend(spans);
                    }
                    7..=8 => e.flush().unwrap(),
                    9 => e.run_maintenance().unwrap(),
                    _ => check_traces(&e.snapshot(), &mut rng, &format!("seed {seed} step {step}")),
                }
            }
            check_traces(&e.snapshot(), &mut rng, &format!("seed {seed} end"));
            e.shutdown().unwrap();
        }
    });
}

/// A part of 20,000 traces (two summary row groups, 16,384 and 3,616 rows)
/// holds the late half of 16 split traces at chosen rows: the first and last
/// of a 512-row slice, the first and last of a group, rows of a block edge,
/// and four rows of a run of equal starts that crosses the group boundary.
/// The other halves are in a small part, in the scanned range, so the small
/// part emits each trace and looks up the big part's row. At a state limit
/// that searches the big group a slice at a time (keys over a quarter of
/// it), one that caches the keys, and a roomy one, the scan gives the
/// listing's summaries.
#[test]
fn a_split_traces_partial_is_found_at_every_slice_and_group_edge() {
    bounded(900, || {
        let dir = tempfile::tempdir().unwrap();
        let mut o = opts(dir.path());
        o.window_ns = 1 << 40;
        let e = open(o);
        let edges: BTreeSet<u64> = [
            0, 1, 7, 8, 511, 512, 513, 1023, 1024, 4095, 4096, 16_382, 16_383, 16_384, 16_385,
            19_999,
        ]
        .into();
        let tie = 16_380..16_390u64;
        let start_of = |i: u64| -> i64 {
            if tie.contains(&i) {
                10_000 + 16_380
            } else {
                10_000 + i as i64
            }
        };
        // Ids rise with the row, ties included, so row i is trace i.
        let id_of = |i: u64| -> u128 { u128::from(i) + 1 };
        let big: Vec<TSpan> = (0..20_000u64)
            .map(|i| {
                let mut s = TSpan::new(id_of(i), 2, start_of(i));
                s.name = format!("late-{i}");
                s
            })
            .collect();
        ingest(&e, &big).unwrap();
        e.flush().unwrap();
        let small: Vec<TSpan> = edges
            .iter()
            .enumerate()
            .map(|(k, &i)| TSpan::new(id_of(i), 1, 100 + k as i64).root())
            .collect();
        ingest(&e, &small).unwrap();
        e.flush().unwrap();
        let snap = e.snapshot();
        assert_eq!(snap.split_traces().len(), edges.len());
        let want = in_range(&listed(&snap), 100, 199);
        assert_eq!(want.len(), edges.len());
        assert!(want.values().all(|s| s.span_count == 2));
        for state in [ROOMY, 4 << 20, 2 << 20, 1 << 20, 600 << 10] {
            let got =
                scanned(&snap, 100, 199, state).unwrap_or_else(|e| panic!("state {state}: {e}"));
            if let Some(d) = first_difference(&in_range(&got, 100, 199), &want) {
                panic!("state {state}: {d}");
            }
        }
        drop(snap);
        e.shutdown().unwrap();
    });
}

/// The fastest of two runs of `f`.
fn best_of_two(mut f: impl FnMut() -> usize) -> (Duration, usize) {
    let mut best = Duration::MAX;
    let mut n = 0;
    for _ in 0..2 {
        let t = Instant::now();
        n = f();
        best = best.min(t.elapsed());
    }
    (best, n)
}

/// `n` traces of two spans; whole in one part, or split over two parts whose
/// summary rows are in unrelated orders (the second part's starts are a
/// permutation of the first's order, all later).
fn unrelated(dir: &std::path::Path, n: u64, split: bool) -> Engine {
    let mut o = opts(dir);
    o.window_ns = 1 << 40;
    let e = open(o);
    let first: Vec<TSpan> = (1..=n)
        .map(|t| TSpan::new(u128::from(t), 1, (t % 500) as i64).root())
        .collect();
    let second: Vec<TSpan> = (1..=n)
        .map(|t| TSpan::new(u128::from(t), 2, 1_000 + ((t * 7_919) % n) as i64))
        .collect();
    if split {
        ingest(&e, &first).unwrap();
        e.flush().unwrap();
        ingest(&e, &second).unwrap();
        e.flush().unwrap();
        assert_eq!(e.snapshot().split_traces().len(), n as usize);
    } else {
        ingest(&e, &[first, second].concat()).unwrap();
        e.flush().unwrap();
    }
    e
}

/// The bound of the scan checks for split traces (ten times the whole case
/// and half a second) holds when the other holder's rows are looked up in
/// an order unrelated to its file order, as when a flush cuts traces whose
/// late spans start in another order than their first ones.
#[test]
fn a_trace_scan_of_split_traces_in_unrelated_orders_costs_about_a_pass() {
    bounded(900, || assert_unrelated_no_cliff(2_000));
}

/// The same with 20,000 traces: two summary row groups, and data pages of
/// 4,096 rows, of which a lookup decodes one of each column.
#[test]
fn a_trace_scan_of_many_split_traces_in_unrelated_orders_costs_about_a_pass() {
    bounded(1_800, || assert_unrelated_no_cliff(20_000));
}

fn assert_unrelated_no_cliff(n: u64) {
    let time = |split: bool| {
        let dir = tempfile::tempdir().unwrap();
        let e = unrelated(dir.path(), n, split);
        let snap = e.snapshot();
        let (t, got) = best_of_two(|| {
            let b: Vec<RecordBatch> = snap
                .clone()
                .scan_traces(i64::MIN, i64::MAX, &[col::TRACE_ID], lim(ROOMY))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            rows(&b)
        });
        assert_eq!(got, n as usize);
        drop(snap);
        e.shutdown().unwrap();
        t
    };
    let whole = time(false);
    let split = time(true);
    eprintln!("{n} traces: split in unrelated orders {split:?}, whole {whole:?}");
    assert!(
        split <= whole * 10 + Duration::from_millis(500),
        "{n} split traces in unrelated orders scanned in {split:?}, whole in {whole:?}"
    );
}

/// A scan that the state limit accepts for traces whole is accepted for the
/// same traces split, at the SQL layer's default limit of 64 MiB and at
/// 16, 8, 4 and 2 MiB: the cache of another holder's keys and rows is dropped to stay
/// within the limit, so it cannot be the cause of a refusal. 20,000 traces
/// whole are scanned within 2 MiB; split over two parts, the part being
/// read has two summary row groups.
#[test]
fn a_trace_scan_of_split_traces_is_accepted_where_the_same_traces_whole_are() {
    bounded(1_800, || {
        let n = 20_000u64;
        let scan = |split: bool, state: usize| {
            let dir = tempfile::tempdir().unwrap();
            let e = unrelated(dir.path(), n, split);
            let got = scanned(&e.snapshot(), i64::MIN, i64::MAX, state).map(|m| m.len());
            e.shutdown().unwrap();
            got
        };
        assert_eq!(scan(false, 2 << 20).unwrap(), n as usize, "whole, 2 MiB");
        for state in [64usize << 20, 16 << 20, 8 << 20, 4 << 20, 2 << 20] {
            match scan(true, state) {
                Ok(got) => assert_eq!(got, n as usize),
                Err(e) => panic!("split, a limit of {} MiB: {e}", state >> 20),
            }
        }
    });
}

/// The same with parts of one summary row group each: three parts of about
/// 3,750 traces, most traces split over two or three of them in unrelated
/// orders, and a late span of every seventh trace buffered. The buffered
/// traces are emitted first, each with a lookup in the parts. The scan of
/// everything is accepted at 8 MiB and gives the listing's summaries.
#[test]
fn a_trace_scan_with_buffered_late_spans_is_accepted_at_a_few_mib() {
    bounded(1_800, || {
        let dir = tempfile::tempdir().unwrap();
        let mut o = opts(dir.path());
        o.window_ns = 1 << 40;
        let e = open(o);
        let mut rng = Rng(77);
        let n = 5_000u128;
        for part in 0..3u64 {
            let mut spans = Vec::new();
            for t in 1..=n {
                if rng.below(4) == 0 {
                    continue;
                }
                let mut s = TSpan::new(t, part + 1, (rng.below(300) * 10) as i64);
                if part == 0 {
                    s = s.root();
                }
                spans.push(s);
            }
            ingest(&e, &spans).unwrap();
            e.flush().unwrap();
        }
        let late: Vec<TSpan> = (7..=n)
            .step_by(7)
            .map(|t| TSpan::new(t, 9, (t as i64 * 7_919) % 3_000))
            .collect();
        ingest(&e, &late).unwrap();
        let snap = e.snapshot();
        let want = listed(&snap);
        let all = scanned(&snap, i64::MIN, i64::MAX, ROOMY).unwrap();
        if let Some(d) = first_difference(&all, &want) {
            panic!("roomy: {d}");
        }
        match scanned(&snap, i64::MIN, i64::MAX, 8 << 20) {
            Ok(got) => {
                if let Some(d) = first_difference(&got, &want) {
                    panic!("8 MiB: {d}");
                }
            }
            Err(e) => panic!("a limit of 8 MiB: {e}"),
        }
        drop(snap);
        e.shutdown().unwrap();
    });
}

/// A small part, in the range, holds the early half of 3,000 traces whose
/// late halves are at unrelated rows of a part of 20,000 traces out of the
/// range: every lookup reads another block, so at limits of a few MiB the
/// cache of keys and blocks drops entries all the time. Every scan that is
/// not refused gives the listing's summaries, and limits of 2 MiB and more
/// are not refused.
#[test]
fn the_trace_scan_agrees_with_the_listing_when_its_cache_must_drop_entries() {
    bounded(1_800, || {
        let dir = tempfile::tempdir().unwrap();
        let mut o = opts(dir.path());
        o.window_ns = 1 << 40;
        let e = open(o);
        let split = 3_000u64;
        let mut big: Vec<TSpan> = (0..20_000u64)
            .map(|j| TSpan::new(1_000_000 + u128::from(j), 2, 10_000 + j as i64))
            .collect();
        for k in 0..split {
            let j = (k * 7_919 % 20_000) as usize;
            big[j] = TSpan::new(u128::from(k) + 1, 2, 10_000 + j as i64);
        }
        ingest(&e, &big).unwrap();
        e.flush().unwrap();
        let small: Vec<TSpan> = (0..split)
            .map(|k| TSpan::new(u128::from(k) + 1, 1, 100 + k as i64).root())
            .collect();
        ingest(&e, &small).unwrap();
        e.flush().unwrap();
        let snap = e.snapshot();
        assert_eq!(snap.split_traces().len(), split as usize);
        let (from, to) = (100, 100 + split as i64);
        let want = in_range(&listed(&snap), from, to);
        assert_eq!(want.len(), split as usize);
        let mut ok = Vec::new();
        for state in [ROOMY, 8 << 20, 4 << 20, 2 << 20, 1 << 20, 600 << 10] {
            match scanned(&snap, from, to, state) {
                Ok(got) => {
                    if let Some(d) = first_difference(&in_range(&got, from, to), &want) {
                        panic!("state {state}: {d}");
                    }
                    ok.push(state);
                }
                Err(Error::InvalidArgument(m)) => eprintln!("state {state}: {m}"),
                Err(e) => panic!("state {state}: {e}"),
            }
        }
        eprintln!("accepted at state limits {ok:?}");
        for state in [8 << 20, 4 << 20, 2 << 20] {
            assert!(ok.contains(&state), "refused at {state}: {ok:?}");
        }
        drop(snap);
        e.shutdown().unwrap();
    });
}

/// How long the first call of a trace scan takes to return after a stop
/// raised `after` into it; the call must return `Unavailable`.
fn trace_stop_delay(snap: &Snapshot, after: Duration) -> Duration {
    let l = lim(ROOMY);
    let stop = l.stop.clone();
    let mut it = snap
        .clone()
        .scan_traces(i64::MIN, i64::MAX, &[], l)
        .unwrap();
    let raiser = std::thread::spawn(move || {
        std::thread::sleep(after);
        let at = Instant::now();
        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        at
    });
    let got = it.next();
    let done = Instant::now();
    let raised = raiser.join().unwrap();
    assert!(
        matches!(got, Some(Err(Error::Unavailable(_)))),
        "not stopped when raised after {after:?}"
    );
    done.saturating_duration_since(raised)
}

/// A stop raised at any moment while a trace scan prepares 600,000 buffered
/// traces ("a scan that ... starts over a large buffer still stops") is seen
/// within a quarter of the time the first batch takes plus 100 ms (about
/// 20 ms where a first batch takes 1.8 s). The stop is raised at a tenth, two tenths and so on up to six tenths of the
/// time the first batch takes without a stop, so one lands while the
/// buffered spans are grouped.
#[test]
fn a_stop_ends_a_trace_scan_promptly_at_any_moment_of_its_start() {
    bounded(900, || {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        for k in 0..60u128 {
            let spans: Vec<TSpan> = (0..10_000u128)
                .map(|i| TSpan::new(k * 10_000 + i + 1, 1, (i % 900) as i64))
                .collect();
            ingest(&e, &spans).unwrap();
        }
        let snap = e.snapshot();
        let t = Instant::now();
        let mut it = snap
            .clone()
            .scan_traces(i64::MIN, i64::MAX, &[], lim(ROOMY))
            .unwrap();
        it.next().unwrap().unwrap();
        let unstopped = t.elapsed();
        drop(it);
        let lates: Vec<(Duration, Duration)> = (1..=6)
            .map(|k| {
                let after = unstopped * k / 10;
                (after, trace_stop_delay(&snap, after))
            })
            .collect();
        eprintln!("a first batch takes {unstopped:?}; (raised after, returned after): {lates:?}");
        let worst = lates.iter().map(|l| l.1).max().unwrap();
        // Against the machine's own speed, not a fixed time: a stop that is not seen returns only
        // when the batch is done, most of `unstopped` later.
        assert!(
            worst < unstopped / 4 + Duration::from_millis(100),
            "the scan returned up to {worst:?} after a stop (a first batch takes \
             {unstopped:?}): {lates:?}"
        );
        drop(snap);
        e.shutdown().unwrap();
    });
}

/// The trace scan's state limit holds while it prepares the buffer:
/// "over it is InvalidArgument, never growth". With 200,000 buffered traces
/// and a limit of 1 MiB the scan is refused; the heap must not grow by much
/// more than the limit (2 MiB of slack, as the scan checks allow) before it
/// is.
#[test]
fn a_trace_scan_refused_for_its_state_limit_does_not_grow_past_it_first() {
    bounded(600, || {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        for k in 0..20u128 {
            let spans: Vec<TSpan> = (0..10_000u128)
                .map(|i| TSpan::new(k * 10_000 + i + 1, 1, (i % 900) as i64))
                .collect();
            ingest(&e, &spans).unwrap();
        }
        let snap = e.snapshot();
        let state = 1usize << 20;
        let before = live();
        reset_peak();
        let got: Result<Vec<RecordBatch>, _> = snap
            .clone()
            .scan_traces(i64::MIN, i64::MAX, &[col::TRACE_ID], lim(state))
            .unwrap()
            .collect();
        let grown = peak() - before;
        assert!(
            matches!(got, Err(Error::InvalidArgument(_))),
            "the scan was not refused"
        );
        assert!(
            grown <= (state + (2 << 20)) as isize,
            "a scan limited to {} KiB of state grew the heap by {} KiB before it was refused",
            state >> 10,
            grown >> 10
        );
        drop(snap);
        e.shutdown().unwrap();
    });
}

// ----------------------------------------------------------------- spans ---

type SpanKey = (Vec<u8>, Vec<u8>);

/// `(trace, span)` of every row of a span scan, sorted, and the largest batch.
fn span_ids(snap: &Snapshot) -> (Vec<SpanKey>, usize) {
    let mut out = Vec::new();
    let mut most = 0;
    for b in snap
        .clone()
        .scan_spans(
            i64::MIN,
            i64::MAX,
            &[col::TRACE_ID, col::SPAN_ID],
            lim(ROOMY),
        )
        .unwrap()
    {
        let b = b.unwrap();
        most = most.max(b.num_rows());
        let t = b.column(0).as_fixed_size_binary();
        let s = b.column(1).as_fixed_size_binary();
        for i in 0..b.num_rows() {
            out.push((t.value(i).to_vec(), s.value(i).to_vec()));
        }
    }
    out.sort();
    (out, most)
}

/// Buffered spans with copies next to each other, at every place a cut of
/// `max_rows` can fall: each span comes once and no batch passes the limit.
#[test]
fn a_buffered_span_run_cut_at_the_row_limit_loses_and_repeats_nothing() {
    bounded(300, || {
        let mut spans = Vec::new();
        for t in 1..=40u128 {
            let s = TSpan::new(t, 1, t as i64);
            spans.push(s.clone());
            if t % 3 == 0 {
                spans.push(s);
            }
            spans.push(TSpan::new(t, 2, t as i64 + 1));
        }
        let want: BTreeSet<(Vec<u8>, Vec<u8>)> = spans
            .iter()
            .map(|s| (s.trace_id().0.to_vec(), s.span.to_be_bytes().to_vec()))
            .collect();
        for max_rows in [0usize, 1, 2, 3, 4, 5, 7, 8, 64] {
            let dir = tempfile::tempdir().unwrap();
            let mut o = opts(dir.path());
            o.batch_limits = BatchLimits {
                max_rows,
                max_bytes: BatchLimits::DEFAULT.max_bytes,
            };
            let e = open(o);
            ingest(&e, &spans).unwrap();
            ingest(&e, &spans[..10]).unwrap();
            let (got, most) = span_ids(&e.snapshot());
            let unique: BTreeSet<_> = got.iter().cloned().collect();
            assert_eq!(
                unique.len(),
                got.len(),
                "max_rows {max_rows}: a span came twice"
            );
            assert_eq!(unique, want, "max_rows {max_rows}");
            assert!(
                most <= max_rows.max(1),
                "max_rows {max_rows}: a batch of {most}"
            );
            e.shutdown().unwrap();
        }
    });
}

// ------------------------------------------------------------------ logs ---

/// `(time, arrival, seq)` of every row of a log scan, sorted, and the largest
/// batch.
fn log_ids(snap: &Snapshot, from: i64, to: i64) -> (Vec<(i64, u64, u32)>, usize) {
    let mut out = Vec::new();
    let mut most = 0;
    for b in snap
        .clone()
        .scan_logs(
            from,
            to,
            &[col::TIME_NS, col::ARRIVAL, col::SEQ],
            lim(ROOMY),
        )
        .unwrap()
    {
        let b = b.unwrap();
        most = most.max(b.num_rows());
        let t = b.column(0).as_primitive::<Int64Type>();
        let a = b.column(1).as_primitive::<UInt64Type>();
        let s = b.column(2).as_primitive::<arrow_array::types::UInt32Type>();
        for i in 0..b.num_rows() {
            out.push((t.value(i), a.value(i), s.value(i)));
        }
    }
    out.sort();
    (out, most)
}

/// Parts whose row groups hold fewer than 64 rows, exactly 64, and rows that
/// jump from tiny to 200 KiB in the middle of a group, read with row limits
/// of 0, 1 and more and byte limits under one row: every record once, no
/// batch over the row limit, a range that cuts a group keeps its records,
/// and a scan of no column counts them all.
#[test]
fn a_log_scan_returns_every_record_once_whatever_the_read_ahead() {
    bounded(600, || {
        let part_a: Vec<TLog> = (0..10).map(TLog::new).collect();
        let part_b: Vec<TLog> = (100..164).map(TLog::new).collect();
        let mut part_c: Vec<TLog> = Vec::new();
        for i in 0..200i64 {
            let mut r = TLog::new(1_000 + i);
            if (70..130).contains(&i) {
                r.body = vec![b'x'; 200 << 10];
            }
            part_c.push(r);
        }
        let buffered: Vec<TLog> = (5_000..5_010).map(TLog::new).collect();
        let total = part_a.len() + part_b.len() + part_c.len() + buffered.len();
        for (max_rows, max_bytes) in [
            (0, BatchLimits::DEFAULT.max_bytes),
            (1, BatchLimits::DEFAULT.max_bytes),
            (3, 1),
            (64, 200),
            (65, BatchLimits::DEFAULT.max_bytes),
            (1_000, 1 << 16),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let mut o = opts(dir.path());
            o.window_ns = 1 << 40;
            o.batch_limits = BatchLimits {
                max_rows,
                max_bytes,
            };
            let e = open(o);
            for p in [&part_a, &part_b, &part_c] {
                ingest_logs(&e, p, 0).unwrap();
                e.flush().unwrap();
            }
            ingest_logs(&e, &buffered, 0).unwrap();
            let snap = e.snapshot();
            let what = format!("max_rows {max_rows}, max_bytes {max_bytes}");
            let (all, most) = log_ids(&snap, i64::MIN, i64::MAX);
            let unique: BTreeSet<_> = all.iter().copied().collect();
            assert_eq!(unique.len(), all.len(), "{what}: a record came twice");
            assert_eq!(all.len(), total, "{what}: records");
            assert!(most <= max_rows.max(1), "{what}: a batch of {most} rows");
            let (cut, _) = log_ids(&snap, 1_050, 1_120);
            let cut: Vec<_> = cut
                .into_iter()
                .filter(|k| (1_050..=1_120).contains(&k.0))
                .collect();
            let want: Vec<_> = all
                .iter()
                .copied()
                .filter(|k| (1_050..=1_120).contains(&k.0))
                .collect();
            assert_eq!(cut, want, "{what}: a range that cuts a group");
            let counted: usize = snap
                .clone()
                .scan_logs(i64::MIN, i64::MAX, &[], lim(ROOMY))
                .unwrap()
                .map(|b| b.unwrap().num_rows())
                .sum();
            assert_eq!(counted, total, "{what}: a scan of no column");
            drop(snap);
            e.shutdown().unwrap();
        }
    });
}

// --------------------------------------------------------------- metrics ---

const W: i64 = METRIC_WINDOW_NS;

fn metric_scan(snap: &Snapshot, cols: &[&str]) -> Vec<RecordBatch> {
    snap.clone()
        .scan_metric_points(i64::MIN, i64::MAX, cols, lim(ROOMY))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

/// `(series, time)` of every point of a scan whose first two columns are
/// `series_id` and `time_ns`, sorted.
fn point_ids(batches: &[RecordBatch]) -> Vec<([u8; 16], i64)> {
    let mut out = Vec::new();
    for b in batches {
        let s = b.column(0).as_fixed_size_binary();
        let t = b.column(1).as_primitive::<Int64Type>();
        for i in 0..b.num_rows() {
            out.push((s.value(i).try_into().unwrap(), t.value(i)));
        }
    }
    out.sort();
    out
}

/// A scan of ids and times reads only times from a part; it returns the
/// points a scan of every column returns, with copies of a point in parts,
/// in the frozen-then-active buffer and flagged copies.
#[test]
fn a_scan_of_ids_and_times_returns_the_points_of_a_wide_scan() {
    bounded(300, || {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        let g = |a: &str, t: i64, v: i64| TMetric::gauge("g", a, t, v);
        let first: Vec<TMetric> = (1..=50)
            .flat_map(|t| [g("x", t, t), g("y", t, -t)])
            .collect();
        ingest_metrics(&e, &first, 7).unwrap();
        e.flush().unwrap();
        let second: Vec<TMetric> = (25..=75)
            .map(|t| {
                if t % 4 == 0 {
                    g("x", t, 0).flagged()
                } else {
                    g("x", t, 2 * t)
                }
            })
            .chain((1..=5).map(|t| g("y", W + t, t)))
            .collect();
        ingest_metrics(&e, &second, 5).unwrap();
        e.flush().unwrap();
        let third: Vec<TMetric> = (40..=100)
            .map(|t| g("x", t, 3 * t))
            .chain((3..=9).map(|t| g("y", W + t, t).flagged()))
            .collect();
        ingest_metrics(&e, &third, 0).unwrap();
        let snap = e.snapshot();
        let wide = point_ids(&metric_scan(
            &snap,
            &[col::SERIES_ID, col::TIME_NS, col::FLAGS, col::INT_VALUE],
        ));
        let narrow = point_ids(&metric_scan(&snap, &[col::SERIES_ID, col::TIME_NS]));
        let unique: BTreeSet<_> = wide.iter().copied().collect();
        assert_eq!(unique.len(), wide.len(), "a point twice in the wide scan");
        assert_eq!(wide.len(), 100 + 50 + 9, "points");
        assert_eq!(narrow, wide, "the narrow scan's points");
        let counted = rows(&metric_scan(&snap, &[]));
        assert_eq!(counted, wide.len(), "a scan of no column");
        drop(snap);
        e.shutdown().unwrap();
    });
}

/// (series id, description) of every series a scan returns.
fn descriptions(snap: &Snapshot) -> BTreeMap<[u8; 16], Option<String>> {
    let mut out = BTreeMap::new();
    for b in snap
        .clone()
        .scan_metric_series(&[col::SERIES_ID, col::DESCRIPTION], lim(ROOMY))
        .unwrap()
    {
        let b = b.unwrap();
        let ids = b.column(0).as_fixed_size_binary();
        let a = b.column(1);
        let d = a
            .as_dictionary::<Int32Type>()
            .downcast_dict::<StringArray>()
            .unwrap();
        for i in 0..b.num_rows() {
            let v = a.is_valid(i).then(|| d.value(i).to_string());
            assert!(
                out.insert(ids.value(i).try_into().unwrap(), v).is_none(),
                "a series twice"
            );
        }
    }
    out
}

/// A series' row keeps its fields when parts are merged ("so a series keeps
/// its fields when a flush ends or parts are merged"). The series has two
/// parts in one window, with description "first", and a later part in the
/// next window with description "second"; the merge of the first window
/// gives its output an id above the later part.
#[test]
fn a_series_keeps_its_fields_when_the_parts_of_a_window_are_merged() {
    bounded(300, || {
        let dir = tempfile::tempdir().unwrap();
        let e = open(compact_opts(dir.path()));
        let with = |t: i64, d: &str| TMetric {
            description: Some(d.into()),
            ..TMetric::gauge("g", "x", t, t)
        };
        for p in [
            with(W + 10, "first"),
            with(W + 20, "first"),
            with(2 * W + 10, "second"),
        ] {
            ingest_metrics(&e, &[p], 0).unwrap();
            e.flush().unwrap();
        }
        assert_eq!(e.stats().metric_parts, 3);
        let before = descriptions(&e.snapshot());
        for _ in 0..50 {
            e.run_maintenance().unwrap();
            if e.stats().metric_parts == 2 {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(e.stats().metric_parts, 2, "the first window was merged");
        let after = descriptions(&e.snapshot());
        assert_eq!(before.len(), 1);
        assert_eq!(
            after, before,
            "the series' description after the merge, then before it"
        );
        e.shutdown().unwrap();
    });
}

type Described = BTreeMap<[u8; 16], Option<String>>;

/// A series takes its fields from the earliest window that holds it, so a
/// flush that turns a buffered point of an earlier window into a part does
/// not change the row: a part of window 2 exists, the buffer holds a point of
/// window 1 with another description, and the description is the same before
/// the flush, at every stage of it and after it.
#[test]
fn a_series_keeps_its_fields_when_a_buffer_of_an_earlier_window_is_flushed() {
    bounded(300, || {
        let dir = tempfile::tempdir().unwrap();
        let seen: Arc<Mutex<Vec<(nwdb_engine::Stage, Described)>>> = Arc::default();
        let engine: Arc<Mutex<Option<Engine>>> = Arc::default();
        let (e2, s2) = (engine.clone(), seen.clone());
        let mut o = opts(dir.path());
        o.stage_hook = Some(Arc::new(move |stage| {
            let e = e2.lock().unwrap().clone();
            if let Some(e) = e {
                s2.lock()
                    .unwrap()
                    .push((stage, descriptions(&e.snapshot())));
            }
            Ok(())
        }));
        let e = open(o);
        *engine.lock().unwrap() = Some(e.clone());
        let with = |t: i64, d: &str| TMetric {
            description: Some(d.into()),
            ..TMetric::gauge("g", "x", t, t)
        };
        ingest_metrics(&e, &[with(2 * W + 10, "second")], 0).unwrap();
        e.flush().unwrap();
        ingest_metrics(&e, &[with(W + 10, "first")], 0).unwrap();
        let before = descriptions(&e.snapshot());
        assert_eq!(before.len(), 1);
        assert_eq!(before.values().next().unwrap().as_deref(), Some("first"));
        seen.lock().unwrap().clear();
        e.flush().unwrap();
        let after = descriptions(&e.snapshot());
        assert_eq!(after, before, "after the flush");
        let seen = seen.lock().unwrap().clone();
        assert!(!seen.is_empty());
        for (stage, d) in &seen {
            assert_eq!(*d, before, "at {stage:?}");
        }
        *engine.lock().unwrap() = None;
        e.shutdown().unwrap();
    });
}

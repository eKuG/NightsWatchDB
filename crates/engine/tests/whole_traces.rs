//! `Snapshot::whole_traces`: every trace that starts in a time range, whole,
//! one copy of each span, whatever state the spans are in (several parts,
//! windows, the buffers, merged or not, kept or removed by retention).

mod common;
mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::*;
use nwdb_core::{Error, Result, TraceId, col, span_schema};
use nwdb_engine::{
    Engine, EngineOptions, ListQuery, ScanLimits, Snapshot, WholeLimits, WholeStats,
};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use support::run_child;

/// Nanoseconds in a minute, the grain of the caps.
const MINUTE: i64 = 60_000_000_000;

/// A walk with no cap that can bind.
fn limits() -> WholeLimits {
    WholeLimits {
        scan: ScanLimits {
            stop: Arc::new(AtomicBool::new(false)),
            state_bytes: 1 << 26,
        },
        max_spans: u64::MAX,
        max_split_reads: u64::MAX,
        max_evicted_reads: u64::MAX,
        max_trace_spans: u32::MAX,
    }
}

fn all_columns() -> Vec<String> {
    span_schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

/// The traces of a walk: the spans of each, ordered by `(start, span id)`.
type Walked = BTreeMap<u128, Vec<TSpan>>;

/// Walks and reads every trace back into spans. A trace handed out twice, or
/// a span twice in a trace, or a row that is not in its batch, fails here.
fn try_walk(snap: &Snapshot, from: i64, to: i64, l: &WholeLimits) -> Result<(Walked, WholeStats)> {
    let names = all_columns();
    let cols: Vec<&str> = names.iter().map(String::as_str).collect();
    let mut out = Walked::new();
    let stats = snap.clone().whole_traces(from, to, &cols, l, |t| {
        let id = u128::from_be_bytes(t.trace_id.0);
        let all: Vec<Vec<TSpan>> = t
            .batches
            .iter()
            .map(|b| from_batches(std::slice::from_ref(b)))
            .collect();
        let mut seen = BTreeSet::new();
        let mut spans = Vec::new();
        for &(b, r) in t.rows {
            let s = all[b as usize][r as usize].clone();
            assert_eq!(s.trace, id, "a row of another trace");
            assert!(seen.insert(s.span), "span {} of trace {id} twice", s.span);
            spans.push(s);
        }
        spans.sort_by_key(|s| (s.start, s.span));
        assert!(
            out.insert(id, spans).is_none(),
            "trace {id} handed out twice"
        );
        Ok(())
    })?;
    Ok((out, stats))
}

fn walk(snap: &Snapshot, from: i64, to: i64) -> (Walked, WholeStats) {
    try_walk(snap, from, to, &limits()).unwrap()
}

/// What the walk must give, by the rule: the traces whose earliest span start
/// is in `[from, to)`, whole, the first copy sent of each span.
fn expected(m: &Model, from: i64, to: i64) -> Walked {
    let mut by_trace: Walked = BTreeMap::new();
    for s in m.unique() {
        by_trace.entry(s.trace).or_default().push(s.clone());
    }
    by_trace.retain(|_, v| {
        let start = v.iter().map(|s| s.start).min().unwrap();
        start >= from && start < to
    });
    for v in by_trace.values_mut() {
        v.sort_by_key(|s| (s.start, s.span));
    }
    by_trace
}

fn listed(snap: &Snapshot, from: i64, to: i64) -> BTreeSet<u128> {
    let q = ListQuery {
        from_ns: from,
        to_ns: to,
        ..list_all()
    };
    snap.list_traces(&q)
        .unwrap()
        .iter()
        .map(|s| u128::from_be_bytes(s.trace_id.0))
        .collect()
}

/// The walk equals the model, and its trace ids are the trace list's.
fn check(snap: &Snapshot, m: &Model, from: i64, to: i64, what: &str) -> WholeStats {
    let (got, stats) = walk(snap, from, to);
    assert_eq!(got, expected(m, from, to), "{what}: [{from}, {to})");
    assert_eq!(
        got.keys().copied().collect::<BTreeSet<_>>(),
        listed(snap, from, to),
        "{what}: the ids of list_traces for [{from}, {to})"
    );
    assert_eq!(stats.traces, got.len() as u64, "{what}");
    assert_eq!(
        stats.spans,
        got.values().map(|v| v.len() as u64).sum::<u64>(),
        "{what}"
    );
    stats
}

/// A span whose fields depend on `tag`, so the copies of one span differ.
fn span(trace: u128, id: u64, start: i64, tag: &str) -> TSpan {
    let mut s = TSpan::new(trace, id, start);
    s.name = format!("{tag}-{trace}-{id}");
    s.service = Some(format!("svc-{tag}"));
    s.attrs = format!("{tag} {trace} {id} {}", "q".repeat(200)).into_bytes();
    s
}

fn ing(e: &Engine, m: &mut Model, spans: &[TSpan]) {
    ingest(e, spans).unwrap();
    m.add(spans);
}

fn names_of(w: &Walked, t: u128) -> Vec<String> {
    w[&t].iter().map(|s| s.name.clone()).collect()
}

#[test]
fn one_part_traces_whole_and_once() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut m = Model::default();
    let mut spans = Vec::new();
    for t in 1..=4u128 {
        for s in 1..=(t as u64 + 1) {
            spans.push(span(t, s, 100 + t as i64 * 10 + s as i64, "a"));
        }
    }
    ing(&e, &mut m, &spans);
    e.flush().unwrap();
    assert_eq!(e.stats().parts, 1);
    let st = check(&e.snapshot(), &m, i64::MIN, i64::MAX, "one part");
    assert_eq!((st.traces, st.spans), (4, 2 + 3 + 4 + 5));
    assert_eq!(
        (
            st.split_traces,
            st.split_reads,
            st.evicted_reads,
            st.duplicates_dropped
        ),
        (0, 0, 0, 0)
    );
    assert_eq!((st.traces_over_cap, st.spans_in_traces_over_cap), (0, 0));
    assert_eq!(st.covered_from_ns, i64::MIN);
    // A range that holds two of the traces.
    let st = check(&e.snapshot(), &m, 120, 140, "one part, two traces");
    assert_eq!(st.traces, 2);
}

#[test]
fn trace_split_over_two_flushes_is_assembled_once() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut m = Model::default();
    ing(
        &e,
        &mut m,
        &[
            span(1, 1, 100, "a"),
            span(1, 2, 110, "a"),
            span(2, 1, 120, "a"),
        ],
    );
    e.flush().unwrap();
    ing(&e, &mut m, &[span(1, 3, 130, "b"), span(3, 1, 140, "b")]);
    e.flush().unwrap();
    assert_eq!(e.stats().parts, 2);
    let st = check(&e.snapshot(), &m, 0, 1_000, "two flushes");
    assert_eq!((st.traces, st.spans), (3, 5));
    assert_eq!(
        (st.split_traces, st.split_reads, st.duplicates_dropped),
        (1, 1, 0)
    );
    // The same trace is not handed out again by its other holder.
    let (got, _) = walk(&e.snapshot(), 0, 1_000);
    assert_eq!(got[&1].len(), 3);
}

#[test]
fn trace_in_part_and_buffer_is_assembled_from_buffer() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut m = Model::default();
    ing(&e, &mut m, &[span(1, 1, 100, "a"), span(2, 1, 150, "a")]);
    e.flush().unwrap();
    // The late span of trace 1 and a trace that is only in the buffer.
    ing(&e, &mut m, &[span(1, 2, 160, "b"), span(3, 1, 170, "b")]);
    assert_eq!(e.stats().parts, 1);
    let st = check(&e.snapshot(), &m, 0, 1_000, "part and buffer");
    assert_eq!((st.traces, st.spans), (3, 4));
    assert_eq!(
        (st.split_traces, st.split_reads, st.duplicates_dropped),
        (1, 1, 0)
    );
    let snap = e.snapshot();
    let (got, _) = walk(&snap, 0, 1_000);
    let want: Vec<String> = snap
        .get_trace(TraceId(1u128.to_be_bytes()))
        .unwrap()
        .map(|b| from_batches(&b).into_iter().map(|s| s.name).collect())
        .unwrap();
    assert_eq!(names_of(&got, 1), want, "the trace as get_trace shows it");
}

/// The span (1, 1) is stored three times: in two parts and in the buffer.
/// The part that emits the trace (it holds the earliest span, at 100) holds
/// the copy `b`; the other part holds `a`, which arrived first, so `a` must
/// win even though it is not the emitter's. A walk that keeps the emitter's
/// rows and adds only what is missing returns `b`; one that lets the buffer
/// win returns `c`; one that keeps every copy returns three. Trace 2 is the
/// same without the buffer, so that its parts emit it.
#[test]
fn duplicate_span_in_two_parts_and_in_buffer_kept_once_smallest_arrival() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut m = Model::default();
    ing(&e, &mut m, &[span(1, 1, 150, "a"), span(2, 1, 150, "a")]);
    e.flush().unwrap();
    ing(
        &e,
        &mut m,
        &[
            span(1, 2, 100, "x"),
            span(1, 1, 150, "b"),
            span(2, 2, 100, "x"),
            span(2, 1, 150, "b"),
        ],
    );
    e.flush().unwrap();
    ing(&e, &mut m, &[span(1, 1, 150, "c"), span(1, 3, 200, "c")]);
    assert_eq!(e.stats().parts, 2);
    let snap = e.snapshot();
    let st = check(&snap, &m, 0, 1_000, "copies");
    assert_eq!((st.traces, st.spans), (2, 5));
    assert_eq!(st.duplicates_dropped, 3);
    let (got, _) = walk(&snap, 0, 1_000);
    assert_eq!(
        names_of(&got, 1),
        ["x-1-2", "a-1-1", "c-1-3"],
        "the copy that arrived first wins"
    );
    assert_eq!(names_of(&got, 2), ["x-2-2", "a-2-1"]);
    // After a restart the buffer is the log's replay and the answer is the same.
    drop(snap);
    drop(e);
    let e = open(opts(dir.path()));
    let (again, _) = walk(&e.snapshot(), 0, 1_000);
    assert_eq!(again, got);
}

/// The copy that arrived first wins even when the part that holds it comes
/// later in the part list. Span 1 of trace 1 arrives first in window 1; a copy
/// of it arrives next in window 0, in a part of its own; then two parts of
/// window 1 are merged, and the merged part, which holds the first copy, is
/// listed after the part with the copy that lost. A walk that picked the
/// lowest part would give the second copy.
#[test]
fn copy_that_arrived_first_wins_though_its_part_is_listed_later() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(compact_opts(dir.path()));
    let mut m = Model::default();
    ing(
        &e,
        &mut m,
        &[span(1, 1, 1_500, "first"), span(1, 2, 1_600, "first")],
    );
    e.flush().unwrap();
    ing(&e, &mut m, &[span(1, 1, 150, "second")]);
    e.flush().unwrap();
    ing(&e, &mut m, &[span(1, 4, 1_700, "later")]);
    e.flush().unwrap();
    let names = |e: &Engine| {
        let (got, st) = walk(&e.snapshot(), 0, 2_000);
        (names_of(&got, 1), st)
    };
    let want = ["first-1-1", "first-1-2", "later-1-4"];
    let (before, st) = names(&e);
    assert_eq!(before, want);
    assert_eq!(st.duplicates_dropped, 1);
    compact_fully(&e);
    assert_eq!(e.stats().parts, 2, "window 1 is one part, after window 0's");
    let (after, st) = names(&e);
    assert_eq!(after, want, "the first copy wins after the merge too");
    assert_eq!(st.duplicates_dropped, 1);
    check(&e.snapshot(), &m, 0, 2_000, "against the model");
}

#[test]
fn range_rule_is_merged_start_like_list_traces() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut m = Model::default();
    // Windows are 1,000 wide. Trace 1: a part in window 0, one in window 1.
    ing(&e, &mut m, &[span(1, 1, 100, "a")]);
    e.flush().unwrap();
    ing(&e, &mut m, &[span(1, 2, 1_500, "b")]);
    e.flush().unwrap();
    // Trace 2: a part in window 1, its earliest span (50) still in the buffer.
    ing(
        &e,
        &mut m,
        &[span(2, 1, 1_200, "a"), span(2, 2, 1_300, "a")],
    );
    e.flush().unwrap();
    ing(&e, &mut m, &[span(2, 3, 50, "b")]);
    // Trace 3: a part in window 2, then a late earlier span in window 0.
    ing(&e, &mut m, &[span(3, 1, 2_100, "a")]);
    e.flush().unwrap();
    ing(&e, &mut m, &[span(3, 2, 950, "b")]);
    e.flush().unwrap();
    // Trace 4: only in the buffer.
    ing(
        &e,
        &mut m,
        &[span(4, 1, 3_000, "a"), span(4, 2, 3_050, "a")],
    );
    let snap = e.snapshot();
    for (from, to) in [
        (i64::MIN, i64::MAX),
        (0, 100),
        (0, 1_000),
        (100, 1_000),
        (50, 51),
        (51, 100),
        (100, 101),
        (950, 951),
        (951, 3_001),
        (1_000, 4_000),
        (1_201, 1_202),
        (3_000, 3_001),
        (3_001, 9_000),
    ] {
        check(&snap, &m, from, to, "range rule");
    }
    // Trace 3's merged start is 950: it is in this range and not in the next,
    // though its window-2 part holds a span at 2,100.
    let (got, _) = walk(&snap, 900, 1_000);
    assert_eq!(got.keys().copied().collect::<Vec<_>>(), [3]);
    let (got, _) = walk(&snap, 951, 5_000);
    assert!(!got.contains_key(&3));
}

/// Trace 1 starts at 990, the last 10 ns of window 0, and runs into windows 1
/// and 2; trace 2 starts in window 1 and runs into windows 2 and 3. A flush
/// puts a trace in the window of its start in that flush, so each trace is
/// sent in three flushes and has a part in each of three windows. A walk that
/// filters spans by their own start, or that reads only the windows of the
/// range, cuts trace 1 in `[0, 1000)` and trace 2 in `[1000, 2000)`, or finds
/// trace 1 in the second range for its span at 1,010.
#[test]
fn trace_crossing_window_boundary_is_whole() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut m = Model::default();
    ing(&e, &mut m, &[span(1, 1, 990, "a"), span(2, 1, 1_005, "a")]);
    e.flush().unwrap();
    ing(
        &e,
        &mut m,
        &[span(1, 2, 1_010, "a"), span(2, 2, 2_010, "a")],
    );
    e.flush().unwrap();
    ing(
        &e,
        &mut m,
        &[span(1, 3, 2_500, "a"), span(2, 3, 3_020, "a")],
    );
    e.flush().unwrap();
    assert_eq!(e.stats().parts, 6, "a part for each trace and flush");
    let snap = e.snapshot();
    let (first, st) = walk(&snap, 0, 1_000);
    assert_eq!(first.keys().copied().collect::<Vec<_>>(), [1]);
    assert_eq!(first[&1].len(), 3, "trace 1 whole, past its window");
    assert_eq!(st.split_reads, 2);
    let (second, _) = walk(&snap, 1_000, 2_000);
    assert_eq!(second.keys().copied().collect::<Vec<_>>(), [2]);
    assert_eq!(second[&2].len(), 3);
    for (from, to) in [(0, 1_000), (1_000, 2_000), (2_000, 4_000), (990, 1_006)] {
        check(&snap, &m, from, to, "window boundary");
    }
}

/// A part holds its traces in order of their start, 16,384 rows to a row
/// group. Trace X starts at 16,383, so its first span is the last row of the
/// first group and its other two spans (at 30,000) open the second group,
/// whose other rows start at 20,000 or later. For the range ending at 16,384
/// a walk that prunes row groups by the upper bound too skips the second
/// group and hands X out with one span.
#[test]
fn long_trace_tail_after_to_is_not_cut() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    // One window, so that one part holds the whole data.
    o.window_ns = 1 << 40;
    let e = open(o);
    let x = 999_999u128;
    let mut spans: Vec<TSpan> = (0..16_383i64)
        .map(|i| span(1 + i as u128, 1, i, "f"))
        .collect();
    spans.push(span(x, 1, 16_383, "x"));
    spans.push(span(x, 2, 30_000, "x"));
    spans.push(span(x, 3, 30_001, "x"));
    for i in 0..10i64 {
        spans.push(span(2_000_000 + i as u128, 1, 20_000 + i, "l"));
    }
    for chunk in spans.chunks(2_000) {
        ingest(&e, chunk).unwrap();
    }
    e.flush().unwrap();
    assert_eq!(e.stats().parts, 1);
    let snap = e.snapshot();
    let (got, st) = walk(&snap, 0, 16_384);
    assert_eq!(got.len(), 16_384, "16,383 single-span traces and X");
    assert_eq!(got[&x].len(), 3, "the tail of X, in a group after `to`");
    assert!(got.iter().all(|(t, v)| *t == x || v.len() == 1));
    assert_eq!(st.spans, 16_383 + 3);
    assert_eq!(
        got.keys().copied().collect::<BTreeSet<_>>(),
        listed(&snap, 0, 16_384)
    );
    // A range that starts after X takes only the later traces.
    let (late, _) = walk(&snap, 16_384, i64::MAX);
    assert_eq!(late.len(), 10);
}

/// Several windows, several flushes, a trace split over parts, copies of a
/// span that a merge drops: the walk before and after the merge is the same
/// set of traces and spans. A walk that handed out the rows of each part, or
/// that kept every copy, would differ before the merge, when the copies are
/// still there, from after it.
#[test]
fn answer_same_before_and_after_merge() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(compact_opts(dir.path()));
    let mut m = Model::default();
    ing(
        &e,
        &mut m,
        &[
            span(1, 1, 100, "a"),
            span(2, 1, 200, "a"),
            span(3, 1, 1_100, "a"),
        ],
    );
    e.flush().unwrap();
    // Trace 1 grows in window 0, with a retry of its first span.
    ing(&e, &mut m, &[span(1, 2, 120, "b"), span(1, 1, 100, "dup")]);
    e.flush().unwrap();
    // Trace 3 reaches back into window 0 and on into window 2.
    ing(
        &e,
        &mut m,
        &[
            span(3, 2, 150, "b"),
            span(3, 3, 2_100, "b"),
            span(2, 1, 200, "dup"),
        ],
    );
    e.flush().unwrap();
    ing(&e, &mut m, &[span(4, 1, 250, "c")]);
    e.flush().unwrap();
    assert!(e.stats().windows_with_many_parts > 0);
    let before_parts = e.stats().parts;
    let (before, before_stats) = walk(&e.snapshot(), i64::MIN, i64::MAX);
    check(&e.snapshot(), &m, i64::MIN, i64::MAX, "before the merge");
    assert!(before_stats.duplicates_dropped >= 2, "{before_stats:?}");
    compact_fully(&e);
    assert!(e.stats().parts < before_parts, "the merge did nothing");
    let (after, after_stats) = walk(&e.snapshot(), i64::MIN, i64::MAX);
    assert_eq!(before, after, "the same traces and spans");
    assert!(after_stats.split_reads < before_stats.split_reads);
    for (from, to) in [(0, 1_000), (100, 201), (1_000, 2_000), (0, 5_000)] {
        check(&e.snapshot(), &m, from, to, "after the merge");
    }
}

#[test]
fn retention_removes_old_window_remaining_piece_walked() {
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(1_000));
    let mut o = opts(dir.path());
    o.retention = Some(Duration::from_nanos(3_000));
    let clock = now.clone();
    o.clock = Some(Arc::new(move || clock.load(Ordering::SeqCst)));
    o.maintenance_interval = Duration::from_secs(3600);
    let e = open(o);
    let mut m = Model::default();
    // Trace 1 has a span in window 0 and one in window 5; trace 2 is in window 5.
    ing(&e, &mut m, &[span(1, 1, 100, "a")]);
    e.flush().unwrap();
    ing(
        &e,
        &mut m,
        &[span(1, 2, 5_100, "a"), span(2, 1, 5_200, "a")],
    );
    e.flush().unwrap();
    let before = e.snapshot();
    let (whole, _) = walk(&before, 0, 1_000);
    assert_eq!(whole[&1].len(), 2);

    now.store(4_500, Ordering::SeqCst);
    e.run_maintenance().unwrap();
    assert_eq!(e.stats().parts, 1, "window 0 was removed");
    let snap = e.snapshot();
    // Only the piece in window 5 is left, and it is the trace now.
    let (gone, _) = walk(&snap, 0, 1_000);
    assert!(gone.is_empty());
    let (rest, st) = walk(&snap, 5_000, 6_000);
    assert_eq!(rest.keys().copied().collect::<Vec<_>>(), [1, 2]);
    assert_eq!(rest[&1].len(), 1);
    assert_eq!(rest[&1][0].start, 5_100);
    assert_eq!(st.spans, 2);
    assert_eq!(
        rest.keys().copied().collect::<BTreeSet<_>>(),
        listed(&snap, 5_000, 6_000)
    );
    // The snapshot taken before still has the trace whole.
    let (old, _) = walk(&before, 0, 1_000);
    assert_eq!(old[&1].len(), 2);
}

/// Six minutes with two traces of three spans each, in one flush.
fn minutes_engine(dir: &Path) -> (Engine, Model) {
    let e = open(opts(dir));
    let mut m = Model::default();
    let mut spans = Vec::new();
    for minute in 0..6i64 {
        for k in 0..2u64 {
            let t = (minute as u128) * 10 + u128::from(k) + 1;
            for s in 1..=3u64 {
                spans.push(span(t, s, minute * MINUTE + k as i64 * 100 + s as i64, "m"));
            }
        }
    }
    ing(&e, &mut m, &spans);
    e.flush().unwrap();
    (e, m)
}

#[test]
fn span_cap_moves_covered_from_to_a_minute() {
    let dir = tempfile::tempdir().unwrap();
    let (e, m) = minutes_engine(dir.path());
    let snap = e.snapshot();
    let mut l = limits();
    // Every minute has 6 spans: 14 fits the newest two minutes, not three.
    l.max_spans = 14;
    let (got, st) = try_walk(&snap, 0, 6 * MINUTE, &l).unwrap();
    assert_eq!(st.covered_from_ns, 4 * MINUTE);
    assert_eq!(got, expected(&m, 4 * MINUTE, 6 * MINUTE));
    assert_eq!(st.spans, 12);
    // Exactly the total fits, so nothing moves.
    l.max_spans = 36;
    let (got, st) = try_walk(&snap, 0, 6 * MINUTE, &l).unwrap();
    assert_eq!(st.covered_from_ns, 0);
    assert_eq!(got.len(), 12);
    // A start inside a minute is kept when everything fits.
    let (_, st) = try_walk(&snap, 30_000_000_000, 6 * MINUTE, &l).unwrap();
    assert_eq!(st.covered_from_ns, 30_000_000_000);
    // A start inside a minute moves to the boundary when it does not.
    l.max_spans = 20;
    let (got, st) = try_walk(&snap, 30_000_000_000, 6 * MINUTE, &l).unwrap();
    assert_eq!(st.covered_from_ns, 3 * MINUTE);
    assert_eq!(got, expected(&m, 3 * MINUTE, 6 * MINUTE));
    // The newest minute alone does not fit.
    l.max_spans = 5;
    match try_walk(&snap, 0, 6 * MINUTE, &l) {
        Err(Error::InvalidArgument(msg)) => {
            assert!(msg.contains("newest minute"), "{msg}");
            assert!(msg.contains("narrow the range"), "{msg}");
        }
        other => panic!("{:?}", other.map(|(_, s)| s)),
    }
}

#[test]
fn split_read_cap_moves_covered_from() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut m = Model::default();
    let heads: Vec<TSpan> = (0..6i64)
        .map(|k| span(k as u128 + 1, 1, k * MINUTE + 100, "h"))
        .collect();
    ing(&e, &mut m, &heads);
    e.flush().unwrap();
    let tails: Vec<TSpan> = (0..6i64)
        .map(|k| span(k as u128 + 1, 2, k * MINUTE + 110, "t"))
        .collect();
    ing(&e, &mut m, &tails);
    e.flush().unwrap();
    let snap = e.snapshot();
    let st = check(&snap, &m, 0, 6 * MINUTE, "all");
    assert_eq!((st.split_traces, st.split_reads), (6, 6));
    let mut l = limits();
    l.max_split_reads = 3;
    let (got, st) = try_walk(&snap, 0, 6 * MINUTE, &l).unwrap();
    assert_eq!(st.covered_from_ns, 3 * MINUTE);
    assert_eq!(got, expected(&m, 3 * MINUTE, 6 * MINUTE));
    assert_eq!((st.traces, st.split_reads), (3, 3));
    l.max_split_reads = 0;
    assert!(matches!(
        try_walk(&snap, 0, 6 * MINUTE, &l),
        Err(Error::InvalidArgument(_))
    ));
}

#[test]
fn trace_over_cap_skipped_and_counted() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut m = Model::default();
    let n = |t: u128, count: u64, start: i64, tag: &str| -> Vec<TSpan> {
        (1..=count)
            .map(|s| span(t, s, start + s as i64, tag))
            .collect()
    };
    // In a part: traces of 2 and 3 spans (kept), 5 spans (over).
    let mut first = n(1, 2, 100, "a");
    first.extend(n(2, 3, 200, "a"));
    first.extend(n(3, 5, 300, "a"));
    // Split: 2 spans in one part and 2 in another make 4 (over).
    first.extend(n(4, 2, 400, "a"));
    ing(&e, &mut m, &first);
    e.flush().unwrap();
    let mut second = n(4, 4, 420, "b");
    second.retain(|s| s.span > 2);
    ing(&e, &mut m, &second);
    e.flush().unwrap();
    // In the buffer: 4 spans (over), and 3 (kept).
    let mut buffered = n(5, 4, 500, "c");
    buffered.extend(n(6, 3, 600, "c"));
    ing(&e, &mut m, &buffered);
    let snap = e.snapshot();
    let mut l = limits();
    l.max_trace_spans = 3;
    let (got, st) = try_walk(&snap, 0, 10_000, &l).unwrap();
    assert_eq!(got.keys().copied().collect::<Vec<_>>(), [1, 2, 6]);
    assert_eq!(got[&2].len(), 3);
    assert_eq!(st.traces_over_cap, 3, "{st:?}");
    assert_eq!(st.spans_in_traces_over_cap, 5 + 4 + 4, "{st:?}");
    assert_eq!(
        st.split_reads, 0,
        "a trace over the cap is never read: {st:?}"
    );
    // The cap is not a cap on the range: the rest of the answer is as it was.
    assert_eq!(st.covered_from_ns, 0);
    let (all, st) = try_walk(&snap, 0, 10_000, &limits()).unwrap();
    assert_eq!(all.len(), 6);
    assert_eq!(st.traces_over_cap, 0);
}

#[test]
fn stop_flag_returns_unavailable() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut m = Model::default();
    let spans: Vec<TSpan> = (1..=5u128)
        .map(|t| span(t, 1, 100 + t as i64, "a"))
        .collect();
    ing(&e, &mut m, &spans);
    e.flush().unwrap();
    ing(&e, &mut m, &[span(9, 1, 150, "b")]);
    let snap = e.snapshot();
    // Stopped before the call.
    let l = limits();
    l.scan.stop.store(true, Ordering::SeqCst);
    assert!(matches!(
        try_walk(&snap, 0, 1_000, &l),
        Err(Error::Unavailable(_))
    ));
    // Stopped by the callback: the buffered trace comes first, then the
    // traces of the part; the next trace after the stop is not handed out.
    for stop_at in [1, 2] {
        let l = limits();
        let mut calls = 0;
        let stop = l.scan.stop.clone();
        let got = snap
            .clone()
            .whole_traces(0, 1_000, &[col::SPAN_ID], &l, |_| {
                calls += 1;
                if calls == stop_at {
                    stop.store(true, Ordering::SeqCst);
                }
                Ok(())
            });
        assert!(matches!(got, Err(Error::Unavailable(_))), "{got:?}");
        assert_eq!(calls, stop_at);
    }
}

#[test]
fn error_of_the_callback_is_returned_as_it_is() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    ingest(&e, &[span(1, 1, 100, "a"), span(2, 1, 200, "a")]).unwrap();
    e.flush().unwrap();
    let mut calls = 0;
    let got = e
        .snapshot()
        .whole_traces(0, 1_000, &[col::SPAN_ID], &limits(), |_| {
            calls += 1;
            Err(Error::invalid_argument("mine"))
        });
    match got {
        Err(Error::InvalidArgument(m)) => assert!(m.contains("mine"), "{m}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(calls, 1, "the walk ends at the first error");
}

#[test]
fn columns_are_the_asked_ones_in_the_asked_order() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    ingest(&e, &[span(1, 1, 100, "a"), span(1, 2, 110, "a")]).unwrap();
    e.flush().unwrap();
    ingest(&e, &[span(1, 3, 120, "b")]).unwrap();
    let mut seen = 0;
    e.snapshot()
        .whole_traces(0, 1_000, &[col::NAME], &limits(), |t| {
            assert_eq!(t.rows.len(), 3);
            for b in t.batches {
                assert_eq!(b.num_columns(), 1);
                assert_eq!(b.schema().field(0).name(), col::NAME);
            }
            seen += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(seen, 1);
    for bad in [&["nope"][..], &[col::NAME, col::NAME][..]] {
        assert!(matches!(
            e.snapshot()
                .whole_traces(0, 1_000, bad, &limits(), |_| Ok(())),
            Err(Error::InvalidArgument(_))
        ));
    }
    // An empty range does nothing.
    let st = e
        .snapshot()
        .whole_traces(500, 500, &[col::NAME], &limits(), |_| panic!("called"))
        .unwrap();
    assert_eq!(
        st,
        WholeStats {
            covered_from_ns: 500,
            ..WholeStats::default()
        }
    );
}

/// While the walk reads parts, the batches of the buffers it was given are no
/// longer held by it. The snapshot was taken before a flush, so after the
/// flush the engine has let go of them too.
#[test]
fn walk_drops_buffer_references_after_buffer_phase() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    ingest(
        &e,
        &[
            span(1, 1, 100, "p"),
            span(2, 1, 110, "p"),
            span(3, 1, 120, "p"),
        ],
    )
    .unwrap();
    e.flush().unwrap();
    // Trace 4 is only in the buffer; trace 1 has a late span there.
    ingest(&e, &[span(4, 1, 130, "b"), span(1, 2, 140, "b")]).unwrap();
    let snap = e.snapshot();
    let refs = snap.buffer_refs();
    assert!(!refs.is_empty());
    e.flush().unwrap();
    assert!(
        refs.iter().all(|w| w.upgrade().is_some()),
        "the snapshot holds the buffers"
    );
    let order = Mutex::new(Vec::new());
    let st = snap
        .whole_traces(0, 1_000, &[col::SPAN_ID], &limits(), |t| {
            let alive = refs.iter().any(|w| w.upgrade().is_some());
            order
                .lock()
                .unwrap()
                .push((u128::from_be_bytes(t.trace_id.0), alive));
            Ok(())
        })
        .unwrap();
    assert_eq!(st.traces, 4);
    let order = order.into_inner().unwrap();
    for (t, alive) in &order {
        // The buffered traces come first, with the buffers alive; every trace
        // after them is read from the parts alone.
        assert_eq!(*alive, *t == 1 || *t == 4, "trace {t}: {order:?}");
    }
    assert!(
        order[..2].iter().all(|(t, _)| *t == 1 || *t == 4),
        "{order:?}"
    );
    assert!(
        refs.iter().all(|w| w.upgrade().is_none()),
        "released at the end"
    );
}

fn kill_options(dir: &Path, small_buffer: bool) -> EngineOptions {
    let mut o = opts(dir);
    o.wal.sync = nwdb_wal::SyncMode::Data;
    if small_buffer {
        o.buffer_bytes = 2048;
    }
    o
}

/// The walk of every trace is the trace list and the traces `get_trace`
/// shows, field for field.
fn agrees_with_the_reads(e: &Engine, what: &str) -> Walked {
    let snap = e.snapshot();
    let (got, st) = walk(&snap, i64::MIN, i64::MAX);
    assert_eq!(
        got.keys().copied().collect::<BTreeSet<_>>(),
        listed(&snap, i64::MIN, i64::MAX),
        "{what}"
    );
    for (t, spans) in &got {
        let mut want = from_batches(&snap.get_trace(TraceId(t.to_be_bytes())).unwrap().unwrap());
        want.sort_by_key(|s| (s.start, s.span));
        assert_eq!(spans, &want, "{what}: trace {t}");
    }
    assert_eq!(st.traces, got.len() as u64);
    got
}

#[test]
fn kill_and_replay_gives_the_same_walk() {
    // A process that stops without a clean shutdown: the buffered records come
    // back from the log, and the walk is what it was.
    let dir = tempfile::tempdir().unwrap();
    let e = open(kill_options(dir.path(), false));
    let mut m = Model::default();
    ing(&e, &mut m, &[span(1, 1, 100, "a"), span(2, 1, 1_200, "a")]);
    e.flush().unwrap();
    ing(
        &e,
        &mut m,
        &[
            span(1, 2, 1_100, "b"),
            span(3, 1, 50, "b"),
            span(1, 1, 100, "dup"),
        ],
    );
    e.flush().unwrap();
    ing(&e, &mut m, &[span(2, 2, 90, "c"), span(4, 1, 2_000, "c")]);
    let before = agrees_with_the_reads(&e, "before the stop");
    assert_eq!(before, expected(&m, i64::MIN, i64::MAX));
    drop(e);
    let e = open(kill_options(dir.path(), false));
    let replayed = agrees_with_the_reads(&e, "after the replay");
    assert_eq!(before, replayed);
    e.flush().unwrap();
    assert_eq!(
        before,
        agrees_with_the_reads(&e, "after flushing the replay")
    );
    e.shutdown().unwrap();

    // A real child process that is killed at a random moment.
    let dir = tempfile::tempdir().unwrap();
    let mut rng = StdRng::seed_from_u64(0x57a1_c0de);
    for iteration in 0..4u64 {
        let kill_after = Duration::from_millis(rng.random_range(20..300));
        let run = run_child(dir.path(), iteration * 1_000_000, 0, &[], Some(kill_after));
        let e = open(kill_options(dir.path(), iteration % 2 == 1));
        let got = agrees_with_the_reads(&e, &format!("iteration {iteration}"));
        for id in &run.acked {
            assert!(
                got.contains_key(&(u128::from(*id) + 1)),
                "iteration {iteration}: acknowledged record {id} is not walked"
            );
        }
        if iteration % 2 == 0 {
            e.shutdown().unwrap();
        }
    }
}

/// Random small traces spread over flushes, windows and the buffer, with
/// retries of spans, merged or not, against a model that keeps every span in
/// memory and applies the range rule and the copy rule.
#[test]
fn random_traces_match_a_model() {
    let mut walked = 0u64;
    let mut split = 0u64;
    for seed in 0..300u64 {
        let (w, s) = random_case(seed);
        walked += w;
        split += s;
    }
    assert!(walked > 1_000, "the cases walk few traces: {walked}");
    assert!(split > 100, "the cases split few traces: {split}");
}

fn random_case(seed: u64) -> (u64, u64) {
    let mut rng = StdRng::seed_from_u64(seed);
    let dir = tempfile::tempdir().unwrap();
    let merging = rng.random_bool(0.3);
    let e = open(if merging {
        compact_opts(dir.path())
    } else {
        opts(dir.path())
    });
    let mut m = Model::default();
    // The spans, with starts in five windows of 1,000.
    let mut pending: Vec<TSpan> = Vec::new();
    for t in 1..=rng.random_range(1..=6u128) {
        for s in 1..=rng.random_range(1..=5u64) {
            pending.push(span(t, s, rng.random_range(0..5_000), "o"));
        }
    }
    // Deliver them in random order, in records of random size, flushing at
    // random; some earlier spans come again as retries.
    for i in (1..pending.len()).rev() {
        pending.swap(i, rng.random_range(0..=i));
    }
    let mut sent: Vec<TSpan> = Vec::new();
    while !pending.is_empty() {
        let take = rng.random_range(1..=pending.len().min(4));
        let mut record: Vec<TSpan> = pending.drain(..take).collect();
        if !sent.is_empty() && rng.random_bool(0.3) {
            let mut again = sent[rng.random_range(0..sent.len())].clone();
            again.name = format!("dup{}-{}-{}", seed, again.trace, again.span);
            record.push(again);
        }
        ing(&e, &mut m, &record);
        sent.extend(
            record
                .iter()
                .filter(|s| !s.name.starts_with("dup"))
                .cloned(),
        );
        if rng.random_bool(0.5) {
            e.flush().unwrap();
        }
    }
    if rng.random_bool(0.5) {
        e.flush().unwrap();
    }
    if merging && e.stats().parts > 1 && rng.random_bool(0.5) {
        compact_fully(&e);
    }
    let snap = e.snapshot();
    let mut walked = 0;
    let mut split = 0;
    for k in 0..4 {
        let (from, to) = if k == 0 {
            (i64::MIN, i64::MAX)
        } else {
            let a = rng.random_range(-100..5_100);
            (a, a + rng.random_range(1..3_000))
        };
        let st = check(&snap, &m, from, to, &format!("seed {seed}"));
        walked += st.traces;
        split += st.split_traces;
    }
    (walked, split)
}

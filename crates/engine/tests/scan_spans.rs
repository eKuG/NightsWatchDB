//! `Snapshot::scan_spans`: every visible span once, the copy `get_trace` shows,
//! in a time range hint, with the columns asked for, whatever state the spans
//! are in.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, UInt32Type, UInt64Type};
use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType;
use common::*;
use nwdb_core::{BatchLimits, Error, TraceId, col, span_schema};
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
    span_schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

fn scan(snap: &Snapshot, from: i64, to: i64, cols: &[&str]) -> Vec<RecordBatch> {
    snap.clone()
        .scan_spans(from, to, cols, limits())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

/// One value of a column as text, whatever its type; a dictionary column
/// shows the value it stands for.
fn cell(a: &dyn Array, i: usize) -> String {
    if a.is_null(i) {
        return "null".into();
    }
    match a.data_type() {
        DataType::FixedSizeBinary(_) => format!("{:?}", a.as_fixed_size_binary().value(i)),
        DataType::Utf8 => a.as_string::<i32>().value(i).to_owned(),
        DataType::Int32 => a.as_primitive::<Int32Type>().value(i).to_string(),
        DataType::Int64 => a.as_primitive::<Int64Type>().value(i).to_string(),
        DataType::UInt32 => a.as_primitive::<UInt32Type>().value(i).to_string(),
        DataType::UInt64 => a.as_primitive::<UInt64Type>().value(i).to_string(),
        DataType::LargeBinary => format!("{:?}", a.as_binary::<i64>().value(i)),
        DataType::Dictionary(..) => {
            let d = a.as_dictionary::<Int32Type>();
            cell(d.values().as_ref(), d.keys().value(i) as usize)
        }
        other => panic!("a column of type {other}"),
    }
}

/// A span as every column of it tells, and the key of the span.
type Full = ((String, String), String);

/// The rows of batches that carry every column of the schema, in its order.
fn full_rows(batches: &[RecordBatch]) -> Vec<Full> {
    let names = all_columns();
    let mut out = Vec::new();
    for b in batches {
        let got: Vec<String> = b
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(got, names, "a batch without every column in order");
        for i in 0..b.num_rows() {
            let cells: Vec<String> = (0..b.num_columns())
                .map(|c| cell(b.column(c).as_ref(), i))
                .collect();
            out.push(((cells[0].clone(), cells[1].clone()), cells.join("|")));
        }
    }
    out
}

fn full_scan(snap: &Snapshot) -> Vec<Full> {
    let names = all_columns();
    let cols: Vec<&str> = names.iter().map(String::as_str).collect();
    full_rows(&scan(snap, i64::MIN, i64::MAX, &cols))
}

/// The rows of one trace as `get_trace` returns them.
fn trace_rows(snap: &Snapshot, t: u128) -> Vec<Full> {
    match snap.get_trace(TraceId(t.to_be_bytes())).unwrap() {
        Some(b) => full_rows(&b),
        None => Vec::new(),
    }
}

fn key_of(t: u128, s: u64) -> (String, String) {
    let tid = t.to_be_bytes();
    let sid = s.to_be_bytes();
    (format!("{tid:?}"), format!("{sid:?}"))
}

fn trace_of(key: &(String, String)) -> String {
    key.0.clone()
}

/// The scan of everything is, for every span key, once, and it is the row
/// `get_trace` returns for the span; the traces are the model's, the spans
/// the model's first copies, and `get_trace` returns no span the scan lacks.
fn assert_agrees(snap: &Snapshot, model: &Model, what: &str) {
    let got = full_scan(snap);
    let mut by_key: BTreeMap<(String, String), String> = BTreeMap::new();
    for (k, row) in &got {
        assert!(
            by_key.insert(k.clone(), row.clone()).is_none(),
            "{what}: span {k:?} came twice"
        );
    }
    let want: BTreeSet<(String, String)> = model
        .unique()
        .iter()
        .map(|s| key_of(s.trace, s.span))
        .collect();
    assert_eq!(
        by_key.keys().cloned().collect::<BTreeSet<_>>(),
        want,
        "{what}: the spans"
    );
    let traces: BTreeSet<String> = by_key.keys().map(trace_of).collect();
    let want_traces: BTreeSet<String> = model.trace_ids().iter().map(|t| key_of(*t, 0).0).collect();
    assert_eq!(traces, want_traces, "{what}: the traces");
    let mut from_get = 0;
    for t in model.trace_ids() {
        for (k, row) in trace_rows(snap, t) {
            from_get += 1;
            assert_eq!(by_key.get(&k), Some(&row), "{what}: {k:?} differs");
        }
    }
    assert_eq!(from_get, by_key.len(), "{what}: the counts");
    // The same spans as the model says, field for field.
    let names = all_columns();
    let cols: Vec<&str> = names.iter().map(String::as_str).collect();
    let spans = from_batches(&scan(snap, i64::MIN, i64::MAX, &cols));
    let mut got_spans: BTreeMap<(u128, u64), TSpan> = BTreeMap::new();
    for s in spans {
        got_spans.insert((s.trace, s.span), s);
    }
    let want_spans: BTreeMap<(u128, u64), TSpan> = model
        .unique()
        .into_iter()
        .map(|s| ((s.trace, s.span), s.clone()))
        .collect();
    assert_eq!(got_spans, want_spans, "{what}: the model's spans");
}

/// A span whose every field depends on `tag`, so that the copies of one
/// `(trace, span)` can be told apart.
fn span(trace: u128, id: u64, start: i64, tag: &str) -> TSpan {
    let mut s = TSpan::new(trace, id, start);
    s.name = format!("{tag}-{trace}-{id}");
    s.service = Some(format!("svc-{tag}"));
    s.model = Some(format!("m-{tag}"));
    s.input = Some(tag.len() as i64 * 7 + id as i64);
    s.output = Some(start % 97);
    s.attrs = format!("{tag} {trace} {id} {}", "q".repeat(300)).into_bytes();
    s
}

/// A span whose key is fixed, for the tests of one duplicate.
fn copy(tag: &str, start: i64) -> TSpan {
    span(1, 1, start, tag)
}

/// Another span of the same trace, so that the trace has a span that is never
/// duplicated.
fn other() -> TSpan {
    span(1, 2, 150, "other")
}

fn name_of(rows: &[Full], t: u128, s: u64) -> Vec<String> {
    let k = key_of(t, s);
    let names = all_columns();
    let at = names.iter().position(|n| n == col::NAME).unwrap();
    rows.iter()
        .filter(|(key, _)| *key == k)
        .map(|(_, row)| row.split('|').nth(at).unwrap().to_owned())
        .collect()
}

/// The span `(1, 1)` is in the scan once, as `get_trace` has it, and is the
/// copy tagged `winner`.
fn assert_winner(snap: &Snapshot, winner: &str, what: &str) {
    let got = full_scan(snap);
    let names = name_of(&got, 1, 1);
    assert_eq!(names, vec![format!("{winner}-1-1")], "{what}");
    let from_get: Vec<Full> = trace_rows(snap, 1)
        .into_iter()
        .filter(|(k, _)| *k == key_of(1, 1))
        .collect();
    let from_scan: Vec<Full> = got
        .into_iter()
        .filter(|(k, _)| *k == key_of(1, 1))
        .collect();
    assert_eq!(from_scan, from_get, "{what}: not the row get_trace has");
}

// ------------------------------------------------------------ visibility ---

/// A spread of spans in many windows (the test windows are 1,000 ns wide).
fn spread(base: u128, n: u64) -> Vec<TSpan> {
    (0..n)
        .map(|i| {
            let trace = base + u128::from(i % 5);
            span(
                trace,
                i + 1 + base as u64 * 100,
                (i as i64 % 7) * 1_000 + i as i64 * 13 % 997,
                "s",
            )
        })
        .collect()
}

fn ingest_all(e: &Engine, m: &mut Model, spans: &[TSpan]) {
    ingest(e, spans).unwrap();
    m.add(spans);
}

#[test]
fn parts_only() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut m = Model::default();
    for k in 0..4 {
        ingest_all(&e, &mut m, &spread(k * 10, 30 + k as u64));
        e.flush().unwrap();
    }
    assert!(e.stats().parts >= 4);
    assert_agrees(&e.snapshot(), &m, "parts only");
}

#[test]
fn active_buffer_only() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut m = Model::default();
    ingest_all(&e, &mut m, &spread(0, 40));
    ingest_all(&e, &mut m, &spread(100, 9));
    assert_eq!(e.stats().parts, 0);
    assert_agrees(&e.snapshot(), &m, "active only");
}

/// A flush held open at each of its stages, with spans arriving meanwhile:
/// the snapshot sees parts, the frozen buffer and the active buffer, each span
/// once, however far the flush has got.
#[test]
fn frozen_active_and_parts_are_each_seen_once() {
    let dir = tempfile::tempdir().unwrap();
    let seen: Arc<Mutex<Vec<(Stage, Snapshot)>>> = Arc::default();
    let engine: Arc<Mutex<Option<Engine>>> = Arc::default();
    let extra = spread(200, 12);
    let mut o = opts(dir.path());
    let (s, en, ex) = (seen.clone(), engine.clone(), extra.clone());
    o.stage_hook = Some(Arc::new(move |stage| {
        let e = en.lock().unwrap().clone();
        if let Some(e) = e {
            if stage == Stage::FlushFrozen {
                ingest(&e, &ex).unwrap();
            }
            s.lock().unwrap().push((stage, e.snapshot()));
        }
        Ok(())
    }));
    let e = open(o);
    let mut m = Model::default();
    ingest_all(&e, &mut m, &spread(0, 20));
    e.flush().unwrap();
    *engine.lock().unwrap() = Some(e.clone());
    ingest_all(&e, &mut m, &spread(50, 25));
    e.flush().unwrap();
    m.add(&extra);
    *engine.lock().unwrap() = None;

    let seen = seen.lock().unwrap();
    let stages: Vec<Stage> = seen.iter().map(|s| s.0).collect();
    assert!(stages.contains(&Stage::FlushFrozen) && stages.contains(&Stage::Committed));
    // The spans that arrive inside the flush are in every snapshot taken
    // from then on.
    for (stage, snap) in seen.iter() {
        assert_agrees(snap, &m, &format!("{stage:?}"));
    }
    assert_agrees(&e.snapshot(), &m, "after the flush");
    e.shutdown().unwrap();
}

#[test]
fn parts_and_buffers_together() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut m = Model::default();
    ingest_all(&e, &mut m, &spread(0, 30));
    e.flush().unwrap();
    ingest_all(&e, &mut m, &spread(30, 17));
    assert!(e.stats().parts > 0 && e.stats().buffered_bytes > 0);
    assert_agrees(&e.snapshot(), &m, "parts and active");
}

/// One trace whose spans arrive over several flushes, and again in the buffer.
#[test]
fn a_trace_split_over_several_parts() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut m = Model::default();
    for k in 0..5u64 {
        let spans: Vec<TSpan> = (0..4)
            .map(|i| span(7, k * 10 + i + 1, (k as i64) * 1_000 + i as i64, "p"))
            .chain([span(8 + u128::from(k), 1, 50, "solo")])
            .collect();
        ingest_all(&e, &mut m, &spans);
        e.flush().unwrap();
    }
    ingest_all(&e, &mut m, &[span(7, 99, 3, "b"), span(8, 2, 3, "b")]);
    let snap = e.snapshot();
    assert!(!snap.split_traces().is_empty(), "setup: a split trace");
    assert_agrees(&snap, &m, "split trace");
}

#[test]
fn after_merges() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(compact_opts(dir.path()));
    let mut m = Model::default();
    for k in 0..5 {
        ingest_all(&e, &mut m, &spread(k * 3, 30));
        e.flush().unwrap();
    }
    let before = e.stats().parts;
    compact_fully(&e);
    assert!(e.stats().parts < before, "nothing was merged");
    assert_agrees(&e.snapshot(), &m, "after a merge");
}

#[test]
fn across_many_windows() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut m = Model::default();
    for w in 0..60i64 {
        let spans = vec![
            span(w as u128, 1, w * 1_000, "w"),
            span(w as u128, 2, w * 1_000 + 999, "w"),
            span(1_000, w as u64 + 1, w * 1_000 + 500, "w"),
        ];
        ingest_all(&e, &mut m, &spans);
        if w % 4 == 0 {
            e.flush().unwrap();
        }
    }
    assert!(e.stats().parts >= 10);
    assert_agrees(&e.snapshot(), &m, "many windows");
}

// ------------------------------------------------------------ duplicates ---

#[test]
fn two_copies_in_two_parts() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    ingest(&e, &[copy("first", 100), other()]).unwrap();
    e.flush().unwrap();
    ingest(&e, &[copy("second", 120)]).unwrap();
    e.flush().unwrap();
    assert_eq!(e.stats().parts, 2);
    assert_winner(&e.snapshot(), "first", "part against part");
}

#[test]
fn a_copy_in_a_part_beats_one_in_the_active_buffer() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    ingest(&e, &[copy("first", 100), other()]).unwrap();
    e.flush().unwrap();
    ingest(&e, &[copy("second", 120)]).unwrap();
    assert_winner(&e.snapshot(), "first", "part against active");
}

/// The same as the part beating the frozen and the active buffers, and the
/// frozen buffer beating the active one, with the snapshot taken inside a
/// flush.
#[test]
fn copies_in_a_part_the_frozen_buffer_and_the_active_buffer() {
    // (spans before the flush that stay in a part, spans in the flushed
    // buffer, spans arriving during the flush, the winner)
    type Case = (Vec<TSpan>, Vec<TSpan>, Vec<TSpan>, &'static str);
    let cases: Vec<(&str, Case)> = vec![
        (
            "part against frozen",
            (vec![copy("a", 100)], vec![copy("b", 110)], vec![], "a"),
        ),
        (
            "frozen against active",
            (vec![], vec![copy("a", 100)], vec![copy("b", 110)], "a"),
        ),
        (
            "part, frozen and active",
            (
                vec![copy("a", 100)],
                vec![copy("b", 110)],
                vec![copy("c", 120)],
                "a",
            ),
        ),
        (
            "frozen holds two",
            (
                vec![],
                vec![copy("a", 100), copy("b", 130)],
                vec![copy("c", 120)],
                "a",
            ),
        ),
        (
            "three copies, one of each",
            (
                vec![copy("a", 9_100)],
                vec![copy("b", 100)],
                vec![copy("c", 5_100)],
                "a",
            ),
        ),
    ];
    for (what, (in_part, frozen, active, winner)) in cases {
        let dir = tempfile::tempdir().unwrap();
        let seen: Arc<Mutex<Vec<(Stage, Snapshot)>>> = Arc::default();
        let engine: Arc<Mutex<Option<Engine>>> = Arc::default();
        let mut o = opts(dir.path());
        let (s, en, ex) = (seen.clone(), engine.clone(), active.clone());
        o.stage_hook = Some(Arc::new(move |stage| {
            let e = en.lock().unwrap().clone();
            if let Some(e) = e {
                if stage == Stage::FlushFrozen && !ex.is_empty() {
                    ingest(&e, &ex).unwrap();
                }
                s.lock().unwrap().push((stage, e.snapshot()));
            }
            Ok(())
        }));
        let e = open(o);
        if !in_part.is_empty() {
            let mut v = in_part.clone();
            v.push(other());
            ingest(&e, &v).unwrap();
            e.flush().unwrap();
        }
        *engine.lock().unwrap() = Some(e.clone());
        let mut v = frozen.clone();
        v.push(span(1, 3, 160, "third"));
        ingest(&e, &v).unwrap();
        e.flush().unwrap();
        *engine.lock().unwrap() = None;
        let seen = seen.lock().unwrap();
        let at: Vec<&Snapshot> = seen
            .iter()
            .filter(|(s, _)| *s == Stage::FlushFrozen)
            .map(|(_, s)| s)
            .collect();
        assert_eq!(at.len(), 1);
        assert_winner(at[0], winner, &format!("{what}: inside the flush"));
        for (stage, snap) in seen.iter() {
            assert_winner(snap, winner, &format!("{what}: at {stage:?}"));
        }
        assert_winner(&e.snapshot(), winner, &format!("{what}: after the flush"));
        e.shutdown().unwrap();
    }
}

#[test]
fn three_copies() {
    // Part, part and the buffer; and part, buffer and buffer (one record).
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    ingest(&e, &[copy("a", 100)]).unwrap();
    e.flush().unwrap();
    ingest(&e, &[copy("b", 100)]).unwrap();
    e.flush().unwrap();
    ingest(&e, &[copy("c", 100), other()]).unwrap();
    assert_winner(&e.snapshot(), "a", "part, part, active");
    e.shutdown().unwrap();

    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    ingest(&e, &[copy("a", 100)]).unwrap();
    e.flush().unwrap();
    ingest(&e, &[copy("b", 100)]).unwrap();
    ingest(&e, &[copy("c", 100), other()]).unwrap();
    assert_winner(&e.snapshot(), "a", "part, active, active");
    e.shutdown().unwrap();
}

/// Copies of one record arrive together: the first in the record wins, in the
/// buffer and once flushed.
#[test]
fn a_tie_in_arrival_goes_to_the_first_copy() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    ingest(
        &e,
        &[copy("x", 100), copy("y", 100), copy("z", 130), other()],
    )
    .unwrap();
    assert_winner(&e.snapshot(), "x", "in the buffer");
    e.flush().unwrap();
    assert_winner(&e.snapshot(), "x", "in a part");
    e.shutdown().unwrap();
}

#[test]
fn copies_in_parts_of_different_windows() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    for (tag, start) in [("a", 9_100), ("b", 100), ("c", 5_100)] {
        ingest(&e, &[copy(tag, start)]).unwrap();
        e.flush().unwrap();
    }
    ingest(&e, &[copy("d", 3_100), other()]).unwrap();
    assert_winner(&e.snapshot(), "a", "four windows");
    // The first copy is the latest in time, in the last window but one.
    let rows = full_rows(&scan(
        &e.snapshot(),
        9_000,
        9_200,
        &all_columns().iter().map(String::as_str).collect::<Vec<_>>(),
    ));
    assert_eq!(name_of(&rows, 1, 1), vec!["a-1-1"]);
    e.shutdown().unwrap();
}

/// The copy that arrived first starts outside the range and the later one
/// inside it: the later one must not be returned.
#[test]
fn a_loser_inside_the_range_is_not_returned() {
    let names = all_columns();
    let cols: Vec<&str> = names.iter().map(String::as_str).collect();
    for state in ["part", "frozen", "active"] {
        let dir = tempfile::tempdir().unwrap();
        let seen: Arc<Mutex<Vec<Snapshot>>> = Arc::default();
        let engine: Arc<Mutex<Option<Engine>>> = Arc::default();
        let mut o = opts(dir.path());
        let (s, en) = (seen.clone(), engine.clone());
        o.stage_hook = Some(Arc::new(move |stage| {
            let e = en.lock().unwrap().clone();
            if let Some(e) = e
                && stage == Stage::FlushFrozen
            {
                s.lock().unwrap().push(e.snapshot());
            }
            Ok(())
        }));
        let e = open(o);
        // The winner, alone in an old window, outside the range.
        ingest(&e, &[copy("winner", 100), other()]).unwrap();
        e.flush().unwrap();
        let snap = match state {
            "part" => {
                ingest(&e, &[copy("loser", 5_100)]).unwrap();
                e.flush().unwrap();
                e.snapshot()
            }
            "frozen" => {
                ingest(&e, &[copy("loser", 5_100)]).unwrap();
                *engine.lock().unwrap() = Some(e.clone());
                e.flush().unwrap();
                *engine.lock().unwrap() = None;
                let s = seen.lock().unwrap();
                s[0].clone()
            }
            _ => {
                ingest(&e, &[copy("loser", 5_100)]).unwrap();
                e.snapshot()
            }
        };
        let rows = full_rows(&scan(&snap, 5_000, 6_000, &cols));
        assert_eq!(
            name_of(&rows, 1, 1),
            Vec::<String>::new(),
            "{state}: the losing copy was returned"
        );
        // Everything, and a range that holds the winner.
        assert_winner(&snap, "winner", state);
        let rows = full_rows(&scan(&snap, 0, 200, &cols));
        assert_eq!(name_of(&rows, 1, 1), vec!["winner-1-1"], "{state}");
        e.shutdown().unwrap();
    }
}

/// The tiered merge can leave out a part that holds the first copy while it
/// merges later ones; the merged part gets a higher id, and the first copy
/// still wins.
#[test]
fn the_first_copy_wins_whatever_the_merge_does_to_the_part_order() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = compact_opts(dir.path());
    o.compaction.quiet = Duration::from_secs(3600);
    let e = open(o);
    let mut rng = StdRng::seed_from_u64(7);
    ingest(&e, &[copy("first", 100), other()]).unwrap();
    e.flush().unwrap();
    let mut big = vec![copy("second", 100)];
    for i in 0..300u128 {
        let mut s = TSpan::new(1_000 + i, 1, 200 + (i as i64 % 700)).root();
        s.attrs = vec![0u8; 1024];
        rng.fill(&mut s.attrs[..]);
        big.push(s);
    }
    ingest(&e, &big).unwrap();
    e.flush().unwrap();
    for k in 0..3u128 {
        let mut s = TSpan::new(2_000 + k, 1, 300).root();
        s.attrs = b"a small late span".to_vec();
        ingest(&e, &[s]).unwrap();
        e.flush().unwrap();
    }
    assert_winner(&e.snapshot(), "first", "before any merge");
    e.run_maintenance().unwrap();
    let ids: Vec<u64> = e.snapshot().part_traces().iter().map(|p| p.0).collect();
    assert_eq!(ids, vec![2, 6], "setup: the tiered merge left part 2 alone");
    assert_winner(&e.snapshot(), "first", "after the tiered merge");
    e.shutdown().unwrap();
    drop(e);
    let e = open(compact_opts(dir.path()));
    e.run_maintenance().unwrap();
    assert_eq!(e.stats().parts, 1);
    assert_winner(&e.snapshot(), "first", "after the final merge");
    e.shutdown().unwrap();
}

// -------------------------------------------------- the product's answers ---

/// A varied data set that can be extended step by step: spans of a small pool
/// of traces (so traces split over flushes), with retries of earlier spans
/// that differ in every field, inside one record and across records.
struct Workload {
    rng: StdRng,
    model: Model,
    next: BTreeMap<u128, u64>,
    sent: Vec<(u128, u64)>,
}

impl Workload {
    fn new(seed: u64) -> Self {
        Self {
            rng: StdRng::seed_from_u64(seed),
            model: Model::default(),
            next: BTreeMap::new(),
            sent: Vec::new(),
        }
    }

    fn batch(&mut self, n: usize, tag: &str) -> Vec<TSpan> {
        let mut out: Vec<TSpan> = Vec::new();
        for i in 0..n {
            let start = self.rng.random_range(0..12_000);
            let s = if !self.sent.is_empty() && self.rng.random_range(0..100) < 18 {
                let (t, id) = self.sent[self.rng.random_range(0..self.sent.len())];
                span(t, id, start, &format!("{tag}{i}"))
            } else if !out.is_empty() && self.rng.random_range(0..100) < 5 {
                let o = &out[self.rng.random_range(0..out.len())];
                span(o.trace, o.span, start, &format!("{tag}{i}"))
            } else {
                let t = self.rng.random_range(0..25u128);
                let id = self.next.entry(t).or_insert(0);
                *id += 1;
                self.sent.push((t, *id));
                span(t, *id, start, &format!("{tag}{i}"))
            };
            out.push(s);
        }
        self.model.add(&out);
        out
    }
}

#[test]
fn the_scan_returns_what_get_trace_returns_for_every_trace() {
    for seed in [11u64, 12] {
        let dir = tempfile::tempdir().unwrap();
        let e = open(compact_opts(dir.path()));
        let mut w = Workload::new(seed);
        for round in 0..6 {
            let spans = w.batch(80, &format!("r{round}-"));
            ingest(&e, &spans).unwrap();
            if round % 2 == 1 {
                e.flush().unwrap();
            }
            assert_agrees(
                &e.snapshot(),
                &w.model,
                &format!("seed {seed} round {round}"),
            );
        }
        e.flush().unwrap();
        assert_agrees(&e.snapshot(), &w.model, &format!("seed {seed} flushed"));
        let spans = w.batch(40, "late");
        ingest(&e, &spans).unwrap();
        assert!(
            !e.snapshot().split_traces().is_empty(),
            "setup: split traces"
        );
        assert_agrees(&e.snapshot(), &w.model, &format!("seed {seed} late"));
        e.flush().unwrap();
        compact_fully(&e);
        assert_agrees(&e.snapshot(), &w.model, &format!("seed {seed} merged"));
        e.shutdown().unwrap();
    }
}

/// `list_traces` counts the copies of a span until a merge; the scan shows one.
#[test]
fn the_scan_shows_one_copy_where_list_traces_counts_two_until_a_merge() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(compact_opts(dir.path()));
    ingest(&e, &[copy("a", 100), other()]).unwrap();
    e.flush().unwrap();
    ingest(&e, &[copy("b", 100)]).unwrap();
    e.flush().unwrap();
    let count =
        |e: &Engine| -> u32 { e.snapshot().list_traces(&list_all()).unwrap()[0].span_count };
    assert_eq!(count(&e), 3, "list_traces counts both copies");
    assert_eq!(full_scan(&e.snapshot()).len(), 2, "the scan shows one");
    compact_fully(&e);
    assert_eq!(count(&e), 2);
    assert_eq!(full_scan(&e.snapshot()).len(), 2);
    e.shutdown().unwrap();
}

// ------------------------------------------------------------- snapshots ---

/// A snapshot keeps returning what it saw, after a flush, a merge and a
/// retention pass have replaced and removed the parts under it.
#[test]
fn a_snapshot_is_unchanged_by_flush_merge_and_retention() {
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(0));
    let mut o = compact_opts(dir.path());
    o.retention = Some(Duration::from_nanos(20_000));
    let n = now.clone();
    o.clock = Some(Arc::new(move || n.load(Ordering::SeqCst)));
    let e = open(o);
    let mut w = Workload::new(5);
    for _ in 0..3 {
        let s = w.batch(40, "a");
        ingest(&e, &s).unwrap();
        e.flush().unwrap();
    }
    let s = w.batch(20, "b");
    ingest(&e, &s).unwrap();
    let before = e.snapshot();
    let want = {
        let mut v = full_scan(&before);
        v.sort();
        v
    };
    let same = |what: &str| {
        let mut v = full_scan(&before);
        v.sort();
        assert_eq!(v, want, "{what}");
    };
    assert_agrees(&before, &w.model, "before");
    e.flush().unwrap();
    same("after the flush");
    let s = w.batch(30, "c");
    ingest(&e, &s).unwrap();
    e.flush().unwrap();
    compact_fully(&e);
    same("after the merge");
    now.store(10_000_000, Ordering::SeqCst);
    e.run_maintenance().unwrap();
    assert!(e.stats().retention_parts_removed > 0);
    same("after retention");
    assert!(full_scan(&e.snapshot()).is_empty());
    e.shutdown().unwrap();
}

// ----------------------------------------------------------------- range ---

/// Every winning span in `from..=to` is returned, and every row returned is
/// the winner of its key.
fn assert_range(snap: &Snapshot, model: &Model, from: i64, to: i64) {
    let cols = [col::TRACE_ID, col::SPAN_ID, col::START_NS, col::NAME];
    let mut got: BTreeMap<(Vec<u8>, Vec<u8>), (i64, String)> = BTreeMap::new();
    for b in scan(snap, from, to, &cols) {
        let (t, s) = (
            b.column(0).as_fixed_size_binary(),
            b.column(1).as_fixed_size_binary(),
        );
        let st = b.column(2).as_primitive::<Int64Type>();
        let n = b.column(3).as_string::<i32>();
        for i in 0..b.num_rows() {
            let k = (t.value(i).to_vec(), s.value(i).to_vec());
            let v = (st.value(i), n.value(i).to_owned());
            assert!(
                got.insert(k, v).is_none(),
                "range {from}..={to}: a span twice"
            );
        }
    }
    let unique = model.unique();
    let winners: BTreeMap<(Vec<u8>, Vec<u8>), (i64, String)> = unique
        .iter()
        .map(|s| {
            (
                (
                    s.trace.to_be_bytes().to_vec(),
                    s.span.to_be_bytes().to_vec(),
                ),
                (s.start, s.name.clone()),
            )
        })
        .collect();
    for s in &unique {
        if (from..=to).contains(&s.start) {
            let k = (
                s.trace.to_be_bytes().to_vec(),
                s.span.to_be_bytes().to_vec(),
            );
            assert!(
                got.contains_key(&k),
                "range {from}..={to}: the span at {} is missing",
                s.start
            );
        }
    }
    for (k, v) in &got {
        assert_eq!(winners.get(k), Some(v), "range {from}..={to}: not a winner");
    }
}

/// Boundaries exactly on a span's start, on a part's first and last start and
/// at the ends of `i64`, with parts and the buffer and with duplicates.
#[test]
fn a_range_never_loses_a_span_inside_it() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut m = Model::default();
    let mut put = |e: &Engine, spans: Vec<TSpan>| {
        ingest(e, &spans).unwrap();
        m.add(&spans);
    };
    put(
        &e,
        vec![span(1, 1, 0, "a"), span(1, 2, 1, "a"), span(2, 1, 999, "a")],
    );
    put(&e, vec![span(3, 1, 1_000, "a"), span(3, 2, 1_999, "a")]);
    e.flush().unwrap();
    put(
        &e,
        vec![
            span(4, 1, 3_000, "a"),
            span(1, 1, 3_500, "dup"),
            span(4, 2, 3_999, "a"),
        ],
    );
    e.flush().unwrap();
    put(
        &e,
        vec![
            span(5, 1, 4_000, "a"),
            span(3, 1, 4_001, "dup"),
            span(1, 3, 8_000, "a"),
        ],
    );
    e.flush().unwrap();
    put(
        &e,
        vec![
            span(6, 1, 2_000, "a"),
            span(6, 2, 2_001, "a"),
            span(4, 2, 2_002, "dup"),
        ],
    );
    let snap = e.snapshot();
    let mut bounds: Vec<i64> = vec![i64::MIN, i64::MAX, i64::MIN + 1, i64::MAX - 1];
    for s in &m.spans {
        bounds.extend([s.start - 1, s.start, s.start + 1]);
    }
    bounds.sort();
    bounds.dedup();
    for &from in &bounds {
        for &to in &bounds {
            if from <= to {
                assert_range(&snap, &m, from, to);
            }
        }
    }
    assert_range(&snap, &m, 5, 4);
    assert_range(&snap, &m, i64::MAX, i64::MAX);
    assert_range(&snap, &m, i64::MIN, i64::MIN);
    e.shutdown().unwrap();
}

/// Parts whose starts are outside the range are not read: only the rows of the
/// parts that overlap come back. (The unit tests count the reads.)
#[test]
fn parts_outside_the_range_are_not_read() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut m = Model::default();
    for w in 0..6i64 {
        let spans: Vec<TSpan> = (0..3)
            .map(|i| span(w as u128 * 10 + i, 1, w * 1_000 + 10 * (i as i64 + 1), "w"))
            .collect();
        ingest_all(&e, &mut m, &spans);
        e.flush().unwrap();
    }
    let snap = e.snapshot();
    assert_eq!(
        scan(&snap, 2_010, 2_030, &[])
            .iter()
            .map(|b| b.num_rows())
            .sum::<usize>(),
        3
    );
    assert_range(&snap, &m, 2_010, 2_030);
    assert_agrees(&snap, &m, "everything");
    assert!(scan(&snap, 20_000, 30_000, &[]).is_empty());
    assert!(scan(&snap, -5, 5, &[]).is_empty());
}

// ------------------------------------------------------------ projection ---

fn names(b: &RecordBatch) -> Vec<String> {
    b.schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

/// Parts with split traces and duplicates, the buffer with more.
fn mixed(dir: &std::path::Path) -> (Engine, Workload) {
    let e = open(opts(dir));
    let mut w = Workload::new(21);
    for _ in 0..3 {
        let s = w.batch(60, "m");
        ingest(&e, &s).unwrap();
        e.flush().unwrap();
    }
    let s = w.batch(40, "n");
    ingest(&e, &s).unwrap();
    assert!(!e.snapshot().split_traces().is_empty());
    (e, w)
}

#[test]
fn projection_order_and_types_follow_the_request() {
    let dir = tempfile::tempdir().unwrap();
    let (e, w) = mixed(dir.path());
    let snap = e.snapshot();
    let schema = span_schema();
    let all: Vec<&str> = schema
        .fields()
        .iter()
        .rev()
        .map(|f| f.name().as_str())
        .collect();
    let mut asks: Vec<Vec<&str>> = vec![
        all,
        vec![col::NAME],
        vec![col::SERVICE_NAME, col::SCOPE_NAME, col::START_NS],
        vec![
            col::ATTRS,
            col::RESOURCE,
            col::SCOPE,
            col::TRACE_ID,
            col::EVENTS,
        ],
        vec![col::ARRIVAL, col::SPAN_ID],
    ];
    asks.push(schema.fields().iter().map(|f| f.name().as_str()).collect());
    let want = w.model.unique().len();
    for ask in asks {
        let batches = scan(&snap, i64::MIN, i64::MAX, &ask);
        let mut rows = 0;
        for b in &batches {
            assert_eq!(names(b), ask);
            for (i, name) in ask.iter().enumerate() {
                let want = schema.field_with_name(name).unwrap().data_type();
                assert_eq!(b.column(i).data_type(), want, "{name}");
            }
            rows += b.num_rows();
        }
        assert_eq!(rows, want, "{ask:?}");
    }
    // The dictionary columns are dictionary columns.
    let b = &scan(
        &snap,
        i64::MIN,
        i64::MAX,
        &[col::SERVICE_NAME, col::RESOURCE],
    )[0];
    assert!(matches!(b.column(0).data_type(), DataType::Dictionary(..)));
    assert!(matches!(b.column(1).data_type(), DataType::Dictionary(..)));
    // The values are the right ones in the order asked.
    let mut got = BTreeMap::new();
    for b in scan(
        &snap,
        i64::MIN,
        i64::MAX,
        &[col::NAME, col::SPAN_ID, col::TRACE_ID],
    ) {
        let (n, s, t) = (
            b.column(0).as_string::<i32>(),
            b.column(1).as_fixed_size_binary(),
            b.column(2).as_fixed_size_binary(),
        );
        for i in 0..b.num_rows() {
            got.insert(
                (t.value(i).to_vec(), s.value(i).to_vec()),
                n.value(i).to_owned(),
            );
        }
    }
    let want: BTreeMap<_, _> = w
        .model
        .unique()
        .iter()
        .map(|s| {
            (
                (
                    s.trace.to_be_bytes().to_vec(),
                    s.span.to_be_bytes().to_vec(),
                ),
                s.name.clone(),
            )
        })
        .collect();
    assert_eq!(got, want);
}

/// Asking for none of `trace_id`, `span_id` and `arrival` still shows one copy
/// of each span, and the copy that wins.
#[test]
fn a_projection_without_the_identity_columns_still_de_duplicates() {
    let dir = tempfile::tempdir().unwrap();
    let (e, w) = mixed(dir.path());
    let snap = e.snapshot();
    let unique = w.model.unique();
    assert!(w.model.spans.len() > unique.len(), "setup: copies");
    let rows = |cols: &[&str]| -> usize {
        scan(&snap, i64::MIN, i64::MAX, cols)
            .iter()
            .map(|b| b.num_rows())
            .sum()
    };
    assert_eq!(rows(&[]), unique.len());
    assert_eq!(rows(&[col::NAME]), unique.len());
    assert_eq!(rows(&[col::ATTRS]), unique.len());
    let mut got: Vec<String> = Vec::new();
    for b in scan(&snap, i64::MIN, i64::MAX, &[col::NAME]) {
        let n = b.column(0).as_string::<i32>();
        got.extend((0..b.num_rows()).map(|i| n.value(i).to_owned()));
    }
    got.sort();
    let mut want: Vec<String> = unique.iter().map(|s| s.name.clone()).collect();
    want.sort();
    assert_eq!(got, want);
}

#[test]
fn an_empty_projection_has_no_columns_and_all_the_rows() {
    let dir = tempfile::tempdir().unwrap();
    let (e, w) = mixed(dir.path());
    let want = w.model.unique().len();
    let rows = |snap: &Snapshot| -> usize {
        let batches = scan(snap, i64::MIN, i64::MAX, &[]);
        assert!(batches.iter().all(|b| b.num_columns() == 0));
        batches.iter().map(|b| b.num_rows()).sum()
    };
    assert_eq!(rows(&e.snapshot()), want);
    e.flush().unwrap();
    assert_eq!(rows(&e.snapshot()), want);
}

#[test]
fn unknown_and_repeated_names_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (e, _) = mixed(dir.path());
    for ask in [
        vec!["nope"],
        vec![col::NAME, "nope"],
        vec![col::NAME, col::START_NS, col::NAME],
        vec![""],
        vec![col::ARRIVAL, col::ARRIVAL],
    ] {
        match e.snapshot().scan_spans(0, 1, &ask, limits()) {
            Err(Error::InvalidArgument(_)) => {}
            Err(other) => panic!("{ask:?}: {other}"),
            Ok(_) => panic!("{ask:?} was accepted"),
        }
    }
}

// ----------------------------------------------------------------- limits ---

#[test]
fn the_iterator_is_send_and_static() {
    fn assert_send_static<T: Send + 'static>(_: &T) {}
    let dir = tempfile::tempdir().unwrap();
    let (e, w) = mixed(dir.path());
    let it = e
        .snapshot()
        .scan_spans(i64::MIN, i64::MAX, &[col::NAME], limits())
        .unwrap();
    assert_send_static(&it);
    drop(e);
    let n = std::thread::spawn(move || it.map(|b| b.unwrap().num_rows()).sum::<usize>())
        .join()
        .unwrap();
    assert_eq!(n, w.model.unique().len());
}

#[test]
fn a_stop_before_the_first_batch_ends_the_scan() {
    let dir = tempfile::tempdir().unwrap();
    let (e, _) = mixed(dir.path());
    let l = limits();
    let stop = l.stop.clone();
    let mut it = e
        .snapshot()
        .scan_spans(i64::MIN, i64::MAX, &[col::NAME], l)
        .unwrap();
    stop.store(true, Ordering::SeqCst);
    assert!(matches!(it.next(), Some(Err(Error::Unavailable(_)))));
    assert!(it.next().is_none());
}

#[test]
fn a_stop_between_batches_ends_the_scan() {
    for flushed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut o = opts(dir.path());
        o.batch_limits = BatchLimits {
            max_rows: 10,
            max_bytes: BatchLimits::DEFAULT.max_bytes,
        };
        let e = open(o);
        let spans: Vec<TSpan> = (0..200).map(|i| span(i, 1, i as i64, "s")).collect();
        ingest(&e, &spans).unwrap();
        if flushed {
            e.flush().unwrap();
        }
        let l = limits();
        let stop = l.stop.clone();
        let mut it = e
            .snapshot()
            .scan_spans(i64::MIN, i64::MAX, &[col::NAME], l)
            .unwrap();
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

/// A stop is seen after a part that matched, with parts still to walk past.
#[test]
fn a_stop_is_seen_while_skipping_parts() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    for w in 0..20i64 {
        ingest(&e, &[span(w as u128, 1, w * 1_000, "s")]).unwrap();
        e.flush().unwrap();
    }
    let l = limits();
    let stop = l.stop.clone();
    let mut it = e.snapshot().scan_spans(5_000, 5_000, &[], l).unwrap();
    assert!(matches!(it.next(), Some(Ok(_))));
    stop.store(true, Ordering::SeqCst);
    assert!(matches!(it.next(), Some(Err(Error::Unavailable(_)))));
}

/// The least `state_bytes` with which the scan of everything succeeds, and the
/// rows it returns then.
fn least_state(snap: &Snapshot) -> (usize, Vec<Full>) {
    let names = all_columns();
    let cols: Vec<&str> = names.iter().map(String::as_str).collect();
    let run = |bytes: usize| -> Result<Vec<RecordBatch>, Error> {
        let l = ScanLimits {
            stop: Arc::new(AtomicBool::new(false)),
            state_bytes: bytes,
        };
        snap.clone()
            .scan_spans(i64::MIN, i64::MAX, &cols, l)?
            .collect()
    };
    let (mut lo, mut hi) = (0usize, 1usize << 26);
    assert!(run(hi).is_ok(), "setup: even a large limit fails");
    while lo < hi {
        let mid = (lo + hi) / 2;
        if run(mid).is_ok() {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    match run(lo - 1) {
        Err(Error::InvalidArgument(_)) => {}
        Err(other) => panic!("{other}"),
        Ok(_) => panic!("the limit is not least"),
    }
    let mut rows = full_rows(&run(lo).unwrap());
    rows.sort();
    (lo, rows)
}

#[test]
fn state_over_the_limit_is_an_error_not_growth() {
    let dir = tempfile::tempdir().unwrap();
    let (e, _) = mixed(dir.path());
    let tiny = ScanLimits {
        stop: Arc::new(AtomicBool::new(false)),
        state_bytes: 0,
    };
    // Nothing fits: refused at once.
    match e
        .snapshot()
        .scan_spans(i64::MIN, i64::MAX, &[col::NAME], tiny)
    {
        Err(Error::InvalidArgument(_)) => {}
        Err(other) => panic!("{other}"),
        Ok(_) => panic!("accepted"),
    }
    // The parts fit but not the row groups of the first one: the first call of
    // the iterator fails, and then it ends.
    let parts = e.snapshot().part_traces().len();
    let tight = ScanLimits {
        stop: Arc::new(AtomicBool::new(false)),
        state_bytes: parts * 16,
    };
    let it = e
        .snapshot()
        .scan_spans(i64::MIN, i64::MAX, &[col::NAME], tight)
        .unwrap();
    let results: Vec<_> = it.collect();
    assert!(matches!(
        results.last(),
        Some(Err(Error::InvalidArgument(_)))
    ));
    assert_eq!(results.iter().filter(|r| r.is_err()).count(), 1);
}

/// Buffered rows are charged: the least limit grows with the rows buffered,
/// and under it the scan fails.
#[test]
fn buffered_rows_are_charged_to_the_state_limit() {
    let least = |n: i64| {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        let spans: Vec<TSpan> = (0..n).map(|i| span(i as u128, 1, i, "s")).collect();
        ingest(&e, &spans).unwrap();
        let (bytes, rows) = least_state(&e.snapshot());
        assert_eq!(rows.len(), n as usize);
        e.shutdown().unwrap();
        bytes
    };
    let (a, b) = (least(200), least(400));
    assert!(b >= a + 200 * 40, "{a} bytes for 200 rows, {b} for 400");
}

/// Split traces are charged: under the least limit the scan fails, and at it
/// the scan is right, however many split traces there are, because the winner
/// cache is emptied rather than grown.
#[test]
fn split_traces_are_charged_and_do_not_add_up() {
    let least = |traces: u128| {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        let mut m = Model::default();
        for part in 0..3u64 {
            let spans: Vec<TSpan> = (0..traces)
                .flat_map(|t| (0..4u64).map(move |i| (t, part * 4 + i + 1)))
                .map(|(t, id)| span(t, id, (part as i64) * 1_000 + t as i64, "s"))
                .collect();
            ingest_all(&e, &mut m, &spans);
            e.flush().unwrap();
        }
        let snap = e.snapshot();
        assert_eq!(snap.split_traces().len(), traces as usize);
        let (bytes, rows) = least_state(&snap);
        assert_eq!(rows.len(), (traces * 12) as usize);
        let mut want = full_scan(&snap);
        want.sort();
        assert_eq!(rows, want);
        e.shutdown().unwrap();
        bytes
    };
    let (few, many) = (least(5), least(150));
    assert!(
        many < few * 2,
        "{few} bytes for 5 split traces, {many} for 150"
    );
}

#[test]
fn batches_stay_within_the_row_limit() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.batch_limits = BatchLimits {
        max_rows: 50,
        max_bytes: BatchLimits::DEFAULT.max_bytes,
    };
    let e = open(o);
    let mut w = Workload::new(3);
    let s = w.batch(400, "a");
    ingest(&e, &s).unwrap();
    e.flush().unwrap();
    let s = w.batch(180, "b");
    ingest(&e, &s).unwrap();
    let snap = e.snapshot();
    let batches = scan(&snap, i64::MIN, i64::MAX, &[col::NAME]);
    assert!(batches.iter().all(|b| b.num_rows() <= 50));
    assert!(batches.len() >= 10);
    assert_agrees(&snap, &w.model, "small batches");
    e.shutdown().unwrap();
}

// ----------------------------------------------------------------- random ---

/// Ingests (with retries and split traces), flushes, merges and scans at
/// random, against the model and `get_trace`.
#[test]
fn random_operations_agree_with_the_model_and_get_trace() {
    let all = all_columns();
    for seed in [1u64, 2, 3, 4] {
        let mut rng = StdRng::seed_from_u64(seed);
        let dir = tempfile::tempdir().unwrap();
        let mut o = compact_opts(dir.path());
        o.batch_limits = BatchLimits {
            max_rows: 8 + rng.random_range(0..64),
            max_bytes: BatchLimits::DEFAULT.max_bytes,
        };
        let e = open(o);
        let mut w = Workload::new(seed * 100);
        let mut old: Vec<(Snapshot, Model)> = Vec::new();
        for step in 0..70 {
            match rng.random_range(0..10) {
                0..=3 => {
                    let n = rng.random_range(1..40);
                    let s = w.batch(n, &format!("s{step}-"));
                    ingest(&e, &s).unwrap();
                }
                4 => e.flush().unwrap(),
                5 => {
                    e.run_maintenance().unwrap();
                }
                6 => old.push((e.snapshot(), w.model.clone())),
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
                    let batches = scan(&snap, from, to, &ask);
                    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                    let unique = w.model.unique();
                    let inside = unique
                        .iter()
                        .filter(|s| (from..=to).contains(&s.start))
                        .count();
                    assert!(
                        (inside..=unique.len()).contains(&rows),
                        "seed {seed} step {step}: {rows} rows, {inside} in range of {}",
                        unique.len()
                    );
                    for b in &batches {
                        assert_eq!(names(b), ask);
                    }
                    assert_range(&snap, &w.model, from, to);
                    if step % 5 == 0 {
                        assert_agrees(&snap, &w.model, &format!("seed {seed} step {step}"));
                    }
                }
            }
        }
        assert_agrees(&e.snapshot(), &w.model, &format!("seed {seed} at the end"));
        for (snap, model) in &old {
            assert_agrees(snap, model, &format!("seed {seed}, an old snapshot"));
        }
        e.shutdown().unwrap();
    }
}

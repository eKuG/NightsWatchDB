//! `Snapshot::scan_annotations`: the annotations the product shows, once each,
//! with the columns asked for, whatever state the records are in.

mod common;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type, UInt64Type};
use arrow_array::{Array, RecordBatch};
use common::*;
use nwdb_core::{BatchLimits, Error, SpanId, TraceId, annotation_schema, col};
use nwdb_engine::{Annotation, Engine, ScanLimits, Snapshot, Stage};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

fn limits() -> ScanLimits {
    ScanLimits {
        stop: Arc::new(AtomicBool::new(false)),
        state_bytes: 1 << 24,
    }
}

fn all_columns() -> Vec<String> {
    annotation_schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

fn collect(snap: &Snapshot, cols: &[&str]) -> Vec<RecordBatch> {
    snap.clone()
        .scan_annotations(cols, limits())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

/// The rows of a scan of every column, as annotations.
fn scanned(snap: &Snapshot) -> Vec<Annotation> {
    let names = all_columns();
    let cols: Vec<&str> = names.iter().map(String::as_str).collect();
    let mut out = Vec::new();
    for b in collect(snap, &cols) {
        let trace = b.column(0).as_fixed_size_binary();
        let span = b.column(1).as_fixed_size_binary();
        let name = b.column(2).as_string::<i32>();
        let source = b.column(3).as_string::<i32>();
        let time = b.column(4).as_primitive::<Int64Type>();
        let value = b.column(5).as_primitive::<Float64Type>();
        let label = b.column(6).as_string::<i32>();
        let comment = b.column(7).as_string::<i32>();
        let arrival = b.column(8).as_primitive::<UInt64Type>();
        for i in 0..b.num_rows() {
            out.push(Annotation {
                trace_id: TraceId(trace.value(i).try_into().unwrap()),
                span_id: span
                    .is_valid(i)
                    .then(|| SpanId(span.value(i).try_into().unwrap())),
                name: name.value(i).to_owned(),
                source: source.value(i).to_owned(),
                time_ns: time.value(i),
                value: value.is_valid(i).then(|| value.value(i)),
                label: label.is_valid(i).then(|| label.value(i).to_owned()),
                comment: comment.is_valid(i).then(|| comment.value(i).to_owned()),
                delete: false,
                arrival: arrival.value(i),
            });
        }
    }
    out
}

/// What the product shows for each of `traces`, in trace order.
fn shown_by_trace(snap: &Snapshot, traces: &[u128]) -> Vec<Annotation> {
    let mut sorted = traces.to_vec();
    sorted.sort_unstable();
    let mut out = Vec::new();
    for t in sorted {
        let (v, more) = snap.annotations(tid(t), usize::MAX).unwrap();
        assert!(!more);
        out.extend(v);
    }
    out
}

/// The scan returns exactly what `annotations` shows for every trace.
fn assert_agrees(snap: &Snapshot, traces: &[u128], what: &str) -> usize {
    let got = scanned(snap);
    let want = shown_by_trace(snap, traces);
    assert_eq!(got, want, "{what}");
    got.len()
}

fn at(mut a: Annotation, time: i64) -> Annotation {
    a.time_ns = time;
    a
}

fn span(e: &Engine, t: u128, s: u64, start: i64) {
    ingest(e, &[TSpan::new(t, s, start)]).unwrap();
}

const TRACES: [u128; 8] = [1, 2, 3, 4, 5, 6, 7, 8];

/// A varied history, calling `check` after each step that changes where
/// records are. Traces 3, 6, 7 and 8 get late spans in other windows (the
/// window is 1,000 ns), so their annotations are in parts of different
/// windows.
fn scenario(e: &Engine, check: &dyn Fn(&Engine, &str)) {
    for t in TRACES {
        span(e, t, 1, 100 + t as i64);
    }
    annotate(
        e,
        vec![
            score(1, None, "q", "human", 1.0),
            score(1, Some(1), "q", "auto", 2.0),
            Annotation {
                comment: Some("kept\nlines".into()),
                ..with_label(
                    Annotation {
                        value: None,
                        ..score(1, None, "tone", "", 0.0)
                    },
                    "polite",
                )
            },
            score(2, None, "q", "human", 1.0),
            score(3, None, "q", "human", 1.0),
            score(4, None, "q", "human", 1.0),
            score(6, None, "q", "human", 1.0),
            score(6, Some(2), "q", "human", 3.0),
            score(6, None, "other", "human", 4.0),
            score(7, None, "q", "human", 1.0),
            score(8, None, "q", "human", 1.0),
        ],
    );
    annotate(e, vec![at(score(2, None, "q", "human", 2.0), 40)]);
    annotate(e, vec![at(score(2, None, "q", "human", 3.0), 30)]);
    annotate(e, vec![delete(3, None, "q", "human")]);
    annotate(e, vec![score(3, None, "q", "human", 7.0)]);
    annotate(e, vec![delete(4, None, "q", "human")]);
    annotate(e, vec![delete(5, None, "q", "human")]);
    check(e, "in the buffer");
    e.flush().unwrap();
    check(e, "in parts");

    // Late spans put traces 3, 6, 7 and 8 into a second window.
    span(e, 3, 9, 5_100);
    span(e, 6, 9, 6_100);
    span(e, 7, 9, 7_100);
    span(e, 8, 9, 9_100);
    check(e, "late spans in the buffer");
    annotate(
        e,
        vec![
            score(3, None, "q", "human", 8.0),
            delete(7, None, "q", "human"),
            at(score(8, None, "q", "human", 2.0), -1_000_000_000_000_000),
            at(delete(6, None, "q", "human"), 1_000_000_000_000_000),
            score(2, Some(1), "q", "auto", 5.0),
        ],
    );
    check(e, "parts and buffer");
    e.flush().unwrap();
    check(e, "parts of several windows");

    annotate(
        e,
        vec![
            score(2, None, "q", "human", 4.0),
            score(3, None, "q", "human", 9.0),
        ],
    );
    check(e, "records of one identity in parts and buffer");
    e.flush().unwrap();
    check(e, "several parts in one window");
    annotate(e, vec![score(5, None, "q", "human", 6.0)]);
    annotate(e, vec![delete(8, None, "q", "human")]);
    annotate(e, vec![score(8, None, "q", "human", 12.0)]);
    check(e, "a delete and a re-creation in the buffer");
}

fn check_all(e: &Engine, what: &str) {
    assert_agrees(&e.snapshot(), &TRACES, what);
}

#[test]
fn agrees_with_the_product_through_every_state() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    scenario(&e, &check_all);
    let snap = e.snapshot();
    assert!(
        e.stats().annotation_parts >= 4,
        "records must be in several parts"
    );
    // The history's outcome, stated outright.
    let got = brief(&scanned(&snap));
    let find = |t: u128| -> Vec<_> {
        scanned(&snap)
            .into_iter()
            .filter(|a| a.trace_id == tid(t))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        brief(&find(3)),
        [(None, "q".into(), "human".into(), Some(9.0))]
    );
    assert!(find(4).is_empty(), "a deleted annotation is not returned");
    assert_eq!(find(5).len(), 1, "a delete of nothing hides nothing later");
    assert!(find(7).is_empty());
    assert!(find(6).iter().all(|a| a.name != "q" || a.span_id.is_some()));
    assert_eq!(find(8)[0].value, Some(12.0));
    assert!(got.len() >= 8);
    e.shutdown().unwrap();
}

#[test]
fn agrees_after_merges() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(compact_opts(dir.path()));
    scenario(&e, &check_all);
    let before = e.stats().annotation_parts;
    compact_fully(&e);
    assert!(e.stats().annotation_parts < before, "nothing was merged");
    check_all(&e, "after a merge");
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
                // A newer record of an identity that is in the frozen buffer
                // and one of an identity that is in a part.
                annotate(&e, vec![score(1, None, "q", "human", 99.0)]);
                annotate(&e, vec![delete(2, None, "q", "human")]);
            }
            s.lock().unwrap().push((stage, e.snapshot()));
        }
        Ok(())
    }));
    let e = open(o);
    for t in [1u128, 2] {
        span(&e, t, 1, 100 + t as i64);
    }
    annotate(&e, vec![score(2, None, "q", "human", 1.0)]);
    e.flush().unwrap();
    annotate(
        &e,
        vec![
            score(1, None, "q", "human", 5.0),
            score(2, None, "q", "human", 6.0),
        ],
    );
    *engine.lock().unwrap() = Some(e.clone());
    e.flush().unwrap();
    *engine.lock().unwrap() = None;

    let seen = seen.lock().unwrap();
    let frozen: Vec<&Snapshot> = seen
        .iter()
        .filter(|(s, _)| *s == Stage::FlushFrozen)
        .map(|(_, s)| s)
        .collect();
    assert!(!frozen.is_empty());
    for (stage, snap) in seen.iter() {
        assert_agrees(snap, &[1, 2], &format!("{stage:?}"));
    }
    // With a frozen buffer and an active one the winner is the newest.
    let got = scanned(frozen[0]);
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].value, Some(99.0));
    assert_agrees(&e.snapshot(), &[1, 2], "after the flush");
    e.shutdown().unwrap();
}

/// Retention removes the windows that expired, with their annotation parts:
/// what is left is what the product shows.
#[test]
fn agrees_after_retention_removed_some_windows() {
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(0));
    let mut o = compact_opts(dir.path());
    o.retention = Some(Duration::from_nanos(10_000));
    let n = now.clone();
    o.clock = Some(Arc::new(move || n.load(Ordering::SeqCst)));
    let e = open(o);
    scenario(&e, &check_all);
    e.flush().unwrap();
    let before = scanned(&e.snapshot());
    // The first window (0..1000) expired; the later windows did not.
    now.store(12_000, Ordering::SeqCst);
    e.run_maintenance().unwrap();
    assert!(e.stats().retention_parts_removed > 0);
    check_all(&e, "after retention");
    let after = scanned(&e.snapshot());
    assert!(!after.is_empty() && after.len() < before.len());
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
    let want = scanned(&snap);
    assert!(!want.is_empty());
    e.flush().unwrap();
    assert_eq!(scanned(&snap), want, "after the flush");
    compact_fully(&e);
    assert_eq!(scanned(&snap), want, "after the merge");
    now.store(1_000_000, Ordering::SeqCst);
    e.run_maintenance().unwrap();
    assert_eq!(scanned(&snap), want, "after retention");
    assert!(scanned(&e.snapshot()).is_empty());
    e.shutdown().unwrap();
}

/// The newer record wins whatever its `time_ns`, also when it sits in a part
/// of a later window whose time bounds are far from the older record's.
#[test]
fn a_newer_record_wins_whatever_its_time_and_part() {
    const EARLY: i64 = -1_000_000_000_000_000;
    const LATE: i64 = 1_000_000_000_000_000;
    for (name, time) in [("earlier", EARLY), ("later", LATE)] {
        for flush_between in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let e = open(opts(dir.path()));
            for t in [1u128, 2, 3] {
                span(&e, t, 1, 100 + t as i64);
            }
            annotate(
                &e,
                vec![
                    at(score(1, None, "q", "h", 1.0), 100),
                    at(score(2, None, "q", "h", 1.0), 100),
                    at(score(3, None, "q", "h", 1.0), 100),
                ],
            );
            e.flush().unwrap();
            for t in [1u128, 2, 3] {
                span(&e, t, 9, 5_000 + t as i64);
            }
            // An update, a delete, and a delete followed by a re-creation,
            // all newer than the first record and far from its time.
            annotate(&e, vec![at(score(1, None, "q", "h", 2.0), time)]);
            annotate(&e, vec![at(delete(2, None, "q", "h"), time)]);
            annotate(&e, vec![at(delete(3, None, "q", "h"), time)]);
            annotate(&e, vec![at(score(3, None, "q", "h", 3.0), time)]);
            if flush_between {
                e.flush().unwrap();
                assert!(e.stats().annotation_parts >= 2);
            }
            let snap = e.snapshot();
            let got = scanned(&snap);
            let what = format!("{name} time, flushed: {flush_between}");
            assert_eq!(
                brief(&got),
                [
                    (None, "q".into(), "h".into(), Some(2.0)),
                    (None, "q".into(), "h".into(), Some(3.0)),
                ],
                "{what}"
            );
            assert_eq!(got[0].time_ns, time, "{what}");
            assert_agrees(&snap, &[1, 2, 3], &what);
            e.shutdown().unwrap();
        }
    }
}

#[test]
fn names_types_and_nullability_follow_the_request() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    scenario(&e, &|_, _| {});
    let snap = e.snapshot();
    let want = scanned(&snap);
    assert!(!want.is_empty());
    let schema = annotation_schema();
    let all: Vec<&str> = schema
        .fields()
        .iter()
        .rev()
        .map(|f| f.name().as_str())
        .collect();
    let asks: Vec<Vec<&str>> = vec![
        all,
        vec![col::LABEL],
        vec![col::ARRIVAL, col::SPAN_ID, col::NAME],
        vec![
            col::COMMENT,
            col::VALUE,
            col::TIME_NS,
            col::TRACE_ID,
            col::SOURCE,
        ],
        schema.fields().iter().map(|f| f.name().as_str()).collect(),
    ];
    for ask in asks {
        let mut rows = 0;
        for b in collect(&snap, &ask) {
            let names: Vec<String> = b
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
            assert_eq!(names, ask);
            for (i, name) in ask.iter().enumerate() {
                let f = schema.field_with_name(name).unwrap();
                assert_eq!(b.column(i).data_type(), f.data_type(), "{name}");
                assert_eq!(b.schema().field(i).is_nullable(), f.is_nullable(), "{name}");
                if !f.is_nullable() {
                    assert_eq!(b.column(i).null_count(), 0, "{name}");
                }
            }
            rows += b.num_rows();
        }
        assert_eq!(rows, want.len(), "{ask:?}");
    }
    // The values are the right ones, in the order asked.
    let mut got = Vec::new();
    for b in collect(&snap, &[col::ARRIVAL, col::NAME, col::VALUE]) {
        let (a, n, v) = (
            b.column(0).as_primitive::<UInt64Type>(),
            b.column(1).as_string::<i32>(),
            b.column(2).as_primitive::<Float64Type>(),
        );
        for i in 0..b.num_rows() {
            got.push((
                a.value(i),
                n.value(i).to_owned(),
                v.is_valid(i).then(|| v.value(i)),
            ));
        }
    }
    let want: Vec<_> = want
        .iter()
        .map(|a| (a.arrival, a.name.clone(), a.value))
        .collect();
    assert_eq!(got, want);
    // A label-only annotation has null value, a trace-level one null span.
    let shown = scanned(&snap);
    assert!(shown.iter().any(|a| a.value.is_none() && a.label.is_some()));
    assert!(shown.iter().any(|a| a.span_id.is_none()));
    assert!(shown.iter().any(|a| a.span_id.is_some()));
    assert!(shown.iter().any(|a| a.comment.is_some()));
    e.shutdown().unwrap();
}

#[test]
fn an_empty_projection_has_no_columns_and_all_the_rows() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    scenario(&e, &|_, _| {});
    let want = scanned(&e.snapshot()).len();
    let batches = collect(&e.snapshot(), &[]);
    assert!(batches.iter().all(|b| b.num_columns() == 0));
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), want);
    e.shutdown().unwrap();
}

#[test]
fn unknown_and_repeated_names_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    for ask in [
        vec!["nope"],
        vec![col::NAME, "nope"],
        vec![col::NAME, col::SOURCE, col::NAME],
        vec![""],
        vec!["delete"],
    ] {
        match e.snapshot().scan_annotations(&ask, limits()) {
            Err(Error::InvalidArgument(_)) => {}
            Err(other) => panic!("{ask:?}: {other}"),
            Ok(_) => panic!("{ask:?} was accepted"),
        }
    }
    e.shutdown().unwrap();
}

#[test]
fn an_engine_without_annotations_gives_no_batch() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    assert!(collect(&e.snapshot(), &[col::NAME]).is_empty());
    span(&e, 1, 1, 10);
    e.flush().unwrap();
    assert!(collect(&e.snapshot(), &[col::NAME]).is_empty());
    e.shutdown().unwrap();
}

#[test]
fn the_iterator_is_send_and_static() {
    fn assert_send_static<T: Send + 'static>(_: &T) {}
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    scenario(&e, &|_, _| {});
    let want = scanned(&e.snapshot()).len();
    let it = e
        .snapshot()
        .scan_annotations(&[col::NAME], limits())
        .unwrap();
    assert_send_static(&it);
    // It owns the snapshot: it runs on another thread after the engine is
    // gone from this one, and a flush and a merge cannot take its parts away.
    e.flush().unwrap();
    e.shutdown().unwrap();
    drop(e);
    let n = std::thread::spawn(move || it.map(|b| b.unwrap().num_rows()).sum::<usize>())
        .join()
        .unwrap();
    assert_eq!(n, want);
}

/// Many traces, one annotation each, in small batches.
fn many(dir: &std::path::Path, max_rows: usize, flushed: bool) -> Engine {
    let mut o = opts(dir);
    o.batch_limits = BatchLimits {
        max_rows,
        max_bytes: BatchLimits::DEFAULT.max_bytes,
    };
    let e = open(o);
    let spans: Vec<TSpan> = (1..=200u128)
        .map(|t| TSpan::new(t, 1, 100 + t as i64))
        .collect();
    ingest(&e, &spans).unwrap();
    let items: Vec<Annotation> = (1..=200u128)
        .map(|t| score(t, None, "q", "h", t as f64))
        .collect();
    annotate(&e, items);
    if flushed {
        e.flush().unwrap();
    }
    e
}

#[test]
fn a_stop_before_the_first_batch_ends_the_scan() {
    let dir = tempfile::tempdir().unwrap();
    let e = many(dir.path(), 10, true);
    let l = limits();
    let stop = l.stop.clone();
    let mut it = e.snapshot().scan_annotations(&[col::NAME], l).unwrap();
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
        let mut it = e.snapshot().scan_annotations(&[col::NAME], l).unwrap();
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

/// A stop is seen in the middle of a long run of deletes, where no batch is
/// made and so no check before a batch comes up.
#[test]
fn a_stop_is_seen_while_skipping_deletes() {
    for flushed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        span(&e, 1, 1, 100);
        for k in 0..100 {
            let items: Vec<Annotation> = (0..1_000)
                .map(|i| delete(1, None, &format!("n{k}-{i}"), "h"))
                .collect();
            annotate(&e, items);
        }
        if flushed {
            e.flush().unwrap();
        }
        let l = limits();
        let stop = l.stop.clone();
        let it = e.snapshot().scan_annotations(&[], l).unwrap();
        let stopper = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(1));
            stop.store(true, Ordering::SeqCst);
        });
        let results: Vec<_> = it.collect();
        stopper.join().unwrap();
        assert!(
            matches!(results.as_slice(), [Err(Error::Unavailable(_))]),
            "flushed: {flushed}, {} results",
            results.len()
        );
        e.shutdown().unwrap();
    }
}

#[test]
fn state_over_the_limit_is_an_error_not_growth() {
    let dir = tempfile::tempdir().unwrap();
    let e = many(dir.path(), 10, true);
    // One part flushed, and 50 more annotations in the buffer.
    let items: Vec<Annotation> = (1..=50u128)
        .map(|t| score(t, None, "q2", "h", t as f64))
        .collect();
    annotate(&e, items);
    let stats = e.stats();
    assert_eq!(
        (stats.annotation_parts, stats.annotations_buffered),
        (1, 50)
    );
    let run = |state_bytes: usize| -> Vec<Result<RecordBatch, Error>> {
        e.snapshot()
            .scan_annotations(
                &[col::NAME],
                ScanLimits {
                    stop: Arc::new(AtomicBool::new(false)),
                    state_bytes,
                },
            )
            .unwrap()
            .collect()
    };
    // The state is one block of the part and 8 bytes per buffered annotation.
    let needed = 128 * 1024 + 50 * 8;
    let ok = run(needed);
    assert!(ok.iter().all(Result::is_ok) && !ok.is_empty());
    for over in [0, 50 * 8, 128 * 1024, needed - 1] {
        let results = run(over);
        assert!(
            matches!(results.last(), Some(Err(Error::InvalidArgument(_)))),
            "{over}"
        );
        // After the error the iterator ends, and nothing came before it.
        assert_eq!(results.len(), 1, "{over}");
    }
    e.shutdown().unwrap();
}

#[test]
fn batches_stay_within_the_row_and_byte_limits() {
    let dir = tempfile::tempdir().unwrap();
    let e = many(dir.path(), 16, true);
    let batches = collect(&e.snapshot(), &[col::NAME]);
    assert!(batches.iter().all(|b| b.num_rows() <= 16));
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 200);
    assert_eq!(batches.len(), 13);

    // Large comments: a byte bound smaller than two of them.
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.batch_limits = BatchLimits {
        max_rows: 1_000,
        max_bytes: 5_000,
    };
    let e = open(o);
    let spans: Vec<TSpan> = (1..=20u128).map(|t| TSpan::new(t, 1, 100)).collect();
    ingest(&e, &spans).unwrap();
    let items: Vec<Annotation> = (1..=20u128)
        .map(|t| Annotation {
            comment: Some("c".repeat(2_000)),
            ..score(t, None, "q", "h", 1.0)
        })
        .collect();
    annotate(&e, items);
    for flushed in [false, true] {
        if flushed {
            e.flush().unwrap();
        }
        let batches = collect(&e.snapshot(), &[col::COMMENT]);
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 20);
        for b in &batches {
            assert!(b.num_rows() <= 2, "{} rows", b.num_rows());
        }
        assert!(batches.len() >= 10);
    }
    e.shutdown().unwrap();
}

/// The model: per identity the newest record, in call order.
type Identity = (u128, Option<u64>, String, String);
type Facts = (Option<f64>, Option<String>, i64);
type Row = (Identity, Facts);

#[derive(Default)]
struct Model {
    shown: BTreeMap<Identity, Option<Facts>>,
}

impl Model {
    fn put(&mut self, a: &Annotation) {
        let id = (
            u128::from_be_bytes(a.trace_id.0),
            a.span_id.map(|s| u64::from_be_bytes(s.0)),
            a.name.clone(),
            a.source.clone(),
        );
        self.shown.insert(
            id,
            (!a.delete).then(|| (a.value, a.label.clone(), a.time_ns)),
        );
    }

    fn rows(&self) -> Vec<Row> {
        self.shown
            .iter()
            .filter_map(|(k, v)| v.clone().map(|v| (k.clone(), v)))
            .collect()
    }
}

fn model_rows(snap: &Snapshot) -> Vec<Row> {
    scanned(snap)
        .into_iter()
        .map(|a| {
            (
                (
                    u128::from_be_bytes(a.trace_id.0),
                    a.span_id.map(|s| u64::from_be_bytes(s.0)),
                    a.name,
                    a.source,
                ),
                (a.value, a.label, a.time_ns),
            )
        })
        .collect()
}

#[test]
fn random_operations_agree_with_the_model_and_the_product() {
    for seed in [1u64, 2, 3] {
        let mut rng = StdRng::seed_from_u64(seed);
        let dir = tempfile::tempdir().unwrap();
        let mut o = compact_opts(dir.path());
        o.batch_limits = BatchLimits {
            max_rows: 1 + rng.random_range(0..40),
            max_bytes: BatchLimits::DEFAULT.max_bytes,
        };
        let e = open(o);
        let mut model = Model::default();
        let mut traces: Vec<u128> = Vec::new();
        let mut old: Vec<(Snapshot, Vec<_>)> = Vec::new();
        for step in 0..150 {
            match rng.random_range(0..12) {
                0..=1 => {
                    // A new trace, or a late span of an old one in another
                    // window.
                    let t = if traces.is_empty() || rng.random_range(0..3) == 0 {
                        let t = traces.len() as u128 + 1;
                        traces.push(t);
                        t
                    } else {
                        traces[rng.random_range(0..traces.len())]
                    };
                    let start = rng.random_range(0..12) * 1_000 + rng.random_range(0..900);
                    ingest(&e, &[TSpan::new(t, rng.random_range(1..4), start)]).unwrap();
                }
                2..=6 if !traces.is_empty() => {
                    let mut items: Vec<Annotation> = Vec::new();
                    for _ in 0..rng.random_range(1..8) {
                        let t = traces[rng.random_range(0..traces.len())];
                        let span = [None, Some(1), Some(2)][rng.random_range(0..3)];
                        let name = ["a", "b"][rng.random_range(0..2)];
                        let source = ["", "x"][rng.random_range(0..2)];
                        let time = match rng.random_range(0..6) {
                            0 => -1_000_000_000_000_000,
                            1 => 1_000_000_000_000_000,
                            _ => rng.random_range(0..20_000),
                        };
                        let item = match rng.random_range(0..4) {
                            0 => delete(t, span, name, source),
                            1 => with_label(
                                Annotation {
                                    value: None,
                                    ..score(t, span, name, source, 0.0)
                                },
                                "lab",
                            ),
                            _ => score(t, span, name, source, rng.random_range(0..100) as f64),
                        };
                        let item = at(item, time);
                        // One request never repeats an identity.
                        if !items.iter().any(|i| i.identity_cmp(&item).is_eq()) {
                            items.push(item);
                        }
                    }
                    annotate(&e, items.clone());
                    for i in &items {
                        model.put(i);
                    }
                }
                7 => e.flush().unwrap(),
                8 => {
                    e.run_maintenance().unwrap();
                }
                9 => old.push((e.snapshot(), model.rows())),
                _ => {
                    let snap = e.snapshot();
                    assert_eq!(
                        model_rows(&snap),
                        model.rows(),
                        "seed {seed} step {step}: the model"
                    );
                    assert_agrees(&snap, &traces, &format!("seed {seed} step {step}"));
                }
            }
        }
        let snap = e.snapshot();
        assert_eq!(model_rows(&snap), model.rows(), "seed {seed} at the end");
        assert_agrees(&snap, &traces, &format!("seed {seed} at the end"));
        compact_fully(&e);
        assert_eq!(
            model_rows(&e.snapshot()),
            model.rows(),
            "seed {seed} after merges"
        );
        assert_agrees(&e.snapshot(), &traces, &format!("seed {seed} after merges"));
        for (snap, rows) in &old {
            assert_eq!(&model_rows(snap), rows, "seed {seed}, an old snapshot");
        }
        e.shutdown().unwrap();
    }
}

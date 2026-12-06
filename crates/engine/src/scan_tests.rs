//! Tests of scans that need the engine's internals: which piece blocks a scan
//! of logs reads, which windows and parts a scan of metric points reads, and
//! what a scan of spans reads for the copies of a span.

// The other in-crate tests include the same support file.
#[allow(clippy::duplicate_mod)]
#[path = "../tests/common/mod.rs"]
mod common;

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use common::*;
use nwdb_core::{METRIC_WINDOW_NS, col, log_schema, points_schema, span_schema};

use crate::scan::SpanScanStats;
use crate::{Engine, ScanLimits, Snapshot};

fn blocks_loaded(snap: &Snapshot) -> u64 {
    snap.vis
        .log_parts
        .iter()
        .map(|p| p.reader.payload_blocks_loaded())
        .sum()
}

fn drain(snap: &Snapshot, cols: &[&str]) -> usize {
    let limits = ScanLimits {
        stop: Arc::new(AtomicBool::new(false)),
        state_bytes: 1 << 20,
    };
    snap.clone()
        .scan_logs(i64::MIN, i64::MAX, cols, limits)
        .unwrap()
        .map(|b| b.unwrap().num_rows())
        .sum()
}

/// A scan reads a piece block only for `body` or `attrs`.
#[test]
fn a_log_scan_reads_no_piece_unless_body_or_attrs_is_asked_for() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    for part in 0..3i64 {
        let rows: Vec<TLog> = (0..50)
            .map(|i| {
                let mut r = TLog::new(part * 1_000 + i);
                r.body = format!("part {part} row {i} {}", "z".repeat(200)).into_bytes();
                r
            })
            .collect();
        ingest_logs(&e, &rows, 0).unwrap();
        e.flush().unwrap();
    }
    ingest_logs(&e, &[TLog::new(9_000)], 0).unwrap();
    let snap = e.snapshot();
    assert_eq!(snap.vis.log_parts.len(), 3);

    let schema = log_schema();
    let others: Vec<&str> = schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .filter(|n| *n != col::BODY && *n != col::ATTRS)
        .collect();
    assert_eq!(drain(&snap, &others), 151);
    assert_eq!(drain(&snap, &[]), 151);
    assert_eq!(drain(&snap, &[col::TIME_NS]), 151);
    assert_eq!(blocks_loaded(&snap), 0, "a piece was read");

    assert_eq!(drain(&snap, &[col::BODY]), 151);
    assert!(blocks_loaded(&snap) > 0, "body was not rebuilt from pieces");
    e.shutdown().unwrap();
}

/// The point rows read from each metric part, by part.
fn point_rows_read(snap: &Snapshot) -> Vec<(i64, u64)> {
    snap.vis
        .metric_parts
        .iter()
        .map(|p| (p.meta.window_start_ns, p.reader.reads().point_rows_read))
        .collect()
}

fn scan_points(snap: &Snapshot, from: i64, to: i64) -> usize {
    let limits = ScanLimits {
        stop: Arc::new(AtomicBool::new(false)),
        state_bytes: 1 << 20,
    };
    snap.clone()
        .scan_metric_points(from, to, &[col::TIME_NS], limits)
        .unwrap()
        .map(|b| b.unwrap().num_rows())
        .sum()
}

/// A window the range cannot meet is not read, and neither is a part whose
/// stream times the range cannot meet, in a window that is read.
#[test]
fn a_metric_scan_reads_no_window_and_no_part_the_range_cannot_meet() {
    let w = METRIC_WINDOW_NS;
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    for win in 0..6i64 {
        let rows: Vec<TMetric> = (0..20)
            .map(|i| TMetric::gauge("g", &format!("s{}", i % 4), win * w + 100 + i, i))
            .collect();
        ingest_metrics(&e, &rows, 0).unwrap();
        e.flush().unwrap();
    }
    // A second part of window 2, later in the window.
    let late: Vec<TMetric> = (0..7)
        .map(|i| TMetric::gauge("g", "s9", 2 * w + w / 2 + i, i))
        .collect();
    ingest_metrics(&e, &late, 0).unwrap();
    e.flush().unwrap();
    let snap = e.snapshot();
    assert_eq!(snap.vis.metric_parts.len(), 7);

    // Window 2 only: its early part and its late part.
    let n = scan_points(&snap, 2 * w, 3 * w - 1);
    assert_eq!(n, 27);
    for (start, read) in point_rows_read(&snap) {
        let want = if start == 2 * w { 27 } else { 0 };
        assert!(read <= want, "window at {start}: {read} rows read");
    }
    assert_eq!(point_rows_read(&snap).iter().map(|r| r.1).sum::<u64>(), 27);

    // The late part's times only: the early part of the same window is
    // left out, and the later windows stay unread.
    let before = point_rows_read(&snap);
    let n = scan_points(&snap, 2 * w + w / 2, 2 * w + w / 2 + 3);
    assert_eq!(n, 4);
    let read: u64 = point_rows_read(&snap)
        .iter()
        .zip(&before)
        .map(|(a, b)| a.1 - b.1)
        .sum();
    // The chunk of the one series of the late part, not the early part.
    assert_eq!(read, 7, "the early part of the window was read");

    // A range between two windows' points that meets a window but no part.
    let before = point_rows_read(&snap);
    assert_eq!(scan_points(&snap, 3 * w + 1_000, 3 * w + 2_000), 0);
    assert_eq!(point_rows_read(&snap), before, "a part was read");
    e.shutdown().unwrap();
}

/// What a point read from a part holds is the schema's columns, in order.
#[test]
fn the_point_projection_of_a_part_read_is_the_points_schema() {
    let schema = points_schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(crate::metric_read::Proj::All.columns(), names.as_slice());
}

/// A stop that arrives while one call of `next` is walking points before the
/// range, none of which makes a batch, ends that call at once, not at the end
/// of the walk. The stop is set once the walk has begun to read the part; a
/// call that finished before the stop was set is tried again.
#[test]
fn a_stop_ends_a_walk_that_produces_no_batch() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let rows: Vec<TMetric> = (1..=50_000)
        .map(|i| TMetric::gauge("g", "a", i, i))
        .collect();
    ingest_metrics(&e, &rows, 0).unwrap();
    e.flush().unwrap();
    let snap = e.snapshot();
    for _ in 0..8 {
        let stop = Arc::new(AtomicBool::new(false));
        let limits = ScanLimits {
            stop: stop.clone(),
            state_bytes: 1 << 20,
        };
        let read = |s: &Snapshot| point_rows_read(s).iter().map(|r| r.1).sum::<u64>();
        let before = read(&snap);
        let mut it = snap
            .clone()
            .scan_metric_points(50_000, 50_000, &[], limits)
            .unwrap();
        let watch = snap.clone();
        let watcher = std::thread::spawn(move || {
            let begun = std::time::Instant::now();
            while read(&watch) == before && begun.elapsed().as_secs() < 20 {
                std::thread::yield_now();
            }
            stop.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        let first = it.next();
        watcher.join().unwrap();
        // The call ended before the walk had read the whole part.
        if matches!(first, Some(Err(nwdb_core::Error::Unavailable(_))))
            && read(&snap) - before < 50_000
        {
            e.shutdown().unwrap();
            return;
        }
    }
    panic!("a stop set during a walk was not seen by the call that was walking");
}

fn span_blocks(snap: &Snapshot) -> u64 {
    snap.vis
        .parts
        .iter()
        .map(|p| p.reader.payload_blocks_loaded())
        .sum()
}

fn roomy() -> ScanLimits {
    ScanLimits {
        stop: Arc::new(AtomicBool::new(false)),
        state_bytes: 1 << 24,
    }
}

/// Runs a scan of spans to its end and returns what it did.
fn run_scan(
    snap: &Snapshot,
    from: i64,
    to: i64,
    cols: &[&str],
    limits: ScanLimits,
) -> SpanScanStats {
    let mut it = snap.clone().span_scan(from, to, cols, limits).unwrap();
    for b in it.by_ref() {
        b.unwrap();
    }
    it.stats()
}

/// A span with text long enough to be stored in pieces.
fn tspan(trace: u128, id: u64, start: i64) -> TSpan {
    let mut s = TSpan::new(trace, id, start);
    s.attrs = format!("span {trace} {id} {}", "z".repeat(300)).into_bytes();
    s
}

/// A scan reads a piece block only for `attrs`, `events` or `links`, also when
/// it reads the columns that tell copies apart, for split traces and copies.
#[test]
fn a_span_scan_reads_no_piece_unless_attrs_events_or_links_is_asked_for() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    for part in 0..3i64 {
        let spans: Vec<TSpan> = (0..40)
            .map(|i| {
                tspan(
                    (i % 4) as u128 + 1,
                    (part * 100 + i) as u64 + 10,
                    part * 1_000 + i,
                )
            })
            // A copy of one span, in every part.
            .chain([tspan(1, 1, part * 1_000 + 500)])
            .collect();
        ingest(&e, &spans).unwrap();
        e.flush().unwrap();
    }
    // A part with no split trace, whose rows need no de-duplicating.
    let alone: Vec<TSpan> = (50..60).map(|t| tspan(t, 1, 6_000 + t as i64)).collect();
    ingest(&e, &alone).unwrap();
    e.flush().unwrap();
    ingest(&e, &[tspan(1, 1, 7_000), tspan(9, 9, 7_001)]).unwrap();
    let snap = e.snapshot();
    assert_eq!(snap.vis.parts.len(), 4);
    assert!(!snap.split_traces().is_empty());

    let schema = span_schema();
    let others: Vec<&str> = schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .filter(|n| ![col::ATTRS, col::EVENTS, col::LINKS].contains(n))
        .collect();
    // 120 distinct spans, the copy of one of them, ten alone, and the new one.
    let kept = 3 * 40 + 1 + 10 + 1;
    let rows = |cols: &[&str]| -> usize {
        snap.clone()
            .scan_spans(i64::MIN, i64::MAX, cols, roomy())
            .unwrap()
            .map(|b| b.unwrap().num_rows())
            .sum()
    };
    assert_eq!(rows(&others), kept);
    assert_eq!(rows(&[]), kept);
    assert_eq!(rows(&[col::NAME]), kept);
    assert_eq!(rows(&[col::RESOURCE, col::SCOPE, col::SERVICE_NAME]), kept);
    assert_eq!(span_blocks(&snap), 0, "a piece was read");

    assert_eq!(rows(&[col::EVENTS, col::LINKS]), kept);
    assert_eq!(rows(&[col::ATTRS]), kept);
    assert!(span_blocks(&snap) > 0, "attrs was not rebuilt from pieces");
    e.shutdown().unwrap();
}

/// Six parts, one window each, one trace each, and a trace in the first and
/// the last part.
fn six_parts(dir: &std::path::Path) -> Engine {
    let e = open(opts(dir));
    for w in 0..6i64 {
        let mut spans = vec![
            tspan(w as u128, 1, w * 1_000 + 10),
            tspan(w as u128, 2, w * 1_000 + 20),
        ];
        if w == 0 {
            spans.push(tspan(99, 1, 10));
        }
        if w == 5 {
            spans.push(tspan(99, 2, 5_010));
        }
        ingest(&e, &spans).unwrap();
        e.flush().unwrap();
    }
    e
}

/// Parts out of the range are not read, and what is read for the copies of a
/// span is read only when a span of a split trace is in the range, from every
/// part that holds the trace.
#[test]
fn parts_out_of_the_range_are_read_only_for_the_copies_of_a_split_trace() {
    let dir = tempfile::tempdir().unwrap();
    let e = six_parts(dir.path());
    let snap = e.snapshot();
    assert_eq!(snap.split_traces().len(), 1);
    let ask = [col::NAME];

    // The first part holds a span of the split trace: both holders are read
    // for it, the last part too, which is out of the range.
    let s = run_scan(&snap, 0, 100, &ask, roomy());
    assert_eq!((s.parts_read, s.parts_out_of_range), (1, 5));
    assert_eq!(s.rows_read, 3);
    assert_eq!(s.rival_reads, 2);

    // The third part holds no split trace: nothing is read for rivals.
    let s = run_scan(&snap, 2_000, 3_000, &ask, roomy());
    assert_eq!((s.parts_read, s.parts_out_of_range), (1, 5));
    assert_eq!(s.rows_read, 2);
    assert_eq!(s.rival_reads, 0);

    // A range that holds the last part's span of the split trace.
    let s = run_scan(&snap, 5_000, 5_100, &ask, roomy());
    assert_eq!((s.parts_read, s.parts_out_of_range), (1, 5));
    assert_eq!(s.rival_reads, 2);

    // Everything: each holder is read once for the trace, not once per row.
    let s = run_scan(&snap, i64::MIN, i64::MAX, &ask, roomy());
    assert_eq!((s.parts_read, s.parts_out_of_range), (6, 0));
    assert_eq!(s.rival_reads, 2);
    // A range with nothing in it reads nothing.
    let s = run_scan(&snap, 100_000, 200_000, &ask, roomy());
    assert_eq!((s.parts_read, s.rows_read, s.rival_reads), (0, 0, 0));
    e.shutdown().unwrap();
}

/// Row groups whose `start_ns` statistics are outside the range are skipped.
#[test]
fn row_groups_outside_the_range_are_not_read() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    // One window, so that one part holds all the row groups.
    o.window_ns = 1 << 40;
    let e = open(o);
    let spans: Vec<TSpan> = (0..40_000i64)
        .map(|i| TSpan::new(i as u128, 1, i).root())
        .collect();
    ingest(&e, &spans).unwrap();
    e.flush().unwrap();
    let snap = e.snapshot();
    let groups = snap.vis.parts[0].reader.row_group_count();
    assert!(groups > 1, "setup: {groups} row groups");
    let all = run_scan(&snap, i64::MIN, i64::MAX, &[], roomy());
    assert_eq!(
        (all.row_groups_read as usize, all.row_groups_skipped),
        (groups, 0)
    );
    let some = run_scan(&snap, 39_000, 39_999, &[], roomy());
    assert!(some.row_groups_skipped > 0, "{some:?}");
    assert!(some.rows_read < 40_000);
    e.shutdown().unwrap();
}

/// A buffered span is looked up in the parts only when a part holds its trace.
#[test]
fn a_buffered_span_is_looked_up_only_in_the_parts_that_hold_its_trace() {
    let dir = tempfile::tempdir().unwrap();
    let e = six_parts(dir.path());
    let fresh: Vec<TSpan> = (500..550).map(|t| tspan(t, 1, 8_000)).collect();
    ingest(&e, &fresh).unwrap();
    let s = run_scan(&e.snapshot(), 8_000, 8_000, &[col::NAME], roomy());
    assert_eq!((s.buffered_rows, s.rival_reads), (50, 0));
    // A span of trace 3, held by one part, and of the split trace 99, held
    // by two.
    ingest(&e, &[tspan(3, 5, 8_000), tspan(99, 7, 8_000)]).unwrap();
    let s = run_scan(&e.snapshot(), 8_000, 8_000, &[col::NAME], roomy());
    assert_eq!((s.buffered_rows, s.rival_reads), (52, 1 + 2));
    e.shutdown().unwrap();
}

/// With the least state that works, the winner cache is emptied for each new
/// trace, so the split traces are read again; with room they are read once.
#[test]
fn a_full_winner_cache_is_emptied_and_the_trace_read_again() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    for part in 0..3i64 {
        let spans: Vec<TSpan> = (0..20u128)
            .flat_map(|t| (0..3u64).map(move |i| (t, part as u64 * 3 + i + 1)))
            .map(|(t, id)| tspan(t, id, part * 1_000 + t as i64))
            .collect();
        ingest(&e, &spans).unwrap();
        e.flush().unwrap();
    }
    let snap = e.snapshot();
    assert_eq!(snap.split_traces().len(), 20);
    let ask = [col::NAME];
    let with_room = run_scan(&snap, i64::MIN, i64::MAX, &ask, roomy());
    assert_eq!(with_room.rival_reads, 20 * 3);
    let least = (0..1 << 16)
        .find(|&bytes| {
            let l = ScanLimits {
                stop: Arc::new(AtomicBool::new(false)),
                state_bytes: bytes,
            };
            snap.clone()
                .span_scan(i64::MIN, i64::MAX, &ask, l)
                .is_ok_and(|mut it| it.all(|b| b.is_ok()))
        })
        .unwrap();
    let tight = ScanLimits {
        stop: Arc::new(AtomicBool::new(false)),
        state_bytes: least,
    };
    let s = run_scan(&snap, i64::MIN, i64::MAX, &ask, tight);
    assert!(s.rival_reads > with_room.rival_reads, "{s:?}");
    e.shutdown().unwrap();
}

/// A split trace that does not fit the limit is refused before any of its
/// holders is read.
#[test]
fn a_split_trace_that_does_not_fit_is_refused_before_it_is_read() {
    let dir = tempfile::tempdir().unwrap();
    let e = six_parts(dir.path());
    let snap = e.snapshot();
    // The six parts and the row group of the first fit; the split trace does
    // not (two rows in two holders).
    let l = ScanLimits {
        stop: Arc::new(AtomicBool::new(false)),
        state_bytes: 6 * 16 + 8 + 8,
    };
    let mut it = snap
        .clone()
        .span_scan(i64::MIN, i64::MAX, &[col::NAME], l)
        .unwrap();
    let results: Vec<_> = it.by_ref().collect();
    assert!(matches!(
        results.last(),
        Some(Err(nwdb_core::Error::InvalidArgument(_)))
    ));
    assert_eq!(it.stats().rival_reads, 0, "the trace was read first");
    e.shutdown().unwrap();
}

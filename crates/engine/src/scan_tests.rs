//! Tests of scans that need the engine's internals: which piece blocks a scan
//! of logs reads and which windows and parts a scan of metric points reads.

// The other in-crate tests include the same support file.
#[allow(clippy::duplicate_mod)]
#[path = "../tests/common/mod.rs"]
mod common;

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use common::*;
use nwdb_core::{METRIC_WINDOW_NS, col, log_schema, points_schema};

use crate::{ScanLimits, Snapshot};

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

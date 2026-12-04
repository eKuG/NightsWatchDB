//! How many files the open parts of each kind hold, and how long start-up
//! takes with many parts. The count is of every file the process has open, so
//! this file holds one test: a second test in the same process would open and
//! close files of its own while this one counts.

mod common;

use std::time::{Duration, Instant};

use common::*;
use nwdb_core::{DEFAULT_WINDOW_NS, METRIC_WINDOW_NS};

const W: i64 = METRIC_WINDOW_NS;

fn open_fds() -> usize {
    std::fs::read_dir("/proc/self/fd").unwrap().count()
}

/// Opens `dir` and returns the files the open engine holds beyond an empty
/// one, and how long the open took.
fn files_and_time(dir: &std::path::Path) -> (usize, Duration) {
    let empty = tempfile::tempdir().unwrap();
    let base = open_fds();
    let e0 = open(fifteen(empty.path()));
    let empty_fds = open_fds() - base;
    e0.shutdown().unwrap();
    let base = open_fds();
    let t = Instant::now();
    let e = open(fifteen(dir));
    let took = t.elapsed();
    let n = open_fds() - base - empty_fds;
    e.shutdown().unwrap();
    (n, took)
}

fn fifteen(dir: &std::path::Path) -> nwdb_engine::EngineOptions {
    let mut o = opts(dir);
    o.window_ns = DEFAULT_WINDOW_NS;
    o
}

/// Open files per live part of each kind, and the start-up time with many.
#[test]
fn open_files_per_part_and_start_up_time() {
    let n = 400usize;
    // Metric parts: one point in each of n two-hour windows, one flush.
    let m = tempfile::tempdir().unwrap();
    let e = open(fifteen(m.path()));
    let rows: Vec<TMetric> = (0..n)
        .map(|w| TMetric::gauge("g", "a", w as i64 * W + 1, w as i64))
        .collect();
    ingest_metrics(&e, &rows, 0).unwrap();
    e.flush().unwrap();
    assert_eq!(e.stats().metric_parts, n);
    e.shutdown().unwrap();
    // Log parts: one record in each of n 15-minute windows.
    let l = tempfile::tempdir().unwrap();
    let e = open(fifteen(l.path()));
    let rows: Vec<TLog> = (0..n)
        .map(|w| TLog::new(w as i64 * DEFAULT_WINDOW_NS + 1))
        .collect();
    ingest_logs(&e, &rows, 0).unwrap();
    e.flush().unwrap();
    assert_eq!(e.stats().log_parts, n);
    e.shutdown().unwrap();
    // Span parts: one trace in each of n 15-minute windows.
    let sp = tempfile::tempdir().unwrap();
    let e = open(fifteen(sp.path()));
    let spans: Vec<TSpan> = (0..n)
        .map(|w| TSpan::new(w as u128 + 1, 1, w as i64 * DEFAULT_WINDOW_NS + 1).root())
        .collect();
    ingest(&e, &spans).unwrap();
    e.flush().unwrap();
    assert_eq!(e.stats().parts, n);
    e.shutdown().unwrap();
    for (kind, dir) in [("metric", &m), ("log", &l), ("span", &sp)] {
        let (files, took) = files_and_time(dir.path());
        eprintln!(
            "{n} {kind} parts: {files} open files ({:.2} per part), open took {took:?}",
            files as f64 / n as f64
        );
    }
}

//! What merges and retention of metric parts cost with real part sizes: how
//! many parts a window keeps, how many bytes are rewritten per byte ingested,
//! and how many files the open parts hold.

mod common;
mod support;

use std::process::Command;
use std::time::{Duration, Instant};

use common::*;
use nwdb_core::{DEFAULT_WINDOW_NS, METRIC_WINDOW_NS, PartKind};
use nwdb_engine::Engine;

const W: i64 = METRIC_WINDOW_NS;
const SEC: i64 = 1_000_000_000;

/// One export of `series` gauge series at time `t`.
fn export(prefix: &str, series: usize, t: i64, v: i64) -> Vec<TMetric> {
    (0..series)
        .map(|s| TMetric::gauge("g", &format!("{prefix}-{s:05}"), t, v + s as i64))
        .collect()
}

/// Flushes and runs one maintenance pass; returns the metric bytes the flush
/// added.
fn flush_and_pass(e: &Engine) -> u64 {
    let before = e.stats().metric_bytes;
    e.flush().unwrap();
    let flushed = e.stats().metric_bytes - before;
    e.run_maintenance().unwrap();
    flushed
}

fn sizes_by_id(dir: &std::path::Path) -> Vec<(u64, u64)> {
    let mut v: Vec<(u64, u64)> = support::disk_state(dir)
        .0
        .parts
        .iter()
        .filter(|p| p.kind == PartKind::Metrics)
        .map(|p| (p.part_id, p.size_bytes()))
        .collect();
    v.sort_unstable();
    v
}

/// A window that keeps receiving one part of the same size per flush and is
/// never quiet (a part every 30 s, `quiet` 60 s): the tiered rule must start
/// at the newest part and take only parts within `size_ratio` of it, so a
/// merged part of more than four flushes is never taken again while the
/// window receives data. The window keeps one part per seven flushes.
#[test]
fn a_window_fed_by_equal_flushes_keeps_one_part_per_seven_flushes() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = compact_opts(dir.path());
    o.compaction.quiet = Duration::from_secs(3600);
    let e = open(o);
    let (mut flushed, mut most) = (0u64, 0usize);
    let n = 480;
    let mut at = Vec::new();
    for i in 0..n {
        ingest_metrics(&e, &export("h", 50, 1 + i as i64 * 15 * SEC, i as i64), 0).unwrap();
        flushed += flush_and_pass(&e);
        most = most.max(e.stats().metric_parts);
        if (i + 1) % 120 == 0 {
            at.push((i + 1, e.stats().metric_parts));
        }
    }
    let s = e.stats();
    e.shutdown().unwrap();
    let sizes = sizes_by_id(dir.path());
    eprintln!(
        "{n} equal flushes into one window: parts after each 120 flushes {at:?}, at most {most}; \
         {:.2} bytes rewritten per byte flushed; part sizes by id {:?}",
        s.merge_input_bytes as f64 / flushed as f64,
        sizes.iter().map(|x| x.1).collect::<Vec<_>>()
    );
    assert!(most <= 25, "a window of equal flushes holds {most} parts");
}

/// A window merged into one part, then a small late part every 30 s for two
/// hours. `quiet` decides which rule sees it: never quiet (the late parts are
/// 30 s apart, `quiet` is 60 s) is the tiered rule only; quiet at each pass
/// (late data less often than `quiet`) is the final rule each time.
fn late_stream(quiet: Duration, late: usize) -> (u64, u64, u64, usize, usize) {
    let dir = tempfile::tempdir().unwrap();
    let mut o = compact_opts(dir.path());
    o.compaction.quiet = quiet;
    let e = open(o);
    // The window as it was: 500 series every 30 s for two hours, one flush.
    let mut rows = Vec::new();
    for i in 0..240i64 {
        rows.extend(export("h", 500, 1 + i * 30 * SEC, i));
    }
    ingest_metrics(&e, &rows, 8192).unwrap();
    drop(rows);
    e.flush().unwrap();
    assert_eq!(e.stats().metric_parts, 1);
    let big = e.stats().metric_bytes;
    let base = e.stats().merge_input_bytes;
    let (mut flushed, mut most) = (0u64, 0usize);
    for j in 0..late {
        // Five late series, one point each, inside the window.
        ingest_metrics(&e, &export("late", 5, 7 + j as i64 * 30 * SEC, j as i64), 0).unwrap();
        flushed += flush_and_pass(&e);
        most = most.max(e.stats().metric_parts);
    }
    let s = e.stats();
    e.shutdown().unwrap();
    (
        big,
        flushed,
        s.merge_input_bytes - base,
        s.metric_parts,
        most,
    )
}

#[test]
fn late_parts_every_30_s_for_two_hours_into_a_merged_window() {
    for (name, quiet) in [
        ("never quiet (tiered only)", Duration::from_secs(3600)),
        ("quiet at each pass (final rule)", Duration::ZERO),
    ] {
        let (big, flushed, rewritten, parts, most) = late_stream(quiet, 240);
        eprintln!(
            "{name}: window part {big} B; 240 late parts, {flushed} B flushed; {rewritten} B \
             rewritten = {:.1} per byte flushed; {parts} parts at the end, at most {most}",
            rewritten as f64 / flushed as f64
        );
    }
}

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
/// Run alone (`--test-threads=1`): other tests' files would be counted.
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

const CHILD: &str = "NWDB_FD_CHILD";

/// With `ulimit -n` below what the parts need, a flush that adds metric parts
/// fails; the buffer is kept and nothing else drains it. And a restart with
/// more parts than the limit allows does not open at all.
#[test]
fn a_file_limit_stops_flushes_of_every_signal_and_the_restart() {
    const NAME: &str = "a_file_limit_stops_flushes_of_every_signal_and_the_restart";
    if let Some(d) = std::env::var_os(CHILD) {
        let dir = std::path::PathBuf::from(d);
        let mut o = fifteen(&dir);
        o.max_buffered_bytes = 1 << 20;
        o.buffer_bytes = 1 << 19;
        let e = open(o);
        // 100 metric windows: 300 files, past a limit of 256.
        let rows: Vec<TMetric> = (0..100)
            .map(|w| TMetric::gauge("g", "a", w as i64 * W + 1, w as i64))
            .collect();
        ingest_metrics(&e, &rows, 0).unwrap();
        let err = e.flush().unwrap_err();
        eprintln!("flush with 100 new metric windows: {err:?}");
        let s = e.stats();
        eprintln!(
            "after: metric_parts {} metrics_buffered {} last_error {:?}",
            s.metric_parts, s.metrics_buffered, s.last_error
        );
        // A log record now: the next flush still has the metric points.
        ingest_logs(&e, &[TLog::new(5)], 0).unwrap();
        let again = e.flush();
        eprintln!("the next flush, with one log record too: {again:?}");
        eprintln!("log_parts {} ", e.stats().log_parts);
        let _ = e.shutdown();
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let out = Command::new("sh")
        .args(["-c", "ulimit -Sn 256 || exit 97; exec \"$0\" \"$@\""])
        .arg(std::env::current_exe().unwrap())
        .args([NAME, "--exact", "--nocapture", "--test-threads=1"])
        .env(CHILD, dir.path())
        .output()
        .unwrap();
    let first = String::from_utf8_lossy(&out.stderr).into_owned();
    eprintln!("child ({}):\n{first}", out.status);
    // Now write 100 metric windows without the limit, and restart under it.
    let big = tempfile::tempdir().unwrap();
    let e = open(fifteen(big.path()));
    let rows: Vec<TMetric> = (0..100)
        .map(|w| TMetric::gauge("g", "a", w as i64 * W + 1, w as i64))
        .collect();
    ingest_metrics(&e, &rows, 0).unwrap();
    e.flush().unwrap();
    e.shutdown().unwrap();
    let out = Command::new("sh")
        .args(["-c", "ulimit -Sn 256 || exit 97; exec \"$0\" \"$@\""])
        .arg(std::env::current_exe().unwrap())
        .args([
            "restart_child",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD_RESTART, big.path())
        .output()
        .unwrap();
    let restart = String::from_utf8_lossy(&out.stderr).into_owned();
    eprintln!("restart child ({}):\n{restart}", out.status);
    // The soft limit is 256, the hard one far above it: a process that needs
    // more files can take them. Neither the flush of a log record after the
    // metric flush failed nor the restart should fail for lack of files.
    assert!(
        first.contains("log_parts 1"),
        "the log record was never flushed"
    );
    assert!(restart.contains("opened: 100"), "the restart did not open");
}

const CHILD_RESTART: &str = "NWDB_FD_RESTART";

#[test]
fn restart_child() {
    if let Some(d) = std::env::var_os(CHILD_RESTART) {
        match Engine::open(fifteen(std::path::Path::new(&d)), decoders()) {
            Ok(e) => {
                eprintln!("opened: {} metric parts", e.stats().metric_parts);
                let _ = e.shutdown();
            }
            Err(err) => eprintln!("open failed: {err:?}"),
        }
    }
}

/// Values that do not compress: a fixed pseudo-random sequence.
fn noise(i: u64) -> f64 {
    let mut x = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xD1B5_4A32_D192_ED03;
    x ^= x >> 31;
    x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x ^= x >> 27;
    (x >> 11) as f64 / (1u64 << 53) as f64 * 1000.0
}

/// One export of `series` gauge series at time `t` with values that do not
/// compress.
fn noisy(prefix: &str, series: usize, t: i64, salt: u64) -> Vec<TMetric> {
    (0..series)
        .map(|s| {
            let mut p = TMetric::gauge("g", &format!("{prefix}-{s:05}"), t, 0);
            p.int = None;
            p.double = Some(noise(salt * 1_000_003 + s as u64));
            p
        })
        .collect()
}

/// As the first test, with values that do not compress, so a part's size
/// follows its points and not its fixed cost.
#[test]
fn a_window_fed_by_equal_incompressible_flushes() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = compact_opts(dir.path());
    o.compaction.quiet = Duration::from_secs(3600);
    let e = open(o);
    let (mut flushed, mut most) = (0u64, 0usize);
    let n = 960;
    let mut at = Vec::new();
    for i in 0..n {
        ingest_metrics(&e, &noisy("h", 2000, 1 + i as i64 * 7 * SEC, i as u64), 0).unwrap();
        flushed += flush_and_pass(&e);
        most = most.max(e.stats().metric_parts);
        if (i + 1) % 120 == 0 {
            at.push((i + 1, e.stats().metric_parts));
        }
    }
    let s = e.stats();
    e.shutdown().unwrap();
    let sizes = sizes_by_id(dir.path());
    eprintln!(
        "{n} equal incompressible flushes of 2000 series into one window: parts after each 120 \
         flushes {at:?}, at most {most}; {:.2} bytes rewritten per byte flushed; {} B flushed; \
         part sizes by id {:?}",
        s.merge_input_bytes as f64 / flushed as f64,
        flushed,
        sizes.iter().map(|x| x.1).collect::<Vec<_>>()
    );
    assert!(most <= 25, "a window of equal flushes holds {most} parts");
}

/// A window of incompressible data merged into one part, then `late` small
/// late parts, one per pass.
fn noisy_late_stream(quiet: Duration, late: usize) -> (u64, u64, u64, usize, usize) {
    let dir = tempfile::tempdir().unwrap();
    let mut o = compact_opts(dir.path());
    o.compaction.quiet = quiet;
    let e = open(o);
    for chunk in 0..4i64 {
        let mut rows = Vec::new();
        for i in chunk * 60..(chunk + 1) * 60 {
            rows.extend(noisy("h", 2000, 1 + i * 30 * SEC, i as u64));
        }
        ingest_metrics(&e, &rows, 8192).unwrap();
    }
    e.flush().unwrap();
    assert_eq!(e.stats().metric_parts, 1);
    let big = e.stats().metric_bytes;
    let base = e.stats().merge_input_bytes;
    let (mut flushed, mut most) = (0u64, 0usize);
    for j in 0..late {
        let late_rows = noisy("late", 5, 7 + j as i64 * 30 * SEC, 1 << 40 | j as u64);
        ingest_metrics(&e, &late_rows, 0).unwrap();
        flushed += flush_and_pass(&e);
        most = most.max(e.stats().metric_parts);
    }
    let s = e.stats();
    e.shutdown().unwrap();
    (
        big,
        flushed,
        s.merge_input_bytes - base,
        s.metric_parts,
        most,
    )
}

#[test]
fn late_parts_into_a_merged_window_of_incompressible_data() {
    for (name, quiet, late) in [
        (
            "every 30 s for 2 h, never quiet (tiered only)",
            Duration::from_secs(3600),
            240,
        ),
        (
            "every 90 s for 2 h, quiet at each pass (final rule)",
            Duration::ZERO,
            80,
        ),
    ] {
        let (big, flushed, rewritten, parts, most) = noisy_late_stream(quiet, late);
        eprintln!(
            "{name}: window part {big} B; {late} late parts of 5 points, {flushed} B flushed; \
             {rewritten} B rewritten = {:.1} per byte flushed; {parts} parts at the end, at most {most}",
            rewritten as f64 / flushed as f64
        );
    }
}

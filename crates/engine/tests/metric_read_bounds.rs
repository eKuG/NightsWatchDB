//! Bounds and stated properties of the metric read path: the state budget is
//! checked while one series is walked, a chain is found in constant time,
//! the total `increase` over a range does not move with the step, what
//! `points_read` counts, and series and exemplar reads hold one chunk
//! whatever the number of parts.

mod common;

use common::*;
use nwdb_core::{Error, METRIC_WINDOW_NS, Result};
use nwdb_engine::{
    ExemplarQuery, MetricAnswer, MetricFn, MetricQuery, SeriesQuery, SeriesView, Snapshot,
};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use std::time::{Duration, Instant};

#[global_allocator]
static ALLOC: Counting = Counting;

/// The counters are global: one test at a time.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

const MIB: isize = 1 << 20;
const W: i64 = METRIC_WINDOW_NS;

/// Runs `func` over `name` with every series in group 0 and the given budget;
/// returns the answer and how far the heap grew past where it was.
fn measured(
    s: &Snapshot,
    name: &str,
    (from, to, step): (i64, i64, i64),
    func: MetricFn,
    state_bytes: usize,
) -> (Result<MetricAnswer>, isize) {
    let mut one = |_: &SeriesView<'_>| Ok(Some(0));
    let mut q = MetricQuery {
        stream: sel(name),
        from_ns: from,
        to_ns: to,
        step_ns: step,
        func,
        group_of: &mut one,
        max_groups: 100,
        state_bytes,
    };
    let before = live();
    reset_peak();
    let r = s.metric_query(&mut q);
    (r, peak() - before)
}

/// R29: "Past the budget, the query stops with 400. It never grows past it."
/// One delta explicit histogram series with 500 bounds and one point in each
/// of 2000 buckets, all buffered (80 KB of sort keys). Each cell copies the
/// bounds and counts of its point, 8 KB, about 16 MB for the series; the
/// budget is looked at after every point, so a 1 MiB budget refuses the read
/// near 1 MiB.
#[test]
fn quantile_cells_of_one_series_are_refused_before_they_pass_the_budget() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    const B: usize = 500;
    const N: i64 = 2000;
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let bounds: Vec<f64> = (1..=B).map(|b| b as f64).collect();
    let counts = vec![1u64; B + 1];
    let rows: Vec<TMetric> = (1..=N)
        .map(|t| TMetric {
            temporality: DELTA,
            ..TMetric::histogram("h", "a", 0, t, &bounds, &counts)
        })
        .collect();
    for chunk in rows.chunks(100) {
        ingest_metrics(&e, chunk, 0).unwrap();
    }
    drop(rows);
    let s = e.snapshot();
    let budget = 1 << 20;
    let (r, grown) = measured(&s, "h", (0, N, 1), MetricFn::Quantile(0.5), budget);
    eprintln!("quantile: budget {budget}, heap grew {grown} bytes, refused: {r:?}");
    assert!(matches!(r, Err(Error::InvalidArgument(_))), "not refused");
    assert!(
        grown < 2 * MIB,
        "a query with a {budget}-byte budget grew the heap by {grown} bytes"
    );
    let (r, _) = measured(&s, "h", (0, N, 1), MetricFn::Quantile(0.5), STATE_BYTES);
    assert_eq!(r.unwrap().cells.len(), N as usize);
    drop(s);
    e.shutdown().unwrap();
}

/// R2, R7: "Totals over the whole range are unaffected" by the step. A
/// counter exported every 60 s from 1000 s to 1240 s (start 10 s, rising 1 a
/// second), read over (1030 s, 1270 s]: the read starts 10 minutes before
/// `from` whatever the step, so with step 60 and with step 15 it takes 1000
/// as the predecessor of 1060. Before, a read one step back with step 15
/// started at 1015, 1060 was a baseline and its 60 was lost: 180, not 240.
#[test]
fn the_total_increase_over_a_range_does_not_depend_on_the_step() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    const S: i64 = 1_000_000_000;
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let rows: Vec<TMetric> = (0..5)
        .map(|k| TMetric::counter("c", "a", 10 * S, (1000 + 60 * k) * S, 60 * k))
        .collect();
    ingest_metrics(&e, &rows, 0).unwrap();
    for place in ["buffer", "parts"] {
        let s = e.snapshot();
        let total = |step: i64| -> f64 {
            query_all(&s, "c", (1030 * S, 1270 * S, step * S), MetricFn::Increase)
                .unwrap()
                .cells
                .iter()
                .map(|c| c.unwrap_or(0.0))
                .sum()
        };
        for step in [60, 15, 1, 240] {
            assert_eq!(total(step), 240.0, "{place}: step {step}");
        }
        drop(s);
        e.flush().unwrap();
    }
    e.shutdown().unwrap();
}

/// R21, R29: a chain per distinct start. One cumulative series whose every
/// point has start = time (an unknown start, R22) holds one chain per point.
/// The chains are counted as they are made, so a 1 MiB budget refuses the
/// read before it grows much past it; and the chain of a point is found in a
/// map, so four times the points take about four times as long, where a
/// search through every chain takes sixteen times as long (3.1 s for 60,000
/// points against 58 ms for `count`).
#[test]
fn chains_of_one_series_are_refused_at_the_budget_and_found_in_constant_time() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    const N: i64 = 120_000;
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let rows: Vec<TMetric> = (0..N)
        .map(|i| {
            let t = 1000 + i;
            TMetric::counter("c", "a", t, t, i)
        })
        .collect();
    for chunk in rows.chunks(10_000) {
        ingest_metrics(&e, chunk, 2048).unwrap();
    }
    drop(rows);
    e.flush().unwrap();
    let s = e.snapshot();
    let whole = (1000, 1000 + N, 100);
    let quarter = (1000, 1000 + N / 4, 100);

    let (count, count_grown) = measured(&s, "c", whole, MetricFn::Count, STATE_BYTES);
    assert_eq!(count.unwrap().series, [1]);
    let budget = 1 << 20;
    let (r, grown) = measured(&s, "c", whole, MetricFn::Increase, budget);
    eprintln!(
        "chains: count grew {count_grown} bytes; increase with a {budget}-byte budget grew \
         {grown}, refused: {r:?}"
    );
    assert!(matches!(r, Err(Error::InvalidArgument(_))), "not refused");
    // What the same read grows without chains (the chunks of the part), plus
    // the budget.
    assert!(
        grown < count_grown + budget as isize,
        "a query with a {budget}-byte budget grew the heap by {grown} bytes; the count read \
         of the same points grew {count_grown}"
    );

    // The fastest of three runs, so a pause of the machine does not count.
    let fastest = |range| -> Duration {
        (0..3)
            .map(|_| {
                let started = Instant::now();
                let (r, _) = measured(&s, "c", range, MetricFn::Increase, STATE_BYTES);
                assert!(r.is_ok());
                started.elapsed()
            })
            .min()
            .unwrap()
    };
    let (quarter_time, whole_time) = (fastest(quarter), fastest(whole));
    eprintln!(
        "increase over {} points took {quarter_time:?}, over {N} {whole_time:?}",
        N / 4
    );
    assert!(
        whole_time < quarter_time * 8,
        "{N} points took {whole_time:?}, {} took {quarter_time:?}",
        N / 4
    );
    drop(s);
    e.shutdown().unwrap();
}

/// `points_read` counts each buffered copy of a point, and a flush keeps one:
/// the same point sent twice reads 2 rows before the flush and 1 after, and
/// the answer does not change.
#[test]
fn points_read_counts_each_buffered_copy_and_one_per_flushed_point() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let p = TMetric::gauge("g", "a", 1050, 5);
    ingest_metrics(&e, std::slice::from_ref(&p), 0).unwrap();
    ingest_metrics(
        &e,
        &[TMetric {
            int: Some(9),
            ..p.clone()
        }],
        0,
    )
    .unwrap();
    let q = (1000, 1100, 100);
    let before = query_all(&e.snapshot(), "g", q, MetricFn::Last).unwrap();
    assert_eq!(before.cells, [Some(5.0)]);
    assert_eq!(before.points_read, 2);
    e.flush().unwrap();
    let after = query_all(&e.snapshot(), "g", q, MetricFn::Last).unwrap();
    assert_eq!(after.cells, before.cells);
    assert_eq!(after.points_read, 1);
    e.shutdown().unwrap();
}

/// Rows of the stream in each part: more than a quarter of 8,192, so that 4
/// parts already fill the chunk they share.
const PER_PART: i64 = 2_100;

/// The heap a series read grows by: one page of one series of stream `y`
/// over `parts` parts, one per window, each with `PER_PART` series whose
/// attributes carry 1 KiB. Before the parts shared the chunk, each held up
/// to 8,192 series rows (all of its own here) while the read went on.
fn series_read_growth(parts: i64) -> isize {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let pad = "p".repeat(1000);
    for w in 0..parts {
        let rows: Vec<TMetric> = (0..PER_PART)
            .map(|k| TMetric::gauge("y", &format!("{k:05}{pad}"), w * W + 1, 1))
            .collect();
        ingest_metrics(&e, &rows, 2048).unwrap();
        e.flush().unwrap();
    }
    assert_eq!(e.stats().metric_parts, parts as usize);
    let s = e.snapshot();
    let before = live();
    reset_peak();
    let page = s
        .metric_series(&SeriesQuery {
            stream: sel("y"),
            from_ns: 0,
            to_ns: parts * W,
            after: None,
            limit: 1,
            max_bytes: 4 << 20,
            filter: &|_| true,
        })
        .unwrap();
    let grown = peak() - before;
    assert_eq!(page.series.len(), 1);
    drop(s);
    e.shutdown().unwrap();
    grown
}

/// The heap an exemplar read grows by: one page of 1,000 exemplars of stream
/// `x` over `parts` parts, one per window. Series `a` has one point without
/// exemplars in each window, series `b` `PER_PART` points with a 1 KiB
/// exemplar each. Walking `a` reads points of every part (the rows after its
/// point are `b`'s) and keeps them while the read goes on; before the parts
/// shared the chunk, each kept up to 8,192 points.
fn exemplar_read_growth(parts: i64) -> isize {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    // `a` must sort before `b` by series id.
    let (mut a, mut b) = ("s0", "s1");
    if TMetric::gauge("x", a, 1, 0).series_id() > TMetric::gauge("x", b, 1, 0).series_id() {
        std::mem::swap(&mut a, &mut b);
    }
    let mut message = vec![0x80, 0x08];
    message.resize(2 + 1024, 7);
    for w in 0..parts {
        let base = w * W + 1;
        let mut rows = vec![TMetric::gauge("x", a, base, 0)];
        rows.extend((1..=PER_PART).map(|k| TMetric {
            exemplars: Some(message.clone()),
            ..TMetric::gauge("x", b, base + k, k)
        }));
        ingest_metrics(&e, &rows, 2048).unwrap();
        e.flush().unwrap();
    }
    assert_eq!(e.stats().metric_parts, parts as usize);
    let s = e.snapshot();
    let before = live();
    reset_peak();
    let page = s
        .metric_exemplars(&ExemplarQuery {
            stream: sel("x"),
            from_ns: 0,
            to_ns: parts * W,
            limit: 1000,
            max_bytes: 4 << 20,
            filter: &|_| true,
        })
        .unwrap();
    let grown = peak() - before;
    assert_eq!(page.exemplars.len(), 1000);
    drop(s);
    e.shutdown().unwrap();
    grown
}

/// The parts of a series or exemplar read share 8,192 series rows and 8,192
/// points, held in buffers cut to their rows: a read holds the page and one
/// chunk in all, not one per part. Its heap stays within a small constant of
/// the 4 MiB page budget (here 8,192 rows of about 1 KiB each) and does not
/// grow from 4 parts to 48.
#[test]
fn series_and_exemplar_reads_hold_one_chunk_whatever_the_number_of_parts() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    for (what, read) in [
        ("series", series_read_growth as fn(i64) -> isize),
        ("exemplars", exemplar_read_growth),
    ] {
        let (few, many) = (read(4), read(48));
        eprintln!("{what}: 4 parts grew {few} bytes, 48 parts {many} bytes");
        for (parts, grown) in [(4, few), (48, many)] {
            assert!(
                grown < 4 * MIB + 8 * MIB,
                "a {what} read over {parts} parts grew the heap by {grown} bytes"
            );
        }
        assert!(
            many < few + MIB,
            "a {what} read grew {few} bytes over 4 parts and {many} over 48"
        );
    }
}

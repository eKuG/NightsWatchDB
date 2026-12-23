//! The heap of a metric flush, of a merge of metric parts and of a metric
//! query.
//!
//! A flush holds the frozen buffer, a sort key per point, the batch of series
//! rows being made, the batch the points are copied into and the row group
//! being filled. A merge holds a range of each input and the row groups being
//! filled, whatever the size of its inputs. A query whose state would pass its
//! budget is refused before the state grows past it. A buffered batch of any
//! table is counted at no less than the heap it holds.

mod common;
mod profile_support;

use arrow_array::RecordBatch;
use common::*;
use nwdb_core::{Error, METRIC_WINDOW_NS};
use nwdb_engine::{Engine, MetricFn, MetricQuery, SeriesView, Snapshot};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use profile_support::*;

#[global_allocator]
static ALLOC: Counting = Counting;

/// The counters are global: one test at a time.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

const MIB: isize = 1 << 20;

/// `series` gauge series with `per_series` points each, spread over three
/// metric windows, with attributes of about 60 bytes.
fn points(series: usize, per_series: usize) -> Vec<TMetric> {
    let mut out = Vec::with_capacity(series * per_series);
    for s in 0..series {
        let attrs = format!("host=host-{s:06}.example.internal,region=north,zone=a-{s:04}");
        for k in 0..per_series {
            let t = (k % 3) as i64 * METRIC_WINDOW_NS + k as i64 + 1;
            out.push(TMetric::gauge("m", &attrs, t, k as i64));
        }
    }
    out
}

#[test]
fn metric_flush_peak_is_the_buffer_plus_keys() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    const N: usize = 100_000;
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let rows = points(1_000, N / 1_000);
    let empty = live();
    for chunk in rows.chunks(10_000) {
        ingest_metrics(&e, chunk, 2_048).unwrap();
    }
    let buffer = live() - empty;
    drop(rows);
    assert_eq!(e.stats().metrics_buffered, N);

    let before = live();
    reset_peak();
    e.flush().unwrap();
    let grown = peak() - before;
    assert_eq!(e.stats().metric_points, N as u64);
    assert_eq!(e.stats().metric_parts, 3);

    // The keys are 48 bytes a point. Each part's row group of points is
    // counted by the writer as 64 bytes a point at most, here a third of the
    // points; the series rows are one batch of at most 4 MiB, and the batch
    // the points are copied into, 8,192 gauge points of a few hundred bytes,
    // fits the last 4 MiB.
    let bound = 48 * N as isize + 64 * (N / 3) as isize + 4 * MIB + 4 * MIB;
    eprintln!("buffer {buffer} bytes, flush grew {grown} bytes, bound {bound}");
    assert!(grown <= bound, "a flush of {N} points grew {grown} bytes");
    assert!(
        grown < buffer,
        "a flush grew {grown} bytes, more than the {buffer} bytes of the buffer it writes"
    );
    e.shutdown().unwrap();
}

/// What one record's batches hold and what the engine counts for them:
/// `build` makes the batches (measured on the heap, then dropped), `ingest`
/// sends the same rows to `e`, whose `buffered_bytes` grows by its count.
/// Returns the failure, if the count is below the heap held.
fn counted_against_held(
    e: &Engine,
    what: &str,
    build: impl Fn() -> Vec<RecordBatch>,
    ingest: impl FnOnce(&Engine),
) -> Option<String> {
    // Statics (the schemas) are made on first use: not part of a batch.
    drop(build());
    let base = live();
    let batches = build();
    let held = (live() - base) as usize;
    let arrays: usize = batches.iter().map(RecordBatch::get_array_memory_size).sum();
    let columns: usize = batches.iter().map(RecordBatch::num_columns).sum();
    drop(batches);
    let before = e.stats().buffered_bytes;
    ingest(e);
    let counted = e.stats().buffered_bytes - before;
    eprintln!(
        "{what}: {columns} columns, heap held {held}, arrays {arrays}, counted {counted}, \
         {} a column needed",
        held.saturating_sub(arrays).div_ceil(columns)
    );
    (counted < held).then(|| format!("{what}: counted {counted} < held {held}"))
}

/// The engine counts a buffered batch as Arrow's `get_array_memory_size` and
/// a fixed number of bytes per column, and says that is never below the heap
/// held. Batches of 1, 5 and 20 rows of each table, as the builders of
/// `nwdb-core` make them for one record: spans, logs, gauges, explicit and
/// exponential histograms, and profile samples. Metric batches need up to 209 bytes a column.
#[test]
fn batches_of_every_table_are_counted_at_no_less_than_the_heap_they_hold() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let e = open_profiles(opts(dir.path()));
    let mut short = Vec::new();
    for n in [1i64, 5, 20] {
        let spans: Vec<TSpan> = (0..n).map(|k| TSpan::new(1, k as u64 + 1, k)).collect();
        let logs: Vec<TLog> = (0..n).map(TLog::new).collect();
        let gauges: Vec<TMetric> = (0..n).map(|k| TMetric::gauge("g", "a", k + 1, k)).collect();
        let explicit: Vec<TMetric> = (0..n)
            .map(|k| TMetric::histogram("h", "a", 1, k + 2, &[1.0, 2.0], &[1, 2, 3]))
            .collect();
        let exponential: Vec<TMetric> = (0..n)
            .map(|k| TMetric::exponential("x", "a", k + 1, 0, 0, &[1, 2, 3]))
            .collect();
        short.extend(counted_against_held(
            &e,
            &format!("spans, {n} rows"),
            || to_batches(&spans),
            |e| ingest(e, &spans).unwrap(),
        ));
        short.extend(counted_against_held(
            &e,
            &format!("logs, {n} rows"),
            || to_log_batches(&logs, 0),
            |e| ingest_logs(e, &logs, 0).unwrap(),
        ));
        for (what, rows) in [
            ("gauges", &gauges),
            ("explicit histograms", &explicit),
            ("exponential histograms", &exponential),
        ] {
            short.extend(counted_against_held(
                &e,
                &format!("{what}, {n} rows"),
                || to_full_metric_batches(rows, 0),
                |e| ingest_metrics(e, rows, 0).unwrap(),
            ));
        }
        let profiles = samples(1, n);
        short.extend(counted_against_held(
            &e,
            &format!("profiles, {n} rows"),
            || to_profile_batches(&profiles),
            |e| ingest_profiles(e, &profiles).unwrap(),
        ));
        // Many distinct frames and stacks, with long names.
        let deep: Vec<Sample> = (0..n)
            .map(|k| {
                let names: Vec<String> = (0..40)
                    .map(|f| format!("{}::function_{k}_{f}", "namespace".repeat(20)))
                    .collect();
                let names: Vec<&str> = names.iter().map(String::as_str).collect();
                sample("api", k + 1, k, &names)
            })
            .collect();
        short.extend(counted_against_held(
            &e,
            &format!("profiles with deep stacks, {n} rows"),
            || to_profile_batches(&deep),
            |e| ingest_profiles(e, &deep).unwrap(),
        ));
    }
    e.shutdown().unwrap();
    assert!(short.is_empty(), "{}", short.join("\n"));
}

/// A flush of explicit histograms with 100 bounds, where the batch the points
/// are copied into is a large part of the flush: 8,192 points of about 1.7 KB
/// each. The bound adds that batch, at twice its values for the growth of
/// its builders, to the keys, the row group being filled (64 bytes a point
/// and 8 a list element as the writer counts it) and the series rows.
#[test]
fn metric_flush_of_histograms_is_bounded_with_the_batch_it_copies_into() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    const SERIES: usize = 240;
    const PER_SERIES: usize = 100;
    const N: usize = SERIES * PER_SERIES;
    const BOUNDS: usize = 100;
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let bounds: Vec<f64> = (0..BOUNDS).map(|b| b as f64).collect();
    let counts: Vec<u64> = (0..=BOUNDS as u64).collect();
    let empty = live();
    for s in 0..SERIES {
        let attrs = format!("host=host-{s:06}.example.internal,region=north,zone=a-{s:04}");
        let rows: Vec<TMetric> = (0..PER_SERIES)
            .map(|k| {
                let t = (k % 3) as i64 * METRIC_WINDOW_NS + k as i64 + 1;
                TMetric::histogram("h", &attrs, 1, t, &bounds, &counts)
            })
            .collect();
        ingest_metrics(&e, &rows, 2_048).unwrap();
    }
    let buffer = live() - empty;
    assert_eq!(e.stats().metrics_buffered, N);

    let before = live();
    reset_peak();
    e.flush().unwrap();
    let grown = peak() - before;
    assert_eq!(e.stats().metric_points, N as u64);
    assert_eq!(e.stats().metric_parts, 3);

    let elements = 2 * BOUNDS + 1;
    let point = 64 + 8 * elements as isize;
    let batch = 2 * 8_192 * point;
    let bound = 48 * N as isize + point * (N / 3) as isize + 4 * MIB + batch + 4 * MIB;
    eprintln!("buffer {buffer} bytes, flush grew {grown} bytes, batch {batch}, bound {bound}");
    assert!(
        grown <= bound,
        "a flush of {N} histogram points grew {grown} bytes"
    );
    assert!(
        grown < buffer,
        "a flush grew {grown} bytes, more than the {buffer} bytes of the buffer it writes"
    );
    e.shutdown().unwrap();
}

/// A million series of one point each, as series churn makes them, in four
/// flushes into one window and then one merge of the four parts. A flush grows
/// by its keys and the writer's row groups, less than the buffer it writes;
/// the merge by its ranges and the row groups, a bound that does not depend
/// on how many series there are, and far less than the points it merges.
#[test]
fn series_churn_of_a_million_one_point_series_flushes_and_merges_in_bounded_memory() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    const N: usize = 1_000_000;
    const FLUSHES: usize = 4;
    const PER_FLUSH: usize = N / FLUSHES;
    const CHUNK: usize = 10_000;
    let dir = tempfile::tempdir().unwrap();
    let e = open(compact_opts(dir.path()));
    let mut buffers = 0;
    for f in 0..FLUSHES {
        let empty = live();
        for c in 0..PER_FLUSH / CHUNK {
            let rows: Vec<TMetric> = (0..CHUNK)
                .map(|i| {
                    let s = f * PER_FLUSH + c * CHUNK + i;
                    let attrs = format!("pod=pod-{s:07}.example.internal,region=north");
                    TMetric::gauge("m", &attrs, (s % 1_000) as i64 + 1, s as i64)
                })
                .collect();
            ingest_metrics(&e, &rows, 2_048).unwrap();
        }
        let buffer = live() - empty;
        buffers += buffer;
        assert_eq!(e.stats().metrics_buffered, PER_FLUSH);

        let before = live();
        reset_peak();
        e.flush().unwrap();
        let grown = peak() - before;
        // Keys of 48 bytes a point, and the two row groups of at most 64 MiB
        // each that the writer counts.
        let bound = 48 * PER_FLUSH as isize + 2 * 64 * MIB + 8 * MIB;
        eprintln!("flush {f}: buffer {buffer} bytes, grew {grown} bytes, bound {bound}");
        assert!(grown <= bound, "flush {f} grew {grown} bytes");
        assert!(
            grown < buffer,
            "flush {f} grew {grown} bytes, the buffer is {buffer}"
        );
    }
    let s = e.stats();
    assert_eq!((s.metric_parts, s.metric_points), (FLUSHES, N as u64));

    let before = live();
    reset_peak();
    e.run_maintenance().unwrap();
    let grown = peak() - before;
    let s = e.stats();
    assert_eq!(s.last_compaction_error, None);
    assert_eq!((s.merges_done, s.metric_parts), (1, 1));
    assert_eq!(
        (s.metric_points, s.metric_points_deduplicated),
        (N as u64, 0)
    );
    // The 32 MiB of ranges, the points waiting for the writer, and the two
    // row groups of the writer.
    let bound = 32 * MIB + 2 * 64 * MIB + 16 * MIB;
    eprintln!("merge of {N} series grew {grown} bytes, bound {bound}; the buffers were {buffers}");
    assert!(grown <= bound, "the merge grew {grown} bytes");
    assert!(grown < buffers / 2, "the merge grew {grown} bytes");
    assert_eq!(
        e.snapshot()
            .list_metrics(0, METRIC_WINDOW_NS, None, 10)
            .unwrap()[0]
            .points,
        N as u64
    );
    e.shutdown().unwrap();
}

fn count(
    s: &Snapshot,
    state_bytes: usize,
) -> (nwdb_core::Result<nwdb_engine::MetricAnswer>, isize) {
    let mut one = |_: &SeriesView<'_>| Ok(Some(0));
    let mut q = MetricQuery {
        stream: sel("m"),
        from_ns: 0,
        to_ns: 3 * METRIC_WINDOW_NS,
        step_ns: METRIC_WINDOW_NS,
        func: MetricFn::Count,
        group_of: &mut one,
        max_groups: 100,
        state_bytes,
    };
    let before = live();
    reset_peak();
    let r = s.metric_query(&mut q);
    (r, peak() - before)
}

fn refused(r: nwdb_core::Result<nwdb_engine::MetricAnswer>) -> String {
    match r {
        Err(Error::InvalidArgument(m)) => m,
        other => panic!("not refused: {other:?}"),
    }
}

#[test]
fn metric_query_over_budget_is_refused_not_grown() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    const N: usize = 100_000;
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let rows = points(50_000, 2);
    for chunk in rows.chunks(10_000) {
        ingest_metrics(&e, chunk, 2_048).unwrap();
    }
    drop(rows);

    // Buffered: the 40-byte keys of the points are counted before any is
    // made, so a budget one byte short of them grows nothing like them.
    let s = e.snapshot();
    let keys = 40 * N;
    let (r, grown) = count(&s, keys - 1);
    assert!(refused(r).starts_with("the query needs more than"));
    eprintln!("buffered: refused after {grown} bytes; the keys are {keys}");
    assert!(
        grown < (keys / 4) as isize,
        "refused after growing {grown} bytes"
    );
    drop(s);

    // In parts: the carried state of 50,000 series passes 1 MiB, and the read
    // stops there instead of holding it all.
    e.flush().unwrap();
    let s = e.snapshot();
    let (r, refused_grown) = count(&s, 1 << 20);
    assert!(refused(r).starts_with("the query needs more than 1 MiB"));
    let (r, full_grown) = count(&s, STATE_BYTES);
    assert_eq!(r.unwrap().series, [50_000]);
    eprintln!("in parts: refused after {refused_grown} bytes; the whole query grew {full_grown}");
    // One chunk of series rows and one of points per part, on top of the
    // budget.
    assert!(
        refused_grown < MIB + 3 * 4 * MIB,
        "refused after growing {refused_grown} bytes"
    );
    assert!(
        refused_grown < full_grown,
        "the refused query grew {refused_grown} bytes, the whole one {full_grown}"
    );
    drop(s);
    e.shutdown().unwrap();
}

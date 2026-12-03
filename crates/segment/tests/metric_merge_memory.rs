//! The memory of a merge of metric parts follows the ranges it reads and what
//! the writer holds, not the number of inputs or the size of the part.
//!
//! The peak is counted by the allocator of the test binary, as bytes live at
//! once above what was live when the merge began. The two tests take a lock,
//! so that nothing else in the process moves the counters.

mod metric_support;

use metric_support::*;
use nwdb_core::{Origin, PartMeta};
use nwdb_segment::{
    MergeOptions, MetricPartReader, MetricPartWriter, SeriesRow, WriterOptions, merge_metric_parts,
};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use rand::SeedableRng;
use rand::rngs::StdRng;
use std::path::Path;
use std::sync::Mutex;

#[global_allocator]
static ALLOC: Counting = Counting;

static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

const MIB: usize = 1 << 20;
/// Time between two points of a series.
const STEP_NS: i64 = 1_000_000;
/// The chunk of the merge of the first test.
const CHUNK: usize = 256 * 1024;

fn writer_options() -> WriterOptions {
    WriterOptions {
        row_group_bytes: 4 * MIB,
        ..WriterOptions::default()
    }
}

/// Writes part `id`: every series of `ids`, in one stream, with a point at
/// `k * STEP_NS` for each `k` below `per_series` that `has` accepts. Points go
/// to the writer a batch at a time, so the memory of writing is not that of
/// the part.
fn write_input(
    parts: &Path,
    id: u64,
    ids: &[[u8; 16]],
    per_series: i64,
    has: &dyn Fn(i64) -> bool,
) -> PartMeta {
    let mut w =
        MetricPartWriter::create(parts, id, WINDOW_START, WINDOW_NS, writer_options()).unwrap();
    for sid in ids {
        w.series(&SeriesRow {
            name: "metric",
            kind: 5,
            temporality: 0,
            monotonic: false,
            unit: "1",
            series_id: *sid,
            description: None,
            metadata: None,
            origin: Origin::default(),
            attrs: &[0x0a, 1, 1, 7],
        })
        .unwrap();
        let mut pts = Vec::new();
        for k in (0..per_series).filter(|&k| has(k)) {
            pts.push(Pt {
                time_ns: WINDOW_START + k * STEP_NS,
                int_value: Some(k),
                ..Pt::default()
            });
            if pts.len() == 8_192 {
                w.points(&batch(&pts)).unwrap();
                pts.clear();
            }
        }
        if !pts.is_empty() {
            w.points(&batch(&pts)).unwrap();
        }
    }
    w.finish(0).unwrap()
}

/// Writes and opens the parts `1..=n`; part `id` holds the points that
/// `has(id - 1, k)` accepts.
fn inputs(
    parts: &Path,
    n: u64,
    ids: &[[u8; 16]],
    per_series: i64,
    has: &dyn Fn(u64, i64) -> bool,
) -> Vec<MetricPartReader> {
    (1..=n)
        .map(|id| {
            let meta = write_input(parts, id, ids, per_series, &|k| has(id - 1, k));
            MetricPartReader::open(part_dir(parts, id), &meta).unwrap()
        })
        .collect()
}

/// Merges `readers` into part `id` and returns the bytes the merge held live
/// at its peak, with what it returned.
fn merge_peak(
    readers: &[MetricPartReader],
    parts: &Path,
    id: u64,
    chunk_bytes: usize,
) -> (usize, PartMeta, nwdb_segment::MergeStats) {
    let refs: Vec<&MetricPartReader> = readers.iter().collect();
    let options = MergeOptions {
        writer: writer_options(),
        chunk_bytes,
        // Verifying reads each input once, in ranges of its own; it is the
        // merge that is measured here.
        verify_inputs: false,
        ..MergeOptions::default()
    };
    let before = live();
    reset_peak();
    let (meta, stats) =
        merge_metric_parts(&refs, parts, id, WINDOW_START, WINDOW_NS, options).unwrap();
    ((peak() - before) as usize, meta, stats)
}

#[test]
fn metric_merge_peak_memory_is_flat_as_inputs_grow() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    // Held fixed: the number of series (200), the points of each (4,000) so
    // 800,000 points in all, the points' times, the chunk (256 KiB, whole
    // for one input and a sixteenth each for sixteen) and the writer's options
    // (row groups of 4 MiB). Only the number of inputs changes: the points of a
    // series are dealt to them in turn, so every input holds every series
    // and the merge of a series is always as wide as the number of inputs.
    const SERIES: usize = 200;
    const PER_SERIES: i64 = 4_000;
    let mut rng = StdRng::seed_from_u64(1);
    let ids = ids(&mut rng, SERIES, &[[1, 2, 3, 4], [9, 9, 9, 9]]);
    let mut peaks = Vec::new();
    for n in [1u64, 2, 4, 8, 16] {
        let tmp = tempfile::tempdir().unwrap();
        let parts = tmp.path();
        let readers = inputs(parts, n, &ids, PER_SERIES, &|j, k| k as u64 % n == j);
        let bytes: u64 = readers
            .iter()
            .map(|r| {
                std::fs::read_dir(part_dir(parts, r.meta().part_id))
                    .unwrap()
                    .map(|f| f.unwrap().metadata().unwrap().len())
                    .sum::<u64>()
            })
            .sum();
        let (used, meta, stats) = merge_peak(&readers, parts, 100, CHUNK);
        assert_eq!(meta.rows, SERIES as u64 * PER_SERIES as u64);
        assert_eq!(stats.duplicates_dropped, 0);
        eprintln!(
            "{n:>2} inputs of {} points, {} KiB on disk: the merge held {} KiB at its peak",
            meta.rows / n,
            bytes / 1024,
            used / 1024
        );
        MetricPartReader::open(part_dir(parts, 100), &meta)
            .unwrap()
            .verify()
            .unwrap();
        peaks.push(used);
    }
    let (low, high) = (
        *peaks.iter().min().unwrap() as f64,
        *peaks.iter().max().unwrap() as f64,
    );
    assert!(
        high <= low * 1.10,
        "peaks from 1 to 16 inputs differ by more than 10%: {peaks:?}"
    );
}

// Takes about two and a half minutes in a debug build, most of it writing the
// inputs: run it with `--ignored`.
#[test]
#[ignore = "takes over two minutes in a debug build"]
fn ten_million_points_in_one_window_merge_in_bounded_memory() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    // 1,000 series of 10,000 points in four inputs, each point in the input
    // of its position; every tenth point is in the next input as well, which
    // makes a million duplicates.
    const SERIES: usize = 1_000;
    const PER_SERIES: i64 = 10_000;
    const N: u64 = 4;
    let mut rng = StdRng::seed_from_u64(2);
    let ids = ids(&mut rng, SERIES, &[[1, 2, 3, 4]]);
    let tmp = tempfile::tempdir().unwrap();
    let parts = tmp.path();
    let readers = inputs(parts, N, &ids, PER_SERIES, &|j, k| {
        k as u64 % N == j || (k % 10 == 0 && (k as u64 + 1) % N == j)
    });
    let (used, meta, stats) = merge_peak(&readers, parts, 100, 32 * MIB);
    eprintln!(
        "{} points in, {} out, {} duplicates; the merge held {} MiB at its peak",
        stats.rows_in,
        meta.rows,
        stats.duplicates_dropped,
        used / MIB
    );
    assert_eq!(meta.rows, 10_000_000);
    assert_eq!(stats.rows_in, 11_000_000);
    assert_eq!(stats.duplicates_dropped, 1_000_000);
    assert_eq!(meta.traces, SERIES as u64);
    // The output alone is over 10 MiB on disk and its points 10 million rows
    // of 21 columns; the merge holds a chunk, a batch and a row group.
    assert!(used < 160 * MIB, "the merge held {} MiB", used / MIB);
    MetricPartReader::open(part_dir(parts, 100), &meta)
        .unwrap()
        .verify()
        .unwrap();
}

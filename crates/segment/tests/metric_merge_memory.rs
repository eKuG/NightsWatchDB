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

fn peaks_as_inputs_grow(chunk: usize) {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    // Held fixed: the number of series (200), the points of each (4,000) so
    // 800,000 points in all, the points' times, the chunk (whole for one
    // input and a sixteenth each for sixteen) and the writer's options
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
        let (used, meta, stats) = merge_peak(&readers, parts, 100, chunk);
        assert_eq!(meta.rows, SERIES as u64 * PER_SERIES as u64);
        assert_eq!(stats.duplicates_dropped, 0);
        eprintln!(
            "chunk {} KiB, {n:>2} inputs of {} points, {} KiB on disk: the merge held {} KiB at its peak",
            chunk / 1024,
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
    // What must not happen is growth with the number of inputs. A peak that
    // falls as the inputs grow (each input's range is a smaller share of the
    // chunk) is fine.
    let (one, high) = (peaks[0] as f64, *peaks.iter().max().unwrap() as f64);
    assert!(
        high <= one * 1.10,
        "a peak is more than 10% above the peak of one input at a chunk of {chunk}: {peaks:?}"
    );
}

#[test]
fn metric_merge_peak_memory_is_flat_as_inputs_grow() {
    peaks_as_inputs_grow(CHUNK);
}

// Points of an exponential histogram with 160 buckets (the default bucket limit
// of the OpenTelemetry SDKs) hold over 1 KiB, and one may hold thousands of
// buckets. Ranges are sized by the bytes of a row, so the peak must follow the
// chunk, not the size of a point.
mod point_size {
    use super::*;

    const SERIES: usize = 40;
    const PER_SERIES: i64 = 500;

    fn writer_options() -> WriterOptions {
        WriterOptions {
            row_group_bytes: MIB,
            ..WriterOptions::default()
        }
    }

    fn point(k: i64, buckets: usize) -> Pt {
        let time_ns = WINDOW_START + k * 1_000_000;
        if buckets > 0 {
            Pt {
                time_ns,
                count: Some(buckets as u64),
                scale: Some(0),
                zero_count: Some(0),
                zero_threshold: Some(0.0),
                positive_offset: Some(0),
                negative_offset: Some(0),
                positive_counts: Some(vec![1; buckets]),
                negative_counts: Some(vec![]),
                ..Pt::default()
            }
        } else {
            Pt {
                time_ns,
                int_value: Some(k),
                ..Pt::default()
            }
        }
    }

    fn write_input(
        parts: &Path,
        id: u64,
        ids: &[[u8; 16]],
        per_series: i64,
        j: i64,
        buckets: usize,
    ) -> PartMeta {
        let histogram = buckets > 0;
        let mut w =
            MetricPartWriter::create(parts, id, WINDOW_START, WINDOW_NS, writer_options()).unwrap();
        for sid in ids {
            w.series(&SeriesRow {
                name: "m",
                kind: if histogram { 10 } else { 5 },
                temporality: if histogram { 1 } else { 0 },
                monotonic: false,
                unit: "1",
                series_id: *sid,
                description: None,
                metadata: None,
                origin: Origin::default(),
                attrs: &[0x0a, 1, 1, 7],
            })
            .unwrap();
            let pts: Vec<Pt> = (0..per_series)
                .filter(|k| k % 2 == j)
                .map(|k| point(k, buckets))
                .collect();
            for c in pts.chunks(64) {
                w.points(&batch(c)).unwrap();
            }
        }
        w.finish(0).unwrap()
    }

    /// The peak of merging two inputs that hold `SERIES` series of
    /// `per_series` points of `buckets` buckets between them, at `chunk`.
    pub fn merge_peak_of(buckets: usize, per_series: i64, chunk: usize) -> usize {
        let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        let tmp = tempfile::tempdir().unwrap();
        let parts = tmp.path();
        let mut rng = StdRng::seed_from_u64(7);
        let ids = ids(&mut rng, SERIES, &[[1, 2, 3, 4]]);
        let readers: Vec<MetricPartReader> = (0..2)
            .map(|j| {
                let meta = write_input(parts, j as u64 + 1, &ids, per_series, j, buckets);
                MetricPartReader::open(part_dir(parts, meta.part_id), &meta).unwrap()
            })
            .collect();
        let (used, meta, _) = merge_peak(&readers, parts, 100, chunk);
        assert_eq!(meta.rows, SERIES as u64 * per_series as u64);
        MetricPartReader::open(part_dir(parts, 100), &meta)
            .unwrap()
            .verify()
            .unwrap();
        used
    }

    #[test]
    pub fn merge_peak_follows_the_chunk_whatever_a_point_weighs() {
        // Same series, same point count, same times, same chunk and writer:
        // only the size of a point changes. The peak stays near that of
        // number points plus a few chunks (a range of each of two inputs, the
        // output batch and its copy) plus what the writer holds for bigger
        // rows (four times its 1 MiB row group: the rows buffered, the
        // columns being encoded and the pages).
        let numbers = merge_peak_of(0, PER_SERIES, CHUNK);
        let bound = numbers + 4 * CHUNK + 4 * MIB;
        let mut over = Vec::new();
        for buckets in [160usize, 640] {
            let used = merge_peak_of(buckets, PER_SERIES, CHUNK);
            eprintln!(
                "chunk {CHUNK}: number points {numbers} B, {buckets}-bucket points {used} B \
                 ({:.1}x), bound {bound} B",
                used as f64 / numbers as f64
            );
            if used > bound {
                over.push(format!("{buckets} buckets: {used} > {bound}"));
            }
        }
        assert!(over.is_empty(), "{}", over.join("\n"));
    }

    #[test]
    pub fn a_point_larger_than_the_chunk_still_merges_one_row_per_range() {
        // A point of 20,000 buckets is about 160 KiB as stored, more than the
        // whole chunk of 16 KiB: every range is then one row. The bound is
        // then not the chunk but the rows that must be in hand at once: one
        // range of one row for each input, an output batch of one run and its
        // copy, and what the writer holds. It must not grow with the number
        // of points (tripling them may not double the peak).
        let few = merge_peak_of(20_000, 20, 16 * 1024);
        let many = merge_peak_of(20_000, 60, 16 * 1024);
        eprintln!(
            "chunk 16 KiB, 20,000-bucket points: 20 per series {few} B, 60 per series {many} B"
        );
        assert!(many <= few * 2, "{few} -> {many}");
    }
}

// Number points and histogram points in one row group. The points table is
// sorted by stream, so the histogram points of a stream sit together in a row
// group that is mostly small number points, and the average row of the group
// is nothing like a histogram point. Every input reaches that stream at the
// same moment of the merge, so a range sized by the average is many times the
// plan in every input at once.
mod mixed_row_group {
    use super::*;

    /// Number streams, their series, and the points of a series in one input.
    const NUMBER_STREAMS: usize = 4;
    const SERIES_PER_STREAM: usize = 5;
    const NUMBER_POINTS: i64 = 1_000;
    /// The histogram stream: one series of 160-bucket points in each input,
    /// about a twentieth of the rows and over half of the bytes of the group.
    const HISTOGRAM_POINTS: i64 = 1_000;
    /// The chunk of the merges, and the row group bytes of the output.
    const MIX_CHUNK: usize = 512 * 1024;
    const OUT_GROUP: usize = 512 * 1024;

    fn out_options() -> WriterOptions {
        WriterOptions {
            row_group_bytes: OUT_GROUP,
            ..WriterOptions::default()
        }
    }

    fn point(time_ns: i64, k: i64, buckets: usize) -> Pt {
        if buckets == 0 {
            return Pt {
                time_ns,
                int_value: Some(k),
                ..Pt::default()
            };
        }
        Pt {
            time_ns,
            count: Some(buckets as u64),
            scale: Some(0),
            zero_count: Some(0),
            zero_threshold: Some(0.0),
            positive_offset: Some(0),
            negative_offset: Some(0),
            positive_counts: Some(vec![1; buckets]),
            negative_counts: Some(vec![]),
            ..Pt::default()
        }
    }

    /// Input `id` of `n`: points at the times `k * n + id - 1`. Streams `a0`
    /// to `a3` hold number points; the last stream, `z`, holds `buckets`-bucket
    /// points (number points when `buckets` is 0). The default writer options
    /// close a row group at 1,048,576 rows or 64 MiB of values, both far
    /// away, so the input has one row group.
    fn write_input(parts: &Path, id: u64, n: i64, ids: &[[u8; 16]], buckets: usize) -> PartMeta {
        let j = id as i64 - 1;
        let mut w =
            MetricPartWriter::create(parts, id, WINDOW_START, WINDOW_NS, WriterOptions::default())
                .unwrap();
        for s in 0..=NUMBER_STREAMS {
            let last = s == NUMBER_STREAMS;
            let name = if last {
                "z".to_string()
            } else {
                format!("a{s}")
            };
            let (per, series) = if last {
                (HISTOGRAM_POINTS, 1)
            } else {
                (NUMBER_POINTS, SERIES_PER_STREAM)
            };
            let histogram = last && buckets > 0;
            for sid in ids.iter().skip(s * SERIES_PER_STREAM).take(series) {
                w.series(&SeriesRow {
                    name: &name,
                    kind: if histogram { 10 } else { 5 },
                    temporality: if histogram { 1 } else { 0 },
                    monotonic: false,
                    unit: "1",
                    series_id: *sid,
                    description: None,
                    metadata: None,
                    origin: Origin::default(),
                    attrs: &[0x0a, 1, 1, 7],
                })
                .unwrap();
                let pts: Vec<Pt> = (0..per)
                    .map(|k| {
                        point(
                            WINDOW_START + (k * n + j) * STEP_NS,
                            k,
                            if last { buckets } else { 0 },
                        )
                    })
                    .collect();
                for c in pts.chunks(64) {
                    w.points(&batch(c)).unwrap();
                }
            }
        }
        w.finish(0).unwrap()
    }

    /// The peak of merging `n` inputs of that shape at `MIX_CHUNK`; with
    /// `buckets` of 0 the last stream holds number points too.
    fn merge_peak_of(n: u64, buckets: usize) -> usize {
        let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        let tmp = tempfile::tempdir().unwrap();
        let parts = tmp.path();
        let mut rng = StdRng::seed_from_u64(11);
        let ids = ids(
            &mut rng,
            (NUMBER_STREAMS + 1) * SERIES_PER_STREAM,
            &[[1, 2, 3, 4]],
        );
        let readers: Vec<MetricPartReader> = (1..=n)
            .map(|id| {
                let meta = write_input(parts, id, n as i64, &ids, buckets);
                MetricPartReader::open(part_dir(parts, id), &meta).unwrap()
            })
            .collect();
        if buckets > 0 {
            // The two kinds of point are in one row group of the table.
            use parquet::file::reader::{FileReader, SerializedFileReader};
            let f = std::fs::File::open(part_dir(parts, 1).join("points.parquet")).unwrap();
            let meta = SerializedFileReader::new(f).unwrap().metadata().clone();
            assert_eq!(meta.num_row_groups(), 1);
            let g = meta.row_group(0);
            eprintln!(
                "row group: {} rows, {} B per row on average",
                g.num_rows(),
                g.total_byte_size() / g.num_rows()
            );
        }
        let refs: Vec<&MetricPartReader> = readers.iter().collect();
        let options = MergeOptions {
            writer: out_options(),
            chunk_bytes: MIX_CHUNK,
            verify_inputs: false,
            ..MergeOptions::default()
        };
        let before = live();
        reset_peak();
        let (meta, _) =
            merge_metric_parts(&refs, parts, 100, WINDOW_START, WINDOW_NS, options).unwrap();
        let used = (peak() - before) as usize;
        let per_input = (NUMBER_STREAMS * SERIES_PER_STREAM) as u64 * NUMBER_POINTS as u64
            + HISTOGRAM_POINTS as u64;
        assert_eq!(meta.rows, n * per_input);
        MetricPartReader::open(part_dir(parts, 100), &meta)
            .unwrap()
            .verify()
            .unwrap();
        used
    }

    #[test]
    fn merge_peak_follows_the_chunk_when_big_points_share_a_row_group_with_small() {
        // Same inputs, same chunk and writer; only the last stream's points
        // change from numbers to 160-bucket histograms. The peak may exceed
        // that of numbers by a few chunks (a range of each input, the output
        // batch and its copy) and by what the writer holds for bigger rows
        // (four times its row group).
        let mut over = Vec::new();
        for n in [8u64, 32] {
            let numbers = merge_peak_of(n, 0);
            let mixed = merge_peak_of(n, 160);
            let bound = numbers + 4 * MIX_CHUNK + 4 * OUT_GROUP;
            eprintln!(
                "{n} inputs, chunk {MIX_CHUNK}: numbers only {numbers} B, with histograms \
                 {mixed} B ({:.1}x), bound {bound} B",
                mixed as f64 / numbers as f64
            );
            if mixed > bound {
                over.push(format!("{n} inputs: {mixed} > {bound}"));
            }
        }
        assert!(over.is_empty(), "{}", over.join("\n"));
    }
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

//! Merging metric parts: the output is the part a flush of every input's
//! points at once would write, with a point that two inputs hold kept once
//! (the earliest input's), and every input is read front to back in ranges.

mod metric_support;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use metric_support::*;
use nwdb_core::Error;
use nwdb_segment::{MergeOptions, MetricPartReader, WriterOptions, merge_metric_parts};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

fn open(parts: &Path, id: u64, meta: &nwdb_core::PartMeta) -> MetricPartReader {
    MetricPartReader::open(part_dir(parts, id), meta).unwrap()
}

/// Writes each model as the part `1 + its position` and opens it.
fn write_inputs(parts: &Path, inputs: &[Vec<SeriesModel>]) -> Vec<MetricPartReader> {
    inputs
        .iter()
        .enumerate()
        .map(|(i, m)| {
            let id = i as u64 + 1;
            let meta = write_part(parts, id, m, 512, WriterOptions::default());
            open(parts, id, &meta)
        })
        .collect()
}

fn merge(
    readers: &[MetricPartReader],
    parts: &Path,
    id: u64,
    options: MergeOptions,
) -> nwdb_core::Result<(nwdb_core::PartMeta, nwdb_segment::MergeStats)> {
    let refs: Vec<&MetricPartReader> = readers.iter().collect();
    merge_metric_parts(&refs, parts, id, WINDOW_START, WINDOW_NS, options)
}

/// Spreads the series of `base` over `n` inputs: each series goes to a random
/// set of them, and each of its points to one or several of that set. A copy
/// of a point differs between inputs (`start_ns`), and so does the first row
/// of a series (`description`, `metadata`, `attrs`), so that the input a value
/// comes from shows.
fn split(rng: &mut StdRng, base: &[SeriesModel], n: usize) -> Vec<Vec<SeriesModel>> {
    let mut inputs: Vec<Vec<SeriesModel>> = vec![Vec::new(); n];
    for s in base {
        let mut set: Vec<usize> = (0..n).filter(|_| rng.random_bool(0.5)).collect();
        if set.is_empty() {
            set.push(rng.random_range(0..n));
        }
        let mut pts: Vec<Vec<Pt>> = vec![Vec::new(); n];
        for p in &s.pts {
            let owners: Vec<usize> = if rng.random_bool(0.25) {
                let mut o: Vec<usize> = set
                    .iter()
                    .copied()
                    .filter(|_| rng.random_bool(0.6))
                    .collect();
                if o.is_empty() {
                    o.push(set[0]);
                }
                o
            } else {
                vec![set[rng.random_range(0..set.len())]]
            };
            for j in owners {
                let mut copy = p.clone();
                copy.start_ns += j as i64;
                pts[j].push(copy);
            }
        }
        for (j, pts) in pts.into_iter().enumerate() {
            if pts.is_empty() {
                continue;
            }
            let mut copy = s.clone();
            copy.description = (j % 2 == 0).then(|| format!("d{j}"));
            copy.metadata = Some(vec![j as u8]);
            copy.attrs = vec![0x0a, 2, j as u8, 7];
            copy.pts = pts;
            inputs[j].push(copy);
        }
    }
    inputs
}

/// A series' first row, and its points by time.
type Taken = (SeriesModel, BTreeMap<i64, Pt>);

/// The series of all inputs as one model in part order, built by the rule
/// directly: a series' row from the first input that has it, a point from the
/// first input that has one at its time. The second number is the points
/// dropped.
fn union(inputs: &[Vec<SeriesModel>]) -> (Vec<SeriesModel>, u64) {
    let mut by_key: BTreeMap<(Stream, [u8; 16]), Taken> = BTreeMap::new();
    let mut total = 0u64;
    for input in inputs {
        for s in input {
            total += s.pts.len() as u64;
            let e = by_key
                .entry((s.stream.clone(), s.id))
                .or_insert_with(|| (s.clone(), BTreeMap::new()));
            for p in &s.pts {
                e.1.entry(p.time_ns).or_insert_with(|| p.clone());
            }
        }
    }
    let mut kept = 0u64;
    let model = by_key
        .into_values()
        .map(|(mut s, pts)| {
            kept += pts.len() as u64;
            s.pts = pts.into_values().collect();
            s
        })
        .collect();
    (model, total - kept)
}

#[test]
fn merge_equals_a_flush_of_all_inputs() {
    for seed in 0..16u64 {
        let mut rng = StdRng::seed_from_u64(seed);
        let n = rng.random_range(1..=6);
        let streams = rng.random_range(1..8);
        let base = generate(&mut rng, streams, 8, 40);
        let inputs = split(&mut rng, &base, n);
        let (want, dropped) = union(&inputs);
        let tmp = tempfile::tempdir().unwrap();
        let parts = tmp.path();
        let readers = write_inputs(parts, &inputs);
        // Ranges of one row, of a few rows and of many.
        let chunk_bytes = [1, 1_000, 1 << 20][seed as usize % 3];
        let (meta, stats) = merge(
            &readers,
            parts,
            100,
            MergeOptions {
                chunk_bytes,
                level: 2,
                ..MergeOptions::default()
            },
        )
        .unwrap();
        let merged = open(parts, 100, &meta);
        merged.verify().unwrap();

        let flush_meta = write_part(parts, 101, &want, 4096, WriterOptions::default());
        let flush = open(parts, 101, &flush_meta);
        let ctx = format!("seed {seed}, {n} inputs, chunk {chunk_bytes}");
        assert_eq!(read_series(&merged), read_series(&flush), "{ctx}");
        assert_eq!(read_series(&merged), expected_series(&want), "{ctx}");
        assert_eq!(read_points(&merged), read_points(&flush), "{ctx}");
        assert_eq!(all_streams(&merged), all_streams(&flush), "{ctx}");
        assert_eq!(meta.rows, flush_meta.rows, "{ctx}");
        assert_eq!(meta.traces, flush_meta.traces, "{ctx}");
        assert_eq!(meta.min_start_ns, flush_meta.min_start_ns, "{ctx}");
        assert_eq!(meta.max_end_ns, flush_meta.max_end_ns, "{ctx}");
        assert_eq!(meta.level, 2, "{ctx}");
        assert_eq!(stats.inputs, n, "{ctx}");
        assert_eq!(stats.duplicates_dropped, dropped, "{ctx}");
        assert_eq!(stats.rows_out, meta.rows, "{ctx}");
        assert_eq!(stats.rows_in, meta.rows + dropped, "{ctx}");
        assert_eq!(stats.traces, meta.traces, "{ctx}");
    }
}

/// One series `m`, with an `int_value` at each of `(time, value)`.
fn one_series(points: &[(i64, i64)]) -> Vec<SeriesModel> {
    vec![SeriesModel {
        stream: Stream {
            name: "m".into(),
            kind: 5,
            temporality: 0,
            monotonic: false,
            unit: "1".into(),
        },
        id: [7; 16],
        description: None,
        metadata: None,
        origin: OriginOwned::default(),
        attrs: vec![0x0a, 1, 1, 7],
        pts: points
            .iter()
            .map(|&(t, v)| Pt {
                time_ns: WINDOW_START + t,
                int_value: Some(v),
                ..Pt::default()
            })
            .collect(),
    }]
}

fn values(r: &MetricPartReader) -> Vec<(i64, i64)> {
    let b = read_points(r);
    let times = b.column(0).as_primitive::<Int64Type>();
    let ints = b
        .column_by_name("int_value")
        .unwrap()
        .as_primitive::<Int64Type>();
    (0..b.num_rows())
        .map(|i| (times.value(i) - WINDOW_START, ints.value(i)))
        .collect()
}

#[test]
fn duplicates_keep_the_earliest_input_and_are_counted() {
    let tmp = tempfile::tempdir().unwrap();
    let parts = tmp.path();
    let inputs = [
        one_series(&[(1, 1), (2, 2)]),
        one_series(&[(2, 20), (3, 30)]),
        one_series(&[(1, 100), (3, 300), (4, 400)]),
    ];
    let readers = write_inputs(parts, &inputs);
    let (meta, stats) = merge(&readers, parts, 10, MergeOptions::default()).unwrap();
    assert_eq!(stats.duplicates_dropped, 3);
    assert_eq!((meta.rows, meta.traces), (4, 1));
    assert_eq!(
        values(&open(parts, 10, &meta)),
        [(1, 1), (2, 2), (3, 30), (4, 400)]
    );

    // The same parts in another order: the earliest is another input.
    let refs = [&readers[2], &readers[1], &readers[0]];
    let (meta, stats) = merge_metric_parts(
        &refs,
        parts,
        11,
        WINDOW_START,
        WINDOW_NS,
        MergeOptions::default(),
    )
    .unwrap();
    assert_eq!(stats.duplicates_dropped, 3);
    assert_eq!(
        values(&open(parts, 11, &meta)),
        [(1, 100), (2, 20), (3, 300), (4, 400)]
    );
}

/// The bytes per row the merge sizes a range of a table of part `id` with: the
/// uncompressed bytes per row of its one row group, but not fewer than `least`
/// (256 for a series row, 64 for a point).
fn bytes_per_row(parts: &Path, id: u64, file: &str, least: u64) -> u64 {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    let f = std::fs::File::open(part_dir(parts, id).join(file)).unwrap();
    let meta = SerializedFileReader::new(f).unwrap().metadata().clone();
    assert_eq!(meta.num_row_groups(), 1);
    let g = meta.row_group(0);
    (g.total_byte_size() as u64 / g.num_rows() as u64).max(least)
}

#[test]
fn merge_reads_each_input_front_to_back_in_chunks() {
    const SERIES: usize = 600;
    const POINTS: i64 = 4;
    let mut rng = StdRng::seed_from_u64(3);
    let all_ids = ids(&mut rng, SERIES, &[[1, 2, 3, 4], [5, 6, 7, 8]]);
    // Every input holds every series, with points of its own times.
    let inputs: Vec<Vec<SeriesModel>> = (0..3i64)
        .map(|j| {
            all_ids
                .iter()
                .map(|&id| {
                    let mut s = one_series(&[]).remove(0);
                    s.id = id;
                    s.pts = (0..POINTS)
                        .map(|k| Pt {
                            time_ns: WINDOW_START + (k * 3 + j) * 1_000,
                            int_value: Some(k),
                            ..Pt::default()
                        })
                        .collect();
                    s
                })
                .collect()
        })
        .collect();
    let tmp = tempfile::tempdir().unwrap();
    let parts = tmp.path();
    let readers = write_inputs(parts, &inputs);
    let before: Vec<_> = readers.iter().map(|r| r.reads()).collect();
    // Three inputs: a range of 100 series rows per input, at the bytes a row
    // takes in the first input's series table; a range of points is as many
    // rows as fit the same bytes at the bytes a point takes.
    let series_row = bytes_per_row(parts, 1, "series.parquet", 256);
    let chunk_bytes = (3 * 100 * series_row) as usize;
    let (meta, stats) = merge(
        &readers,
        parts,
        10,
        MergeOptions {
            chunk_bytes,
            ..MergeOptions::default()
        },
    )
    .unwrap();
    assert_eq!(stats.duplicates_dropped, 0);
    assert_eq!(meta.rows, 3 * SERIES as u64 * POINTS as u64);
    for (i, (r, before)) in readers.iter().zip(before).enumerate() {
        let (series_ranges, point_ranges) = (
            r.reads().series_ranges - before.series_ranges,
            r.reads().point_ranges - before.point_ranges,
        );
        eprintln!("series ranges {series_ranges}, point ranges {point_ranges}");
        let id = i as u64 + 1;
        let run = chunk_bytes as u64 / 3;
        let series_range = run / bytes_per_row(parts, id, "series.parquet", 256);
        let point_range = run / bytes_per_row(parts, id, "points.parquet", 64);
        // 600 series rows and 2,400 points in ranges of that many rows. A
        // read of each series on its own would be 600 ranges of each.
        assert_eq!(series_ranges, (SERIES as u64).div_ceil(series_range));
        assert_eq!(
            point_ranges,
            (SERIES as u64 * POINTS as u64).div_ceil(point_range)
        );
        assert!(series_ranges > 1 && point_ranges > 1 && point_ranges < 100);
        // Each row exactly once.
        assert_eq!(
            r.reads().series_rows_read - before.series_rows_read,
            SERIES as u64
        );
        assert_eq!(
            r.reads().point_rows_read - before.point_rows_read,
            SERIES as u64 * POINTS as u64
        );
    }
}

#[test]
fn stop_flag_is_honoured_between_chunks() {
    let mut rng = StdRng::seed_from_u64(5);
    // Two inputs of 100,000 points, read 64 points at a time.
    let ids = ids(&mut rng, 100, &[[1, 2, 3, 4]]);
    let inputs: Vec<Vec<SeriesModel>> = (0..2i64)
        .map(|j| {
            ids.iter()
                .map(|&id| {
                    let mut s = one_series(&[]).remove(0);
                    s.id = id;
                    s.pts = (0..1000i64)
                        .map(|k| Pt {
                            time_ns: WINDOW_START + k * 2_000 + j,
                            int_value: Some(k),
                            ..Pt::default()
                        })
                        .collect();
                    s
                })
                .collect()
        })
        .collect();
    let tmp = tempfile::tempdir().unwrap();
    let parts = tmp.path();
    let readers = write_inputs(parts, &inputs);
    let dir_entries = || std::fs::read_dir(parts).unwrap().count();
    let small = MergeOptions {
        chunk_bytes: 2 * 64 * 64,
        ..MergeOptions::default()
    };
    let is_stop = |e: &Error| matches!(e, Error::Unavailable(m) if m == "the merge was stopped");

    // Set before it starts: nothing is read or written.
    let stop = Arc::new(AtomicBool::new(true));
    let err = merge(
        &readers,
        parts,
        10,
        MergeOptions {
            stop: Some(stop),
            ..small.clone()
        },
    )
    .unwrap_err();
    assert!(is_stop(&err), "{err}");
    assert_eq!(readers[0].reads().point_ranges, 0);
    assert_eq!(dir_entries(), 2);

    // Set after a few ranges have been read: the merge stops with most of
    // the points unread, and leaves no directory.
    let stop = Arc::new(AtomicBool::new(false));
    let done = AtomicBool::new(false);
    let err = std::thread::scope(|s| {
        s.spawn(|| {
            while readers[0].reads().point_ranges < 3 && !done.load(Ordering::Relaxed) {
                std::thread::yield_now();
            }
            stop.store(true, Ordering::Relaxed);
        });
        let result = merge(
            &readers,
            parts,
            11,
            MergeOptions {
                stop: Some(stop.clone()),
                ..small.clone()
            },
        );
        done.store(true, Ordering::Relaxed);
        result.unwrap_err()
    });
    assert!(is_stop(&err), "{err}");
    let read = readers[0].reads().point_rows_read;
    assert!(read < readers[0].meta().rows / 2, "{read} points read");
    assert_eq!(dir_entries(), 2);
}

#[test]
fn a_damaged_input_is_corrupt_naming_it() {
    let mut rng = StdRng::seed_from_u64(9);
    let base = generate(&mut rng, 3, 6, 30);
    let inputs = split(&mut rng, &base, 3);
    let tmp = tempfile::tempdir().unwrap();
    let parts = tmp.path();
    let metas: Vec<_> = inputs
        .iter()
        .enumerate()
        .map(|(i, m)| write_part(parts, i as u64 + 1, m, 64, WriterOptions::default()))
        .collect();
    // A byte among the first pages of the points of the second input, which
    // opening does not read.
    let file = part_dir(parts, 2).join("points.parquet");
    let mut bytes = std::fs::read(&file).unwrap();
    let at = 100;
    bytes[at] ^= 0x55;
    std::fs::write(&file, bytes).unwrap();
    let readers: Vec<_> = metas
        .iter()
        .enumerate()
        .map(|(i, m)| open(parts, i as u64 + 1, m))
        .collect();
    let err = merge(&readers, parts, 10, MergeOptions::default()).unwrap_err();
    let Error::Corrupt(message) = &err else {
        panic!("expected Corrupt, got {err:?}");
    };
    let dir = part_dir(parts, 2);
    assert!(message.contains("merge input 1"), "{message}");
    assert!(message.contains(&dir.display().to_string()), "{message}");
    assert_eq!(std::fs::read_dir(parts).unwrap().count(), 3);
}

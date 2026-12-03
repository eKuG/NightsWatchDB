//! Pins the Parquet settings that decide the size of a metric part: the
//! encoding of each column, the row groups and the pages. The settings are
//! recorded in the file, so a reader needs no knowledge of them; these tests
//! keep a change of the writer's defaults from undoing them unnoticed.

mod metric_support;

use metric_support::*;
use nwdb_segment::{MetricPartReader, POINTS_FILE, SERIES_FILE, WriterOptions};
use parquet::basic::{Compression, Encoding};
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use rand::SeedableRng;
use rand::rngs::StdRng;
use std::path::Path;

fn metadata(path: &Path) -> ParquetMetaData {
    let file = std::fs::File::open(path).unwrap();
    ParquetMetaDataReader::new()
        .parse_and_finish(&file)
        .unwrap()
}

/// What the file says about each column of its first row group: the name of
/// its top-level field, whether it has a dictionary page, and its encodings.
fn columns(path: &Path) -> Vec<(String, bool, Vec<Encoding>)> {
    let meta = metadata(path);
    meta.row_group(0)
        .columns()
        .iter()
        .map(|c| {
            (
                c.column_path().parts()[0].clone(),
                c.dictionary_page_offset().is_some(),
                c.encodings().collect(),
            )
        })
        .collect()
}

/// One series of every kind, with every column of the points table holding
/// values somewhere.
fn all_kinds(rng: &mut StdRng) -> Vec<SeriesModel> {
    let mut model = Vec::new();
    for (i, kind) in [5u8, 7, 9, 10, 11].into_iter().enumerate() {
        let mut s = generate(rng, 1, 1, 1).remove(0);
        s.stream = Stream {
            name: format!("m{i}"),
            kind,
            temporality: if kind == 5 || kind == 11 { 0 } else { 1 },
            monotonic: kind == 7,
            unit: "1".into(),
        };
        s.pts = (0..300)
            .map(|k| {
                let mut p = Pt::random(rng, kind, WINDOW_START + k * 60_000_000_000 / 10);
                p.exemplars = Some(vec![3, 0x0a, 1, k as u8]);
                if kind == 9 {
                    p.min = Some(1.0);
                    p.max = Some(2.0);
                }
                p
            })
            .collect();
        model.push(s);
    }
    model
}

#[test]
fn metric_parquet_settings_are_the_measured_ones() {
    let mut rng = StdRng::seed_from_u64(1);
    let model = all_kinds(&mut rng);
    let tmp = tempfile::tempdir().unwrap();
    let meta = write_part(tmp.path(), 1, &model, 100, WriterOptions::default());
    let dir = part_dir(tmp.path(), 1);

    let has = |e: &[Encoding], x: Encoding| e.contains(&x);
    let series = columns(&dir.join(SERIES_FILE));
    let points = columns(&dir.join(POINTS_FILE));
    assert_eq!(series.len(), 18);
    assert_eq!(points.len(), 21);
    for (name, dictionary, e) in &points {
        let what = format!("points.parquet: {name}");
        match name.as_str() {
            // Byte-stream-split, no dictionary to outgrow.
            "time_ns" => {
                assert!(!dictionary, "{what}");
                assert!(has(e, Encoding::BYTE_STREAM_SPLIT), "{what}");
            }
            // A dictionary, and byte-stream-split for when it outgrows its page.
            "start_ns" => {
                assert!(*dictionary, "{what}");
                assert!(has(e, Encoding::RLE_DICTIONARY), "{what}: {e:?}");
                assert!(
                    !has(e, Encoding::BYTE_STREAM_SPLIT),
                    "{what}: not outgrown here"
                );
            }
            "flags" | "bounds" | "scale" | "zero_threshold" | "positive_offset"
            | "negative_offset" => {
                assert!(*dictionary, "{what}");
                assert!(has(e, Encoding::RLE_DICTIONARY), "{what}: {e:?}");
            }
            "int_value" | "double_value" | "sum" | "min" | "max" => {
                assert!(!dictionary, "{what}");
                assert!(has(e, Encoding::BYTE_STREAM_SPLIT), "{what}: {e:?}");
            }
            "count" | "zero_count" | "bucket_counts" | "positive_counts" | "negative_counts"
            | "quantiles" | "quantile_values" | "exemplars" => {
                assert!(!dictionary, "{what}");
                assert!(has(e, Encoding::PLAIN), "{what}: {e:?}");
                assert!(!has(e, Encoding::BYTE_STREAM_SPLIT), "{what}: {e:?}");
                assert!(!has(e, Encoding::DELTA_BINARY_PACKED), "{what}: {e:?}");
            }
            other => panic!("unexpected column {other}"),
        }
    }
    for (name, dictionary, e) in &series {
        let what = format!("series.parquet: {name}");
        match name.as_str() {
            "series_id" | "attrs" | "metadata" | "monotonic" => {
                assert!(!dictionary, "{what}");
                assert!(has(e, Encoding::PLAIN), "{what}: {e:?}");
            }
            "first_point" => {
                assert!(!dictionary, "{what}");
                assert!(has(e, Encoding::DELTA_BINARY_PACKED), "{what}: {e:?}");
            }
            _ => {
                assert!(*dictionary, "{what}");
                assert!(has(e, Encoding::RLE_DICTIONARY), "{what}: {e:?}");
            }
        }
    }

    // Page statistics (the column index) are off everywhere, the offset index
    // is on, chunk statistics are on except for the raw binary columns, and
    // every page is compressed with zstd.
    for file in [SERIES_FILE, POINTS_FILE] {
        let m = metadata(&dir.join(file));
        for c in m.row_group(0).columns() {
            let name = c.column_path().string();
            let what = format!("{file}: {name}");
            assert!(c.column_index_offset().is_none(), "{what}");
            assert!(c.offset_index_offset().is_some(), "{what}");
            assert!(matches!(c.compression(), Compression::ZSTD(_)), "{what}");
            let raw = ["attrs", "metadata", "exemplars", "resource", "scope"];
            let root = c.column_path().parts()[0].as_str();
            assert_eq!(c.statistics().is_none(), raw.contains(&root), "{what}");
        }
    }

    // A reader that knows nothing of the settings gets every value back.
    let r = MetricPartReader::open(&dir, &meta).unwrap();
    r.verify().unwrap();
    assert_eq!(read_points(&r), expected_points(&model));
    assert_eq!(read_series(&r), expected_series(&model));
}

#[test]
fn a_start_time_dictionary_that_outgrows_its_page_falls_back_to_byte_stream_split() {
    // The dictionary of a column may take 4 MiB: 524,288 distinct i64 values.
    // Delta temporality gives each point its own start. 600,000 points, each
    // with a start of its own, in one series and one row group.
    let n = 600_000i64;
    let mut s = generate(&mut StdRng::seed_from_u64(5), 1, 1, 1).remove(0);
    s.stream.kind = 5;
    s.stream.temporality = 0;
    s.pts = (0..n)
        .map(|k| Pt {
            time_ns: WINDOW_START + k * 1_000,
            start_ns: WINDOW_START + k * 1_000 - 7 * k,
            int_value: Some(k),
            ..Pt::default()
        })
        .collect();
    let tmp = tempfile::tempdir().unwrap();
    let model = [s];
    let meta = write_part(tmp.path(), 1, &model, 8_192, WriterOptions::default());
    let dir = part_dir(tmp.path(), 1);
    let m = metadata(&dir.join(POINTS_FILE));
    assert_eq!(m.num_row_groups(), 1);
    for (name, dictionary, e) in columns(&dir.join(POINTS_FILE)) {
        match name.as_str() {
            "start_ns" => {
                // It began as a dictionary and went on as byte-stream-split,
                // not as PLAIN: its data pages are of these two encodings only.
                assert!(dictionary);
                assert!(e.contains(&Encoding::RLE_DICTIONARY), "{e:?}");
                assert!(e.contains(&Encoding::BYTE_STREAM_SPLIT), "{e:?}");
                let c = m
                    .row_group(0)
                    .columns()
                    .iter()
                    .find(|c| c.column_path().string() == "start_ns")
                    .unwrap();
                if let Some(stats) = c.page_encoding_stats() {
                    for s in stats {
                        if format!("{:?}", s.page_type).contains("DATA") {
                            assert_ne!(s.encoding, Encoding::PLAIN, "{stats:?}");
                        }
                    }
                }
            }
            "time_ns" => {
                assert!(!dictionary);
                assert!(e.contains(&Encoding::BYTE_STREAM_SPLIT), "{e:?}");
            }
            _ => {}
        }
    }
    let r = MetricPartReader::open(&dir, &meta).unwrap();
    r.verify().unwrap();
    assert_eq!(read_points(&r), expected_points(&model));
}

#[test]
fn row_groups_are_cut_by_bytes_including_list_values() {
    // A point of one million buckets is 8 MB of values.
    let buckets = 1_000_000usize;
    let point = |k: i64| Pt {
        time_ns: WINDOW_START + k,
        count: Some(1),
        bucket_counts: Some(vec![k as u64 + 1; buckets]),
        bounds: Some(vec![0.5; buckets - 1]),
        ..Pt::default()
    };
    let mut s = generate(&mut StdRng::seed_from_u64(9), 1, 1, 1).remove(0);
    s.stream.kind = 9;
    s.stream.temporality = 1;
    s.pts = (0..6).map(point).collect();
    let tmp = tempfile::tempdir().unwrap();
    let model = [s];
    let groups = |bytes: usize, id: u64| -> Vec<i64> {
        let opts = WriterOptions {
            row_group_bytes: bytes,
            ..WriterOptions::default()
        };
        // One point at a time, as the engine's batches are cut by bytes too.
        let meta = write_part(tmp.path(), id, &model, 1, opts);
        let dir = part_dir(tmp.path(), id);
        let rows: Vec<i64> = metadata(&dir.join(POINTS_FILE))
            .row_groups()
            .iter()
            .map(|g| g.num_rows())
            .collect();
        let r = MetricPartReader::open(&dir, &meta).unwrap();
        r.verify().unwrap();
        let back = r
            .point_rows(0, 6, Some(&["time_ns", "bucket_counts"]))
            .unwrap();
        let rows_back: usize = back.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows_back, 6);
        rows
    };
    // Each point counts for 16 MB (two lists of a million elements), so a
    // bound of 20 MB closes a group after two points. Counting 64 bytes a point
    // would have left all six in one group.
    assert_eq!(groups(20 << 20, 1), [2, 2, 2]);
    // A bound below one point makes each point a group of its own: a row
    // larger than the bound is never split and never held with others.
    assert_eq!(groups(1_000, 2), [1, 1, 1, 1, 1, 1]);
    // Counted in bytes, a part of ordinary points keeps whole groups.
    let mut rng = StdRng::seed_from_u64(3);
    let ordinary = generate(&mut rng, 1, 1, 50);
    let meta = write_part(tmp.path(), 3, &ordinary, 64, WriterOptions::default());
    let m = metadata(&part_dir(tmp.path(), 3).join(POINTS_FILE));
    assert_eq!(m.num_row_groups(), 1);
    assert_eq!(m.row_group(0).num_rows() as u64, meta.rows);
}

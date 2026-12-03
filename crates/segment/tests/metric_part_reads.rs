//! The read pattern of a metric part, pinned by the reader's counters: one
//! stream is found through the directory, its series rows are one range and
//! its points are one range. Per-row and per-series reads work and are
//! invisible to a test of the answers, so each counter test also shows that
//! the pattern it forbids would break its bound.

mod metric_support;

use metric_support::*;
use nwdb_segment::{MetricPartReader, WriterOptions};
use rand::SeedableRng;
use rand::rngs::StdRng;

const STREAMS: usize = 60;
const SERIES: usize = 50;
const POINTS: usize = 6;

fn model() -> Vec<SeriesModel> {
    let mut rng = StdRng::seed_from_u64(7);
    let prefixes = [[1, 2, 3, 4], [5, 6, 7, 8], [9, 9, 9, 9]];
    let mut model = Vec::new();
    for m in 0..STREAMS {
        for id in ids(&mut rng, SERIES, &prefixes) {
            model.push(SeriesModel {
                stream: Stream {
                    name: format!("metric.{m:03}"),
                    kind: 5,
                    temporality: 0,
                    monotonic: false,
                    unit: "1".into(),
                },
                id,
                description: Some("d".into()),
                metadata: None,
                origin: OriginOwned::default(),
                attrs: vec![0x0a, 1, 1, 7],
                pts: (0..POINTS as i64)
                    .map(|k| Pt::random(&mut rng, 5, WINDOW_START + k * 60_000_000_000))
                    .collect(),
            });
        }
    }
    model
}

#[test]
fn reading_one_stream_touches_only_its_runs() {
    let model = model();
    let tmp = tempfile::tempdir().unwrap();
    // Row groups of a few hundred points, so a range crosses groups.
    let meta = write_part(
        tmp.path(),
        1,
        &model,
        64,
        WriterOptions {
            row_group_bytes: 20_000,
            ..WriterOptions::default()
        },
    );
    let dir = part_dir(tmp.path(), 1);
    let open = || MetricPartReader::open(&dir, &meta).unwrap();
    let want_series = expected_series(&model);
    let want_points = expected_points(&model);
    let total_points = (STREAMS * SERIES * POINTS) as u64;
    assert_eq!(meta.rows, total_points);

    let r = open();
    let base = r.reads();
    assert_eq!(base.files_opened, 3);
    assert_eq!(base.blocks_read, 0, "an open reads no block");
    assert_eq!(
        (
            base.series_ranges,
            base.point_ranges,
            base.series_rows_read,
            base.point_rows_read
        ),
        (0, 0, 0, 0)
    );

    // Finding the stream reads the directory block that holds it and nothing
    // of either table.
    let found = r.find("metric.042").unwrap();
    assert_eq!(found.len(), 1);
    let e = &found[0];
    assert_eq!(
        (e.series, e.points),
        (SERIES as u64, (SERIES * POINTS) as u64)
    );
    let after_find = r.reads();
    assert_eq!(after_find.blocks_read, 1);
    assert_eq!((after_find.series_ranges, after_find.point_ranges), (0, 0));

    // Its series rows: one range, its rows only. Its points: one range, its
    // points only.
    let series = observe(&r.stream_series(e, None).unwrap());
    assert_eq!(series, want_series[e.first_series as usize..][..SERIES]);
    let points = r.point_rows(e.first_point, e.points, None).unwrap();
    let got = arrow_select::concat::concat_batches(&nwdb_core::points_schema(), &points).unwrap();
    assert_eq!(
        got,
        want_points.slice(e.first_point as usize, e.points as usize)
    );
    let one = r.reads();
    const RANGES: u64 = 1;
    assert_eq!(one.series_ranges, RANGES);
    assert_eq!(one.point_ranges, RANGES);
    assert_eq!(one.series_rows_read, SERIES as u64);
    assert_eq!(one.point_rows_read, (SERIES * POINTS) as u64);
    assert_eq!(one.blocks_read, 1);
    assert_eq!(one.files_opened, 3, "no read opens a file again");

    // A few chosen series that are neighbours in the stream are one run of
    // points, and chosen series apart are one run each.
    let first = e.first_point;
    let run = r
        .point_rows(first + 3 * POINTS as u64, 4 * POINTS as u64, None)
        .unwrap();
    assert_eq!(run.iter().map(|b| b.num_rows()).sum::<usize>(), 4 * POINTS);
    assert_eq!(r.reads().point_ranges, 2);

    // The same stream read one series at a time takes a range for each: more
    // than the bound the one-run read keeps, which is how the loop shows.
    let r = open();
    let e = r.find("metric.042").unwrap().remove(0);
    for s in &series {
        r.point_rows(s.first_point, s.points, None).unwrap();
    }
    let looped = r.reads();
    assert_eq!(
        looped.point_rows_read,
        (SERIES * POINTS) as u64,
        "the same rows"
    );
    assert_eq!(looped.point_ranges, SERIES as u64);
    assert!(
        looped.point_ranges > RANGES,
        "a per-series loop must exceed the bound of {RANGES}"
    );
    // And one series row at a time, the same.
    for row in e.first_series..e.first_series + e.series {
        r.series_rows(row, 1, None).unwrap();
    }
    assert_eq!(r.reads().series_ranges, SERIES as u64);

    // Every stream in turn costs one directory block at most and one range of
    // each table: the ranges of all streams are STREAMS, not the number of
    // series.
    let r = open();
    for m in 0..STREAMS {
        let e = r.find(&format!("metric.{m:03}")).unwrap().remove(0);
        r.stream_series(&e, Some(&["points"])).unwrap();
        r.point_rows(e.first_point, e.points, Some(&["time_ns", "int_value"]))
            .unwrap();
    }
    let all = r.reads();
    assert_eq!(all.series_ranges, STREAMS as u64);
    assert_eq!(all.point_ranges, STREAMS as u64);
    assert_eq!(all.point_rows_read, total_points);
    assert!(all.blocks_read <= (STREAMS * 2) as u64);
    assert!((STREAMS as u64) < (STREAMS * SERIES) as u64);

    // Listing the streams reads blocks only.
    let r = open();
    let streams = all_streams(&r);
    assert_eq!(streams.len(), STREAMS);
    let listed = r.reads();
    assert_eq!((listed.series_ranges, listed.point_ranges), (0, 0));
    assert!(listed.blocks_read >= 1);
}

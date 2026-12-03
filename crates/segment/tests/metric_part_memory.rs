//! An open metric part holds nothing per series or per point.
//!
//! One test, so that nothing else in the process disturbs the allocator's
//! counters.

mod metric_support;

use metric_support::*;
use nwdb_core::PartMeta;
use nwdb_segment::{MetricPartReader, WriterOptions};
use nwdb_testkit::alloc::{Counting, live};
use rand::SeedableRng;
use rand::rngs::StdRng;
use std::path::Path;

#[global_allocator]
static ALLOC: Counting = Counting;

/// `streams` streams of `series` series of `points` points each.
fn write(parts: &Path, id: u64, streams: usize, series: usize, points: usize) -> PartMeta {
    let mut rng = StdRng::seed_from_u64(id);
    let mut model = Vec::new();
    let prefixes = [[1, 2, 3, 4], [9, 9, 9, 9]];
    for m in 0..streams {
        for id in ids(&mut rng, series, &prefixes) {
            model.push(SeriesModel {
                stream: Stream {
                    name: format!("metric.{m:05}"),
                    kind: 5,
                    temporality: 0,
                    monotonic: false,
                    unit: "1".into(),
                },
                id,
                description: None,
                metadata: None,
                origin: OriginOwned::default(),
                attrs: vec![0x0a, 1, 1, 7],
                pts: (0..points as i64)
                    .map(|k| Pt {
                        time_ns: WINDOW_START + k * 60_000_000_000,
                        int_value: Some(k),
                        ..Pt::default()
                    })
                    .collect(),
            });
        }
    }
    write_part(parts, id, &model, 8_192, WriterOptions::default())
}

#[test]
fn open_metric_part_holds_nothing_per_series_or_point() {
    let tmp = tempfile::tempdir().unwrap();
    let parts = tmp.path();
    // 40 series and 200 points, then 20,000 series and 100,000 points.
    let metas = [write(parts, 1, 2, 20, 5), write(parts, 2, 200, 100, 5)];
    let open = |id: u64| {
        let before = live();
        let r = MetricPartReader::open(part_dir(parts, id), &metas[id as usize - 1]).unwrap();
        (live() - before, r)
    };
    let (small, r_small) = open(1);
    let (big, r_big) = open(2);
    eprintln!("open reader: {small} bytes for 200 points, {big} for 100,000");
    assert_eq!(r_small.meta().rows, 200);
    assert_eq!(r_big.meta().rows, 100_000);
    assert_eq!(r_big.meta().traces, 20_000);
    // 20,000 more series and 99,800 more points. What grows is Parquet's offset
    // index (an entry per page of 65,536 rows) and the directory's block table
    // (36 bytes per 16 KiB): a few KiB, where one byte per series would be 20
    // KiB and one per point 100 KiB.
    assert!(big - small < 12 * 1024, "{small} -> {big}");
    assert!(big > 0 && small > 0);
    // The readers work.
    r_big.verify().unwrap();
    assert_eq!(r_big.find("metric.00007").unwrap()[0].series, 100);
}

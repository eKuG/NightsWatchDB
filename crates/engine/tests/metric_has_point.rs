//! `Snapshot::metric_has_point`: whether a stream has a point in a range, the
//! same in the buffer, in a part and in both, whatever the part lists.

mod common;

use common::*;
use nwdb_core::Error;
use nwdb_engine::StreamSel;

fn has(e: &nwdb_engine::Engine, name: &str, from: i64, to: i64) -> Result<bool, Error> {
    e.snapshot().metric_has_point(&sel(name), from, to)
}

/// A stream with points before and after a range and none in it has no point
/// in it, in the buffer and in a part; with one in it, it has, also when the
/// points of the series are split between a part and the buffer.
#[test]
fn a_stream_has_a_point_in_a_range_only_when_a_point_is_in_it() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let points = [
        TMetric::gauge("m", "a", 1010, 1),
        TMetric::gauge("m", "a", 1200, 2),
        TMetric::gauge("m", "b", 1210, 3),
    ];
    ingest_metrics(&e, &points, 0).unwrap();
    for place in ["buffer", "part"] {
        if place == "part" {
            e.flush().unwrap();
        }
        // The range is (1060, 1120]: no point of the stream is in it.
        assert!(!has(&e, "m", 1060, 1120).unwrap(), "{place}");
        // Ranges are open at the start and closed at the end.
        assert!(!has(&e, "m", 1010, 1100).unwrap(), "{place}");
        assert!(has(&e, "m", 1009, 1100).unwrap(), "{place}");
        assert!(has(&e, "m", 1100, 1200).unwrap(), "{place}");
        assert!(has(&e, "m", 1200, 1210).unwrap(), "{place}");
        assert!(matches!(
            has(&e, "nope", 1060, 1120),
            Err(Error::NotFound(_))
        ));
    }
    // One point in the part, the next of the same series in the buffer.
    ingest_metrics(&e, &[TMetric::gauge("m", "a", 1300, 4)], 0).unwrap();
    assert!(has(&e, "m", 1250, 1350).unwrap());
    assert!(!has(&e, "m", 1210, 1290).unwrap());
    // The other selection fields narrow it as for a read.
    let other_unit = StreamSel {
        unit: Some("By"),
        ..sel("m")
    };
    assert!(matches!(
        e.snapshot().metric_has_point(&other_unit, 1000, 2000),
        Err(Error::NotFound(_))
    ));
    e.shutdown().unwrap();
}

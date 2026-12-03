//! The four metric reads over parts and buffer: stream selection, the read
//! range, what the group function sees, the limits, the read pattern, and
//! that a query over parts, the frozen buffer and the active buffer answers
//! as the same query over one buffer holding every point.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use common::*;
use nwdb_core::{Error, METRIC_WINDOW_NS, Result};
use nwdb_engine::{
    Engine, ExemplarQuery, MetricFn, MetricQuery, SeriesQuery, SeriesView, Snapshot, Stage,
    StreamSel,
};
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{Rng, SeedableRng};

const W: i64 = METRIC_WINDOW_NS;

/// `func` over the stream `stream` with a group function and limits.
fn query(
    s: &Snapshot,
    stream: StreamSel<'_>,
    (from, to, step): (i64, i64, i64),
    func: MetricFn,
    group_of: &mut dyn FnMut(&SeriesView<'_>) -> Result<Option<u32>>,
    max_groups: u32,
    state_bytes: usize,
) -> Result<nwdb_engine::MetricAnswer> {
    s.metric_query(&mut MetricQuery {
        stream,
        from_ns: from,
        to_ns: to,
        step_ns: step,
        func,
        group_of,
        max_groups,
        state_bytes,
    })
}

fn attrs_of(v: &SeriesView<'_>) -> String {
    String::from_utf8(v.attrs.to_vec()).unwrap()
}

fn invalid(r: Result<nwdb_engine::MetricAnswer>) -> String {
    match r {
        Err(Error::InvalidArgument(m)) => m,
        other => panic!("not refused: {other:?}"),
    }
}

/// Section 2 and case 35: a name with more than one stream in range lists
/// them as the parameters that select each, and kind, unit, temporality and
/// monotonic each narrow the set, in the buffer and in parts alike.
#[test]
fn stream_selection_narrows_by_kind_unit_temporality_and_monotonic() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut not_monotonic = TMetric::counter("x", "a", 900, 1050, 1);
    not_monotonic.monotonic = false;
    let mut delta_y = TMetric::delta("y", "a", 1000, 1050, 1);
    delta_y.monotonic = false;
    let mut gauge_y = TMetric::gauge("y", "a", 1060, 2);
    gauge_y.unit = "By".into();
    let units: Vec<String> = (0..12).map(|i| format!("u{i}")).collect();
    let mut many: Vec<TMetric> = units
        .iter()
        .map(|u| TMetric {
            unit: u.clone(),
            ..TMetric::gauge("w", "a", 1050, 1)
        })
        .collect();
    many.push(TMetric::gauge("z", "a", 500, 1));
    many.push(TMetric::gauge("z", "a", 5000, 1));
    ingest_metrics(
        &e,
        &[
            TMetric::counter("x", "a", 900, 1050, 1),
            not_monotonic,
            delta_y,
            gauge_y,
        ],
        0,
    )
    .unwrap();
    ingest_metrics(&e, &many, 0).unwrap();
    let q = (1000, 1100, 100);
    let mut one = |_: &SeriesView<'_>| Ok(Some(0));
    let mut sorted_units = units.clone();
    sorted_units.sort();
    let shown: Vec<String> = sorted_units[..10]
        .iter()
        .map(|u| format!("kind=gauge&unit={u}"))
        .collect();
    let many_message = format!(
        "`w` matches 12 streams; add the parameters of one: {} | and 2 more",
        shown.join(" | ")
    );
    for place in ["buffer", "parts"] {
        let s = e.snapshot();
        let mut run = |stream: StreamSel<'_>| {
            query(&s, stream, q, MetricFn::Count, &mut one, 100, STATE_BYTES)
        };
        assert_eq!(
            invalid(run(sel("x"))),
            "`x` matches 2 streams; add the parameters of one: \
             kind=sum&unit=1&temporality=cumulative&monotonic=false | \
             kind=sum&unit=1&temporality=cumulative&monotonic=true",
            "{place}"
        );
        let x = run(StreamSel {
            monotonic: Some(true),
            ..sel("x")
        })
        .unwrap();
        assert!(x.stream.monotonic && x.stream.kind == SUM, "{place}");
        let x = run(StreamSel {
            monotonic: Some(false),
            ..sel("x")
        })
        .unwrap();
        assert!(!x.stream.monotonic, "{place}");
        assert!(invalid(run(sel("y"))).starts_with("`y` matches 2 streams"));
        for (narrow, kind) in [
            (
                StreamSel {
                    kind: Some(GAUGE),
                    ..sel("y")
                },
                GAUGE,
            ),
            (
                StreamSel {
                    unit: Some("By"),
                    ..sel("y")
                },
                GAUGE,
            ),
            (
                StreamSel {
                    temporality: Some(DELTA),
                    ..sel("y")
                },
                SUM,
            ),
            (
                StreamSel {
                    unit: Some("1"),
                    monotonic: Some(false),
                    ..sel("y")
                },
                SUM,
            ),
        ] {
            assert_eq!(run(narrow).unwrap().stream.kind, kind, "{place}");
        }
        for nothing in [
            StreamSel {
                temporality: Some(CUMULATIVE),
                ..sel("y")
            },
            StreamSel {
                kind: Some(11),
                ..sel("y")
            },
            StreamSel {
                unit: Some(""),
                ..sel("y")
            },
            sel("nothing"),
        ] {
            let Err(Error::NotFound(m)) = run(nothing) else {
                panic!("{place}: {nothing:?} found")
            };
            assert_eq!(
                m,
                format!("no metric stream named `{}` in range", nothing.name)
            );
        }
        assert_eq!(invalid(run(sel("w"))), many_message, "{place}");
        // The summary of the selection reaches the other reads too.
        let series = s.metric_series(&SeriesQuery {
            stream: sel("x"),
            from_ns: 1000,
            to_ns: 1100,
            after: None,
            limit: 10,
            max_bytes: usize::MAX,
            filter: &|_| true,
        });
        assert!(matches!(series, Err(Error::InvalidArgument(_))), "{place}");
        let exemplars = s.metric_exemplars(&ExemplarQuery {
            stream: StreamSel {
                monotonic: Some(true),
                ..sel("x")
            },
            from_ns: 1000,
            to_ns: 1100,
            limit: 10,
            max_bytes: usize::MAX,
            filter: &|_| true,
        });
        assert!(exemplars.unwrap().exemplars.is_empty(), "{place}");
        // `z` has points at 500 and 5000, none in range but both in the
        // window the range touches: the stream resolves, in the buffer as in
        // a part, and lists no group.
        assert_eq!(run(sel("z")).unwrap().groups, 0, "{place}");
        e.flush().unwrap();
    }
    e.shutdown().unwrap();
}

/// Section 2: a stream resolves when a part whose window meets the read
/// range has an entry of it, or the buffer has a point of it in such a
/// window, whatever the times of the entry or the point. So every read
/// answers the same in the buffer, after a flush and after a merge: a stream
/// with no point in the range answers with nothing in it, and one with no
/// point in a window the range touches is not found. A cumulative `increase`
/// reads back 10 minutes, so it also resolves a stream whose only window is
/// the one before.
#[test]
fn a_stream_resolves_by_the_windows_its_read_range_touches() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(compact_opts(dir.path()));
    let points = [
        TMetric {
            exemplars: Some(vec![1, 7]),
            ..TMetric::gauge("z", "a", 500, 1)
        },
        TMetric::gauge("z", "a", 5000, 2),
        TMetric::counter("c", "a", 1, W - 50, 3),
    ];
    ingest_metrics(&e, &points, 0).unwrap();
    let answers = |s: &Snapshot| -> Vec<String> {
        let mut out = Vec::new();
        for (name, range, func) in [
            ("z", (1000, 1100, 100), MetricFn::Count),
            ("z", (W + 1000, W + 1100, 100), MetricFn::Count),
            ("c", (W, W + 100, 100), MetricFn::Increase),
            ("c", (W, W + 100, 100), MetricFn::Count),
        ] {
            out.push(match query_all(s, name, range, func) {
                Ok(a) => format!("{name} {func:?}: {} groups", a.groups),
                Err(e) => format!("{name} {func:?}: {e}"),
            });
        }
        for (from, to) in [(1000, 1100), (W + 1000, W + 1100)] {
            let series = s.metric_series(&SeriesQuery {
                stream: sel("z"),
                from_ns: from,
                to_ns: to,
                after: None,
                limit: 10,
                max_bytes: usize::MAX,
                filter: &|_| true,
            });
            let exemplars = s.metric_exemplars(&ExemplarQuery {
                stream: sel("z"),
                from_ns: from,
                to_ns: to,
                limit: 10,
                max_bytes: usize::MAX,
                filter: &|_| true,
            });
            let names: Vec<String> = s
                .list_metrics(from, to, None, 10)
                .unwrap()
                .into_iter()
                .map(|m| m.name)
                .collect();
            // Whether the series listing resolves; what it lists comes from
            // whole parts, so it is not compared.
            out.push(format!(
                "({from}, {to}]: series {:?}, exemplars {:?}, list {names:?}",
                series.map(|_| ()),
                exemplars.map(|p| p.exemplars.len())
            ));
        }
        out
    };
    let want = [
        "z Count: 0 groups",
        "z Count: not found: no metric stream named `z` in range",
        "c Increase: 0 groups",
        "c Count: not found: no metric stream named `c` in range",
        "(1000, 1100]: series Ok(()), exemplars Ok(0), list [\"c\", \"z\"]",
        "(7200000001000, 7200000001100]: series Err(NotFound(\"no metric stream named `z` in \
         range\")), exemplars Err(NotFound(\"no metric stream named `z` in range\")), list []",
    ];
    assert_eq!(answers(&e.snapshot()), want, "buffer");
    e.flush().unwrap();
    assert_eq!(answers(&e.snapshot()), want, "one part");
    // The same points again: a second part of the window, then one merged.
    ingest_metrics(&e, &points, 0).unwrap();
    e.flush().unwrap();
    assert_eq!(e.stats().metric_parts, 2);
    assert_eq!(answers(&e.snapshot()), want, "two parts");
    compact_fully(&e);
    assert_eq!(e.stats().metric_parts, 1);
    assert_eq!(answers(&e.snapshot()), want, "merged");
    e.shutdown().unwrap();
}

/// R2 and R3: a cumulative `increase` reads one step back, into the part of
/// the window before, for its baseline; a `count` reads no point of that
/// part.
#[test]
fn a_cumulative_read_takes_its_baseline_from_the_window_before() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    ingest_metrics(
        &e,
        &[
            TMetric::counter("c", "a", 1, W - 50, 100),
            TMetric::counter("c", "a", 1, W + 50, 130),
        ],
        0,
    )
    .unwrap();
    let q = (W, W + 100, 100);
    for place in ["buffer", "parts"] {
        let s = e.snapshot();
        let inc = query_all(&s, "c", q, MetricFn::Increase).unwrap();
        assert_eq!(inc.cells, [Some(30.0)], "{place}");
        assert_eq!(inc.points_read, 2, "{place}");
        let count = query_all(&s, "c", q, MetricFn::Count).unwrap();
        assert_eq!(count.cells, [Some(1.0)], "{place}");
        assert_eq!(count.points_read, 1, "{place}");
        if place == "parts" {
            assert_eq!(inc.reads.series_ranges, 2);
            assert_eq!(inc.reads.point_rows_read, 2);
            assert_eq!(count.reads.series_ranges, 1);
            assert_eq!(count.reads.point_rows_read, 1);
        }
        e.flush().unwrap();
        assert_eq!(e.stats().metric_parts, 2);
    }
    e.shutdown().unwrap();
}

/// R23: the group function sees each series' point attributes and its
/// resource, the same from a part as from the buffer, so the server can look
/// a key up in the attributes first and then in the resource.
#[test]
fn group_of_sees_the_point_attributes_and_the_resource_of_each_series() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let point = |attrs: &str, resource: Option<&str>, t: i64, v: i64| TMetric {
        resource: resource.map(|r| r.as_bytes().to_vec()),
        ..TMetric::gauge("g", attrs, t, v)
    };
    let points = [
        point("k=a", None, 1010, 1),
        point("", Some("k=b"), 1020, 2),
        point("k=c", Some("k=r"), 1030, 4),
        point("", None, 1040, 8),
        point("k=a", None, 1050, 16),
    ];
    ingest_metrics(&e, &points[..2], 0).unwrap();
    e.flush().unwrap();
    ingest_metrics(&e, &points[2..], 0).unwrap();
    // The key of a series: from its attributes, else from its resource, else
    // none; group numbers in the order keys are first seen.
    let mut keys: Vec<Option<String>> = Vec::new();
    let mut seen = Vec::new();
    let mut group_of = |v: &SeriesView<'_>| {
        seen.push((
            attrs_of(v),
            v.origin.resource.map(<[u8]>::to_vec),
            v.origin.service_name.map(str::to_string),
        ));
        let resource = v
            .origin
            .resource
            .map(|r| String::from_utf8(r.to_vec()).unwrap());
        let key = Some(attrs_of(v))
            .filter(|a| a.starts_with("k="))
            .or(resource.filter(|r| r.starts_with("k=")));
        let id = keys.iter().position(|k| *k == key).unwrap_or_else(|| {
            keys.push(key);
            keys.len() - 1
        });
        Ok(Some(id as u32))
    };
    let a = query(
        &e.snapshot(),
        sel("g"),
        (1000, 1100, 100),
        MetricFn::Sum,
        &mut group_of,
        100,
        STATE_BYTES,
    );
    assert!(a.is_err(), "sum is not allowed on a gauge");
    let a = query(
        &e.snapshot(),
        sel("g"),
        (1000, 1100, 100),
        MetricFn::Last,
        &mut group_of,
        100,
        STATE_BYTES,
    )
    .unwrap();
    let value_of = |key: Option<&str>| {
        let g = keys.iter().position(|k| k.as_deref() == key).unwrap() as u32;
        let k = a.group_ids.iter().position(|&id| id == g).unwrap();
        a.cells[k]
    };
    assert_eq!(value_of(Some("k=a")), Some(16.0));
    assert_eq!(value_of(Some("k=b")), Some(2.0));
    assert_eq!(value_of(Some("k=c")), Some(4.0));
    assert_eq!(value_of(None), Some(8.0));
    // Each series was shown once, with its fields, from the part or the
    // buffer, and the service name of its origin.
    seen.sort();
    let svc = Some("svc".to_string());
    assert_eq!(
        seen,
        [
            (String::new(), None, svc.clone()),
            (String::new(), Some(b"k=b".to_vec()), svc.clone()),
            ("k=a".to_string(), None, svc.clone()),
            ("k=c".to_string(), Some(b"k=r".to_vec()), svc.clone()),
        ]
    );
    e.shutdown().unwrap();
}

/// R24: a series the group function leaves out is not read and adds to no
/// cell; the listed groups come in the order of their numbers, which the
/// server sorts by key.
#[test]
fn filtered_series_are_left_out_and_groups_come_by_number() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let points = [
        TMetric::gauge("g", "a", 1010, 1),
        TMetric::gauge("g", "a", 1020, 2),
        TMetric::gauge("g", "b", 1030, 4),
        TMetric::gauge("g", "c", 1040, 8),
    ];
    ingest_metrics(&e, &points[..2], 0).unwrap();
    e.flush().unwrap();
    ingest_metrics(&e, &points[2..], 0).unwrap();
    let mut group_of = |v: &SeriesView<'_>| {
        Ok(match attrs_of(v).as_str() {
            "a" => Some(7),
            "c" => Some(3),
            _ => None,
        })
    };
    let a = query(
        &e.snapshot(),
        sel("g"),
        (1000, 1100, 100),
        MetricFn::Count,
        &mut group_of,
        100,
        STATE_BYTES,
    )
    .unwrap();
    assert_eq!(a.group_ids, [3, 7]);
    assert_eq!(a.groups, 2);
    assert_eq!(a.cells, [Some(1.0), Some(2.0)]);
    assert_eq!(a.series, [1, 1]);
    assert_eq!(a.points_read, 3);
    assert_eq!(a.incompatible, [Vec::<u32>::new(), Vec::new()]);
    // Filtered out everywhere: the stream is in range and no group is listed.
    let mut none = |_: &SeriesView<'_>| Ok(None);
    let a = query(
        &e.snapshot(),
        sel("g"),
        (1000, 1100, 100),
        MetricFn::Count,
        &mut none,
        100,
        STATE_BYTES,
    )
    .unwrap();
    assert_eq!((a.groups, a.points_read), (0, 0));
    assert!(a.cells.is_empty());
    e.shutdown().unwrap();
}

/// R10, R25 and step 5 of the read path: a bucket that spans two metric
/// windows takes a series' points from both, counts the series once in
/// `series`, and `last` takes its latest point, the one of the later window.
#[test]
fn a_bucket_spanning_two_windows_counts_each_series_once() {
    let q = (W - 100, W + 100, 200);
    let s_early = TMetric::gauge("g", "s", W - 50, 1);
    let s_late = TMetric::gauge("g", "s", W + 50, 2);
    let t = TMetric::gauge("g", "t", W - 20, 5);
    for flagged_late in [false, true] {
        let late = if flagged_late {
            s_late.clone().flagged()
        } else {
            s_late.clone()
        };
        for layout in ["buffer", "parts", "a part and the buffer"] {
            let dir = tempfile::tempdir().unwrap();
            let e = open(opts(dir.path()));
            ingest_metrics(&e, &[s_early.clone(), t.clone()], 0).unwrap();
            if layout != "buffer" {
                e.flush().unwrap();
            }
            ingest_metrics(&e, std::slice::from_ref(&late), 0).unwrap();
            if layout == "parts" {
                e.flush().unwrap();
                assert_eq!(e.stats().metric_parts, 2);
            }
            let s = e.snapshot();
            let last = query_all(&s, "g", q, MetricFn::Last).unwrap();
            let count = query_all(&s, "g", q, MetricFn::Count).unwrap();
            let what = format!("{layout}, flagged late point: {flagged_late}");
            if flagged_late {
                assert_eq!(last.cells, [Some(5.0)], "{what}");
                assert_eq!(count.cells, [Some(2.0)], "{what}");
            } else {
                assert_eq!(last.cells, [Some(7.0)], "{what}");
                assert_eq!(count.cells, [Some(3.0)], "{what}");
            }
            assert_eq!(last.series, [2], "{what}");
            assert_eq!(count.series, [2], "{what}");
            e.shutdown().unwrap();
        }
    }
}

/// R25 and R28: more listed groups than the limit is refused; a group with
/// no valued point in range is not listed and does not count.
#[test]
fn more_listed_groups_than_the_limit_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut points: Vec<TMetric> = (0..101)
        .map(|i| TMetric::gauge("g", &format!("{i}"), 1050, 1))
        .collect();
    // 50 series with only a flagged point, and 50 with a point before the
    // range: neither lists its group.
    points.extend((200..250).map(|i| TMetric::gauge("g", &format!("{i}"), 1050, 1).flagged()));
    points.extend((300..350).map(|i| TMetric::gauge("g", &format!("{i}"), 990, 1)));
    ingest_metrics(&e, &points[..150], 0).unwrap();
    e.flush().unwrap();
    ingest_metrics(&e, &points[150..], 0).unwrap();
    let mut own_group = |v: &SeriesView<'_>| Ok(Some(attrs_of(v).parse::<u32>().unwrap()));
    let s = e.snapshot();
    let q = (1000, 1100, 100);
    assert_eq!(
        invalid(query(
            &s,
            sel("g"),
            q,
            MetricFn::Count,
            &mut own_group,
            100,
            STATE_BYTES
        )),
        "more than 100 groups; add filters or group by fewer keys"
    );
    let a = query(
        &s,
        sel("g"),
        q,
        MetricFn::Count,
        &mut own_group,
        101,
        STATE_BYTES,
    )
    .unwrap();
    assert_eq!(a.groups, 101);
    assert_eq!(a.group_ids, (0..101).collect::<Vec<u32>>());
    e.shutdown().unwrap();
}

/// Section 4.2: a query reads the series rows of a stream in ranges of a
/// chunk and the points of the series it keeps in runs of a chunk, never one
/// range per series, and reads nothing of another stream.
///
/// The part holds a stream of 10,000 series of 3 points (30,000 points) and
/// another stream. A query that keeps every series reads:
///
/// | counter | in runs | one range per series |
/// |---|---|---|
/// | `parts` | 1 | 1 |
/// | `blocks_read` | 1 | 1 |
/// | `series_ranges` | 2 (8,192 + 1,808 rows) | 10,000 |
/// | `point_ranges` | 4 (8,192 points each, the last 5,424) | 10,000 |
/// | `series_rows_read` | 10,000 | 10,000 |
/// | `point_rows_read` | 30,000 | 30,000 |
///
/// so `series_ranges` and `point_ranges` fail for a read per series. A query
/// that keeps three series, 4,000 apart in series order, skips the points
/// between them, which lie further apart than a chunk: `point_ranges` 3 and
/// `point_rows_read` 8,192 + 8,192 + 6,000, where a read of every point would
/// show 30,000.
#[test]
fn query_reads_each_stream_range_in_runs() {
    const SERIES: usize = 10_000;
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut points = Vec::with_capacity(3 * SERIES + 10);
    for s in 0..SERIES {
        for t in [1010, 1020, 1030] {
            points.push(TMetric::gauge("g", &format!("{s}"), t, 1));
        }
    }
    points.extend((0..10).map(|s| TMetric::gauge("other", &format!("{s}"), 1010, 1)));
    ingest_metrics(&e, &points, 4096).unwrap();
    e.flush().unwrap();
    assert_eq!(e.stats().metric_parts, 1);
    let s = e.snapshot();
    let a = query_all(&s, "g", (1000, 1100, 100), MetricFn::Count).unwrap();
    assert_eq!(a.cells, [Some(30_000.0)]);
    assert_eq!(a.series, [SERIES as u64]);
    let r = a.reads;
    assert_eq!(r.parts, 1);
    assert_eq!(r.blocks_read, 1);
    assert_eq!(r.series_ranges, 2);
    assert_eq!(r.point_ranges, 4);
    assert_eq!(r.series_rows_read, SERIES as u64);
    assert_eq!(r.point_rows_read, 3 * SERIES as u64);

    let mut ids: Vec<[u8; 16]> = (0..SERIES)
        .map(|s| TMetric::gauge("g", &format!("{s}"), 1010, 1).series_id())
        .collect();
    ids.sort_unstable();
    let kept = [ids[0], ids[4000], ids[8000]];
    let mut sparse = |v: &SeriesView<'_>| Ok(kept.contains(&v.series_id).then_some(0));
    let a = query(
        &s,
        sel("g"),
        (1000, 1100, 100),
        MetricFn::Count,
        &mut sparse,
        100,
        STATE_BYTES,
    )
    .unwrap();
    assert_eq!(a.series, [3]);
    assert_eq!(a.reads.series_ranges, 2);
    assert_eq!(a.reads.point_ranges, 3);
    assert_eq!(a.reads.point_rows_read, 8_192 + 8_192 + 6_000);
    e.shutdown().unwrap();
}

/// R29: a query whose state would pass `state_bytes` is refused with the
/// budget message: the sort keys of the buffered points, the carried state of
/// its series, and the slots of a group number far beyond the others.
#[test]
fn metric_query_over_budget_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let buffered: Vec<TMetric> = (0..1000)
        .map(|i| TMetric::gauge("b", &format!("{i}"), 1050, 1))
        .collect();
    ingest_metrics(&e, &buffered, 0).unwrap();
    let flushed: Vec<TMetric> = (0..5000)
        .map(|i| TMetric::gauge("p", &format!("{i}"), 1050, 1))
        .collect();
    ingest_metrics(&e, &flushed, 0).unwrap();
    let q = (1000, 1100, 100);
    let s = e.snapshot();
    let mut one = |_: &SeriesView<'_>| Ok(Some(0));
    let budget = |bytes: usize| {
        format!(
            "the query needs more than {bytes} bytes of state; narrow the range, add filters or \
             group by fewer keys"
        )
    };
    // 1,000 keys of 40 bytes.
    let r = query(&s, sel("b"), q, MetricFn::Count, &mut one, 100, 39_999);
    assert_eq!(invalid(r), budget(39_999));
    e.flush().unwrap();
    let s = e.snapshot();
    // 5,000 carried series.
    let r = query(&s, sel("p"), q, MetricFn::Count, &mut one, 100, 100_000);
    assert_eq!(invalid(r), budget(100_000));
    let mut far = |_: &SeriesView<'_>| Ok(Some(50_000_000));
    let r = query(&s, sel("p"), q, MetricFn::Count, &mut far, 100, STATE_BYTES);
    assert_eq!(
        invalid(r),
        "the query needs more than 64 MiB of state; narrow the range, add filters or group by \
         fewer keys"
    );
    let a = query(&s, sel("p"), q, MetricFn::Count, &mut one, 100, STATE_BYTES).unwrap();
    assert_eq!(a.cells, [Some(5000.0)]);
    e.shutdown().unwrap();
}

/// R1, R8, R28: a range, step or function the server should have refused is
/// `InvalidArgument` with the server's message.
#[test]
fn a_range_step_or_function_the_server_refuses_is_invalid() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    ingest_metrics(&e, &[TMetric::gauge("g", "a", 1050, 1)], 0).unwrap();
    let s = e.snapshot();
    let msg = |q, f| invalid(query_all(&s, "g", q, f));
    let range = "`from` must be at least 0 and less than `to`";
    assert_eq!(msg((1000, 1000, 1), MetricFn::Count), range);
    assert_eq!(msg((-1, 1000, 1), MetricFn::Count), range);
    assert_eq!(
        msg((0, 1000, 0), MetricFn::Count),
        "`step` must be at least 1"
    );
    assert_eq!(
        msg((0, 2001, 1), MetricFn::Count),
        "the query has more than 2000 buckets; use a larger step or a shorter range"
    );
    assert!(query_all(&s, "g", (0, 2000, 1), MetricFn::Count).is_ok());
    assert_eq!(
        msg((1000, 1100, 100), MetricFn::Increase),
        "`increase` is not allowed on this stream; allowed: last, min, max, avg, count"
    );
    e.shutdown().unwrap();
}

/// Stream list: stream order, `limit` counting names with every stream of a
/// name on the page, `after`, and the counts of whole windows: the records of
/// the parts whose window the range touches and the buffered points in such
/// windows.
#[test]
fn list_metrics_pages_by_name_with_counts_from_parts_and_buffer() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut sum_b = TMetric::delta("b", "s1", 1, 1050, 1);
    sum_b.monotonic = false;
    let early: Vec<TMetric> = vec![
        TMetric::gauge("a", "s1", 1050, 1),
        TMetric::gauge("a", "s2", 1050, 1),
        TMetric::gauge("a", "s1", 3000, 1),
        TMetric::gauge("b", "s1", 1050, 1),
        TMetric::gauge("c", "s1", 1050, 1),
        TMetric::gauge("d", "s1", 9000, 1),
    ];
    ingest_metrics(&e, &early, 0).unwrap();
    e.flush().unwrap();
    ingest_metrics(
        &e,
        &[
            sum_b,
            TMetric::gauge("a", "s3", 1060, 1),
            TMetric::gauge("a", "s4", 1070, 1),
            TMetric::gauge("a", "s5", 1080, 1),
            TMetric::gauge("a", "s5", 5000, 1),
        ],
        0,
    )
    .unwrap();
    let names = |l: &[nwdb_engine::StreamInfo]| -> Vec<(String, u8, u64, u64)> {
        l.iter()
            .map(|s| (s.name.clone(), s.kind, s.points, s.series_max))
            .collect()
    };
    let all = e.list_metrics(1000, 2000, None, 10).unwrap();
    // Every point is in window 0, which the range touches. `a`: the part's
    // record holds 3 points (the one at 3000 too) and 2 series; the buffer
    // has 4 points (the one at 5000 too) and 3 series. `d` has no point in
    // the range but one in its window.
    assert_eq!(
        names(&all),
        [
            ("a".into(), GAUGE, 7, 3),
            ("b".into(), GAUGE, 1, 1),
            ("b".into(), SUM, 1, 1),
            ("c".into(), GAUGE, 1, 1),
            ("d".into(), GAUGE, 1, 1)
        ]
    );
    let page = e.list_metrics(1000, 2000, None, 2).unwrap();
    assert_eq!(names(&page), names(&all[..3]));
    let rest = e.list_metrics(1000, 2000, Some("b"), 2).unwrap();
    assert_eq!(names(&rest), names(&all[3..]));
    assert!(e.list_metrics(1000, 2000, Some("d"), 2).unwrap().is_empty());
    // A range in a window with no point lists nothing.
    assert!(e.list_metrics(W, 2 * W, None, 10).unwrap().is_empty());
    e.shutdown().unwrap();
}

/// Series pages: by id, each once, paged with `after`, stopping at `limit`
/// or after the series that passes the byte cap; exemplars stop at `limit`
/// or after the one that passes the cap, and say they were cut.
#[test]
fn series_and_exemplar_pages_stop_at_their_limits() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let points: Vec<TMetric> = (0..20)
        .map(|i| TMetric {
            exemplars: Some(vec![3, i, i, i, 1, i]),
            ..TMetric::gauge("g", &format!("series-{i:02}"), 1050 + i64::from(i), 1)
        })
        .collect();
    ingest_metrics(&e, &points[..10], 0).unwrap();
    e.flush().unwrap();
    ingest_metrics(&e, &points[10..], 0).unwrap();
    ingest_metrics(&e, &points[..5], 0).unwrap();
    let s = e.snapshot();
    let all = series_of(&s, "g", 1000, 1100);
    let mut want: Vec<String> = (0..20).map(|i| format!("series-{i:02}")).collect();
    want.sort_by_key(|a| {
        points
            .iter()
            .find(|p| String::from_utf8_lossy(&p.attrs) == *a)
            .unwrap()
            .series_id()
    });
    assert_eq!(all, want);
    // An item counts 16 bytes of id, 9 of attributes and none of origin.
    let page = |after, limit, max_bytes| {
        s.metric_series(&SeriesQuery {
            stream: sel("g"),
            from_ns: 1000,
            to_ns: 1100,
            after,
            limit,
            max_bytes,
            filter: &|v| !attrs_of(v).ends_with('7'),
        })
        .unwrap()
    };
    let p = page(None, 100, 50);
    assert_eq!(p.series.len(), 3);
    assert_eq!(p.next, Some(p.series[2].series_id));
    let p = page(None, 4, usize::MAX);
    assert_eq!(p.series.len(), 4);
    let mut seen = 0;
    let mut after = None;
    loop {
        let p = page(after, 4, usize::MAX);
        seen += p.series.len();
        match p.next {
            Some(n) => after = Some(n),
            None => break,
        }
    }
    assert_eq!(seen, 18);

    let ex = |limit, max_bytes| {
        s.metric_exemplars(&ExemplarQuery {
            stream: sel("g"),
            from_ns: 1000,
            to_ns: 1100,
            limit,
            max_bytes,
            filter: &|_| true,
        })
        .unwrap()
    };
    let p = ex(1000, usize::MAX);
    assert_eq!(p.exemplars.len(), 40);
    assert!(!p.truncated);
    let p = ex(5, usize::MAX);
    assert_eq!(p.exemplars.len(), 5);
    assert!(p.truncated);
    // Each point has a message of 3 bytes and one of 1: past 6 bytes after
    // the third message.
    let p = ex(1000, 6);
    assert_eq!(p.exemplars.len(), 3);
    assert!(p.truncated);
    e.shutdown().unwrap();
}

/// A broken length prefix in a point's exemplars gives the rest of the bytes
/// as one item; the point's series and time are kept.
#[test]
fn a_broken_exemplar_prefix_gives_the_rest_as_one_item() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let p = TMetric {
        exemplars: Some(vec![1, 9, 200, 1]),
        ..TMetric::gauge("g", "a", 1050, 1)
    };
    ingest_metrics(&e, &[p], 0).unwrap();
    for _ in 0..2 {
        assert_eq!(
            exemplars_of(&e.snapshot(), "g", 1000, 1100),
            [(1050, vec![9]), (1050, vec![200, 1])]
        );
        e.flush().unwrap();
    }
    e.shutdown().unwrap();
}

/// The points of one family, cut into four requests: the first two flushed
/// one after the other (the second adds late points to windows the first
/// wrote), the third frozen and the fourth active when the snapshot is taken.
/// The second repeats points of the first with other values, and the fourth
/// points of the third, so the copy kept matters.
fn requests(points: &[TMetric], rng: &mut StdRng) -> [Vec<TMetric>; 4] {
    let mut points = points.to_vec();
    points.shuffle(rng);
    let q = points.len() / 4;
    let mut out: [Vec<TMetric>; 4] = [
        points[..q].to_vec(),
        points[q..2 * q].to_vec(),
        points[2 * q..3 * q].to_vec(),
        points[3 * q..].to_vec(),
    ];
    for (from, to) in [(0, 1), (2, 3)] {
        let copies: Vec<TMetric> = out[from]
            .iter()
            .step_by(5)
            .map(|p| {
                let mut c = p.clone();
                c.int = c.int.map(|v| v + 1000);
                c.double = c.double.map(|v| v * 3.0);
                c.count = c.count.map(|v| v + 7);
                c
            })
            .collect();
        out[to].extend(copies);
        out[to].shuffle(rng);
    }
    out
}

/// A snapshot over parts (requests 0 and 1), the frozen buffer (request 2)
/// and the active buffer (request 3), and one over a single buffer that holds
/// every request.
fn both_layouts(
    dir: &std::path::Path,
    one: &std::path::Path,
    r: &[Vec<TMetric>; 4],
) -> [(Engine, Snapshot); 2] {
    let caught: Arc<Mutex<Option<Snapshot>>> = Arc::default();
    let engine: Arc<Mutex<Option<Engine>>> = Arc::default();
    let armed = Arc::new(AtomicBool::new(false));
    let mut o = opts(dir);
    let (c2, e2, a2) = (caught.clone(), engine.clone(), armed.clone());
    let active = r[3].clone();
    o.stage_hook = Some(Arc::new(move |stage| {
        if a2.load(Ordering::SeqCst) {
            let e = e2.lock().unwrap().clone().expect("engine");
            match stage {
                Stage::FlushFrozen => ingest_metrics(&e, &active, 3).unwrap(),
                Stage::AllPartsWritten => *c2.lock().unwrap() = Some(e.snapshot()),
                _ => {}
            }
        }
        Ok(())
    }));
    let split = open(o);
    *engine.lock().unwrap() = Some(split.clone());
    ingest_metrics(&split, &r[0], 5).unwrap();
    split.flush().unwrap();
    ingest_metrics(&split, &r[1], 5).unwrap();
    split.flush().unwrap();
    ingest_metrics(&split, &r[2], 5).unwrap();
    armed.store(true, Ordering::SeqCst);
    split.flush().unwrap();
    armed.store(false, Ordering::SeqCst);
    *engine.lock().unwrap() = None;
    let snap = caught
        .lock()
        .unwrap()
        .take()
        .expect("a snapshot at AllPartsWritten");
    let frozen_and_active: usize = snap
        .buffered_metric_batches()
        .iter()
        .map(|b| b.num_rows())
        .sum();
    assert_eq!(frozen_and_active, r[2].len() + r[3].len());

    let single = open(opts(one));
    for req in r {
        ingest_metrics(&single, req, 5).unwrap();
    }
    let snap_one = single.snapshot();
    [(split, snap), (single, snap_one)]
}

/// The ranges every family is read over: whole windows, ranges that start
/// and end inside windows, one bucket across a window edge, and a single
/// bucket over everything.
const RANGES: [(i64, i64, i64); 6] = [
    (0, 3 * W, 3 * W / 7),
    (W / 2, 5 * W / 2, W / 3),
    (W - 1000, W + 1000, 100),
    (2 * W - 700, 2 * W + 900, 400),
    (1, 3 * W, W),
    (0, 3 * W, 3 * W),
];

/// Times near the window edges and inside the windows.
fn time(rng: &mut StdRng) -> i64 {
    let w = rng.random_range(0..3) * W;
    let near = rng.random_range(-1200..1200);
    if rng.random_bool(0.7) {
        (w + near).max(1)
    } else {
        w + rng.random_range(1..W)
    }
}

/// Every function over every range with three group functions, the series
/// and the exemplars: the same answers from both layouts, and the split one
/// read parts.
fn same_answers(name: &str, points: &[TMetric], funcs: &[MetricFn], seed: u64) {
    let mut rng = StdRng::seed_from_u64(seed);
    let r = requests(points, &mut rng);
    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let [(split, s1), (single, s2)] = both_layouts(a.path(), b.path(), &r);
    let mut read_parts = false;
    for &f in funcs {
        for range in RANGES {
            for grouping in 0..3 {
                let run = |s: &Snapshot| {
                    let mut group_of = |v: &SeriesView<'_>| {
                        let k = attrs_of(v)[1..].parse::<u32>().unwrap();
                        Ok(match grouping {
                            0 => Some(0),
                            1 => Some(k % 3),
                            _ => (k != 1).then(|| u32::from(v.origin.resource.is_some())),
                        })
                    };
                    query(s, sel(name), range, f, &mut group_of, 100, STATE_BYTES)
                };
                let (x, y) = (run(&s1), run(&s2));
                if let Ok(x) = &x {
                    read_parts |= x.reads.point_rows_read > 0;
                }
                assert_eq!(
                    format!("{:?}", x.map(|a| answer_text(&a))),
                    format!("{:?}", y.map(|a| answer_text(&a))),
                    "{name} {f:?} over {range:?}, grouping {grouping}"
                );
            }
        }
    }
    assert!(read_parts, "{name}: no query read a part");
    for (from, to, _) in RANGES {
        assert_eq!(
            series_of(&s1, name, from, to),
            series_of(&s2, name, from, to),
            "{name} series over {from}..{to}"
        );
        assert_eq!(
            exemplars_of(&s1, name, from, to),
            exemplars_of(&s2, name, from, to),
            "{name} exemplars over {from}..{to}"
        );
    }
    drop((s1, s2));
    split.shutdown().unwrap();
    single.shutdown().unwrap();
}

/// A series attribute `s<k>`, and a resource on every other series.
fn series(k: usize) -> (String, Option<Vec<u8>>) {
    (
        format!("s{k}"),
        k.is_multiple_of(2)
            .then(|| format!("host-{k}").into_bytes()),
    )
}

#[test]
fn number_functions_read_the_same_from_parts_and_buffers_as_from_one_buffer() {
    let mut rng = StdRng::seed_from_u64(1);
    let mut gauge = Vec::new();
    let mut delta = Vec::new();
    for k in 0..7 {
        let (attrs, resource) = series(k);
        let mut times: Vec<i64> = (0..40).map(|_| time(&mut rng)).collect();
        times.sort_unstable();
        times.dedup();
        for t in times {
            let mut p = TMetric::gauge("g", &attrs, t, rng.random_range(-50..50));
            if rng.random_bool(0.3) {
                p.int = None;
                p.double = Some(rng.random_range(-5.0..5.0));
            }
            if rng.random_bool(0.1) {
                p = p.flagged();
            }
            if rng.random_bool(0.2) {
                p.exemplars = Some(vec![2, k as u8, t as u8]);
            }
            p.resource = resource.clone();
            gauge.push(p);
            let mut d = TMetric::delta("d", &attrs, t - 10, t, rng.random_range(0..9));
            d.resource = resource.clone();
            delta.push(d);
        }
    }
    use MetricFn::*;
    same_answers("g", &gauge, &[Last, Min, Max, Avg, Count], 11);
    same_answers("d", &delta, &[Sum, Increase, Rate, Count, Avg], 12);
}

#[test]
fn counter_functions_read_the_same_from_parts_and_buffers_as_from_one_buffer() {
    let mut rng = StdRng::seed_from_u64(2);
    let mut points = Vec::new();
    for k in 0..6 {
        let (attrs, resource) = series(k);
        let mut times: Vec<i64> = (0..50).map(|_| time(&mut rng)).collect();
        times.sort_unstable();
        times.dedup();
        let (mut start, mut value) = (if k == 0 { 0 } else { times[0] - 5 }, 0i64);
        for t in times {
            match rng.random_range(0..20) {
                // A restart: a new start time and a value from zero.
                0 => {
                    start = t - 1;
                    value = 0;
                }
                // A reset without a new start.
                1 => value /= 2,
                _ => value += rng.random_range(0..20),
            }
            let mut p = TMetric::counter("c", &attrs, start, t, value);
            if rng.random_bool(0.05) {
                p = p.flagged();
            }
            p.resource = resource.clone();
            points.push(p);
        }
    }
    use MetricFn::*;
    same_answers("c", &points, &[Increase, Rate, Last, Max, Count], 21);
}

#[test]
fn histogram_functions_read_the_same_from_parts_and_buffers_as_from_one_buffer() {
    let mut rng = StdRng::seed_from_u64(3);
    let mut points = Vec::new();
    for k in 0..5 {
        let (attrs, resource) = series(k);
        let mut times: Vec<i64> = (0..40).map(|_| time(&mut rng)).collect();
        times.sort_unstable();
        times.dedup();
        let mut counts = vec![0u64; 4];
        let mut bounds = vec![1.0, 2.0, 5.0];
        for t in times {
            if rng.random_bool(0.05) {
                // Other bounds: a reset, and a cell with both is incompatible.
                bounds = vec![1.0, 3.0, 10.0];
                counts = vec![0; 4];
            }
            for c in &mut counts {
                *c += rng.random_range(0..4);
            }
            let mut p = TMetric::histogram("h", &attrs, 1, t, &bounds, &counts);
            p.resource = resource.clone();
            points.push(p);
        }
    }
    use MetricFn::*;
    same_answers(
        "h",
        &points,
        &[Increase, Rate, Quantile(0.5), Quantile(0.95)],
        31,
    );
}

#[test]
fn exponential_functions_read_the_same_from_parts_and_buffers_as_from_one_buffer() {
    let mut rng = StdRng::seed_from_u64(4);
    let mut points = Vec::new();
    for k in 0..5 {
        let (attrs, resource) = series(k);
        let mut times: Vec<i64> = (0..40).map(|_| time(&mut rng)).collect();
        times.sort_unstable();
        times.dedup();
        for t in times {
            let counts: Vec<u64> = (0..rng.random_range(1..5))
                .map(|_| rng.random_range(0..5))
                .collect();
            let mut p = TMetric::exponential(
                "x",
                &attrs,
                t,
                rng.random_range(0..3),
                rng.random_range(-3..3),
                &counts,
            );
            if rng.random_bool(0.1) {
                p.zero_threshold = Some(0.001);
            }
            p.resource = resource.clone();
            points.push(p);
        }
    }
    use MetricFn::*;
    same_answers(
        "x",
        &points,
        &[Quantile(0.5), Quantile(0.99), Increase, Rate],
        41,
    );
}

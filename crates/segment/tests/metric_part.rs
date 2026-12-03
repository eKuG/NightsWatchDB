//! The metric part: what a writer makes is what a reader reads back, the writer
//! refuses what it must, and a stream is found through the directory.

mod metric_support;

use metric_support::*;
use nwdb_core::{Error, MetricBatchBuilder, MetricRecord, Origin, PartKind, metric_schema};
use nwdb_segment::{MetricPartReader, MetricPartWriter, SeriesRow, StreamEntry, WriterOptions};
use rand::SeedableRng;
use rand::rngs::StdRng;

/// The streams of a model, with their ranges, as a part records them.
fn expected_streams(model: &[SeriesModel]) -> Vec<StreamEntry> {
    let mut out: Vec<StreamEntry> = Vec::new();
    let (mut series, mut points) = (0u64, 0u64);
    for s in model {
        let n = s.pts.len() as u64;
        let (lo, hi) = (s.pts[0].time_ns, s.pts[s.pts.len() - 1].time_ns);
        match out.last_mut() {
            Some(e)
                if e.name == s.stream.name
                    && e.kind == s.stream.kind
                    && e.temporality == s.stream.temporality
                    && e.monotonic == s.stream.monotonic
                    && e.unit == s.stream.unit =>
            {
                e.series += 1;
                e.points += n;
                e.min_time_ns = e.min_time_ns.min(lo);
                e.max_time_ns = e.max_time_ns.max(hi);
            }
            _ => out.push(StreamEntry {
                name: s.stream.name.clone(),
                kind: s.stream.kind,
                temporality: s.stream.temporality,
                monotonic: s.stream.monotonic,
                unit: s.stream.unit.clone(),
                first_series: series,
                series: 1,
                first_point: points,
                points: n,
                min_time_ns: lo,
                max_time_ns: hi,
            }),
        }
        series += 1;
        points += n;
    }
    out
}

fn small_groups() -> WriterOptions {
    // Row groups of a few hundred bytes, so a part has many.
    WriterOptions {
        row_group_bytes: 2_000,
        ..WriterOptions::default()
    }
}

#[test]
fn metric_part_round_trips_against_a_model() {
    for (seed, batch_rows, options) in [
        (1u64, 1usize, small_groups()),
        (2, 7, small_groups()),
        (3, 64, WriterOptions::default()),
        (4, 1_000, small_groups()),
    ] {
        let mut rng = StdRng::seed_from_u64(seed);
        let model = generate(&mut rng, 14, 25, 30);
        let tmp = tempfile::tempdir().unwrap();
        let meta = write_part(tmp.path(), 7, &model, batch_rows, options);
        let total: u64 = model.iter().map(|s| s.pts.len() as u64).sum();
        assert_eq!(meta.kind, PartKind::Metrics);
        assert_eq!(meta.rows, total);
        assert_eq!(meta.traces, model.len() as u64);
        assert_eq!(meta.window_start_ns, WINDOW_START);
        assert_eq!(meta.window_ns, WINDOW_NS);
        assert_eq!(
            meta.min_start_ns,
            model.iter().map(|s| s.pts[0].time_ns).min().unwrap()
        );
        assert_eq!(
            meta.max_end_ns,
            model
                .iter()
                .map(|s| s.pts.last().unwrap().time_ns)
                .max()
                .unwrap()
        );
        assert_eq!(meta.files.len(), 3, "{:?}", meta.files);
        // No temporary directory is left.
        let left: Vec<_> = std::fs::read_dir(tmp.path()).unwrap().collect();
        assert_eq!(left.len(), 1);

        let r = MetricPartReader::open(part_dir(tmp.path(), 7), &meta).unwrap();
        r.verify().unwrap();
        assert_eq!(read_series(&r), expected_series(&model), "seed {seed}");
        assert_eq!(read_points(&r), expected_points(&model), "seed {seed}");

        // The directory.
        let streams = expected_streams(&model);
        assert_eq!(all_streams(&r), streams, "seed {seed}");
        for e in &streams {
            let found = r.find(&e.name).unwrap();
            let want: Vec<_> = streams
                .iter()
                .filter(|s| s.name == e.name)
                .cloned()
                .collect();
            assert_eq!(found, want);
            // The rows of the stream, as one range each.
            let rows = observe(&r.stream_series(e, None).unwrap());
            let all = expected_series(&model);
            let lo = e.first_series as usize;
            assert_eq!(rows, all[lo..lo + e.series as usize]);
            let points = r.point_rows(e.first_point, e.points, None).unwrap();
            let got =
                arrow_select::concat::concat_batches(&nwdb_core::points_schema(), &points).unwrap();
            assert_eq!(
                got,
                expected_points(&model).slice(e.first_point as usize, e.points as usize)
            );
            // A projection comes back in the order asked for, with the check
            // columns not returned.
            let one = r.stream_series(e, Some(&["points", "name"])).unwrap();
            assert_eq!(one[0].num_columns(), 2);
            assert_eq!(one[0].schema().field(0).name(), "points");
        }
        assert!(r.find("no such metric").unwrap().is_empty());
        assert!(r.find("").unwrap().is_empty());
    }
}

fn series_of(name: &str, id: u8) -> SeriesModel {
    SeriesModel {
        stream: Stream {
            name: name.to_string(),
            kind: 5,
            temporality: 0,
            monotonic: false,
            unit: "1".to_string(),
        },
        id: [id; 16],
        description: None,
        metadata: None,
        origin: OriginOwned::default(),
        attrs: Vec::new(),
        pts: Vec::new(),
    }
}

fn point(t: i64) -> Pt {
    Pt {
        time_ns: t,
        int_value: Some(1),
        ..Pt::default()
    }
}

fn invalid(r: nwdb_core::Result<()>) -> String {
    match r {
        Err(Error::InvalidArgument(m)) => m,
        other => panic!("expected InvalidArgument, got {other:?}"),
    }
}

#[test]
fn writer_refuses_unsorted_series_or_points_and_points_outside_the_window() {
    let tmp = tempfile::tempdir().unwrap();
    let mut w = MetricPartWriter::create(
        tmp.path(),
        1,
        WINDOW_START,
        WINDOW_NS,
        WriterOptions::default(),
    )
    .unwrap();
    let mut b = series_of("b", 5);
    w.series(&b.row()).unwrap();
    let t = |k: i64| WINDOW_START + k;
    w.points(&batch(&[point(t(10)), point(t(20))])).unwrap();

    // Points: equal or smaller than the last, unsorted inside a batch, outside
    // the window on either side.
    for (bad, what) in [
        (vec![point(t(20))], "equal to the last"),
        (vec![point(t(5))], "before the last"),
        (vec![point(t(30)), point(t(30))], "equal inside the batch"),
        (
            vec![point(t(40)), point(t(35))],
            "unsorted inside the batch",
        ),
        (
            vec![point(t(30)), point(WINDOW_START - 1)],
            "before the window",
        ),
        (
            vec![point(WINDOW_START + WINDOW_NS)],
            "at the end of the window",
        ),
        (vec![point(i64::MIN)], "far before"),
        (vec![point(i64::MAX)], "far after"),
    ] {
        let m = invalid(w.points(&batch(&bad)));
        assert!(m.contains("time_ns"), "{what}: {m}");
    }
    // A batch of another schema.
    let mut full = MetricBatchBuilder::new(nwdb_core::BatchLimits::DEFAULT);
    full.append(&MetricRecord::default(), &Origin::default());
    let m = invalid(w.points(&full.finish()));
    assert!(m.contains("points schema"), "{m}");
    assert_eq!(metric_schema().fields().len(), 37);
    // Nothing was written by the refused batches: the series goes on.
    w.points(&batch(&[point(t(30))])).unwrap();

    // Series: a smaller id, an equal id, a smaller stream, a name or unit that
    // is too long. Each is refused with the writer as it was.
    let mut same = series_of("b", 5);
    assert!(invalid(w.series(&same.row())).contains("series_id"));
    same.id = [4; 16];
    assert!(invalid(w.series(&same.row())).contains("series_id"));
    let before = series_of("a", 9);
    assert!(invalid(w.series(&before.row())).contains("sorts after"));
    let mut other_kind = series_of("b", 9);
    other_kind.stream.kind = 5;
    other_kind.stream.unit = "0".to_string(); // a smaller unit
    assert!(invalid(w.series(&other_kind.row())).contains("sorts after"));
    let long = series_of(&"n".repeat(1025), 9);
    assert!(invalid(w.series(&long.row())).contains("at most 1024"));
    let mut long_unit = series_of("c", 9);
    long_unit.stream.unit = "u".repeat(1025);
    assert!(invalid(w.series(&long_unit.row())).contains("at most 1024"));
    // A name of 1,024 bytes is allowed.
    b = series_of(&"n".repeat(1024), 1);
    w.series(&b.row()).unwrap();
    w.points(&batch(&[point(t(1))])).unwrap();
    // Times start again with each series.
    let c = series_of(&"n".repeat(1024), 2);
    w.series(&c.row()).unwrap();
    w.points(&batch(&[point(t(1))])).unwrap();

    let meta = w.finish(0).unwrap();
    assert_eq!((meta.rows, meta.traces), (5, 3));
    let r = MetricPartReader::open(part_dir(tmp.path(), 1), &meta).unwrap();
    r.verify().unwrap();
    let streams = all_streams(&r);
    // "b" sorts before the 1,024 n's.
    assert_eq!(streams.len(), 2);
    assert_eq!((streams[0].name.as_str(), streams[0].points), ("b", 3));
    assert_eq!(streams[1].series, 2);
}

#[test]
fn writer_refuses_a_points_count_that_does_not_match() {
    let tmp = tempfile::tempdir().unwrap();
    let new = |id| {
        MetricPartWriter::create(
            tmp.path(),
            id,
            WINDOW_START,
            WINDOW_NS,
            WriterOptions::default(),
        )
        .unwrap()
    };
    let t = |k: i64| WINDOW_START + k;

    // Points before any series, and a part with nothing.
    let mut w = new(1);
    assert!(invalid(w.points(&batch(&[point(t(1))]))).contains("before any series"));
    assert!(matches!(new(2).finish(0), Err(Error::InvalidArgument(_))));
    assert!(matches!(w.finish(0), Err(Error::InvalidArgument(_))));

    // A series without points, when the next starts and when the part ends.
    let mut w = new(3);
    w.series(&series_of("a", 1).row()).unwrap();
    assert!(invalid(w.series(&series_of("a", 2).row())).contains("no points"));
    assert!(invalid(w.series(&series_of("b", 2).row())).contains("no points"));
    // The refusal changed nothing: points can still be added, and then the
    // next series is accepted.
    w.points(&batch(&[point(t(1))])).unwrap();
    w.series(&series_of("a", 2).row()).unwrap();
    assert!(matches!(w.finish(0), Err(Error::InvalidArgument(_))));
    // Nothing was left behind by the failed finish.
    let names: Vec<_> = std::fs::read_dir(tmp.path())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert!(names.is_empty(), "{names:?}");

    // Points given in many batches count as one series.
    let mut w = new(4);
    w.series(&series_of("a", 1).row()).unwrap();
    for k in 0..3 {
        w.points(&batch(&[point(t(10 * k)), point(t(10 * k + 1))]))
            .unwrap();
    }
    w.points(&batch(&[])).unwrap();
    w.series(&series_of("a", 2).row()).unwrap();
    w.points(&batch(&[point(t(5))])).unwrap();
    let meta = w.finish(0).unwrap();
    let r = MetricPartReader::open(part_dir(tmp.path(), 4), &meta).unwrap();
    let rows = observe(&r.series_rows(0, 2, None).unwrap());
    assert_eq!(
        rows.iter()
            .map(|s| (s.first_point, s.points))
            .collect::<Vec<_>>(),
        [(0, 6), (6, 1)]
    );
    r.verify().unwrap();

    // The bound on the window, and a window that is not positive.
    for width in [0, -5] {
        assert!(matches!(
            MetricPartWriter::create(tmp.path(), 9, 0, width, WriterOptions::default()),
            Err(Error::InvalidArgument(_))
        ));
    }
    // A part directory that exists is not overwritten.
    assert!(matches!(
        MetricPartWriter::create(tmp.path(), 4, 0, 10, WriterOptions::default()),
        Err(Error::InvalidArgument(_))
    ));
    // A series row is plain data: the row type is usable without a part.
    let _ = SeriesRow {
        name: "x",
        kind: 5,
        temporality: 0,
        monotonic: false,
        unit: "",
        series_id: [0; 16],
        description: None,
        metadata: None,
        origin: Origin::default(),
        attrs: &[],
    };
}

#[test]
fn stream_lookup_finds_every_stream_whose_names_share_16_bytes() {
    // Names that are the same for their first 16 bytes, or that differ only
    // by zero bytes, and so have the same key in the directory; two kinds
    // under each name. 1,500 streams of one key span many blocks.
    let mut names: Vec<String> = (0..750)
        .map(|i| format!("0123456789abcdef-{i:04}"))
        .collect();
    names.extend(
        [
            "0123456789abcde",
            "0123456789abcdef",
            "ab",
            "ab\0",
            "ab\0\0",
            "abc",
            "z",
        ]
        .map(String::from),
    );
    names.sort();
    let mut model = Vec::new();
    for (i, name) in names.iter().enumerate() {
        for (k, kind) in [5u8, 7].into_iter().enumerate() {
            let mut s = series_of(name, (i % 250) as u8);
            s.stream.kind = kind;
            s.stream.temporality = if kind == 7 { 2 } else { 0 };
            s.pts = vec![point(WINDOW_START + (i * 2 + k) as i64)];
            model.push(s);
        }
    }
    let tmp = tempfile::tempdir().unwrap();
    let meta = write_part(tmp.path(), 1, &model, 10, WriterOptions::default());
    let r = MetricPartReader::open(part_dir(tmp.path(), 1), &meta).unwrap();
    r.verify().unwrap();
    let streams = all_streams(&r);
    assert_eq!(streams.len(), names.len() * 2);
    let blocks = {
        let before = r.reads().blocks_read;
        r.find("0123456789abcdef-0000").unwrap();
        r.reads().blocks_read - before
    };
    assert!(blocks >= 5, "the shared key must span blocks, {blocks}");
    for name in &names {
        let found = r.find(name).unwrap();
        assert_eq!(found.len(), 2, "{name:?}");
        assert!(found.iter().all(|e| &e.name == name));
        assert_eq!(
            found,
            streams
                .iter()
                .filter(|e| &e.name == name)
                .cloned()
                .collect::<Vec<_>>()
        );
    }
    for missing in [
        "0123456789abcdef",
        "0123456789abcdef-",
        "0123456789abcdef-9999",
        "ab\0\0\0",
        "a",
        "zz",
        "\0",
    ] {
        let want = streams.iter().filter(|e| e.name == missing).count();
        assert_eq!(r.find(missing).unwrap().len(), want, "{missing:?}");
    }
    // Listing in pages by name: each page resumes after the last name.
    let mut paged: Vec<StreamEntry> = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let mut page = Vec::new();
        r.streams(after.as_deref(), &mut |e| {
            // A page holds whole names: stop at the first stream of a new
            // name once 100 streams are in.
            if page.len() >= 100 && page.last().is_some_and(|l: &StreamEntry| l.name != e.name) {
                return Ok(false);
            }
            page.push(e);
            Ok(true)
        })
        .unwrap();
        if page.is_empty() {
            break;
        }
        after = Some(page.last().unwrap().name.clone());
        paged.extend(page);
    }
    assert_eq!(paged, streams);
    // After the last name there is nothing.
    let mut n = 0;
    r.streams(Some("z"), &mut |_| {
        n += 1;
        Ok(true)
    })
    .unwrap();
    assert_eq!(n, 0);
}

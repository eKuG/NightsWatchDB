//! Metric parts: the flush that writes them, the start-up that opens them,
//! what maintenance does with them, and that every read sees each point once
//! wherever the point is.

mod common;
mod profile_support;
mod support;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::Array;
use common::*;
use nwdb_core::{Error, METRIC_WINDOW_NS, PartKind};
use nwdb_engine::{Engine, MetricFn, Snapshot, Stage};
use nwdb_segment::MetricPartReader;
use profile_support::*;
use support::{disk_state, tree};

const W: i64 = METRIC_WINDOW_NS;

/// The range of the reads below: three metric windows.
const RANGE: (i64, i64, i64) = (0, 3 * W, 3 * W / 10);

/// Everything the reads say about the gauge `g`, without what they read: a
/// flush that drops a copy changes `points_read`, and nothing here.
fn answers(s: &Snapshot) -> String {
    let mut out = String::new();
    for f in [
        MetricFn::Count,
        MetricFn::Last,
        MetricFn::Min,
        MetricFn::Max,
        MetricFn::Avg,
    ] {
        let a = query_all(s, "g", RANGE, f).expect("query");
        out += &format!("{f:?}: {:?} {:?} {:?}\n", a.group_ids, a.cells, a.series);
    }
    out += &format!("series: {:?}\n", series_of(s, "g", 0, 3 * W));
    out += &format!("exemplars: {:?}\n", exemplars_of(s, "g", 0, 3 * W));
    out
}

/// The metric part metadata of a stopped data directory.
fn metric_metas(dir: &std::path::Path) -> Vec<nwdb_core::PartMeta> {
    disk_state(dir)
        .0
        .parts
        .iter()
        .filter(|p| p.kind == PartKind::Metrics)
        .cloned()
        .collect()
}

fn exemplar(t: u8) -> Vec<u8> {
    // Two length-prefixed messages.
    vec![2, t, t, 1, t]
}

/// Points of series a, b and c in three windows, out of time order.
fn spread() -> Vec<TMetric> {
    let mut out = Vec::new();
    for (i, w) in [2, 0, 1].into_iter().enumerate() {
        for s in ["c", "a", "b"] {
            for k in [30, 10, 20] {
                let mut p = TMetric::gauge("g", s, w * W + k, w * 100 + k + i as i64);
                if k == 20 {
                    p.exemplars = Some(exemplar(k as u8));
                }
                out.push(p);
            }
        }
    }
    out
}

/// A flush writes one metric part per window, sorted by series and time,
/// leaves out the later copies of a point, and the reads answer the same
/// before and after it. The series row takes its description from the
/// earliest point of the series in the part.
#[test]
fn a_flush_writes_one_part_per_window_sorted_and_without_copies() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut first = spread();
    first[0].description = Some("arrived first".into());
    ingest_metrics(&e, &first, 4).unwrap();
    // A retry of three points, one with another value, and an earlier point
    // of series c in window 2 with its own description.
    let mut again: Vec<TMetric> = first[..3].to_vec();
    again[1].int = Some(999);
    let mut early = TMetric::gauge("g", "c", 2 * W + 5, 1);
    early.description = Some("earliest".into());
    again.push(early);
    ingest_metrics(&e, &again, 0).unwrap();
    let before = answers(&e.snapshot());
    let buffered = e.stats();
    assert_eq!(buffered.metrics_buffered, 31);
    assert_eq!(buffered.metric_parts, 0);

    e.flush().unwrap();
    let s = e.stats();
    assert_eq!(s.metric_parts, 3);
    assert_eq!(s.metric_points, 28);
    assert_eq!(s.metric_points_deduplicated, 3);
    assert_eq!(s.metrics_buffered, 0);
    assert_eq!(s.flushed_lsn, s.acked_lsn);
    assert!(s.metric_bytes > 0);
    assert_eq!(answers(&e.snapshot()), before);
    // The kept copy of the retried point is the first: 999 is never seen.
    let max = query_all(&e.snapshot(), "g", RANGE, MetricFn::Max).unwrap();
    assert!(max.cells.iter().all(|c| *c != Some(999.0)), "{max:?}");
    e.shutdown().unwrap();

    let metas = metric_metas(dir.path());
    assert_eq!(metas.len(), 3);
    let mut windows: Vec<i64> = metas.iter().map(|m| m.window_start_ns).collect();
    windows.sort_unstable();
    assert_eq!(windows, [0, W, 2 * W]);
    for m in &metas {
        assert_eq!(m.window_ns, W);
        let r = MetricPartReader::open(
            dir.path()
                .join("parts")
                .join(nwdb_core::part_dir_name(m.part_id)),
            m,
        )
        .unwrap();
        // Order and ranges of every series and point.
        r.verify().unwrap();
        let streams = r.find("g").unwrap();
        assert_eq!(streams.len(), 1);
        let rows = r
            .stream_series(&streams[0], Some(&["attrs", "description"]))
            .unwrap();
        let rows = &rows[0];
        let attrs = rows.column(0).as_any();
        let attrs = attrs
            .downcast_ref::<arrow_array::LargeBinaryArray>()
            .unwrap();
        assert_eq!(attrs.len(), 3);
        if m.window_start_ns == 2 * W {
            let desc = rows
                .column(1)
                .as_any()
                .downcast_ref::<arrow_array::DictionaryArray<arrow_array::types::Int32Type>>()
                .unwrap()
                .downcast_dict::<arrow_array::StringArray>()
                .unwrap();
            let c = (0..3).find(|&i| attrs.value(i) == b"c").unwrap();
            assert_eq!(arrow_array::ArrayAccessor::value(&desc, c), "earliest");
            assert!(desc.is_valid(c));
        }
    }

    // A restart opens the parts and replays nothing.
    let e = open(opts(dir.path()));
    assert_eq!(e.stats().metrics_buffered, 0);
    assert_eq!(e.stats().metric_parts, 3);
    assert_eq!(answers(&e.snapshot()), before);
    e.shutdown().unwrap();
}

/// A snapshot taken at each stage of a flush that writes spans, logs and
/// metric parts sees each point once, and a snapshot taken before it never
/// changes. A copy of a point already in a part is in the buffer that is
/// flushed, so the part keeps winning at every stage.
#[test]
fn a_snapshot_at_each_stage_sees_each_point_once() {
    let dir = tempfile::tempdir().unwrap();
    let seen: Arc<Mutex<Vec<(Stage, String)>>> = Arc::default();
    let engine: Arc<Mutex<Option<Engine>>> = Arc::default();
    let armed = Arc::new(AtomicBool::new(false));
    let mut o = opts(dir.path());
    let (s2, e2, a2) = (seen.clone(), engine.clone(), armed.clone());
    o.stage_hook = Some(Arc::new(move |stage| {
        if a2.load(Ordering::SeqCst) {
            let e = e2.lock().unwrap().clone();
            if let Some(e) = e {
                s2.lock().unwrap().push((stage, answers(&e.snapshot())));
            }
        }
        Ok(())
    }));
    let e = open(o);
    *engine.lock().unwrap() = Some(e.clone());

    let points = spread();
    ingest_metrics(&e, &points[..9], 2).unwrap();
    e.flush().unwrap();
    ingest(&e, &one(1)).unwrap();
    ingest_logs(&e, &[TLog::new(1)], 0).unwrap();
    let mut copy = points[0].clone();
    copy.int = Some(-5);
    ingest_metrics(&e, &[copy], 0).unwrap();
    ingest_metrics(&e, &points[9..], 5).unwrap();
    let before = e.snapshot();
    let want = answers(&before);
    assert!(!want.contains("-5"), "{want}");
    armed.store(true, Ordering::SeqCst);
    e.flush().unwrap();
    armed.store(false, Ordering::SeqCst);

    let seen = seen.lock().unwrap();
    let stages: Vec<Stage> = seen.iter().map(|(s, _)| *s).collect();
    for expected in [
        Stage::FlushFrozen,
        Stage::PartWritten,
        Stage::AllPartsWritten,
        Stage::Committed,
        Stage::Published,
        Stage::LogRotated,
        Stage::Trimmed,
    ] {
        assert!(stages.contains(&expected), "{expected:?} in {stages:?}");
    }
    for (stage, got) in seen.iter() {
        assert_eq!(*got, want, "at {stage:?}");
    }
    assert_eq!(answers(&e.snapshot()), want);
    assert_eq!(answers(&before), want, "a snapshot taken before changed");
    assert_eq!(e.stats().metric_parts, 1 + 3);
    drop(seen);
    *engine.lock().unwrap() = None;
    e.shutdown().unwrap();
}

/// Case 30 of the read specification and its variants: a request sent twice
/// counts once in every answer, whether both copies are buffered, one is in a
/// part, or both are in parts.
#[test]
fn retried_requests_count_once_in_every_answer() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut gauge = TMetric::gauge("s", "x", 1050, 5);
    gauge.exemplars = Some(exemplar(7));
    let request = [
        gauge,
        TMetric::delta("d", "x", 1000, 1050, 4),
        TMetric::counter("c", "x", 900, 950, 10),
        TMetric::counter("c", "x", 900, 1050, 30),
    ];
    let q = (1000, 1100, 100);
    let check = |e: &Engine, copies: u64, what: &str| {
        let s = e.snapshot();
        let count = query_all(&s, "s", q, MetricFn::Count).unwrap();
        assert_eq!(count.cells, [Some(1.0)], "{what}");
        assert_eq!(count.series, [1], "{what}");
        assert_eq!(count.points_read, copies, "{what}");
        let last = query_all(&s, "s", q, MetricFn::Last).unwrap();
        assert_eq!(last.cells, [Some(5.0)], "{what}");
        let sum = query_all(&s, "d", q, MetricFn::Sum).unwrap();
        assert_eq!(sum.cells, [Some(4.0)], "{what}");
        let inc = query_all(&s, "c", q, MetricFn::Increase).unwrap();
        assert_eq!(inc.cells, [Some(20.0)], "{what}");
        assert_eq!(inc.points_read, 2 * copies, "{what}");
        assert_eq!(series_of(&s, "s", 1000, 1100), ["x"], "{what}");
        assert_eq!(
            exemplars_of(&s, "s", 1000, 1100),
            [(1050, vec![7, 7]), (1050, vec![7])],
            "{what}"
        );
    };

    ingest_metrics(&e, &request, 0).unwrap();
    ingest_metrics(&e, &request, 0).unwrap();
    check(&e, 2, "both buffered");
    e.flush().unwrap();
    assert_eq!(e.stats().metric_points_deduplicated, 4);
    assert_eq!(e.stats().metric_points, 4);
    check(&e, 1, "flushed together");
    ingest_metrics(&e, &request, 2).unwrap();
    check(&e, 2, "a part and the buffer");
    e.flush().unwrap();
    assert_eq!(e.stats().metric_parts, 2);
    check(&e, 2, "two parts");
    e.shutdown().unwrap();
    let e = open(opts(dir.path()));
    check(&e, 2, "after a restart");
    e.shutdown().unwrap();
}

/// Case 31: when the kept copy is flagged, the later valued copy does not
/// count, and the group is not listed; the other way round the valued copy
/// counts. The same wherever the copies are.
#[test]
fn a_duplicate_is_judged_by_its_kept_copy() {
    let q = (1000, 1100, 100);
    let valued = TMetric::gauge("s", "x", 1050, 9);
    let flagged = valued.clone().flagged();
    for (first, second, want) in [(&flagged, &valued, None), (&valued, &flagged, Some(1.0))] {
        for layout in ["buffer", "part and buffer", "one flush", "two flushes"] {
            let dir = tempfile::tempdir().unwrap();
            let e = open(opts(dir.path()));
            ingest_metrics(&e, std::slice::from_ref(first), 0).unwrap();
            if layout == "part and buffer" || layout == "two flushes" {
                e.flush().unwrap();
            }
            ingest_metrics(&e, std::slice::from_ref(second), 0).unwrap();
            if layout == "one flush" || layout == "two flushes" {
                e.flush().unwrap();
            }
            let s = e.snapshot();
            let count = query_all(&s, "s", q, MetricFn::Count).unwrap();
            let last = query_all(&s, "s", q, MetricFn::Last).unwrap();
            match want {
                None => {
                    assert_eq!(count.groups, 0, "{layout}: {count:?}");
                    assert!(count.cells.is_empty(), "{layout}");
                    assert_eq!(last.groups, 0, "{layout}");
                    assert!(exemplars_of(&s, "s", 1000, 1100).is_empty());
                }
                Some(n) => {
                    assert_eq!(count.cells, [Some(n)], "{layout}");
                    assert_eq!(last.cells, [Some(9.0)], "{layout}");
                }
            }
            // Both copies are read, wherever they are, unless one flush
            // dropped the second.
            let copies = if layout == "one flush" { 1 } else { 2 };
            assert_eq!(count.points_read, copies, "{layout}");
            e.shutdown().unwrap();
        }
    }
}

/// Points for a window that a flush already wrote go into a new part of that
/// window; the reads see each point once, the first copy winning.
#[test]
fn late_points_for_a_flushed_window_land_in_a_new_part_and_read_once() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let all = spread();
    ingest_metrics(&e, &all[..12], 0).unwrap();
    e.flush().unwrap();
    assert_eq!(e.stats().metric_parts, 2);
    // Late: the rest of window 0 and window 1, and copies of flushed points.
    let late: Vec<TMetric> = all[12..].iter().chain(&all[..4]).cloned().collect();
    ingest_metrics(&e, &late, 3).unwrap();
    e.flush().unwrap();
    let s = e.stats();
    assert_eq!(s.metric_parts, 5);
    assert_eq!(s.metric_points, 31);
    e.shutdown().unwrap();
    let mut per_window: std::collections::BTreeMap<i64, usize> = Default::default();
    for m in metric_metas(dir.path()) {
        *per_window.entry(m.window_start_ns).or_default() += 1;
    }
    assert_eq!(
        per_window.into_iter().collect::<Vec<_>>(),
        [(0, 2), (W, 1), (2 * W, 2)]
    );

    // The same points in one buffer answer the same.
    let one_buffer = tempfile::tempdir().unwrap();
    let b = open(opts(one_buffer.path()));
    ingest_metrics(&b, &all[..12], 0).unwrap();
    ingest_metrics(&b, &late, 3).unwrap();
    let e = open(opts(dir.path()));
    assert_eq!(answers(&e.snapshot()), answers(&b.snapshot()));
    let count = query_all(&e.snapshot(), "g", (0, 3 * W, 3 * W), MetricFn::Count).unwrap();
    assert_eq!(count.cells, [Some(27.0)]);
    assert_eq!(count.points_read, 31);
    e.shutdown().unwrap();
    b.shutdown().unwrap();
}

/// A metric part of another format version refuses the start, by version,
/// and nothing on disk changes: not the manifest, not the part, not the log.
#[test]
fn startup_refuses_a_metric_part_of_another_version_leaving_the_directory_unchanged() {
    let make = || {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        ingest(&e, &one(1)).unwrap();
        ingest_metrics(&e, &spread()[..3], 0).unwrap();
        e.flush().unwrap();
        // A record still in the log, which a refused start must not replay.
        ingest_metrics(&e, &spread()[3..6], 0).unwrap();
        drop(e);
        dir
    };
    let refused = |dir: &std::path::Path, version: u32| {
        let before = tree(dir);
        let err = Engine::open(opts(dir), decoders())
            .err()
            .expect("a metric part of another version was accepted");
        let Error::Corrupt(m) = &err else {
            panic!("{err}")
        };
        assert!(
            m.contains(&format!("format version {version}")) && m.contains("no migration"),
            "{m}"
        );
        assert_eq!(tree(dir), before, "the refused start changed the directory");
    };

    // In the manifest.
    let dir = make();
    let mut state = (*disk_state(dir.path()).0).clone();
    for p in state
        .parts
        .iter_mut()
        .filter(|p| p.kind == PartKind::Metrics)
    {
        p.format_version = 7;
    }
    let file = dir
        .path()
        .join("manifest")
        .join(format!("{:020}.json", state.version));
    std::fs::write(&file, state.encode().unwrap()).unwrap();
    refused(dir.path(), 7);

    // In the footer of the part's own index.
    let dir = make();
    let id = metric_metas(dir.path())[0].part_id;
    let index = dir
        .path()
        .join("parts")
        .join(nwdb_core::part_dir_name(id))
        .join(nwdb_segment::METRIC_INDEX_FILE);
    let mut bytes = std::fs::read(&index).unwrap();
    let at = bytes.len() - nwdb_segment::METRIC_INDEX_FOOTER_BYTES + 4;
    bytes[at..at + 4].copy_from_slice(&9u32.to_le_bytes());
    std::fs::write(&index, bytes).unwrap();
    let before = tree(dir.path());
    let err = Engine::open(opts(dir.path()), decoders())
        .err()
        .expect("accepted");
    assert!(err.to_string().contains("version 9"), "{err}");
    assert_eq!(tree(dir.path()), before);

    // Undamaged, it opens, and the log's points come back once.
    let dir = make();
    let e = open(opts(dir.path()));
    assert_eq!(e.stats().metric_parts, 1);
    assert_eq!(e.stats().metrics_buffered, 3);
    let count = query_all(&e.snapshot(), "g", RANGE, MetricFn::Count).unwrap();
    assert_eq!(count.cells.iter().flatten().sum::<f64>(), 6.0);
    e.shutdown().unwrap();
}

/// A metric part directory the manifest does not reference is removed at
/// start-up, as for the other kinds.
#[test]
fn an_unreferenced_metric_part_directory_is_removed_at_start_up() {
    let dir = tempfile::tempdir().unwrap();
    let fail = Arc::new(AtomicBool::new(true));
    let mut o = opts(dir.path());
    let f = fail.clone();
    o.stage_hook = Some(Arc::new(move |stage| {
        if stage == Stage::AllPartsWritten && f.load(Ordering::SeqCst) {
            return Err(Error::fatal("injected"));
        }
        Ok(())
    }));
    let e = open(o.clone());
    ingest_metrics(&e, &spread(), 0).unwrap();
    assert!(e.flush().is_err());
    drop(e);
    assert_eq!(disk_state(dir.path()).1.len(), 3);
    fail.store(false, Ordering::SeqCst);
    let e = open(o);
    assert!(disk_state(dir.path()).1.is_empty());
    assert_eq!(e.stats().metric_parts, 0);
    assert_eq!(e.stats().metrics_buffered, 27);
    e.shutdown().unwrap();
}

/// A flush that fails before its commit puts the frozen points back in front
/// of the active ones: nothing is lost and the next flush writes them.
#[test]
fn a_failed_flush_keeps_the_metric_points_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let fail = Arc::new(AtomicBool::new(true));
    let mut o = opts(dir.path());
    let f = fail.clone();
    o.stage_hook = Some(Arc::new(move |stage| {
        if stage == Stage::AllPartsWritten && f.load(Ordering::SeqCst) {
            return Err(Error::other("injected"));
        }
        Ok(())
    }));
    let e = open(o);
    let first = TMetric::gauge("g", "a", 10, 1);
    let mut copy = first.clone();
    copy.int = Some(2);
    ingest_metrics(&e, &[first], 0).unwrap();
    let want = answers(&e.snapshot());
    assert!(e.flush().is_err());
    ingest_metrics(&e, &[copy], 0).unwrap();
    assert_eq!(answers(&e.snapshot()).lines().nth(1), want.lines().nth(1));
    assert_eq!(e.stats().metrics_buffered, 2);
    assert!(disk_state(dir.path()).1.is_empty());
    fail.store(false, Ordering::SeqCst);
    e.flush().unwrap();
    let last = query_all(&e.snapshot(), "g", RANGE, MetricFn::Last).unwrap();
    assert_eq!(last.cells[0], Some(1.0));
    assert_eq!(e.stats().metric_points_deduplicated, 1);
    e.shutdown().unwrap();
}

/// Spans, logs, annotations and metric points in one log replay into the
/// same answers, whether the log holds all of them or the rest after a flush.
#[test]
fn mixed_signals_in_one_wal_replay_to_the_same_answers() {
    let everything = |e: &Engine| {
        let s = e.snapshot();
        format!(
            "{}{:?}\n{:?}\n{}\n{:?}",
            answers(&s),
            s.list_traces(&list_all()).unwrap(),
            page_all_logs(&s, &all_logs())
                .into_iter()
                .map(|r| r.1)
                .collect::<Vec<_>>(),
            answer_text(&query_all(&s, "c", (0, 3 * W, W), MetricFn::Increase).unwrap()),
            everywhere(e),
        )
    };
    for flush_between in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let e = open_profiles(opts(dir.path()));
        let points = spread();
        for (i, chunk) in points.chunks(4).enumerate() {
            ingest(&e, &one(i as u128 + 1)).unwrap();
            ingest_metrics(&e, chunk, 3).unwrap();
            ingest_logs(&e, &[TLog::new(i as i64)], 0).unwrap();
            ingest_profiles(&e, &samples(i as i64 * W / 2 + 1, 2)).unwrap();
            ingest_metrics(
                &e,
                &[TMetric::counter(
                    "c",
                    "k",
                    1,
                    10 + i as i64 * W / 4,
                    i as i64 * 3,
                )],
                0,
            )
            .unwrap();
            if flush_between && i == 3 {
                e.flush().unwrap();
            }
        }
        let want = everything(&e);
        drop(e);
        let e = open_profiles(opts(dir.path()));
        assert_eq!(everything(&e), want, "flush between: {flush_between}");
        e.flush().unwrap();
        assert_eq!(
            everything(&e),
            want,
            "flush between: {flush_between}, flushed"
        );
        e.shutdown().unwrap();
    }
}

/// Maintenance merges the metric parts of each window into one: a window of
/// several metric parts counts as unsettled until then, the statistics follow
/// the merges, and the reads are unchanged, also after a restart.
#[test]
fn maintenance_merges_the_metric_parts_of_each_window_into_one() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(compact_opts(dir.path()));
    for p in spread() {
        ingest_metrics(&e, &[p], 0).unwrap();
        e.flush().unwrap();
    }
    let want = answers(&e.snapshot());
    let before = e.stats();
    assert_eq!(before.metric_parts, 27);
    assert_eq!(before.windows_with_many_parts, 3);
    compact_fully(&e);
    let s = e.stats();
    assert_eq!(s.metric_parts, 3);
    assert_eq!(s.metric_points, 27);
    assert_eq!(s.metric_points_deduplicated, 0);
    assert_eq!(s.windows_with_many_parts, 0);
    assert_eq!(s.last_compaction_error, None);
    assert!(s.merges_done >= 3, "{}", s.merges_done);
    assert!(s.metric_bytes < before.metric_bytes);
    assert_eq!(answers(&e.snapshot()), want);
    e.shutdown().unwrap();

    let metas = metric_metas(dir.path());
    assert_eq!(metas.len(), 3);
    assert_eq!(
        metas.iter().map(|m| m.size_bytes()).sum::<u64>(),
        s.metric_bytes
    );
    assert_eq!(metas.iter().map(|m| m.rows).sum::<u64>(), 27);
    assert!(metas.iter().all(|m| m.level >= 1));
    let e = open(compact_opts(dir.path()));
    assert_eq!(answers(&e.snapshot()), want);
    e.shutdown().unwrap();
}

/// The same points in several parts with other values, flags and exemplars:
/// a read keeps the copy in the oldest part, and so does every merge. With
/// merges of two parts at a time, the newest two each time, most steps leave
/// older parts beside a merged one; no answer changes at any step, and the
/// copies the merges drop are counted.
#[test]
fn a_merge_keeps_the_copy_the_reads_kept_when_parts_disagree() {
    let rounds = |reverse: bool| {
        let mut out: Vec<Vec<TMetric>> = (0..5i64)
            .map(|r| {
                spread()
                    .into_iter()
                    .enumerate()
                    // Each point is left out of one round, so its first copy
                    // is in the first part for some points, later for others.
                    .filter(|(i, _)| (*i as i64 + r) % 5 != 0)
                    .map(|(i, mut p)| {
                        let i = i as i64;
                        p.int = Some(p.int.unwrap() * 10 + r);
                        p.exemplars = ((i + r) % 3 == 0).then(|| exemplar(r as u8 + 1));
                        if (i + r) % 4 == 0 { p.flagged() } else { p }
                    })
                    .collect()
            })
            .collect();
        if reverse {
            out.reverse();
        }
        out
    };

    let dir = tempfile::tempdir().unwrap();
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let engine: Arc<Mutex<Option<Engine>>> = Arc::default();
    let mut o = compact_opts(dir.path());
    o.compaction.min_parts = 2;
    o.compaction.max_parts = 2;
    let (s2, e2) = (seen.clone(), engine.clone());
    o.stage_hook = Some(Arc::new(move |stage| {
        if stage == Stage::ReplacePublished
            && let Some(e) = e2.lock().unwrap().clone()
        {
            s2.lock().unwrap().push(answers(&e.snapshot()));
        }
        Ok(())
    }));
    let e = open(o);
    *engine.lock().unwrap() = Some(e.clone());
    for round in rounds(false) {
        ingest_metrics(&e, &round, 0).unwrap();
        e.flush().unwrap();
    }
    let want = answers(&e.snapshot());
    assert_eq!(e.stats().metric_parts, 15);
    assert_eq!(e.stats().metric_points, 5 * 27 - 27);
    assert_eq!(e.stats().metric_points_deduplicated, 0);

    // The same points in the other order answer otherwise, so the answers
    // below tell the copies apart.
    let other = tempfile::tempdir().unwrap();
    let b = open(opts(other.path()));
    for round in rounds(true) {
        ingest_metrics(&b, &round, 0).unwrap();
    }
    assert_ne!(answers(&b.snapshot()), want);
    b.shutdown().unwrap();

    compact_fully(&e);
    *engine.lock().unwrap() = None;
    let seen = std::mem::take(&mut *seen.lock().unwrap());
    // Five parts in each of three windows, two at a time.
    assert_eq!(seen.len(), 3 * 4);
    for (i, got) in seen.iter().enumerate() {
        assert_eq!(*got, want, "after merge {i}");
    }
    let s = e.stats();
    assert_eq!(s.merges_done, 12);
    assert_eq!(s.metric_parts, 3);
    assert_eq!(s.metric_points, 27);
    assert_eq!(s.metric_points_deduplicated, 4 * 27 - 27);
    assert_eq!(answers(&e.snapshot()), want);
    e.shutdown().unwrap();
    let e = open(opts(dir.path()));
    assert_eq!(answers(&e.snapshot()), want);
    e.shutdown().unwrap();
}

/// A flush publishes a newer part of a window after a merge of metric parts
/// chose its inputs. Were the merge to go on, its output, with an id above
/// that part, would put the older copies after the newer ones; it chooses
/// again instead and takes the new part too. The answers stay those of one
/// buffer holding every request.
#[test]
fn a_merge_chooses_again_when_a_flush_publishes_a_newer_part_of_its_window() {
    let with = |add: i64| -> Vec<TMetric> {
        spread()
            .into_iter()
            .map(|mut p| {
                p.int = p.int.map(|v| v + add);
                p
            })
            .collect()
    };
    let (dir, one) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let slot: Arc<Mutex<Option<Engine>>> = Arc::default();
    let armed = Arc::new(AtomicBool::new(false));
    let mut o = compact_opts(dir.path());
    o.stage_hook = Some({
        let (slot, armed, late) = (slot.clone(), armed.clone(), with(1000));
        Arc::new(move |s| {
            if s == Stage::MergeStarting && armed.swap(false, Ordering::SeqCst) {
                let e = slot.lock().unwrap().clone().unwrap();
                ingest_metrics(&e, &late, 0).unwrap();
                e.flush().unwrap();
            }
            Ok(())
        })
    });
    let e = open(o);
    *slot.lock().unwrap() = Some(e.clone());
    let b = open(opts(one.path()));
    for request in [with(0), with(100)] {
        ingest_metrics(&e, &request, 0).unwrap();
        e.flush().unwrap();
        ingest_metrics(&b, &request, 0).unwrap();
    }
    ingest_metrics(&b, &with(1000), 0).unwrap();
    assert_eq!(e.stats().metric_parts, 6);

    armed.store(true, Ordering::SeqCst);
    e.run_maintenance().unwrap();
    assert!(!armed.load(Ordering::SeqCst), "the hook did not run");
    let s = e.stats();
    assert_eq!((s.merges_done, s.metric_parts), (3, 3));
    assert_eq!(s.metric_points_deduplicated, 2 * 27);
    assert_eq!(s.last_compaction_error, None);
    assert_eq!(answers(&e.snapshot()), answers(&b.snapshot()));
    slot.lock().unwrap().take();
    e.shutdown().unwrap();
    b.shutdown().unwrap();
}

/// Options with retention of one metric window and a clock the test moves.
fn retention_opts(dir: &std::path::Path, now: &Arc<AtomicI64>) -> nwdb_engine::EngineOptions {
    let mut o = opts(dir);
    o.retention = Some(Duration::from_nanos(W as u64));
    o.maintenance_interval = Duration::from_secs(3600);
    o.wal.sync = nwdb_wal::SyncMode::Data;
    let now = now.clone();
    o.clock = Some(Arc::new(move || now.load(Ordering::SeqCst)));
    o
}

/// The part kinds live in each window, by its start, from the manifest.
fn kinds_by_window(dir: &std::path::Path) -> BTreeMap<i64, Vec<PartKind>> {
    let mut out: BTreeMap<i64, Vec<PartKind>> = BTreeMap::new();
    for p in &disk_state(dir).0.parts {
        out.entry(p.window_start_ns).or_default().push(p.kind);
    }
    for v in out.values_mut() {
        v.sort();
    }
    out
}

/// The span, annotation, log and metric parts of an expired time go in one
/// manifest version, and the statistics and reads follow.
#[test]
fn retention_removes_metric_parts_with_the_others_in_one_manifest_version() {
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(0));
    let e = open_profiles(retention_opts(dir.path(), &now));
    ingest(
        &e,
        &[
            TSpan::new(1, 1, 10).root(),
            TSpan::new(2, 1, 5 * W + 10).root(),
        ],
    )
    .unwrap();
    e.flush().unwrap();
    annotate(
        &e,
        vec![score(1, None, "q", "s", 1.0), score(2, None, "q", "s", 1.0)],
    );
    ingest_logs(&e, &[TLog::new(10), TLog::new(5 * W + 10)], 0).unwrap();
    ingest_metrics(
        &e,
        &[
            TMetric::gauge("g", "a", 10, 1),
            TMetric::gauge("g", "a", 5 * W + 10, 2),
        ],
        0,
    )
    .unwrap();
    ingest_profiles(&e, &[samples(10, 1), samples(5 * W + 10, 1)].concat()).unwrap();
    e.flush().unwrap();
    // A second metric part in the window that expires.
    ingest_metrics(&e, &[TMetric::gauge("g", "b", 20, 3)], 0).unwrap();
    e.flush().unwrap();
    use PartKind::*;
    assert_eq!(
        kinds_by_window(dir.path()),
        BTreeMap::from([
            (
                0,
                vec![Spans, Annotations, Logs, Metrics, Metrics, Profiles]
            ),
            (5 * W, vec![Spans, Annotations, Logs, Metrics, Profiles]),
        ])
    );
    let (before, _) = disk_state(dir.path());
    assert_eq!(e.stats().metric_parts, 3);

    // Nothing is expired yet.
    e.run_maintenance().unwrap();
    assert_eq!(disk_state(dir.path()).0.version, before.version);

    now.store(2 * W, Ordering::SeqCst);
    e.run_maintenance().unwrap();
    let (after, unreferenced) = disk_state(dir.path());
    assert_eq!(after.version, before.version + 1, "one manifest version");
    assert!(unreferenced.is_empty(), "{unreferenced:?}");
    assert_eq!(
        kinds_by_window(dir.path()),
        BTreeMap::from([(5 * W, vec![Spans, Annotations, Logs, Metrics, Profiles])])
    );
    let s = e.stats();
    assert_eq!(
        (
            s.parts,
            s.annotation_parts,
            s.log_parts,
            s.metric_parts,
            s.profile_parts,
            s.retention_parts_removed
        ),
        (1, 1, 1, 1, 1, 6)
    );
    assert_eq!((s.metric_points, s.metrics_buffered), (1, 0));
    assert_eq!(everywhere(&e), samples(5 * W + 10, 1));
    assert_eq!(s.metric_bytes, metric_metas(dir.path())[0].size_bytes());
    let count = query_all(&e.snapshot(), "g", (0, 6 * W, 6 * W), MetricFn::Count).unwrap();
    assert_eq!((count.cells, count.points_read), (vec![Some(1.0)], 1));
    assert_eq!(series_of(&e.snapshot(), "g", 0, 6 * W).len(), 1);
    e.shutdown().unwrap();
}

/// A flush that publishes metric parts into an expired window while retention
/// prepares its replacement: the replacement removes them too. A point that
/// arrives for that window later is read until the next pass removes it.
#[test]
fn a_flush_publishing_metric_parts_into_an_expired_window_is_swept() {
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(0));
    let slot: Arc<Mutex<Option<Engine>>> = Arc::default();
    let armed = Arc::new(AtomicBool::new(false));
    let fired = Arc::new(AtomicBool::new(false));
    let mut o = retention_opts(dir.path(), &now);
    o.stage_hook = Some({
        let (slot, armed, fired) = (slot.clone(), armed.clone(), fired.clone());
        Arc::new(move |s| {
            if s == Stage::ReplaceMapBuilt && armed.swap(false, Ordering::SeqCst) {
                // Late points of the expiring window, flushed meanwhile.
                let e = slot.lock().unwrap().clone().unwrap();
                ingest_metrics(
                    &e,
                    &[
                        TMetric::gauge("g", "a", 20, 2),
                        TMetric::gauge("g", "b", 30, 3),
                    ],
                    0,
                )
                .unwrap();
                e.flush().unwrap();
                fired.store(true, Ordering::SeqCst);
            }
            Ok(())
        })
    });
    let e = open(o);
    *slot.lock().unwrap() = Some(e.clone());
    ingest_metrics(
        &e,
        &[
            TMetric::gauge("g", "a", 10, 1),
            TMetric::gauge("g", "a", 5 * W, 5),
        ],
        0,
    )
    .unwrap();
    e.flush().unwrap();
    assert_eq!(e.stats().metric_parts, 2);

    armed.store(true, Ordering::SeqCst);
    now.store(2 * W, Ordering::SeqCst);
    // The maintenance thread may run the pass first; either way it is over
    // when this returns.
    let _ = e.run_maintenance();
    assert!(fired.load(Ordering::SeqCst), "the hook did not run");
    let s = e.stats();
    assert_eq!((s.metric_parts, s.metric_points), (1, 1), "{s:?}");
    assert_eq!(s.retention_parts_removed, 2);
    assert_eq!(
        kinds_by_window(dir.path()),
        BTreeMap::from([(5 * W, vec![PartKind::Metrics])])
    );
    assert!(disk_state(dir.path()).1.is_empty());
    let count = |e: &Engine| {
        query_all(&e.snapshot(), "g", (0, 6 * W, 6 * W), MetricFn::Count)
            .unwrap()
            .cells
    };
    assert_eq!(count(&e), [Some(1.0)]);

    // A late point after the pass is read until it is flushed and a pass
    // removes its part (the maintenance thread may run that pass first).
    ingest_metrics(&e, &[TMetric::gauge("g", "c", 40, 4)], 0).unwrap();
    assert_eq!(count(&e), [Some(2.0)]);
    e.flush().unwrap();
    e.run_maintenance().unwrap();
    let s = e.stats();
    assert_eq!((s.metric_parts, s.retention_parts_removed), (1, 3));
    assert_eq!(count(&e), [Some(1.0)]);
    slot.lock().unwrap().take();
    e.shutdown().unwrap();
}

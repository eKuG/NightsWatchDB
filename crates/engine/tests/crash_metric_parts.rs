//! Deterministic crash injection for flushes and start-ups that carry metric
//! points: the crash-test child ingests a metric record (two points, in one of
//! three metric windows) for each span record, aborts itself at a named
//! stage, and the test checks that every acknowledged point is read once
//! after the restart (a `count` over the whole range), that no part of a
//! flush that did not commit survives, and that no directory is left over.

mod common;
mod support;

use std::collections::BTreeSet;
use std::path::Path;

use common::*;
use nwdb_core::PartKind;
use support::{check_metrics, copy_dir, disk_state, present_ids, recover_and_check, run_child};

fn env(stage: &str, n: u64) -> Vec<(&'static str, String)> {
    vec![
        ("NWDB_ABORT_AT", format!("{stage}:{n}")),
        ("NWDB_METRICS", "with".to_string()),
    ]
}

/// What the child acknowledged before it aborted at `stage`, the `n`-th
/// time: span record ids and metric record ids.
fn crash_at(dir: &Path, first_id: u64, stage: &str, n: u64) -> (BTreeSet<u64>, BTreeSet<u64>) {
    let run = run_child(dir, first_id, 0, &env(stage, n), None);
    run.assert_aborted_at(stage);
    (
        run.acked.into_iter().collect(),
        run.metrics.into_iter().collect(),
    )
}

/// The directories under `parts/` that hold a metric part's index file.
fn metric_dirs(dir: &Path) -> Vec<String> {
    let mut out: Vec<String> = std::fs::read_dir(dir.join("parts"))
        .into_iter()
        .flatten()
        .map(|e| e.unwrap().path())
        .filter(|p| p.join(nwdb_segment::METRIC_INDEX_FILE).exists())
        .map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
        .collect();
    out.sort();
    out
}

/// Recovers `dir`, checks spans and metric points, restarts and checks again,
/// and that nothing is left over and no leftover part was adopted.
fn recover_all(
    dir: &Path,
    acked: &BTreeSet<u64>,
    metrics: &BTreeSet<u64>,
    small_buffer: bool,
    what: &str,
    sentinel: u128,
) {
    let (_, leftovers) = disk_state(dir);
    let e = recover_and_check(dir, acked, small_buffer, what, sentinel);
    check_metrics(&e, metrics, what);
    e.shutdown().unwrap();
    let (state, unreferenced) = disk_state(dir);
    assert!(unreferenced.is_empty(), "{what}: {unreferenced:?}");
    for name in &leftovers {
        let id: u64 = name.trim_end_matches(".tmp").parse().unwrap();
        assert!(state.part(id).is_none(), "{what}: leftover {name} adopted");
    }
    let e = open(opts(dir));
    check_metrics(&e, metrics, &format!("{what}, after another restart"));
    assert!(present_ids(&e).is_superset(acked));
    e.shutdown().unwrap();
}

/// An abort at every stage of a flush with metric parts, and at every stage
/// of a start-up that replays metric points (with a buffer so small that the
/// replay itself flushes), keeps each acknowledged point, once.
#[test]
fn abort_at_every_flush_and_startup_stage_keeps_each_acknowledged_point_once() {
    // The second flush of the child, except for the parts: a flush writes a
    // span part or two and then three metric parts, and `PartWritten` is
    // named by how many parts have been written in all.
    let mut cases: Vec<(&str, u64)> = vec![
        ("FlushFrozen", 2),
        ("AllPartsWritten", 2),
        ("Committed", 2),
        ("Published", 2),
        ("LogRotated", 2),
        ("Trimmed", 2),
    ];
    cases.extend([1, 2, 3, 4, 6, 9].map(|n| ("PartWritten", n)));
    let mut stray_metric_parts_seen = false;
    for (i, (stage, n)) in cases.into_iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let (acked, metrics) = crash_at(dir.path(), 0, stage, n);
        assert!(!acked.is_empty() && !metrics.is_empty(), "{stage}:{n}");

        let (state, unreferenced) = disk_state(dir.path());
        let live_metrics = state
            .parts
            .iter()
            .filter(|p| p.kind == PartKind::Metrics)
            .count();
        let unlisted: Vec<String> = metric_dirs(dir.path())
            .into_iter()
            .filter(|d| unreferenced.contains(d))
            .collect();
        match stage {
            "FlushFrozen" => assert!(unreferenced.is_empty(), "{stage}: {unreferenced:?}"),
            "PartWritten" | "AllPartsWritten" => {
                assert!(
                    unreferenced.iter().all(|d| !d.ends_with(".tmp")),
                    "{stage}: {unreferenced:?}"
                );
                stray_metric_parts_seen |= !unlisted.is_empty();
            }
            _ => {
                assert!(unreferenced.is_empty(), "{stage}: {unreferenced:?}");
                assert!(live_metrics > 0, "{stage}: the commit holds no metric part");
            }
        }
        let what = format!("{stage}:{n}");
        recover_all(dir.path(), &acked, &metrics, i % 2 == 1, &what, i as u128);
    }
    assert!(
        stray_metric_parts_seen,
        "no abort left a finished metric part that the manifest does not list"
    );

    // Start-up: leftover metric parts and a log to replay.
    let base = tempfile::tempdir().unwrap();
    let (acked, metrics) = crash_at(base.path(), 0, "AllPartsWritten", 2);
    let (_, base_leftovers) = disk_state(base.path());
    assert!(
        metric_dirs(base.path())
            .iter()
            .any(|d| base_leftovers.contains(d))
    );
    for (i, stage) in [
        "OpenChecked",
        "IdsRaised",
        "ReplayFinished",
        "LeftoversDeleted",
    ]
    .into_iter()
    .enumerate()
    {
        let dir = tempfile::tempdir().unwrap();
        copy_dir(base.path(), dir.path());
        let mut e = env(stage, 1);
        e.push(("NWDB_BUFFER_BYTES", "2048".to_string()));
        let run = run_child(dir.path(), 5_000_000, 0, &e, None);
        run.assert_aborted_at(stage);
        let (_, unreferenced) = disk_state(dir.path());
        if stage != "LeftoversDeleted" {
            for d in &base_leftovers {
                assert!(
                    unreferenced.contains(d),
                    "{stage}: {d} was deleted too early"
                );
            }
        }
        let acked: BTreeSet<u64> = acked.iter().chain(&run.acked).copied().collect();
        let metrics: BTreeSet<u64> = metrics.iter().chain(&run.metrics).copied().collect();
        recover_all(
            dir.path(),
            &acked,
            &metrics,
            i % 2 == 0,
            stage,
            100 + i as u128,
        );
    }
}

//! Deterministic crash injection for flushes, start-ups, merges and retention
//! that carry metric points: the crash-test child ingests a metric record (two
//! points, in one of three metric windows) for each span record, aborts itself
//! at a named stage, and the test checks that every acknowledged point is read
//! once after the restart (a `count` over the whole range), that no part of a
//! flush or merge that did not commit survives, and that no directory is left
//! over.

mod common;
mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use common::*;
use nwdb_core::{METRIC_WINDOW_NS, PartKind, PartMeta, part_dir_name};
use nwdb_segment::MetricPartReader;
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

/// The parts of a manifest by window and kind, in the order the merge policy
/// takes windows with as many parts: the older window first, then the kind.
fn groups(state: &nwdb_manifest::ManifestState) -> BTreeMap<(i64, PartKind), Vec<PartMeta>> {
    let mut out: BTreeMap<(i64, PartKind), Vec<PartMeta>> = BTreeMap::new();
    for p in &state.parts {
        out.entry((p.window_start_ns, p.kind))
            .or_default()
            .push(p.clone());
    }
    out
}

/// The metric record ids whose points are in the metric parts `metas` of
/// `dir`: the child puts the points of record `id` at `metric_time(id)`.
fn metric_ids_in(dir: &Path, metas: &[&PartMeta]) -> BTreeSet<u64> {
    let mut out = BTreeSet::new();
    for m in metas {
        let part = dir.join("parts").join(part_dir_name(m.part_id));
        let r = MetricPartReader::open(&part, m).unwrap();
        for b in r.point_rows(0, m.rows, Some(&["time_ns"])).unwrap() {
            for &t in b.column(0).as_primitive::<Int64Type>().values() {
                let id = 3 * (t % METRIC_WINDOW_NS - 1) as u64 + (t / METRIC_WINDOW_NS) as u64;
                assert_eq!(metric_time(id), t);
                out.insert(id);
            }
        }
    }
    out
}

/// An abort at every stage of a merge of metric parts and of its replacement,
/// and at every stage of a retention pass that removes metric parts with the
/// span parts of their time. Before a commit the manifest lists every input
/// (or every expired part) and a merged part is a leftover; after it the
/// merged part replaces its inputs with all their points, or the expired
/// parts are gone in one manifest version. The reopened database reads every
/// acknowledged point once (except the points of a committed retention's
/// expired parts, which never come back) and leaves no directory behind.
#[test]
fn abort_at_every_merge_and_retention_stage_holding_metric_parts() {
    let base = tempfile::tempdir().unwrap();
    let (acked_before, metrics_before) = crash_at(base.path(), 0, "Trimmed", 8);
    let (base_state, _) = disk_state(base.path());

    // Merges: the policy takes the window with the most parts first, the
    // older window and then the kind among equals; with no quiet period a
    // merge takes the whole window.
    let mut merges: Vec<((i64, PartKind), Vec<PartMeta>)> = groups(&base_state)
        .into_iter()
        .filter(|(_, v)| v.len() >= 2)
        .collect();
    merges.sort_by_key(|(_, v)| std::cmp::Reverse(v.len()));
    let at = merges
        .iter()
        .position(|((_, kind), _)| *kind == PartKind::Metrics)
        .expect("the base has no window with two metric parts");
    let (window, inputs) = (merges[at].0.0, merges[at].1.clone());
    let input_ids: BTreeSet<u64> = inputs.iter().map(|m| m.part_id).collect();
    let input_points: u64 = inputs.iter().map(|m| m.rows).sum();
    let deleted_before: usize = merges[..at].iter().map(|(_, v)| v.len()).sum();
    let committed: BTreeSet<u64> = merges[..at]
        .iter()
        .flat_map(|(_, v)| v.iter().map(|m| m.part_id))
        .collect();
    let merge_env = |stage: &str, n: u64| {
        let mut env = env(stage, n);
        env.push(("NWDB_COMPACT", "2".to_string()));
        // No flush of the child's own while the merge runs.
        env.push(("NWDB_BUFFER_BYTES", (1u64 << 30).to_string()));
        env
    };
    let n = at as u64 + 1;
    for (i, (stage, n)) in [
        ("MergeStarting", n),
        ("MergeWritten", n),
        ("ReplaceMapBuilt", n),
        ("BeforeReplaceCommit", n),
        ("ReplaceCommitted", n),
        ("ReplacePublished", n),
        ("PartDirDeleted", deleted_before as u64 + 1),
    ]
    .into_iter()
    .enumerate()
    {
        let dir = tempfile::tempdir().unwrap();
        copy_dir(base.path(), dir.path());
        let run = run_child(dir.path(), 5_000_000, 0, &merge_env(stage, n), None);
        run.assert_aborted_at(stage);

        let (state, unreferenced) = disk_state(dir.path());
        let live: BTreeSet<u64> = state.parts.iter().map(|p| p.part_id).collect();
        let merged = |state: &nwdb_manifest::ManifestState| -> Vec<PartMeta> {
            state
                .parts
                .iter()
                .filter(|p| p.kind == PartKind::Metrics && p.window_start_ns == window)
                .filter(|p| p.level > 0)
                .cloned()
                .collect()
        };
        assert!(
            committed.iter().all(|id| !live.contains(id)),
            "{stage}: an earlier merge did not commit"
        );
        match stage {
            "MergeStarting" | "MergeWritten" | "ReplaceMapBuilt" | "BeforeReplaceCommit" => {
                assert!(input_ids.is_subset(&live), "{stage}");
                assert!(merged(&state).is_empty(), "{stage}");
                let leftovers = metric_dirs(dir.path())
                    .into_iter()
                    .filter(|d| unreferenced.contains(d))
                    .count();
                match stage {
                    "MergeStarting" => assert!(unreferenced.is_empty(), "{unreferenced:?}"),
                    _ => assert_eq!(leftovers, 1, "{stage}: {unreferenced:?}"),
                }
            }
            "ReplaceCommitted" | "ReplacePublished" => {
                assert!(input_ids.is_disjoint(&live), "{stage}");
                let merged = merged(&state);
                assert_eq!(merged.len(), 1, "{stage}");
                assert_eq!(merged[0].rows, input_points, "{stage}");
                assert!(merged[0].part_id > *input_ids.last().unwrap(), "{stage}");
                let mut names: Vec<String> =
                    input_ids.iter().map(|id| part_dir_name(*id)).collect();
                names.sort();
                assert_eq!(unreferenced, names, "{stage}");
            }
            _ => {
                assert!(input_ids.is_disjoint(&live), "{stage}");
                assert_eq!(merged(&state).len(), 1, "{stage}");
                assert_eq!(unreferenced.len(), input_ids.len() - 1, "{stage}");
            }
        }

        let acked: BTreeSet<u64> = acked_before.iter().chain(&run.acked).copied().collect();
        let metrics: BTreeSet<u64> = metrics_before.iter().chain(&run.metrics).copied().collect();
        let what = format!("merge, {stage}");
        recover_all(
            dir.path(),
            &acked,
            &metrics,
            i % 2 == 0,
            &what,
            400 + i as u128,
        );
        // A merge interrupted after its commit is complete after the restart.
        if i >= 4 {
            let after = merged(&disk_state(dir.path()).0);
            assert_eq!(after.len(), 1, "{stage}");
            assert_eq!(after[0].rows, input_points, "{stage}");
        }
    }

    // Retention: a clock at which the first metric window, and with it every
    // span window of the base, is expired when the child opens the directory.
    let cutoff_end = METRIC_WINDOW_NS;
    let retention_ns = 1_000;
    let expired: Vec<&PartMeta> = base_state
        .parts
        .iter()
        .filter(|p| p.window_start_ns + p.window_ns <= cutoff_end)
        .collect();
    let expired_ids: BTreeSet<u64> = expired.iter().map(|p| p.part_id).collect();
    for kind in [PartKind::Spans, PartKind::Metrics] {
        assert!(
            expired.iter().any(|p| p.kind == kind),
            "no expired {kind:?}"
        );
    }
    assert!(expired.len() < base_state.parts.len(), "nothing is kept");
    let expired_metric_parts: Vec<&PartMeta> = expired
        .iter()
        .copied()
        .filter(|p| p.kind == PartKind::Metrics)
        .collect();
    let in_expired_metrics = metric_ids_in(base.path(), &expired_metric_parts);
    assert!(!in_expired_metrics.is_empty());
    let in_expired_spans: BTreeSet<u64> = {
        let copy = tempfile::tempdir().unwrap();
        copy_dir(base.path(), copy.path());
        let e = open(opts(copy.path()));
        let ids: BTreeSet<u64> = e
            .snapshot()
            .part_traces()
            .into_iter()
            .filter(|(id, _)| expired_ids.contains(id))
            .flat_map(|(_, traces)| traces)
            .map(|t| u128::from_be_bytes(t.0) as u64 - 1)
            .collect();
        e.shutdown().unwrap();
        ids
    };
    let retention_env = |stage: &str| {
        let mut env = env(stage, 1);
        env.push(("NWDB_RETENTION_NS", retention_ns.to_string()));
        env.push(("NWDB_CLOCK_NS", (cutoff_end + retention_ns).to_string()));
        env.push(("NWDB_BUFFER_BYTES", (1u64 << 30).to_string()));
        env
    };
    let mut version_before_commit = None;
    for (i, stage) in [
        "RetentionDecided",
        "ReplaceMapBuilt",
        "BeforeReplaceCommit",
        "ReplaceCommitted",
        "ReplacePublished",
        "PartDirDeleted",
    ]
    .into_iter()
    .enumerate()
    {
        let dir = tempfile::tempdir().unwrap();
        copy_dir(base.path(), dir.path());
        let run = run_child(dir.path(), 5_000_000, 0, &retention_env(stage), None);
        run.assert_aborted_at(stage);

        let (state, unreferenced) = disk_state(dir.path());
        let live: BTreeSet<u64> = state.parts.iter().map(|p| p.part_id).collect();
        let left = expired_ids
            .iter()
            .filter(|id| unreferenced.contains(&part_dir_name(**id)))
            .count();
        let committed = i >= 3;
        match stage {
            "RetentionDecided" | "ReplaceMapBuilt" | "BeforeReplaceCommit" => {
                assert!(expired_ids.is_subset(&live), "{stage}");
                assert!(unreferenced.is_empty(), "{stage}: {unreferenced:?}");
                version_before_commit = Some(state.version);
            }
            "ReplaceCommitted" | "ReplacePublished" => {
                // One manifest version removed the expired parts of every
                // kind, and no others.
                assert_eq!(Some(state.version), version_before_commit.map(|v| v + 1));
                assert!(expired_ids.is_disjoint(&live), "{stage}");
                assert_eq!(left, expired_ids.len(), "{stage}: {unreferenced:?}");
            }
            _ => {
                assert!(expired_ids.is_disjoint(&live), "{stage}");
                assert_eq!(left, expired_ids.len() - 1, "{stage}: {unreferenced:?}");
            }
        }

        // Before the commit the expired parts are still live and their points
        // are read until a later pass removes them.
        let keep = |id: &u64, gone: &BTreeSet<u64>| !committed || !gone.contains(id);
        let acked: BTreeSet<u64> = acked_before
            .iter()
            .chain(&run.acked)
            .copied()
            .filter(|id| keep(id, &in_expired_spans))
            .collect();
        let metrics: BTreeSet<u64> = metrics_before
            .iter()
            .chain(&run.metrics)
            .copied()
            .filter(|id| keep(id, &in_expired_metrics))
            .collect();
        let what = format!("retention, {stage}");
        let e = recover_and_check(dir.path(), &acked, i % 2 == 0, &what, 500 + i as u128);
        check_metrics(&e, &metrics, &what);
        if committed {
            assert!(present_ids(&e).is_disjoint(&in_expired_spans), "{what}");
            let to = 3 * METRIC_WINDOW_NS;
            let series: BTreeSet<String> =
                series_of(&e.snapshot(), "m", 0, to).into_iter().collect();
            for id in &in_expired_metrics {
                assert!(
                    !series.contains(&format!("{id}a")),
                    "{what}: expired metric record {id} came back"
                );
            }
        }
        e.shutdown().unwrap();
        let (_, unreferenced) = disk_state(dir.path());
        assert!(unreferenced.is_empty(), "{what}: {unreferenced:?}");
    }
}

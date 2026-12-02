//! Deterministic crash injection for flushes and start-ups that carry log
//! records: the crash-test child ingests a log record (two rows) for each span
//! record, aborts itself at a named stage, and the test checks that every
//! acknowledged log row is shown once after the restart, that no part of a
//! flush that did not commit survives, and that no directory is left over.

mod common;
mod support;

use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

use common::*;
use nwdb_core::PartKind;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use support::{check_logs, copy_dir, disk_state, present_ids, recover_and_check, run_child};

fn env(stage: &str, n: u64) -> Vec<(&'static str, String)> {
    vec![
        ("NWDB_ABORT_AT", format!("{stage}:{n}")),
        ("NWDB_LOGS", "with".to_string()),
    ]
}

/// What the child acknowledged before it aborted at `stage`, the `n`-th time:
/// span record ids and log record ids.
fn crash_at(dir: &Path, first_id: u64, stage: &str, n: u64) -> (BTreeSet<u64>, BTreeSet<u64>) {
    let run = run_child(dir, first_id, 0, &env(stage, n), None);
    run.assert_aborted_at(stage);
    (
        run.acked.into_iter().collect(),
        run.logged.into_iter().collect(),
    )
}

/// The directories under `parts/` that hold a log part's index file.
fn log_dirs(dir: &Path) -> Vec<String> {
    let mut out: Vec<String> = std::fs::read_dir(dir.join("parts"))
        .into_iter()
        .flatten()
        .map(|e| e.unwrap().path())
        .filter(|p| p.join("logs.idx").exists())
        .map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
        .collect();
    out.sort();
    out
}

/// Recovers `dir`, checks spans and logs, restarts and checks again, and that
/// nothing is left over and no leftover part was adopted.
fn recover_all(
    dir: &Path,
    acked: &BTreeSet<u64>,
    logged: &BTreeSet<u64>,
    small_buffer: bool,
    what: &str,
    sentinel: u128,
) {
    let (_, leftovers) = disk_state(dir);
    let e = recover_and_check(dir, acked, small_buffer, what, sentinel);
    check_logs(&e, logged, what);
    e.shutdown().unwrap();
    let (state, unreferenced) = disk_state(dir);
    assert!(unreferenced.is_empty(), "{what}: {unreferenced:?}");
    // A part the manifest did not list at the crash is not live afterwards:
    // the records it held come back from the log, in parts of this run.
    for name in &leftovers {
        let id: u64 = name.trim_end_matches(".tmp").parse().unwrap();
        assert!(state.part(id).is_none(), "{what}: leftover {name} adopted");
    }
    let e = open(opts(dir));
    check_logs(&e, logged, &format!("{what}, after another restart"));
    assert!(present_ids(&e).is_superset(acked));
    e.shutdown().unwrap();
}

/// After each stage of a flush with log parts: what is on disk, and that
/// recovery is right.
#[test]
fn every_flush_stage_with_logs_leaves_a_recoverable_directory() {
    // The second flush of the child, except for the parts: the first flush
    // writes several parts (a window each) and `PartWritten` is named by how
    // many of them it has written.
    let mut cases: Vec<(&str, u64)> = vec![
        ("FlushFrozen", 2),
        ("AllPartsWritten", 2),
        ("Committed", 2),
        ("Published", 2),
        ("LogRotated", 2),
        ("Trimmed", 2),
    ];
    cases.extend([1, 2, 5, 9, 14].map(|n| ("PartWritten", n)));
    let mut stray_log_parts_seen = false;
    for (i, (stage, n)) in cases.into_iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let (acked, logged) = crash_at(dir.path(), 0, stage, n);
        assert!(!acked.is_empty() && !logged.is_empty(), "{stage}:{n}");

        let (state, unreferenced) = disk_state(dir.path());
        let live_logs = state
            .parts
            .iter()
            .filter(|p| p.kind == PartKind::Logs)
            .count();
        let unlisted: Vec<String> = log_dirs(dir.path())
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
                stray_log_parts_seen |= !unlisted.is_empty();
            }
            _ => {
                assert!(unreferenced.is_empty(), "{stage}: {unreferenced:?}");
                assert!(live_logs > 0, "{stage}: the commit holds no log part");
            }
        }
        let what = format!("{stage}:{n}");
        recover_all(dir.path(), &acked, &logged, i % 2 == 1, &what, i as u128);
    }
    assert!(
        stray_log_parts_seen,
        "no abort left a finished log part that the manifest does not list"
    );
}

/// A crash inside start-up, with leftover log parts and a log to replay, and a
/// buffer so small that the replay itself flushes.
#[test]
fn every_open_stage_with_logs_leaves_a_recoverable_directory() {
    let base = tempfile::tempdir().unwrap();
    let (acked, logged) = crash_at(base.path(), 0, "AllPartsWritten", 2);
    let (_, base_leftovers) = disk_state(base.path());
    assert!(
        !log_dirs(base.path())
            .iter()
            .all(|d| !base_leftovers.contains(d))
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
        // Everything the child acknowledged in the recovery run counts too.
        let acked: BTreeSet<u64> = acked.iter().chain(&run.acked).copied().collect();
        let logged: BTreeSet<u64> = logged.iter().chain(&run.logged).copied().collect();
        recover_all(
            dir.path(),
            &acked,
            &logged,
            i % 2 == 0,
            stage,
            100 + i as u128,
        );
    }
}

/// The window width of the child.
const CHILD_WINDOW: i64 = 10_000;

/// When the child files the log record of `id`: in one of eleven windows, or
/// far in the future for every thirteenth.
fn child_log_time(id: u64) -> i64 {
    if id.is_multiple_of(13) {
        1_000_000_000_000 + id as i64
    } else {
        (id % 11) as i64 * 10_000 + (id % 3) as i64
    }
}

/// The ids of the parts of a manifest, by window and kind, with the part
/// metadata.
fn groups(
    state: &nwdb_manifest::ManifestState,
) -> std::collections::BTreeMap<(i64, PartKind), Vec<nwdb_core::PartMeta>> {
    let mut out: std::collections::BTreeMap<(i64, PartKind), Vec<nwdb_core::PartMeta>> =
        Default::default();
    for p in &state.parts {
        out.entry((p.window_start_ns, p.kind))
            .or_default()
            .push(p.clone());
    }
    out
}

/// A crash at each stage of a merge of log parts and of its replacement, in
/// the child's maintenance thread. The merges happen in the order of the
/// policy (the most parts first, then the older window, then the kind), so
/// the number of the first merge of log parts is known from the base. Before
/// the commit the manifest lists every input and the merged part is a
/// leftover; after it the merged part replaces them, with all their rows; the
/// reopened database shows every acknowledged log row once either way and
/// leaves no directory behind.
#[test]
fn every_merge_stage_with_log_parts_leaves_a_recoverable_directory() {
    let base = tempfile::tempdir().unwrap();
    let (acked_before, logged_before) = crash_at(base.path(), 0, "Trimmed", 8);
    let (base_state, _) = disk_state(base.path());
    let mut merges: Vec<((i64, PartKind), Vec<nwdb_core::PartMeta>)> = groups(&base_state)
        .into_iter()
        .filter(|(_, v)| v.len() >= 2)
        .collect();
    // The policy's order: most parts first; the older window and then the
    // kind among equals (`groups` is in that order already).
    merges.sort_by_key(|(_, v)| std::cmp::Reverse(v.len()));
    let at = merges
        .iter()
        .position(|((_, kind), _)| *kind == PartKind::Logs)
        .expect("the base has no window with two log parts");
    let (window, inputs) = (merges[at].0.0, merges[at].1.clone());
    let input_ids: BTreeSet<u64> = inputs.iter().map(|m| m.part_id).collect();
    let input_rows: u64 = inputs.iter().map(|m| m.rows).sum();
    let deleted_before: usize = merges[..at].iter().map(|(_, v)| v.len()).sum();
    let committed: BTreeSet<u64> = merges[..at]
        .iter()
        .flat_map(|(_, v)| v.iter().map(|m| m.part_id))
        .collect();

    let env = |stage: &str, n: u64| {
        let mut env = env(stage, n);
        env.push(("NWDB_COMPACT", "2".to_string()));
        // No flush of the child's own while the merge runs.
        env.push(("NWDB_BUFFER_BYTES", (1u64 << 30).to_string()));
        env
    };
    let stages = [
        ("MergeStarting", at as u64 + 1),
        ("MergeWritten", at as u64 + 1),
        ("ReplaceMapBuilt", at as u64 + 1),
        ("BeforeReplaceCommit", at as u64 + 1),
        ("ReplaceCommitted", at as u64 + 1),
        ("ReplacePublished", at as u64 + 1),
        ("PartDirDeleted", deleted_before as u64 + 1),
    ];
    for (i, (stage, n)) in stages.into_iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        copy_dir(base.path(), dir.path());
        let run = run_child(dir.path(), 5_000_000, 0, &env(stage, n), None);
        run.assert_aborted_at(stage);

        let (state, unreferenced) = disk_state(dir.path());
        let live: BTreeSet<u64> = state.parts.iter().map(|p| p.part_id).collect();
        let merged: Vec<&nwdb_core::PartMeta> = state
            .parts
            .iter()
            .filter(|p| p.kind == PartKind::Logs && p.window_start_ns == window && p.level > 0)
            .collect();
        // The merges before this one are done and their directories gone,
        // except at the last stage, which is after one deletion of this one.
        assert!(
            committed.iter().all(|id| !live.contains(id)),
            "{stage}: an earlier merge did not commit"
        );
        match stage {
            "MergeStarting" | "MergeWritten" | "ReplaceMapBuilt" | "BeforeReplaceCommit" => {
                assert!(input_ids.is_subset(&live), "{stage}");
                assert!(merged.is_empty(), "{stage}");
                let leftovers = log_dirs(dir.path())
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
                assert_eq!(merged.len(), 1, "{stage}");
                assert_eq!(merged[0].rows, input_rows, "{stage}");
                let mut names: Vec<String> = input_ids
                    .iter()
                    .map(|id| nwdb_core::part_dir_name(*id))
                    .collect();
                names.sort();
                assert_eq!(unreferenced, names, "{stage}");
            }
            _ => {
                assert!(input_ids.is_disjoint(&live), "{stage}");
                assert_eq!(merged.len(), 1, "{stage}");
                assert_eq!(unreferenced.len(), input_ids.len() - 1, "{stage}");
            }
        }

        let acked: BTreeSet<u64> = acked_before.iter().chain(&run.acked).copied().collect();
        let logged: BTreeSet<u64> = logged_before.iter().chain(&run.logged).copied().collect();
        recover_all(
            dir.path(),
            &acked,
            &logged,
            i % 2 == 0,
            stage,
            400 + i as u128,
        );
        // A merge interrupted after its commit is complete after the
        // restart: the window holds the one merged part.
        if matches!(
            stage,
            "ReplaceCommitted" | "ReplacePublished" | "PartDirDeleted"
        ) {
            let (after, _) = disk_state(dir.path());
            let in_window: Vec<_> = after
                .parts
                .iter()
                .filter(|p| p.kind == PartKind::Logs && p.window_start_ns == window)
                .filter(|p| p.level > 0)
                .collect();
            assert_eq!(in_window.len(), 1, "{stage}");
            assert_eq!(in_window[0].rows, input_rows, "{stage}");
        }
    }
}

/// A crash at each stage of retention with log parts among the expired parts,
/// with a clock that expires the first three windows when the child opens the
/// directory. The commit removes the expired parts of every kind in one
/// manifest version; every acknowledged record in an unexpired window is
/// there once afterwards, none of the flushed records of an expired window
/// comes back, and no directory is left over.
#[test]
fn every_retention_stage_with_log_parts_leaves_a_recoverable_directory() {
    let base = tempfile::tempdir().unwrap();
    let (acked_before, logged_before) = crash_at(base.path(), 0, "Trimmed", 8);
    let (base_state, _) = disk_state(base.path());
    let cutoff_end = 3 * CHILD_WINDOW;
    let retention_ns = 1_000;
    let expired: Vec<&nwdb_core::PartMeta> = base_state
        .parts
        .iter()
        .filter(|p| p.window_start_ns + p.window_ns <= cutoff_end)
        .collect();
    let expired_ids: BTreeSet<u64> = expired.iter().map(|p| p.part_id).collect();
    for kind in [PartKind::Spans, PartKind::Logs] {
        assert!(
            expired.iter().any(|p| p.kind == kind),
            "no expired {kind:?}"
        );
    }
    assert!(expired.len() < base_state.parts.len(), "nothing is kept");
    // The spans in the expired parts, from a copy of the base opened without
    // retention.
    let in_expired: BTreeSet<u64> = {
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
    assert!(!in_expired.is_empty());
    let env = |stage: &str| {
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
        let run = run_child(dir.path(), 5_000_000, 0, &env(stage), None);
        run.assert_aborted_at(stage);

        let (state, unreferenced) = disk_state(dir.path());
        let live: BTreeSet<u64> = state.parts.iter().map(|p| p.part_id).collect();
        let names: Vec<String> = expired_ids
            .iter()
            .map(|id| nwdb_core::part_dir_name(*id))
            .collect();
        let left = names.iter().filter(|n| unreferenced.contains(n)).count();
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

        // Recovery: spans as in the replace test; log rows by their window.
        let acked: BTreeSet<u64> = acked_before
            .iter()
            .chain(&run.acked)
            .copied()
            .filter(|id| i < 3 || !in_expired.contains(id))
            .collect();
        let e = recover_and_check(dir.path(), &acked, i % 2 == 0, stage, 500 + i as u128);
        // Before the commit the expired parts are still live and their records
        // are shown until a later pass removes them.
        let committed = i >= 3;
        if committed {
            assert!(present_ids(&e).is_disjoint(&in_expired), "{stage}");
        }
        let rows = page_all_logs(&e.snapshot(), &all_logs());
        let mut count: std::collections::BTreeMap<Vec<u8>, (usize, u64)> = Default::default();
        for (k, r) in rows {
            let entry = count.entry(r.body).or_default();
            entry.0 += 1;
            entry.1 = k.arrival;
        }
        assert!(count.values().all(|c| c.0 == 1), "{stage}: a row twice");
        for id in logged_before.iter().chain(&run.logged) {
            let end = nwdb_core::window_start(child_log_time(*id), CHILD_WINDOW) + CHILD_WINDOW;
            for suffix in ["a", "b"] {
                let shown = count.get(format!("{id}{suffix}").as_bytes());
                if end > cutoff_end {
                    assert!(shown.is_some(), "{stage}: log record {id}{suffix} is lost");
                } else if let (true, Some((_, arrival))) = (committed, shown) {
                    // Only a record that was still in the log is shown.
                    assert!(
                        *arrival > base_state.wal_flushed_lsn,
                        "{stage}: expired log record {id}{suffix} came back"
                    );
                }
            }
        }
        e.shutdown().unwrap();
        let (_, unreferenced) = disk_state(dir.path());
        assert!(unreferenced.is_empty(), "{stage}: {unreferenced:?}");
    }
}

/// Real process death at random moments, with log records flowing.
#[test]
fn acknowledged_log_records_survive_sigkill() {
    let dir = tempfile::tempdir().unwrap();
    let mut rng = StdRng::seed_from_u64(0x10c5);
    let mut acked = BTreeSet::new();
    let mut logged = BTreeSet::new();
    for iteration in 0..10u64 {
        let kill_after = Duration::from_millis(rng.random_range(5..400));
        let pause_us = if rng.random_bool(0.5) {
            0
        } else {
            rng.random_range(1_000..8_000)
        };
        let run = run_child(
            dir.path(),
            iteration * 1_000_000,
            pause_us,
            &[("NWDB_LOGS", "with".to_string())],
            Some(kill_after),
        );
        acked.extend(&run.acked);
        logged.extend(&run.logged);
        let mut o = opts(dir.path());
        o.wal.sync = nwdb_wal::SyncMode::Data;
        if iteration % 4 >= 2 {
            o.buffer_bytes = 2048;
        }
        let e = open(o);
        check_logs(&e, &logged, &format!("iteration {iteration}"));
        assert!(present_ids(&e).is_superset(&acked));
        if iteration % 2 == 0 {
            e.shutdown().unwrap();
        }
    }
    assert!(!logged.is_empty());
    open(opts(dir.path())).shutdown().unwrap();
    let (_, unreferenced) = disk_state(dir.path());
    assert!(unreferenced.is_empty(), "{unreferenced:?}");
}

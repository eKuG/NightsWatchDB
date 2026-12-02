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

//! Crash injection in bucket mode: the child aborts at a stage of a flush, a
//! merge or start-up, on a `file://` bucket shared with the test. After the
//! restart every acknowledged record is there once, every part the manifest
//! names is in the bucket at its recorded sizes, the bucket holds no part that
//! the manifest does not name, and the local directory holds no stray.

mod bucket_support;
mod common;
mod support;

use std::collections::BTreeSet;
use std::path::Path;

use bucket_support::{Bucket, local_part_dirs};
use common::*;
use nwdb_core::{TraceId, part_dir_name};
use nwdb_engine::{Engine, StoreOptions};
use support::{copy_dir, present_ids, run_child, tree_of};

fn env(b: &Bucket, stage: &str, n: u64) -> Vec<(&'static str, String)> {
    vec![
        ("NWDB_ABORT_AT", format!("{stage}:{n}")),
        ("NWDB_STORE_URL", b.url()),
    ]
}

fn crash_at(dir: &Path, b: &Bucket, first_id: u64, stage: &str, n: u64) -> Vec<u64> {
    let run = run_child(dir, first_id, 0, &env(b, stage, n), None);
    run.assert_aborted_at(stage);
    run.acked
}

/// The part ids the newest manifest names, and the part ids in the bucket and
/// in the local directory that it does not.
struct Unnamed {
    in_bucket: BTreeSet<u64>,
    on_disk: BTreeSet<u64>,
}

fn unnamed(dir: &Path, b: &Bucket) -> Unnamed {
    let named: BTreeSet<u64> = b.manifest().parts.iter().map(|p| p.part_id).collect();
    let in_bucket = b.part_ids().difference(&named).copied().collect();
    let on_disk = local_part_dirs(dir)
        .iter()
        .map(|n| n.strip_suffix(".tmp").unwrap_or(n).parse::<u64>().unwrap())
        .filter(|id| !named.contains(id))
        .collect();
    Unnamed { in_bucket, on_disk }
}

/// Opens `dir` on the bucket, checks every acknowledged record is present
/// exactly once, that a new record is accepted and flushed, and that bucket
/// and disk then hold exactly what the manifest names. Returns the engine.
fn recover_and_check(
    dir: &Path,
    b: &Bucket,
    acked: &BTreeSet<u64>,
    small_buffer: bool,
    what: &str,
    sentinel: u128,
) -> Engine {
    let mut o = opts(dir);
    o.wal.sync = nwdb_wal::SyncMode::Data;
    o.store = Some(StoreOptions::new(b.raw.clone()));
    if small_buffer {
        o.buffer_bytes = 2048;
    }
    let e = open(o);
    let present = present_ids(&e);
    for id in acked {
        assert!(
            present.contains(id),
            "{what}: acknowledged record {id} is lost"
        );
        let spans = e
            .get_trace(TraceId((u128::from(*id) + 1).to_be_bytes()))
            .unwrap()
            .map(|x| from_batches(&x))
            .unwrap_or_default();
        assert_eq!(spans.len(), 1, "{what}: record {id}");
    }
    let s = TSpan::new(u128::MAX - sentinel, 1, 5).root();
    ingest(&e, std::slice::from_ref(&s)).unwrap();
    e.flush().unwrap();
    assert!(e.get_trace(s.trace_id()).unwrap().is_some());

    b.assert_parts_are_exactly_the_manifest(what);
    let m = b.manifest();
    let names: Vec<String> = m.parts.iter().map(|p| part_dir_name(p.part_id)).collect();
    assert_eq!(
        local_part_dirs(dir),
        names,
        "{what}: the local directory differs"
    );
    e
}

#[test]
fn every_flush_stage_leaves_a_recoverable_directory_and_bucket() {
    let stages = [
        "FlushFrozen",
        "PartWritten",
        "AllPartsWritten",
        "Uploaded",
        "Committed",
        "Published",
        "LogRotated",
        "Trimmed",
    ];
    for (i, stage) in stages.into_iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let b = Bucket::file();
        let n = if stage == "PartWritten" { 3 } else { 2 };
        let acked = crash_at(dir.path(), &b, 0, stage, n);
        assert!(!acked.is_empty(), "{stage}: nothing was acknowledged");

        b.assert_named_parts_present(stage);
        let u = unnamed(dir.path(), &b);
        match stage {
            "FlushFrozen" => {
                assert!(u.on_disk.is_empty() && u.in_bucket.is_empty(), "{stage}");
            }
            "PartWritten" | "AllPartsWritten" => {
                // Finished local parts the manifest does not know; nothing
                // is in the bucket yet.
                assert!(!u.on_disk.is_empty(), "{stage}");
                assert!(u.in_bucket.is_empty(), "{stage}: {:?}", u.in_bucket);
            }
            "Uploaded" => {
                assert!(!u.on_disk.is_empty(), "{stage}");
                assert_eq!(u.on_disk, u.in_bucket, "{stage}");
            }
            _ => {
                assert!(u.on_disk.is_empty() && u.in_bucket.is_empty(), "{stage}");
                assert!(b.manifest().wal_flushed_lsn > 0, "{stage}");
            }
        }

        let acked: BTreeSet<u64> = acked.into_iter().collect();
        let e = recover_and_check(dir.path(), &b, &acked, i % 2 == 1, stage, i as u128);
        e.shutdown().unwrap();
    }
}

#[test]
fn every_open_stage_leaves_a_recoverable_directory_and_bucket() {
    // The base: a child that died after uploading a part the manifest does not
    // name, with a committed first flush and acknowledged records in the log.
    let base = tempfile::tempdir().unwrap();
    let base_b = Bucket::file();
    let acked: BTreeSet<u64> = crash_at(base.path(), &base_b, 0, "Uploaded", 2)
        .into_iter()
        .collect();
    let base_state = base_b.manifest();
    let base_unnamed = unnamed(base.path(), &base_b);
    assert!(!base_unnamed.in_bucket.is_empty());

    let recovery_env = |b: &Bucket, stage: &str| {
        let mut e = env(b, stage, 1);
        e.push(("NWDB_BUFFER_BYTES", "2048".to_string()));
        e
    };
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
        let bucket_dir = tempfile::tempdir().unwrap();
        copy_dir(base_b.dir.as_ref().unwrap().path(), bucket_dir.path());
        let b = Bucket::at(bucket_dir.path());
        let before_parts = tree_of(dir.path(), &["parts"]);
        let before_bucket = b.snapshot();
        let before_objects = b.part_objects();

        let run = run_child(dir.path(), 5_000_000, 0, &recovery_env(&b, stage), None);
        run.assert_aborted_at(stage);

        let state = b.manifest();
        let u = unnamed(dir.path(), &b);
        match stage {
            "OpenChecked" => {
                assert_eq!(tree_of(dir.path(), &["parts"]), before_parts);
                assert_eq!(
                    b.snapshot(),
                    before_bucket,
                    "start-up changed the bucket early"
                );
            }
            "IdsRaised" => {
                // Only the claim is committed.
                assert_eq!(state.version, base_state.version + 1);
                assert_ne!(state.writer, base_state.writer);
                assert!(state.next_part_id >= base_state.next_part_id + (1 << 20));
                assert_eq!(tree_of(dir.path(), &["parts"]), before_parts);
                assert_eq!(b.part_objects(), before_objects);
            }
            "ReplayFinished" => {
                assert!(state.wal_flushed_lsn > base_state.wal_flushed_lsn);
                for id in &base_unnamed.in_bucket {
                    assert!(b.part_ids().contains(id), "{id} was swept too early");
                }
                assert!(base_unnamed.on_disk.iter().all(|id| u.on_disk.contains(id)));
            }
            _ => {
                assert!(u.on_disk.is_empty(), "{stage}: {:?}", u.on_disk);
                assert!(u.in_bucket.is_empty(), "{stage}: {:?}", u.in_bucket);
            }
        }

        let e = recover_and_check(dir.path(), &b, &acked, i % 2 == 0, stage, 100 + i as u128);
        e.shutdown().unwrap();
    }
}

#[test]
fn every_merge_stage_leaves_a_recoverable_directory_and_bucket() {
    let base = tempfile::tempdir().unwrap();
    let base_b = Bucket::file();
    let acked_before: BTreeSet<u64> = crash_at(base.path(), &base_b, 0, "Trimmed", 8)
        .into_iter()
        .collect();
    let base_state = base_b.manifest();
    let base_ids: BTreeSet<u64> = base_state.parts.iter().map(|p| p.part_id).collect();
    let mut per_window = std::collections::BTreeMap::<i64, usize>::new();
    for p in &base_state.parts {
        *per_window.entry(p.window_start_ns).or_default() += 1;
    }
    assert!(
        per_window.values().any(|n| *n >= 2),
        "the base has no window with two parts: {per_window:?}"
    );

    for (i, stage) in [
        "MergeWritten",
        "Uploaded",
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
        let bucket_dir = tempfile::tempdir().unwrap();
        copy_dir(base_b.dir.as_ref().unwrap().path(), bucket_dir.path());
        let b = Bucket::at(bucket_dir.path());
        let mut e = env(&b, stage, 1);
        e.push(("NWDB_COMPACT", "2".to_string()));
        e.push(("NWDB_BUFFER_BYTES", (1u64 << 30).to_string()));
        let run = run_child(dir.path(), 5_000_000, 0, &e, None);
        run.assert_aborted_at(stage);

        b.assert_named_parts_present(stage);
        let state = b.manifest();
        let live: BTreeSet<u64> = state.parts.iter().map(|p| p.part_id).collect();
        let removed: Vec<u64> = base_ids.difference(&live).copied().collect();
        let u = unnamed(dir.path(), &b);
        match stage {
            "MergeWritten" => {
                assert!(removed.is_empty(), "{stage}");
                assert!(!u.on_disk.is_empty(), "{stage}");
                assert!(u.in_bucket.is_empty(), "{stage}: not uploaded yet");
            }
            "Uploaded" | "BeforeReplaceCommit" => {
                assert!(removed.is_empty(), "{stage}");
                assert!(!u.on_disk.is_empty(), "{stage}");
                assert!(!u.in_bucket.is_empty(), "{stage}: the output is uploaded");
            }
            _ => {
                assert!(removed.len() >= 2, "{stage}: {removed:?}");
                assert_eq!(state.parts.iter().filter(|p| p.level > 0).count(), 1);
                // The merged part is named, so it is in the bucket (checked
                // above); the removed parts are not named any more.
                assert!(removed.iter().all(|id| !live.contains(id)));
            }
        }

        let acked: BTreeSet<u64> = acked_before.iter().chain(&run.acked).copied().collect();
        let engine = recover_and_check(dir.path(), &b, &acked, i % 2 == 0, stage, 300 + i as u128);
        engine.shutdown().unwrap();
    }
}

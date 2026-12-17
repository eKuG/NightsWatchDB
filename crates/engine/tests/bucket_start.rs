//! Start-up in bucket mode: what is refused, who a start is (a new database,
//! the writer itself, a node taking over, a node that was replaced), and the
//! claim every start makes. A refusal leaves the data directory and the
//! bucket exactly as they were.

mod bucket_support;
mod common;
mod support;

use bucket_support::{Bucket, bopts, node_of};
use common::*;
use nwdb_core::Error;
use nwdb_engine::Engine;
use nwdb_manifest::{Edit, Manifest, ManifestOptions, OpenMode};
use nwdb_store::BucketVersionFiles;
use nwdb_store::testing::{Call, Fault};
use support::{copy_dir, tree};

fn open_err(o: nwdb_engine::EngineOptions) -> Error {
    match Engine::open(o, decoders()) {
        Ok(_) => panic!("the start was not refused"),
        Err(e) => e,
    }
}

/// A database in bucket mode with one flushed part and one record that is
/// only in the log, shut down without a flush (as a crash would leave it).
fn database_with_log_and_parts(dir: &std::path::Path, b: &Bucket) {
    let e = open(bopts(dir, b));
    ingest(&e, &one(1)).unwrap();
    e.flush().unwrap();
    ingest(&e, &one(2)).unwrap();
    drop(e);
}

#[test]
fn a_directory_of_a_local_database_is_refused_and_left_alone() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    ingest(&e, &one(1)).unwrap();
    e.shutdown().unwrap();
    let before = tree(dir.path());

    let b = Bucket::memory();
    let err = open_err(bopts(dir.path(), &b));
    assert!(
        matches!(&err, Error::Corrupt(m) if m.contains("local mode")),
        "{err}"
    );
    assert_eq!(tree(dir.path()), before);
    assert!(b.snapshot().is_empty());
}

#[test]
fn a_bucket_without_a_manifest_is_not_a_new_database_for_a_directory_with_state() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    database_with_log_and_parts(dir.path(), &b);

    // Each of the three things the refusal looks for, alone.
    let variants: [(&str, &[&str]); 3] = [
        ("a node id", &["wal", "parts"]),
        ("log records", &["node-id", "parts"]),
        ("part directories", &["node-id", "wal"]),
    ];
    for (what, remove) in variants {
        let copy = tempfile::tempdir().unwrap();
        copy_dir(dir.path(), copy.path());
        for r in remove {
            let p = copy.path().join(r);
            if p.is_dir() {
                std::fs::remove_dir_all(p).unwrap();
            } else {
                std::fs::remove_file(p).unwrap();
            }
        }
        let before = tree(copy.path());
        let wrong = Bucket::memory();
        let err = open_err(bopts(copy.path(), &wrong));
        assert!(
            matches!(&err, Error::Corrupt(m) if m.contains("no manifest") && m.contains(what)),
            "{what}: {err}"
        );
        assert_eq!(tree(copy.path()), before, "{what}");
        assert!(wrong.snapshot().is_empty(), "{what}");
    }
}

#[test]
fn parts_in_the_bucket_without_a_manifest_are_refused() {
    let b = Bucket::memory();
    b.put("parts/00000000000000000007/file", b"x");
    let before = b.snapshot();
    let dir = tempfile::tempdir().unwrap();
    let err = open_err(bopts(dir.path(), &b));
    assert!(
        matches!(&err, Error::Corrupt(m) if m.contains("no manifest")),
        "{err}"
    );
    assert_eq!(b.snapshot(), before);
}

#[test]
fn a_manifest_without_a_writer_is_refused() {
    let b = Bucket::memory();
    // What a manifest written by something else than bucket mode looks like.
    let m = Manifest::open_with(
        std::sync::Arc::new(BucketVersionFiles::new(b.raw.clone())),
        OpenMode::Create,
        ManifestOptions::default(),
    )
    .unwrap();
    m.commit(Edit::default()).unwrap();
    let before = b.snapshot();

    let dir = tempfile::tempdir().unwrap();
    let err = open_err(bopts(dir.path(), &b));
    assert!(
        matches!(&err, Error::Corrupt(m) if m.contains("no writer")),
        "{err}"
    );
    assert_eq!(b.snapshot(), before);
    assert!(tree(dir.path()).is_empty());
}

/// Case A: the node id is the manifest's writer, and the log is recovered
/// as in local mode.
#[test]
fn the_writer_itself_recovers_its_log() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    database_with_log_and_parts(dir.path(), &b);

    let e = open(bopts(dir.path(), &b));
    let ids = bucket_support::traces(&e);
    assert_eq!(ids, [1u128, 2].into_iter().collect());
    e.shutdown().unwrap();
}

/// Case B: a node with an empty disk.
#[test]
fn a_node_with_an_empty_disk_needs_take_over_and_a_refusal_fences_nobody() {
    let b = Bucket::memory();
    let first = tempfile::tempdir().unwrap();
    let e = open(bopts(first.path(), &b));
    e.shutdown().unwrap();
    let old_writer = b.manifest().writer.clone().unwrap();
    let versions = b.versions();
    let before = b.snapshot();

    let fresh = tempfile::tempdir().unwrap();
    let err = open_err(bopts(fresh.path(), &b));
    assert!(
        matches!(&err, Error::Conflict(m) if m.contains("take_over")),
        "{err}"
    );
    assert_eq!(b.versions(), versions, "a refused start wrote a version");
    assert_eq!(b.snapshot(), before);
    assert!(!fresh.path().join("node-id").exists());

    let mut o = bopts(fresh.path(), &b);
    o.store.as_mut().unwrap().take_over = true;
    let e = open(o);
    let writer = b.manifest().writer.clone().unwrap();
    assert_ne!(node_of(&writer), node_of(&old_writer));
    assert_eq!(b.versions().len(), versions.len() + 1);
    assert_eq!(
        std::fs::read_to_string(fresh.path().join("node-id")).unwrap(),
        node_of(&writer)
    );
    // The node works.
    ingest(&e, &one(5)).unwrap();
    e.flush().unwrap();
    e.shutdown().unwrap();
}

/// Case C: the node was replaced.
#[test]
fn a_replaced_node_needs_discard_local_log_and_does_not_replay_its_old_log() {
    let b = Bucket::memory();
    let old = tempfile::tempdir().unwrap();
    let e = open(bopts(old.path(), &b));
    ingest(&e, &one(1)).unwrap();
    drop(e);

    // Another node takes the bucket over.
    let fresh = tempfile::tempdir().unwrap();
    let mut o = bopts(fresh.path(), &b);
    o.store.as_mut().unwrap().take_over = true;
    open(o).shutdown().unwrap();
    let versions = b.versions();
    let before = b.snapshot();
    let wal_before = support::tree_of(old.path(), &["wal"]);
    assert!(!wal_before.is_empty());

    let err = open_err(bopts(old.path(), &b));
    assert!(
        matches!(&err, Error::Conflict(m) if m.contains("discard_local_log")),
        "{err}"
    );
    assert_eq!(support::tree_of(old.path(), &["wal"]), wal_before);
    assert_eq!(b.versions(), versions);
    assert_eq!(b.snapshot(), before);

    let mut o = bopts(old.path(), &b);
    o.store.as_mut().unwrap().discard_local_log = true;
    let e = open(o);
    assert!(
        bucket_support::traces(&e).is_empty(),
        "the old log was replayed"
    );
    assert_eq!(b.versions().len(), versions.len() + 1);
    // Numbering continues above the manifest's position, not at the old log's.
    ingest(&e, &one(9)).unwrap();
    e.shutdown().unwrap();

    // It is the writer again, so the next start is an ordinary one.
    let e = open(bopts(old.path(), &b));
    assert_eq!(bucket_support::traces(&e), [9u128].into_iter().collect());
    e.shutdown().unwrap();
}

#[test]
fn the_node_id_is_written_only_after_the_first_claim() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    // Every attempt of the claim's put fails: the start is refused.
    for n in 1..=5 {
        b.faulty.fail_nth(Call::PutIfAbsent, n, Fault::Before);
    }
    let err = open_err(bopts(dir.path(), &b));
    assert!(matches!(err, Error::Fatal(_)), "{err}");
    assert!(!dir.path().join("node-id").exists());
    assert!(b.raw.list("manifest/").unwrap().is_empty());

    // The same directory then starts as a new database.
    let e = open(bopts(dir.path(), &b));
    assert!(dir.path().join("node-id").exists());
    e.shutdown().unwrap();
}

#[test]
fn every_start_claims_with_a_new_writer_and_a_gap_in_part_ids() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let mut seen: Vec<(String, u64)> = Vec::new();
    for round in 0..3u128 {
        let e = open(bopts(dir.path(), &b));
        let claimed = b.manifest();
        seen.push((claimed.writer.clone().unwrap(), claimed.next_part_id));
        // A part written after the claim is at or above its next_part_id.
        ingest(&e, &one(round + 1)).unwrap();
        e.flush().unwrap();
        let after = b.manifest();
        assert!(after.parts.iter().all(|p| p.part_id < after.next_part_id));
        let newest = after.parts.iter().map(|p| p.part_id).max().unwrap();
        assert!(newest >= claimed.next_part_id, "{newest} below the claim");
        e.shutdown().unwrap();
    }
    let node = node_of(&seen[0].0).to_string();
    for w in seen.windows(2) {
        assert_ne!(w[0].0, w[1].0, "the writer did not change");
        assert_eq!(node_of(&w[1].0), node);
        assert!(w[1].1 >= w[0].1 + (1 << 20), "{} then {}", w[0].1, w[1].1);
    }
}

#[test]
fn local_mode_never_writes_a_node_id_or_a_writer() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    ingest(&e, &one(1)).unwrap();
    e.shutdown().unwrap();
    assert!(!dir.path().join("node-id").exists());
    let m = Manifest::open(
        dir.path().join("manifest"),
        OpenMode::MustExist,
        ManifestOptions::default(),
    )
    .unwrap();
    assert_eq!(m.current().writer, None);
    assert_eq!(m.current().format_version, 4);
}

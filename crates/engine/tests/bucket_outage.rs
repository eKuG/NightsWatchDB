//! A writer that loses the whole bucket for a while: uploads, reads and the
//! manifest alike.

mod bucket_support;
mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

use bucket_support::{Bucket, bopts};
use common::*;
use nwdb_core::Error;
use nwdb_store::testing::{Call, Fault};

/// The next `n` calls of every kind fail.
fn bucket_down(b: &Bucket, n: usize) {
    for call in [
        Call::PutFile,
        Call::PutIfAbsent,
        Call::Get,
        Call::GetRange,
        Call::GetRanges,
        Call::List,
        Call::Delete,
    ] {
        let c = b.faulty.calls(call);
        for k in 1..=n {
            b.faulty.fail_nth(call, c + k, Fault::Before);
        }
    }
}

/// While the bucket cannot be reached at all, a flush fails and is tried
/// again, and the writer goes on. With a claim gap of 16 the commit that
/// raises the reserved ids is due after about eight failed attempts.
#[test]
fn a_writer_that_cannot_reach_the_bucket_at_all_keeps_running() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let mut o = bopts(dir.path(), &b);
    o.store.as_mut().unwrap().claim_id_gap = 16;
    o.flush_interval = Duration::from_secs(3600);
    let e = open(o);
    ingest(&e, &[TSpan::new(1, 1, 5).root()]).unwrap();
    e.flush().unwrap();

    bucket_down(&b, 10_000);
    ingest(&e, &[TSpan::new(2, 1, 5).root()]).unwrap();
    let mut stopped = None;
    for attempt in 1..=40 {
        if let Err(Error::Fatal(m)) = e.flush() {
            stopped = Some((attempt, m));
            break;
        }
    }
    assert!(
        stopped.is_none() && !e.stats().fatal,
        "the writer stopped itself during the outage (attempt, error): {stopped:?}"
    );
    let _ = e.shutdown();
}

/// A shutdown waits for the deletes of removed parts once more. They are one
/// call per part, one after the other, so a slow bucket makes the wait grow
/// with the number of parts. Here each call takes half a second.
#[test]
fn a_shutdown_does_not_wait_for_one_delete_per_removed_part() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let mut o = compact_opts(dir.path());
    o.store = bopts(dir.path(), &b).store;
    let e = open(o);
    for t in 1..=8u128 {
        ingest(&e, &[TSpan::new(t, 1, 5).root()]).unwrap();
        e.flush().unwrap();
    }
    let snap = e.snapshot();
    e.run_maintenance().unwrap();
    assert!(e.stats().merges_done >= 1);
    drop(snap);
    b.faulty.delay(Call::Delete, Duration::from_millis(500));
    let before = b.faulty.calls(Call::Delete);
    let t0 = Instant::now();
    e.shutdown().unwrap();
    let took = t0.elapsed();
    let calls = b.faulty.calls(Call::Delete) - before;
    assert!(
        took < Duration::from_secs(2),
        "the shutdown took {took:?} for {calls} delete calls"
    );
}

/// Options with a retention of 1 microsecond and a clock the test moves.
fn retaining(
    dir: &std::path::Path,
    b: &Bucket,
    now: &Arc<AtomicI64>,
) -> nwdb_engine::EngineOptions {
    let mut o = bopts(dir, b);
    o.retention = Some(Duration::from_nanos(1_000));
    let now = now.clone();
    o.clock = Some(Arc::new(move || now.load(Ordering::SeqCst)));
    o.flush_interval = Duration::from_secs(3600);
    o.maintenance_interval = Duration::from_secs(3600);
    o
}

/// Waits for the background pass a flush wakes, so that it does not meet the
/// clock or the faults a test sets next.
fn settle(e: &nwdb_engine::Engine) {
    e.run_maintenance().unwrap();
    std::thread::sleep(Duration::from_millis(200));
}

/// Thirty parts removed by one retention pass are deleted by one call, not
/// thirty.
#[test]
fn the_objects_of_thirty_removed_parts_are_deleted_in_one_call() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(0));
    let e = open(retaining(dir.path(), &b, &now));
    for t in 1..=30u128 {
        ingest(&e, &[TSpan::new(t, 1, 5).root()]).unwrap();
        e.flush().unwrap();
    }
    // Prunes the manifest versions, so the pass below prunes one at most.
    settle(&e);
    assert_eq!(b.manifest().parts.len(), 30);
    now.store(2_000_000, Ordering::SeqCst);
    let before = e.request_counts().unwrap();
    e.run_maintenance().unwrap();
    let calls = e.request_counts().unwrap().deletes - before.deletes;
    assert_eq!(b.manifest().parts.len(), 0);
    assert!(
        b.part_objects().is_empty(),
        "objects are left in the bucket"
    );
    // One for the objects and at most one for the version the pass pruned.
    assert!(calls <= 2, "{calls} delete calls for 30 removed parts");
    e.shutdown().unwrap();
}

/// A batch that fails puts its parts back; a later pass deletes them, and no
/// object a manifest names goes with them.
#[test]
fn a_failed_delete_is_retried_and_never_touches_a_named_part() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(0));
    let e = open(retaining(dir.path(), &b, &now));
    for t in 1..=3u128 {
        ingest(&e, &[TSpan::new(t, 1, 5).root()]).unwrap();
        e.flush().unwrap();
    }
    // A newer part that retention keeps. The clock moves after the last
    // flush, which wakes the background pass, so that only this test's pass
    // meets the fault.
    ingest(&e, &[TSpan::new(9, 1, 5_000_000).root()]).unwrap();
    e.flush().unwrap();
    settle(&e);
    now.store(2_000_000, Ordering::SeqCst);
    b.faulty.fail_next(Call::Delete, Fault::Before);
    let _ = e.run_maintenance();
    let kept: Vec<u64> = b.manifest().parts.iter().map(|p| p.part_id).collect();
    assert_eq!(kept.len(), 1);
    let left = b.part_objects();
    assert!(
        left.keys().any(|(id, _)| !kept.contains(id)),
        "nothing was left to retry"
    );
    e.run_maintenance().unwrap();
    let after = b.part_objects();
    assert!(after.keys().all(|(id, _)| kept.contains(id)));
    for p in &b.manifest().parts {
        for (name, size) in &p.files {
            assert_eq!(after[&(p.part_id, name.clone())], *size);
        }
    }
    e.shutdown().unwrap();
}

/// A retention commit uploads nothing, so a bucket that is out of reach must
/// fail it before the manifest write, which would end the writer.
#[test]
fn a_retention_pass_during_an_outage_fails_without_stopping_the_writer() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(0));
    let e = open(retaining(dir.path(), &b, &now));
    ingest(&e, &[TSpan::new(1, 1, 5).root()]).unwrap();
    e.flush().unwrap();
    settle(&e);
    now.store(2_000_000, Ordering::SeqCst);

    b.faulty.fail_next(Call::Get, Fault::Before);
    let before = e.request_counts().unwrap();
    let err = e.run_maintenance().unwrap_err();
    let used = e.request_counts().unwrap();
    assert!(!matches!(err, Error::Fatal(_)), "{err}");
    assert!(!e.stats().fatal);
    assert_eq!(used.gets - before.gets, 1, "one get before the commit");
    assert_eq!(
        used.conditional_puts, before.conditional_puts,
        "nothing was committed"
    );
    assert_eq!(b.manifest().parts.len(), 1);

    e.run_maintenance().unwrap();
    assert_eq!(b.manifest().parts.len(), 0);
    assert!(!e.stats().fatal);
    e.shutdown().unwrap();
}

/// The same for the commit that raises the reserved part ids.
#[test]
fn raising_the_part_ids_during_an_outage_fails_without_stopping_the_writer() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let mut o = bopts(dir.path(), &b);
    o.store.as_mut().unwrap().claim_id_gap = 16;
    o.flush_interval = Duration::from_secs(3600);
    let e = open(o);
    ingest(&e, &[TSpan::new(1, 1, 5).root()]).unwrap();
    e.flush().unwrap();
    ingest(&e, &[TSpan::new(2, 1, 5).root()]).unwrap();
    let versions = b.versions().len();
    let mut probed = 0;
    for _ in 0..30 {
        // Every attempt fails its upload, and its probe if it makes one.
        b.faulty.fail_next(Call::PutFile, Fault::Before);
        b.faulty.fail_next(Call::Get, Fault::Before);
        let before = e.request_counts().unwrap();
        let err = e.flush().unwrap_err();
        assert!(!matches!(err, Error::Fatal(_)), "{err}");
        let gets = e.request_counts().unwrap().gets - before.gets;
        assert!(gets <= 1, "{gets} gets in one attempt");
        probed += gets;
    }
    assert!(probed >= 1, "no attempt reached the raise");
    assert!(!e.stats().fatal);
    assert_eq!(b.versions().len(), versions, "nothing was committed");

    // The bucket is back: the raise goes through and the flush with it.
    for _ in 0..3 {
        if e.flush().is_ok() {
            break;
        }
    }
    assert!(b.versions().len() > versions);
    assert_eq!(b.manifest().parts.len(), 2);
    e.shutdown().unwrap();
}

/// A directory an eviction renamed and could not delete is removed by a later
/// pass; the directory of a part still being written is left alone.
#[test]
fn a_leftover_of_an_eviction_is_removed_by_the_next_pass() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let e = open(bopts(dir.path(), &b));
    ingest(&e, &[TSpan::new(1, 1, 5).root()]).unwrap();
    e.flush().unwrap();
    let live = b.manifest().parts[0].part_id;
    let parts = dir.path().join("parts");
    let leftover = parts.join(format!("{}.tmp", nwdb_core::part_dir_name(live)));
    let writing = parts.join(format!("{}.tmp", nwdb_core::part_dir_name(live + 1000)));
    for d in [&leftover, &writing] {
        std::fs::create_dir(d).unwrap();
        std::fs::write(d.join("f"), b"x").unwrap();
    }
    e.run_maintenance().unwrap();
    assert!(!leftover.exists());
    assert!(writing.exists());
    e.shutdown().unwrap();
}

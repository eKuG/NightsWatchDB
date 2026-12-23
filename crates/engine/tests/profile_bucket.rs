//! Profile parts in bucket mode: upload, eviction, reads of an evicted part,
//! start from the bucket, and merges of local parts only.

mod bucket_support;
mod common;
mod profile_support;

use bucket_support::*;
use common::*;
use nwdb_core::Error;
use nwdb_store::testing::{Call, Fault};
use profile_support::*;

#[test]
fn profile_parts_are_uploaded_evicted_and_still_read() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let mut o = bopts(dir.path(), &b);
    o.store.as_mut().unwrap().local_bytes = 0;
    o.compaction = compact_opts(dir.path()).compaction;
    let e = open_profiles(o.clone());
    let (first, second) = (samples(1, 5), samples(100, 5));
    ingest_profiles(&e, &first).unwrap();
    e.flush().unwrap();
    b.assert_named_parts_present("after the flush");
    e.run_maintenance().unwrap();
    assert!(local_part_dirs(dir.path()).is_empty());
    assert_eq!(everywhere(&e), sorted(&first));
    // A second part of the window: with an evicted part it is not merged.
    ingest_profiles(&e, &second).unwrap();
    e.flush().unwrap();
    e.run_maintenance().unwrap();
    assert_eq!((e.stats().profile_parts, e.stats().merges_done), (2, 0));
    let all = sorted(&[first, second].concat());
    assert_eq!(everywhere(&e), all);
    e.shutdown().unwrap();
    // A start with no local parts opens them from the bucket.
    let e = open_profiles(o);
    assert_eq!(e.stats().profile_parts, 2);
    assert_eq!(everywhere(&e), all);
    e.shutdown().unwrap();
}

#[test]
fn local_profile_parts_are_merged_and_the_output_is_uploaded() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let mut o = bopts(dir.path(), &b);
    o.compaction = compact_opts(dir.path()).compaction;
    let e = open_profiles(o);
    let (first, second) = (samples(1, 5), samples(100, 5));
    for rows in [&first, &second] {
        ingest_profiles(&e, rows).unwrap();
        e.flush().unwrap();
    }
    compact_fully(&e);
    assert_eq!((e.stats().profile_parts, e.stats().merges_done), (1, 1));
    b.assert_named_parts_present("after the merge");
    // The objects of the merged inputs are deleted by a later pass.
    e.run_maintenance().unwrap();
    b.assert_parts_are_exactly_the_manifest("after the next pass");
    assert_eq!(everywhere(&e), sorted(&[first, second].concat()));
    e.shutdown().unwrap();
}

/// An upload of one file of the profile part fails, after the parts of the
/// other tables and other files of that part are in the bucket. Nothing of
/// the flush stays, in the bucket or on the disk, every table is still
/// buffered, and the next flush stores each row once.
#[test]
fn a_failed_upload_of_a_profile_file_leaves_nothing_and_the_flush_is_retried() {
    let feed = |e: &nwdb_engine::Engine| {
        for k in 1..=2 {
            ingest(e, &one(k)).unwrap();
            ingest_logs(e, &[TLog::new(k as i64)], 0).unwrap();
            ingest_points(e, &[TPoint::new("m", k as i64, 1)], 0).unwrap();
            ingest_profiles(e, &samples(10 * k as i64, 3)).unwrap();
        }
    };
    // A flush that works tells how many uploads one makes. The profile part
    // is uploaded last, its four files at once, so the second to last call is
    // one of them.
    let puts = {
        let b = Bucket::memory();
        let dir = tempfile::tempdir().unwrap();
        let e = open_profiles(bopts(dir.path(), &b));
        feed(&e);
        e.flush().unwrap();
        e.shutdown().unwrap();
        b.faulty.calls(Call::PutFile)
    };
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let e = open_profiles(bopts(dir.path(), &b));
    feed(&e);
    let buffered_rows = |e: &nwdb_engine::Engine| {
        let s = e.stats();
        let snapshot = e.snapshot();
        (
            s.logs_buffered,
            s.metrics_buffered,
            buffered(&snapshot),
            page_all_logs(&snapshot, &all_logs()),
            traces(e),
        )
    };
    let before = buffered_rows(&e);
    b.faulty.fail_nth(Call::PutFile, puts - 1, Fault::Before);
    let err = e.flush().unwrap_err();
    assert!(!matches!(err, Error::Fatal(_)), "{err}");
    assert_eq!(b.faulty.calls(Call::PutFile), puts);
    assert!(b.part_objects().is_empty(), "{:?}", b.part_objects());
    assert!(local_part_dirs(dir.path()).is_empty());
    assert_eq!(buffered_rows(&e), before);
    assert_eq!(e.stats().profile_parts, 0);

    e.flush().unwrap();
    b.assert_parts_are_exactly_the_manifest("after the retry");
    let want: Vec<Sample> = [samples(10, 3), samples(20, 3)].concat();
    assert_eq!(everywhere(&e), sorted(&want));
    let s = e.stats();
    assert_eq!((s.profiles_buffered, s.profile_samples), (0, 6));
    assert_eq!((s.log_rows, s.metric_points), (2, 2));
    assert_eq!(traces(&e), before.4);
    e.shutdown().unwrap();
}

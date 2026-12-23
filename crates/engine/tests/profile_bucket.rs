//! Profile parts in bucket mode: upload, eviction, reads of an evicted part,
//! start from the bucket, and merges of local parts only.

mod bucket_support;
mod common;
mod profile_support;

use bucket_support::*;
use common::*;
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

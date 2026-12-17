//! A node id says which node a data directory belongs to, not which bucket.
//! A node that has been the writer of two buckets is "the writer itself" on
//! both, whichever one its log belongs to.

mod bucket_support;
mod common;

use bucket_support::{Bucket, bopts, traces};
use common::*;
use nwdb_engine::Engine;

#[test]
fn a_log_written_for_one_bucket_is_not_replayed_into_another() {
    let a = Bucket::memory();
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();

    // The node starts bucket B and is its writer. (B holds no part: in this
    // stage a part must be on the local disk, which would refuse the last
    // start below for another reason.)
    open(bopts(dir.path(), &b)).shutdown().unwrap();

    // Bucket A belongs to another node.
    let other = tempfile::tempdir().unwrap();
    open(bopts(other.path(), &a)).shutdown().unwrap();

    // The node is moved to A with the switch a replaced node needs, and
    // acknowledges three records for A that are only in its log.
    let mut o = bopts(dir.path(), &a);
    o.store.as_mut().unwrap().discard_local_log = true;
    let e = open(o);
    for t in [10u128, 11, 12] {
        ingest(&e, &one(t)).unwrap();
    }
    drop(e);

    // Pointed at B again (a wrong URL, or a rollback of the configuration).
    // B's manifest still names this node, so the start counts as "the writer
    // itself" and recovers the log, which holds A's records.
    match Engine::open(bopts(dir.path(), &b), decoders()) {
        Err(_) => {}
        Ok(e) => {
            let got = traces(&e);
            e.shutdown().unwrap();
            assert!(
                got.is_empty(),
                "records acknowledged for bucket A were replayed into bucket B: {got:?}; \
                 bucket B now names {} parts",
                b.manifest().parts.len()
            );
        }
    }
}

/// The other direction: a bucket-mode directory started without the store
/// (the flag forgotten), before its first flush.
#[test]
fn a_directory_of_bucket_mode_is_not_adopted_by_local_mode() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let e = open(bopts(dir.path(), &b));
    ingest(&e, &one(1)).unwrap();
    drop(e);
    assert!(dir.path().join("node-id").exists());

    match Engine::open(opts(dir.path()), decoders()) {
        Err(_) => {}
        Ok(e) => {
            let got = traces(&e);
            e.shutdown().unwrap();
            let back = Engine::open(bopts(dir.path(), &b), decoders()).err();
            panic!(
                "local mode started on a bucket-mode directory and holds {got:?}; \
                 the same directory with the store now fails with {back:?}"
            );
        }
    }
}

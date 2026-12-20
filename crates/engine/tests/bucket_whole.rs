//! `Snapshot::whole_traces` over parts that are off the local disk: the other
//! pieces of a split trace are read from the bucket, counted, and capped.

mod bucket_support;
mod common;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use bucket_support::{Bucket, bopts, local_part_dirs};
use common::*;
use nwdb_core::{Error, TraceId, col};
use nwdb_engine::{Engine, ScanLimits, Snapshot, WholeLimits, WholeStats};

const MINUTE: i64 = 60_000_000_000;

fn limits() -> WholeLimits {
    WholeLimits {
        scan: ScanLimits {
            stop: Arc::new(AtomicBool::new(false)),
            state_bytes: 1 << 26,
        },
        max_spans: u64::MAX,
        max_split_reads: u64::MAX,
        max_evicted_reads: u64::MAX,
        max_trace_spans: u32::MAX,
    }
}

/// The span ids of each trace handed out, sorted.
fn walk(
    snap: &Snapshot,
    from: i64,
    to: i64,
    l: &WholeLimits,
) -> Result<(BTreeMap<u128, Vec<u64>>, WholeStats), Error> {
    let mut out = BTreeMap::new();
    let stats = snap
        .clone()
        .whole_traces(from, to, &[col::TRACE_ID, col::SPAN_ID], l, |t| {
            let id = u128::from_be_bytes(t.trace_id.0);
            let mut spans: Vec<u64> = t
                .rows
                .iter()
                .map(|&(b, r)| {
                    let ids = from_batches_ids(&t.batches[b as usize]);
                    ids[r as usize]
                })
                .collect();
            spans.sort_unstable();
            assert!(out.insert(id, spans).is_none(), "trace {id} twice");
            Ok(())
        })?;
    Ok((out, stats))
}

fn from_batches_ids(b: &arrow_array::RecordBatch) -> Vec<u64> {
    use arrow_array::Array;
    let ids: &arrow_array::FixedSizeBinaryArray = b
        .column_by_name(col::SPAN_ID)
        .unwrap()
        .as_any()
        .downcast_ref()
        .unwrap();
    (0..ids.len())
        .map(|i| u64::from_be_bytes(ids.value(i).try_into().unwrap()))
        .collect()
}

fn open_in(dir: &Path, b: &Bucket, local_bytes: u64) -> Engine {
    let mut o = bopts(dir, b);
    o.store.as_mut().unwrap().local_bytes = local_bytes;
    open(o)
}

fn span_ids_of(snap: &Snapshot, t: u128) -> Vec<u64> {
    let mut v: Vec<u64> = from_batches(&snap.get_trace(TraceId(t.to_be_bytes())).unwrap().unwrap())
        .into_iter()
        .map(|s| s.span)
        .collect();
    v.sort_unstable();
    v
}

#[test]
fn evicted_holder_is_read_and_counted() {
    let b = Bucket::memory();
    let d = tempfile::tempdir().unwrap();
    let e = open_in(d.path(), &b, 0);
    ingest(
        &e,
        &[TSpan::new(1, 1, 100).root(), TSpan::new(2, 1, 120).root()],
    )
    .unwrap();
    e.flush().unwrap();
    ingest(&e, &[TSpan::new(1, 2, 130), TSpan::new(3, 1, 140).root()]).unwrap();
    e.flush().unwrap();
    // A late span of trace 2 stays in the buffer.
    ingest(&e, &[TSpan::new(2, 2, 150)]).unwrap();
    e.run_maintenance().unwrap();
    assert!(
        local_part_dirs(d.path()).is_empty(),
        "the parts are off the disk"
    );

    let snap = e.snapshot();
    let before = e.request_counts().unwrap();
    let (got, st) = walk(&snap, 0, 1_000, &limits()).unwrap();
    let after = e.request_counts().unwrap();
    assert!(
        after.reads() > before.reads(),
        "nothing was read from the bucket"
    );
    assert_eq!(got.keys().copied().collect::<Vec<_>>(), [1, 2, 3]);
    for (t, spans) in &got {
        assert_eq!(spans, &span_ids_of(&snap, *t), "trace {t}");
    }
    assert_eq!(got[&1], [1, 2]);
    assert_eq!(got[&2], [1, 2]);
    // Trace 1 is read from its second part; trace 2 from its only part, for
    // the buffered trace.
    assert_eq!(
        (st.traces, st.split_traces, st.split_reads, st.evicted_reads),
        (3, 2, 2, 2),
        "{st:?}"
    );
    e.shutdown().unwrap();

    // The same data with the parts on the disk: the same reads, none evicted.
    let b2 = Bucket::memory();
    let d2 = tempfile::tempdir().unwrap();
    let e = open_in(d2.path(), &b2, u64::MAX);
    ingest(
        &e,
        &[TSpan::new(1, 1, 100).root(), TSpan::new(2, 1, 120).root()],
    )
    .unwrap();
    e.flush().unwrap();
    ingest(&e, &[TSpan::new(1, 2, 130), TSpan::new(3, 1, 140).root()]).unwrap();
    e.flush().unwrap();
    ingest(&e, &[TSpan::new(2, 2, 150)]).unwrap();
    e.run_maintenance().unwrap();
    assert!(!local_part_dirs(d2.path()).is_empty());
    let (local, st) = walk(&e.snapshot(), 0, 1_000, &limits()).unwrap();
    assert_eq!(local, got);
    assert_eq!((st.split_reads, st.evicted_reads), (2, 0), "{st:?}");
    e.shutdown().unwrap();
}

/// Six minutes, each with one trace whose two halves are in two parts.
fn split_engine(dir: &Path, b: &Bucket, local_bytes: u64) -> Engine {
    let e = open_in(dir, b, local_bytes);
    let heads: Vec<TSpan> = (0..6i64)
        .map(|k| TSpan::new(k as u128 + 1, 1, k * MINUTE + 100).root())
        .collect();
    ingest(&e, &heads).unwrap();
    e.flush().unwrap();
    let tails: Vec<TSpan> = (0..6i64)
        .map(|k| TSpan::new(k as u128 + 1, 2, k * MINUTE + 110))
        .collect();
    ingest(&e, &tails).unwrap();
    e.flush().unwrap();
    e.run_maintenance().unwrap();
    e
}

#[test]
fn evicted_read_cap_applies() {
    let b = Bucket::memory();
    let d = tempfile::tempdir().unwrap();
    let e = split_engine(d.path(), &b, 0);
    assert!(local_part_dirs(d.path()).is_empty());
    let snap = e.snapshot();
    let (all, st) = walk(&snap, 0, 6 * MINUTE, &limits()).unwrap();
    assert_eq!(
        (all.len(), st.split_reads, st.evicted_reads),
        (6, 6, 6),
        "{st:?}"
    );

    // Two evicted reads fit the newest two minutes, not three.
    let mut l = limits();
    l.max_evicted_reads = 2;
    let (got, st) = walk(&snap, 0, 6 * MINUTE, &l).unwrap();
    assert_eq!(st.covered_from_ns, 4 * MINUTE, "{st:?}");
    assert_eq!(got.keys().copied().collect::<Vec<_>>(), [5, 6]);
    assert_eq!((st.split_reads, st.evicted_reads), (2, 2));
    // The cap on all split reads does not bind below it.
    l.max_split_reads = 100;
    assert_eq!(
        walk(&snap, 0, 6 * MINUTE, &l).unwrap().1.covered_from_ns,
        4 * MINUTE
    );
    // None at all: the newest minute alone does not fit.
    l.max_evicted_reads = 0;
    assert!(matches!(
        walk(&snap, 0, 6 * MINUTE, &l),
        Err(Error::InvalidArgument(_))
    ));
    e.shutdown().unwrap();

    // With the parts on the disk the same cap does not bind.
    let b2 = Bucket::memory();
    let d2 = tempfile::tempdir().unwrap();
    let e = split_engine(d2.path(), &b2, u64::MAX);
    let mut l = limits();
    l.max_evicted_reads = 0;
    let (got, st) = walk(&e.snapshot(), 0, 6 * MINUTE, &l).unwrap();
    assert_eq!((got.len(), st.covered_from_ns, st.evicted_reads), (6, 0, 0));
    e.shutdown().unwrap();
}

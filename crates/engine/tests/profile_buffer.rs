//! Profile samples in the engine: ingest, the buffer, the flush that writes
//! profile parts, a failed flush, and start-up from parts and from the log.

mod common;
mod profile_support;
mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use common::*;
use nwdb_core::{Error, PartKind};
use nwdb_engine::{Engine, Stage};
use profile_support::*;
use support::{disk_state, tree};

/// Samples in three windows, out of time order.
fn spread() -> Vec<Sample> {
    [2 * PW, 0, PW]
        .into_iter()
        .flat_map(|from| samples(from + 10, 7))
        .collect()
}

#[test]
fn a_sample_is_visible_in_the_buffer_once_acknowledged() {
    let dir = tempfile::tempdir().unwrap();
    let e = open_profiles(opts(dir.path()));
    let rows = samples(1, 5);
    let before = e.snapshot();
    ingest_profiles(&e, &rows).unwrap();
    assert_eq!(buffered(&e.snapshot()), rows);
    let s = e.stats();
    assert_eq!((s.profiles_buffered, s.profile_parts), (5, 0));
    assert_eq!((s.metrics_buffered, s.logs_buffered), (0, 0));
    assert!(s.buffered_bytes > 0);
    assert!(buffered(&before).is_empty());
    e.shutdown().unwrap();
}

/// A buffer that holds only profile samples is flushed by age.
#[test]
fn profile_samples_alone_are_flushed_by_age() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.flush_interval = Duration::from_millis(20);
    let e = open_profiles(o);
    ingest_profiles(&e, &samples(1, 2)).unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while e.stats().profile_parts == 0 {
        assert!(Instant::now() < deadline, "no flush");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(e.stats().profiles_buffered, 0);
    e.shutdown().unwrap();
}

#[test]
fn a_flush_writes_one_profile_part_per_window_with_the_same_samples() {
    let dir = tempfile::tempdir().unwrap();
    let e = open_profiles(opts(dir.path()));
    let rows = spread();
    for chunk in rows.chunks(4) {
        ingest_profiles(&e, chunk).unwrap();
    }
    // The buffer alone makes a flush write.
    e.flush().unwrap();
    let s = e.stats();
    assert_eq!((s.profiles_buffered, s.profile_parts), (0, 3));
    assert_eq!(s.profile_samples, rows.len() as u64);
    assert!(s.profile_bytes > 0);
    assert_eq!(s.buffered_bytes, 0);
    assert_eq!(s.flushed_lsn, s.acked_lsn);
    let mut got = parts(&e.snapshot());
    got.sort();
    for (i, (window, samples)) in got.iter().enumerate() {
        assert_eq!(*window, i as i64 * PW);
        assert!(samples.iter().all(|x| x.time_ns / PW == i as i64));
    }
    assert_eq!(everywhere(&e), sorted(&rows));
    e.shutdown().unwrap();
}

#[test]
fn stop_and_start_keeps_samples_in_parts_and_in_the_log_exactly_once() {
    let dir = tempfile::tempdir().unwrap();
    let e = open_profiles(opts(dir.path()));
    let first = spread();
    ingest_profiles(&e, &first).unwrap();
    e.flush().unwrap();
    let second = samples(100, 6);
    ingest_profiles(&e, &second).unwrap();
    let want = sorted(&[first, second.clone()].concat());
    // Dropped, not shut down: the second record is only in the log.
    drop(e);
    let e = open_profiles(opts(dir.path()));
    assert_eq!(buffered(&e.snapshot()), second);
    assert_eq!(e.stats().profile_parts, 3);
    assert_eq!(everywhere(&e), want);
    e.shutdown().unwrap();
    let e = open_profiles(opts(dir.path()));
    assert_eq!(e.stats().profiles_buffered, 0);
    assert_eq!(e.stats().profile_parts, 4);
    assert_eq!(everywhere(&e), want);
    e.shutdown().unwrap();
}

#[test]
fn a_failed_flush_puts_the_frozen_samples_back_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let fail = Arc::new(AtomicBool::new(true));
    let mut o = opts(dir.path());
    let f = fail.clone();
    o.stage_hook = Some(Arc::new(move |stage| {
        if stage == Stage::AllPartsWritten && f.load(Ordering::SeqCst) {
            return Err(Error::other("injected"));
        }
        Ok(())
    }));
    let e = open_profiles(o);
    let first = spread();
    ingest_profiles(&e, &first).unwrap();
    assert!(e.flush().is_err());
    let second = samples(100, 3);
    ingest_profiles(&e, &second).unwrap();
    let all = [first, second].concat();
    assert_eq!(buffered(&e.snapshot()), all);
    assert_eq!(e.stats().profile_parts, 0);
    assert!(disk_state(dir.path()).1.is_empty());
    fail.store(false, Ordering::SeqCst);
    e.flush().unwrap();
    assert_eq!(everywhere(&e), sorted(&all));
    assert_eq!(e.stats().profiles_buffered, 0);
    e.shutdown().unwrap();
}

#[test]
fn signals_flushed_together_appear_in_one_manifest_version_each_in_its_table() {
    let dir = tempfile::tempdir().unwrap();
    let e = open_profiles(opts(dir.path()));
    let empty = disk_state(dir.path()).0.version;
    ingest_points(&e, &[TPoint::new("m", 1, 2)], 0).unwrap();
    ingest_profiles(&e, &samples(1, 3)).unwrap();
    let s = e.stats();
    assert_eq!((s.metrics_buffered, s.profiles_buffered), (1, 3));
    assert_eq!(e.snapshot().buffered_metric_batches().len(), 1);
    assert_eq!(e.snapshot().buffered_profile_batches().len(), 1);
    ingest(&e, &one(1)).unwrap();
    ingest_logs(&e, &[TLog::new(1)], 0).unwrap();
    e.flush().unwrap();
    let state = disk_state(dir.path()).0;
    assert_eq!(state.version, empty + 1);
    let mut kinds: Vec<PartKind> = state.parts.iter().map(|p| p.kind).collect();
    kinds.sort();
    use PartKind::*;
    assert_eq!(kinds, [Spans, Logs, Metrics, Profiles]);
    let s = e.stats();
    assert_eq!((s.metric_points, s.profile_samples), (1, 3));
    assert_eq!(everywhere(&e), sorted(&samples(1, 3)));
    e.shutdown().unwrap();
}

/// Nothing but profile samples in the buffer: its size flushes it.
#[test]
fn profile_samples_alone_are_flushed_by_size() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.buffer_bytes = 1;
    let e = open_profiles(o);
    ingest_profiles(&e, &samples(1, 2)).unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while e.stats().profile_parts == 0 {
        assert!(Instant::now() < deadline, "no flush");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(everywhere(&e), sorted(&samples(1, 2)));
    e.shutdown().unwrap();
}

/// A log with profile records (tag 4, as a server writes them) does not open
/// without a decoder for the tag, and is left as it is. With one, a replay
/// that has to flush several times brings every sample back once.
#[test]
fn a_log_of_profile_records_needs_their_decoder_and_replays_each_sample_once() {
    const TAG_4: u8 = 4;
    let dir = tempfile::tempdir().unwrap();
    let decoder =
        || -> (u8, Arc<dyn nwdb_core::RecordDecoder>) { (TAG_4, Arc::new(ProfileTestDecoder)) };
    let e = Engine::open(opts(dir.path()), vec![decoder()]).unwrap();
    let mut want = Vec::new();
    for k in 0..6 {
        let rows = samples(k * 100 + 1, 3);
        let (tx, rx) = std::sync::mpsc::channel();
        e.ingest(
            TAG_4,
            encode_samples(&rows),
            to_profile_batches(&rows),
            move |r| tx.send(r).unwrap(),
        )
        .unwrap();
        rx.recv_timeout(Duration::from_secs(30)).unwrap().unwrap();
        want.extend(rows);
    }
    // Dropped, not shut down: everything is only in the log.
    drop(e);
    let before = tree(dir.path());
    let refused = Engine::open(opts(dir.path()), Vec::new()).err();
    assert!(matches!(refused, Some(Error::Corrupt(_))), "{refused:?}");
    assert_eq!(tree(dir.path()), before);

    let mut o = opts(dir.path());
    o.buffer_bytes = 1;
    let e = Engine::open(o, vec![decoder()]).unwrap();
    assert!(e.stats().profile_parts > 1, "{:?}", e.stats());
    assert_eq!(everywhere(&e), sorted(&want));
    e.shutdown().unwrap();
}

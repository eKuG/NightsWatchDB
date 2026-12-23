//! Retention and merges of profile parts.

mod common;
mod profile_support;
mod support;

use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::*;
use nwdb_core::{Error, PartKind};
use nwdb_engine::{Engine, EngineOptions, Stage};
use profile_support::*;
use support::disk_state;

#[test]
fn a_merge_keeps_every_sample_and_its_stack() {
    let dir = tempfile::tempdir().unwrap();
    let e = open_profiles(compact_opts(dir.path()));
    let mut all = Vec::new();
    // The same samples twice as well: nothing is de-duplicated.
    for rows in [
        samples(1, 9),
        samples(1, 9),
        samples(5, 4),
        samples(PW + 1, 2),
    ] {
        ingest_profiles(&e, &rows).unwrap();
        e.flush().unwrap();
        all.extend(rows);
    }
    assert_eq!(e.stats().profile_parts, 4);
    assert_eq!(e.stats().windows_with_many_parts, 1);
    compact_fully(&e);
    let s = e.stats();
    assert_eq!((s.profile_parts, s.profile_samples), (2, all.len() as u64));
    assert_eq!((s.merges_done, s.parts_merged_away), (1, 3));
    assert_eq!(everywhere(&e), sorted(&all));
    e.shutdown().unwrap();
    let e = open_profiles(compact_opts(dir.path()));
    assert_eq!(e.stats().profile_parts, 2);
    assert_eq!(everywhere(&e), sorted(&all));
    e.shutdown().unwrap();
}

/// Options that keep a window for one more window on the clock `now`.
fn retention_opts(dir: &std::path::Path, now: &Arc<AtomicI64>) -> EngineOptions {
    let mut o = opts(dir);
    o.retention = Some(Duration::from_nanos(PW as u64));
    o.maintenance_interval = Duration::from_secs(3600);
    let now = now.clone();
    o.clock = Some(Arc::new(move || now.load(Ordering::SeqCst)));
    o
}

#[test]
fn retention_removes_expired_profile_parts_and_only_those() {
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(0));
    let e = open_profiles(retention_opts(dir.path(), &now));
    let (old, new) = (samples(10, 3), samples(5 * PW + 10, 3));
    ingest_profiles(&e, &[old.clone(), new.clone()].concat()).unwrap();
    e.flush().unwrap();
    e.run_maintenance().unwrap();
    assert_eq!(e.stats().profile_parts, 2);
    // The first window ends at PW; it is kept for one more window.
    now.store(2 * PW, Ordering::SeqCst);
    e.run_maintenance().unwrap();
    let s = e.stats();
    assert_eq!((s.profile_parts, s.retention_parts_removed), (1, 1));
    assert_eq!(everywhere(&e), sorted(&new));
    let state = disk_state(dir.path()).0;
    let kept: Vec<(PartKind, i64)> = state
        .parts
        .iter()
        .map(|p| (p.kind, p.window_start_ns))
        .collect();
    assert_eq!(kept, [(PartKind::Profiles, 5 * PW)]);
    assert!(disk_state(dir.path()).1.is_empty());
    e.shutdown().unwrap();
}

/// A flush that publishes a profile part into an expired window while
/// retention prepares its replacement: the replacement removes it too.
#[test]
fn a_profile_part_published_into_an_expired_window_during_retention_is_swept() {
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(0));
    let slot: Arc<Mutex<Option<Engine>>> = Arc::default();
    let armed = Arc::new(AtomicBool::new(false));
    let mut o = retention_opts(dir.path(), &now);
    o.stage_hook = Some({
        let (slot, armed) = (slot.clone(), armed.clone());
        Arc::new(move |s| {
            if s == Stage::ReplaceMapBuilt && armed.swap(false, Ordering::SeqCst) {
                let e = slot.lock().unwrap().clone().unwrap();
                ingest_profiles(&e, &samples(20, 2)).unwrap();
                e.flush().unwrap();
            }
            Ok(())
        })
    });
    let e = open_profiles(o);
    *slot.lock().unwrap() = Some(e.clone());
    ingest_profiles(&e, &[samples(10, 1), samples(5 * PW, 1)].concat()).unwrap();
    e.flush().unwrap();
    armed.store(true, Ordering::SeqCst);
    now.store(2 * PW, Ordering::SeqCst);
    // The maintenance thread may run the pass first; either way it is over
    // when this returns.
    let _ = e.run_maintenance();
    assert!(!armed.load(Ordering::SeqCst), "the hook did not run");
    let s = e.stats();
    assert_eq!(
        (s.profile_parts, s.retention_parts_removed),
        (1, 2),
        "{s:?}"
    );
    assert_eq!(everywhere(&e), samples(5 * PW, 1));
    assert!(disk_state(dir.path()).1.is_empty());
    e.shutdown().unwrap();
    slot.lock().unwrap().take();
}

/// A sample whose profile started four weeks before it belongs to the window
/// of its `time_ns`: retention of one day keeps it there, a merge keeps it,
/// and the part says when the profile started.
#[test]
fn a_profile_that_started_weeks_before_its_sample_is_kept_by_the_sample_time() {
    let dir = tempfile::tempdir().unwrap();
    let day = 24 * 3_600_000_000_000i64;
    let window = 1_000 * PW;
    let now = Arc::new(AtomicI64::new(window + PW));
    let mut o = compact_opts(dir.path());
    o.retention = Some(Duration::from_nanos(day as u64));
    o.maintenance_interval = Duration::from_secs(3600);
    let clock = now.clone();
    o.clock = Some(Arc::new(move || clock.load(Ordering::SeqCst)));
    o.compaction.enabled = false;
    let e = open_profiles(o.clone());
    let mut old = sample("api", window + 5, 1, &["main"]);
    old.start_ns = old.time_ns - 28 * day;
    ingest_profiles(&e, std::slice::from_ref(&old)).unwrap();
    e.flush().unwrap();
    e.run_maintenance().unwrap();
    assert_eq!(parts(&e.snapshot()), [(window, vec![old.clone()])]);
    e.shutdown().unwrap();

    o.compaction.enabled = true;
    let e = open_profiles(o);
    let new = sample("api", window + 9, 2, &["main"]);
    ingest_profiles(&e, std::slice::from_ref(&new)).unwrap();
    e.flush().unwrap();
    compact_fully(&e);
    assert_eq!(e.stats().retention_parts_removed, 0);
    assert_eq!(parts(&e.snapshot()), [(window, vec![old.clone(), new])]);
    let snapshot = e.snapshot();
    let metas: Vec<_> = snapshot.profile_parts().map(|p| p.0.min_start_ns).collect();
    assert_eq!(metas, [old.start_ns]);
    e.shutdown().unwrap();
}

/// A merge that fails once its output is written leaves its inputs as they
/// were and the output nowhere, and is tried again after the back-off only.
#[test]
fn a_failed_merge_of_profile_parts_keeps_the_inputs_and_backs_off() {
    const BACKOFF: Duration = Duration::from_secs(3);
    let dir = tempfile::tempdir().unwrap();
    let fail = Arc::new(AtomicBool::new(true));
    let tries = Arc::new(AtomicI64::new(0));
    let mut o = compact_opts(dir.path());
    o.compaction.retry_backoff = BACKOFF;
    let (f, t) = (fail.clone(), tries.clone());
    o.stage_hook = Some(Arc::new(move |s| {
        if s == Stage::MergeStarting {
            t.fetch_add(1, Ordering::SeqCst);
        }
        if s == Stage::MergeWritten && f.swap(false, Ordering::SeqCst) {
            return Err(Error::other("injected"));
        }
        Ok(())
    }));
    let e = open_profiles(o);
    for rows in [samples(1, 4), samples(10, 4)] {
        ingest_profiles(&e, &rows).unwrap();
        e.flush().unwrap();
    }
    let all = sorted(&[samples(1, 4), samples(10, 4)].concat());
    let dirs = || {
        let mut v: Vec<_> = std::fs::read_dir(dir.path().join("parts"))
            .unwrap()
            .map(|d| d.unwrap().file_name())
            .collect();
        v.sort();
        v
    };
    let before = dirs();
    assert!(e.run_maintenance().is_err());
    assert_eq!(dirs(), before);
    assert_eq!(e.stats().profile_parts, 2);
    assert_eq!(everywhere(&e), all);
    e.run_maintenance().unwrap();
    assert_eq!(tries.load(Ordering::SeqCst), 1, "tried within the back-off");
    std::thread::sleep(BACKOFF);
    e.run_maintenance().unwrap();
    assert_eq!(tries.load(Ordering::SeqCst), 2);
    assert_eq!((e.stats().profile_parts, e.stats().merges_done), (1, 1));
    assert_eq!(everywhere(&e), all);
    e.shutdown().unwrap();
}

//! The write path in bucket mode: parts are uploaded before the manifest
//! names them, failures clean up after themselves, a second writer fences the
//! first, and what the bucket holds matches what the manifest names.

mod bucket_support;
mod common;
mod support;

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use bucket_support::{Bucket, bopts, local_part_dirs, traces};
use common::*;
use nwdb_core::{Error, part_dir_name};
use nwdb_engine::{Engine, Stage, StageHook};
use nwdb_store::testing::{Call, Fault};
use nwdb_testkit::wait_for;
use support::{copy_dir, tree};

fn open_err(o: nwdb_engine::EngineOptions) -> Error {
    match Engine::open(o, decoders()) {
        Ok(_) => panic!("the start was not refused"),
        Err(e) => e,
    }
}

/// Merging on, with two parts enough to merge.
fn merging(mut o: nwdb_engine::EngineOptions) -> nwdb_engine::EngineOptions {
    o.compaction = nwdb_engine::CompactionOptions {
        enabled: true,
        min_parts: 2,
        quiet: Duration::ZERO,
        retry_backoff: Duration::ZERO,
        background: false,
        ..nwdb_engine::CompactionOptions::default()
    };
    o
}

#[test]
fn every_file_is_in_the_bucket_before_the_manifest_names_the_part() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let seen: Arc<Mutex<Vec<(usize, usize)>>> = Arc::default();
    let mut o = bopts(dir.path(), &b);
    let hook: StageHook = {
        let (raw, seen) = (b.raw.clone(), seen.clone());
        Arc::new(move |s| {
            if s == Stage::Uploaded {
                let objects = raw.list("parts/").unwrap().len();
                let versions = raw.list("manifest/").unwrap().len();
                seen.lock().unwrap().push((objects, versions));
            }
            Ok(())
        })
    };
    o.stage_hook = Some(hook);
    let e = open(o);
    ingest(&e, &one(1)).unwrap();
    e.flush().unwrap();
    // At the stage the files are there and only the claim is committed.
    let seen = seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 1);
    assert!(seen[0].0 > 0, "no object was uploaded at the stage");
    assert_eq!(
        seen[0].1, 1,
        "the part was committed before it was uploaded"
    );
    e.shutdown().unwrap();
    b.assert_parts_are_exactly_the_manifest("after the flush");
}

#[test]
fn a_part_of_every_kind_is_uploaded_with_every_file_at_its_size() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let e = open(bopts(dir.path(), &b));
    let s = TSpan::new(1, 1, 100).root();
    ingest(&e, std::slice::from_ref(&s)).unwrap();
    let rows = [TLog::new(100)];
    let (tx, rx) = mpsc::channel();
    e.ingest(
        LOG_TAG,
        encode_logs(&rows, 1),
        to_log_batches(&rows, 1),
        move |r| tx.send(r).unwrap(),
    )
    .unwrap();
    rx.recv().unwrap().unwrap();
    let points = [TMetric::gauge("m", "a", metric_time(1), 1)];
    let (tx, rx) = mpsc::channel();
    e.ingest(
        METRIC_FULL_TAG,
        encode_metrics(&points, 1),
        to_full_metric_batches(&points, 1),
        move |r| tx.send(r).unwrap(),
    )
    .unwrap();
    rx.recv().unwrap().unwrap();
    let (tx, rx) = mpsc::channel();
    e.annotate(
        vec![nwdb_engine::Annotation {
            trace_id: s.trace_id(),
            span_id: None,
            name: "q".into(),
            source: "c".into(),
            time_ns: 1,
            value: Some(1.0),
            label: None,
            comment: None,
            delete: false,
            arrival: 0,
        }],
        move |r| tx.send(r).unwrap(),
    )
    .unwrap();
    rx.recv().unwrap().unwrap();
    e.flush().unwrap();
    // The annotation sits in a part of its own once the trace is in a part.
    let kinds: BTreeSet<String> = b
        .manifest()
        .parts
        .iter()
        .map(|p| format!("{:?}", p.kind))
        .collect();
    assert_eq!(kinds.len(), 4, "{kinds:?}");
    b.assert_parts_are_exactly_the_manifest("one part of each kind");
    // The bucket holds exactly the files of the local directories.
    for p in &b.manifest().parts {
        let local: BTreeSet<String> =
            std::fs::read_dir(dir.path().join("parts").join(part_dir_name(p.part_id)))
                .unwrap()
                .map(|f| f.unwrap().file_name().to_string_lossy().into_owned())
                .collect();
        assert_eq!(local, p.files.keys().cloned().collect::<BTreeSet<_>>());
    }
    e.shutdown().unwrap();
}

#[test]
fn a_failed_upload_is_cleaned_up_and_the_flush_is_retried() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let e = open(bopts(dir.path(), &b));
    ingest(&e, &one(1)).unwrap();
    b.faulty.fail_next(Call::PutFile, Fault::Before);
    let err = e.flush().unwrap_err();
    assert!(!matches!(err, Error::Fatal(_)), "{err}");
    assert!(!e.stats().fatal);
    // Nothing of the failed attempt is left, in the bucket or on the disk.
    assert!(b.part_objects().is_empty(), "{:?}", b.part_objects());
    assert!(b.faulty.calls(Call::Delete) >= 1);
    assert!(local_part_dirs(dir.path()).is_empty());
    assert_eq!(b.versions(), vec![1]);

    e.flush().unwrap();
    b.assert_parts_are_exactly_the_manifest("after the retry");
    assert_eq!(b.manifest().parts.len(), 1);
    assert_eq!(traces(&e), [1u128].into_iter().collect());
    assert_eq!(local_part_dirs(dir.path()).len(), 1);
    e.shutdown().unwrap();
}

#[test]
fn a_hook_that_fails_after_the_upload_deletes_the_upload() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let fail = Arc::new(AtomicBool::new(true));
    let mut o = bopts(dir.path(), &b);
    o.stage_hook = Some({
        let fail = fail.clone();
        Arc::new(move |s| {
            if s == Stage::Uploaded && fail.swap(false, Ordering::SeqCst) {
                return Err(Error::other("stopped at Uploaded"));
            }
            Ok(())
        })
    });
    let e = open(o);
    ingest(&e, &one(1)).unwrap();
    assert!(e.flush().is_err());
    assert!(b.part_objects().is_empty());
    assert_eq!(b.versions(), vec![1]);
    e.flush().unwrap();
    b.assert_parts_are_exactly_the_manifest("after the retry");
    e.shutdown().unwrap();
}

#[test]
fn a_merge_whose_upload_fails_deletes_its_output_and_is_tried_again() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let e = open(merging(bopts(dir.path(), &b)));
    for t in 1..=2 {
        ingest(&e, &one(t)).unwrap();
        e.flush().unwrap();
    }
    let inputs: BTreeSet<u64> = b.manifest().parts.iter().map(|p| p.part_id).collect();
    b.faulty.fail_next(Call::PutFile, Fault::Before);
    assert!(e.run_maintenance().is_err());
    assert_eq!(b.part_ids(), inputs, "the failed merge left objects");
    assert_eq!(local_part_dirs(dir.path()).len(), 2);
    assert!(!e.stats().fatal);

    e.run_maintenance().unwrap();
    assert_eq!(e.stats().merges_done, 1);
    let named: BTreeSet<u64> = b.manifest().parts.iter().map(|p| p.part_id).collect();
    assert_eq!(named.len(), 1);
    assert!(b.part_ids().is_superset(&named));
    b.assert_named_parts_present("after the merge");
    assert_eq!(traces(&e), [1u128, 2].into_iter().collect());
    e.shutdown().unwrap();
}

#[test]
fn a_commit_whose_answer_was_lost_is_resolved_by_reading_it_back() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let e = open(bopts(dir.path(), &b));
    ingest(&e, &one(1)).unwrap();
    // The claim was put number 1; the flush's commit is number 2.
    b.faulty.fail_nth(Call::PutIfAbsent, 2, Fault::After);
    e.flush().unwrap();
    assert_eq!(b.versions(), vec![1, 2], "exactly one version was written");
    assert_eq!(b.manifest().parts.len(), 1);
    assert_eq!(b.manifest().wal_flushed_lsn, 1);
    b.assert_parts_are_exactly_the_manifest("after the lost answer");
    assert!(!e.stats().fatal);
    e.shutdown().unwrap();
}

#[test]
fn a_failed_delete_in_the_start_up_sweep_does_not_stop_the_start() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let e = open(bopts(dir.path(), &b));
    ingest(&e, &one(1)).unwrap();
    e.flush().unwrap();
    e.shutdown().unwrap();
    // An object of a part no manifest names, below the next claim: what a
    // crash between an upload and its commit leaves.
    let stray = "parts/00000000000000000001/stray";
    b.put(stray, b"x");
    let named: BTreeSet<u64> = b.manifest().parts.iter().map(|p| p.part_id).collect();
    assert!(b.part_ids().len() > named.len());

    b.faulty.fail_next(Call::Delete, Fault::Before);
    let e = open(bopts(dir.path(), &b));
    assert!(
        b.raw.get(stray).unwrap().is_some(),
        "the failed delete deleted"
    );
    assert_eq!(traces(&e), [1u128].into_iter().collect());
    e.shutdown().unwrap();

    // The next start finishes the job.
    open(bopts(dir.path(), &b)).shutdown().unwrap();
    b.assert_parts_are_exactly_the_manifest("after the second start");
}

/// A database with one flushed part, shut down.
fn one_part(dir: &std::path::Path, b: &Bucket) -> (u64, String, u64) {
    let e = open(bopts(dir, b));
    ingest(&e, &one(1)).unwrap();
    e.shutdown().unwrap();
    let m = b.manifest();
    let p = &m.parts[0];
    let (name, size) = p.files.iter().next().unwrap();
    (p.part_id, name.clone(), *size)
}

#[test]
fn a_named_part_that_is_missing_or_changed_in_the_bucket_refuses_the_start() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let (id, name, size) = one_part(dir.path(), &b);
    let key = format!("parts/{}/{name}", part_dir_name(id));
    let original = b.raw.get(&key).unwrap().unwrap();
    let versions = b.versions();
    let local = tree(dir.path());

    b.raw.delete(std::slice::from_ref(&key)).unwrap();
    let err = open_err(bopts(dir.path(), &b));
    assert!(
        matches!(&err, Error::Corrupt(m) if m.contains(&key) && m.contains("missing")),
        "{err}"
    );
    assert_eq!(b.versions(), versions, "a refused start wrote a version");
    assert_eq!(tree(dir.path()), local);

    b.put(&key, &vec![0u8; size as usize + 3]);
    let err = open_err(bopts(dir.path(), &b));
    assert!(
        matches!(&err, Error::Corrupt(m) if m.contains(&key) && m.contains(&format!("{}", size + 3))),
        "{err}"
    );
    assert_eq!(b.versions(), versions);

    b.put(&key, &original);
    let e = open(bopts(dir.path(), &b));
    assert_eq!(traces(&e), [1u128].into_iter().collect());
    e.shutdown().unwrap();
}

#[test]
fn a_named_part_without_its_local_directory_is_read_from_the_bucket() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let (id, ..) = one_part(dir.path(), &b);
    std::fs::remove_dir_all(dir.path().join("parts").join(part_dir_name(id))).unwrap();
    let e = open(bopts(dir.path(), &b));
    assert_eq!(traces(&e), [1u128].into_iter().collect());
    assert!(
        !dir.path().join("parts").join(part_dir_name(id)).exists(),
        "the part was copied back to the disk"
    );
    e.shutdown().unwrap();
    b.assert_parts_are_exactly_the_manifest("after the start");
}

/// Two engines on one bucket, the second on a copy of the first's directory.
#[test]
fn a_second_writer_fences_the_first_which_stops_and_deletes_nothing() {
    let b = Bucket::memory();
    let d1 = tempfile::tempdir().unwrap();
    let mut o = bopts(d1.path(), &b);
    o.flush_interval = Duration::from_millis(150);
    let e1 = open(o);
    ingest(&e1, &one(1)).unwrap();
    wait_for("the first flush", Duration::from_secs(30), || {
        e1.stats().flushes >= 1
    });
    let d2 = tempfile::tempdir().unwrap();
    copy_dir(d1.path(), d2.path());

    let e2 = open(bopts(d2.path(), &b));
    let versions = b.versions();

    // The first engine acknowledges a record, and its flush is fenced.
    ingest(&e1, &one(2)).unwrap();
    wait_for("the fatal state", Duration::from_secs(30), || {
        e1.stats().fatal
    });
    assert_eq!(b.versions(), versions, "the fenced writer wrote a version");
    // The buffer is intact and the upload of the failed flush is left alone.
    assert!(traces(&e1).contains(&2));
    let named: BTreeSet<u64> = b.manifest().parts.iter().map(|p| p.part_id).collect();
    assert!(
        b.part_ids().len() > named.len(),
        "the failed upload was cleaned up"
    );

    // Nothing retries it: no more commits, uploads or deletes.
    let counts = |b: &Bucket| {
        (
            b.faulty.calls(Call::PutIfAbsent),
            b.faulty.calls(Call::PutFile),
            b.faulty.calls(Call::Delete),
        )
    };
    let before = counts(&b);
    std::thread::sleep(Duration::from_millis(1500));
    assert!(matches!(e1.flush(), Err(Error::Fatal(_))));
    assert!(e1.run_maintenance().is_err());
    assert_eq!(counts(&b), before);
    assert_eq!(b.versions(), versions);

    // The second engine goes on and what it names is never deleted.
    ingest(&e2, &one(3)).unwrap();
    e2.flush().unwrap();
    assert!(e1.shutdown().is_err());
    b.assert_named_parts_present("after the first stopped");
    e2.shutdown().unwrap();
    b.assert_named_parts_present("after both stopped");
    let e = open(bopts(d2.path(), &b));
    assert_eq!(traces(&e), [1u128, 3].into_iter().collect());
    e.shutdown().unwrap();
    b.assert_named_parts_present("after a restart");
}

#[test]
fn a_merge_of_a_fenced_writer_is_fatal_and_not_retried() {
    let b = Bucket::memory();
    let d1 = tempfile::tempdir().unwrap();
    let e1 = open(merging(bopts(d1.path(), &b)));
    for t in 1..=2 {
        ingest(&e1, &one(t)).unwrap();
        e1.flush().unwrap();
    }
    let d2 = tempfile::tempdir().unwrap();
    copy_dir(d1.path(), d2.path());
    let e2 = open(bopts(d2.path(), &b));
    let versions = b.versions();
    let puts = b.faulty.calls(Call::PutIfAbsent);
    let deletes = b.faulty.calls(Call::Delete);

    assert!(e1.run_maintenance().is_err());
    assert!(e1.stats().fatal);
    assert_eq!(b.faulty.calls(Call::PutIfAbsent), puts + 1);
    assert!(e1.run_maintenance().is_err());
    assert_eq!(b.faulty.calls(Call::PutIfAbsent), puts + 1, "retried");
    assert_eq!(
        b.faulty.calls(Call::Delete),
        deletes,
        "a fatal merge cleaned up"
    );
    assert_eq!(b.versions(), versions);
    // What the second writer's manifest names is all still there.
    b.assert_named_parts_present("after the fenced merge");
    let _ = e1.shutdown();
    e2.shutdown().unwrap();
}

/// The first engine is between its claim and its sweep while the second
/// starts, claims and commits a part. The first one's sweep must not delete
/// it, though the first one's manifest does not name it.
#[test]
fn a_start_up_sweep_never_deletes_the_parts_of_a_newer_writer() {
    let b = Bucket::memory();
    let d1 = tempfile::tempdir().unwrap();
    let e0 = open(bopts(d1.path(), &b));
    ingest(&e0, &one(1)).unwrap();
    e0.flush().unwrap();
    e0.shutdown().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    copy_dir(d1.path(), d2.path());

    let (reached_tx, reached_rx) = mpsc::channel::<()>();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let go_rx = Mutex::new(go_rx);
    let mut o = bopts(d1.path(), &b);
    o.stage_hook = Some(Arc::new(move |s| {
        if s == Stage::ReplayFinished {
            reached_tx.send(()).unwrap();
            go_rx.lock().unwrap().recv().unwrap();
        }
        Ok(())
    }));
    let first = std::thread::spawn(move || Engine::open(o, decoders()).expect("open"));
    reached_rx.recv_timeout(Duration::from_secs(60)).unwrap();

    // The first has claimed; the second starts, claims and commits a part.
    let e2 = open(bopts(d2.path(), &b));
    ingest(&e2, &one(2)).unwrap();
    e2.flush().unwrap();
    let newest = b.manifest().parts.iter().map(|p| p.part_id).max().unwrap();
    assert!(b.part_ids().contains(&newest));

    go_tx.send(()).unwrap();
    let e1 = first.join().unwrap();
    assert!(
        b.part_ids().contains(&newest),
        "the sweep deleted a newer part"
    );
    b.assert_named_parts_present("after the sweep");
    e1.shutdown().unwrap();
    e2.shutdown().unwrap();
}

#[test]
fn the_maintenance_pass_prunes_the_manifest_and_the_commit_does_not() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let mut o = bopts(dir.path(), &b);
    o.maintenance_interval = Duration::from_secs(3600);
    let e = open(o);
    // Every flush wakes the background pass, which prunes. A delete that
    // takes a second keeps that pass from finishing while the flushes run, and
    // would also hold up any commit that pruned.
    b.faulty.delay(Call::Delete, Duration::from_secs(1));
    for t in 1..=12 {
        ingest(&e, &one(t)).unwrap();
        e.flush().unwrap();
    }
    let unpruned = b.versions();
    assert!(unpruned.len() > 10, "the commit pruned: {unpruned:?}");
    e.run_maintenance().unwrap();
    let versions = b.versions();
    let newest = *versions.last().unwrap();
    assert!(newest >= 13);
    assert_eq!(versions.len(), 10, "{versions:?}");
    assert_eq!(versions[0], newest - 9);
    e.shutdown().unwrap();
    // A restart loads the newest version and everything is there.
    let e = open(bopts(dir.path(), &b));
    assert_eq!(traces(&e).len(), 12);
    e.shutdown().unwrap();
}

/// Feeds an engine the same spans in four windows and merges and expires
/// what the policy says.
fn feed_and_maintain(e: &Engine) {
    for round in 0..4i64 {
        for w in 0..4i64 {
            let t = (round * 4 + w) as u128 + 1;
            let mut s = TSpan::new(t, 1, w * 1_000 + round * 10).root();
            s.attrs = vec![t as u8; 300];
            ingest(e, &[s]).unwrap();
        }
        e.flush().unwrap();
    }
    compact_fully(e);
}

fn answers(e: &Engine) -> (String, Vec<usize>, String) {
    let list = e.list_traces(&list_all()).unwrap();
    let spans = list
        .iter()
        .map(|s| from_batches(&e.get_trace(s.trace_id).unwrap().unwrap()).len())
        .collect();
    let agg = e
        .aggregate_tokens(&nwdb_engine::AggQuery {
            from_ns: i64::MIN,
            to_ns: i64::MAX,
            operation: None,
        })
        .unwrap();
    (format!("{list:?}"), spans, format!("{agg:?}"))
}

fn maintained(mut o: nwdb_engine::EngineOptions) -> nwdb_engine::EngineOptions {
    o = merging(o);
    // The first window is over and old.
    o.retention = Some(Duration::from_nanos(1_000));
    o.clock = Some(Arc::new(|| 2_000));
    o
}

#[test]
fn a_run_with_merges_and_retention_leaves_the_bucket_equal_to_the_manifest_and_answers_as_local_mode()
 {
    // Local mode on the same input is the reference.
    let local_dir = tempfile::tempdir().unwrap();
    let local = open(maintained(opts(local_dir.path())));
    feed_and_maintain(&local);
    let expected = answers(&local);
    local.shutdown().unwrap();
    assert!(!expected.1.is_empty());

    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let e = open(maintained(bopts(dir.path(), &b)));
    feed_and_maintain(&e);
    assert!(e.stats().merges_done > 0);
    assert!(e.stats().retention_parts_removed > 0);
    assert_eq!(answers(&e), expected);
    // Every part the manifest names is in the bucket at its size, while the
    // parts that merges and retention removed have not been deleted yet.
    b.assert_named_parts_present("running");
    e.shutdown().unwrap();
    b.assert_named_parts_present("stopped");

    // A restart sweeps what no manifest names, and the answers are the same.
    let e = open(maintained(bopts(dir.path(), &b)));
    assert_eq!(answers(&e), expected);
    b.assert_parts_are_exactly_the_manifest("after the restart");
    let named = b.manifest();
    let on_disk: Vec<String> = named
        .parts
        .iter()
        .map(|p| part_dir_name(p.part_id))
        .collect();
    assert_eq!(local_part_dirs(dir.path()), on_disk);
    for p in &named.parts {
        for (name, size) in &p.files {
            let f = dir
                .path()
                .join("parts")
                .join(part_dir_name(p.part_id))
                .join(name);
            assert_eq!(std::fs::metadata(f).unwrap().len(), *size);
        }
    }
    e.shutdown().unwrap();
}

/// Options with a small claim gap, so that the reservations of failed
/// attempts cross half of it quickly. The flusher stays out of the way.
fn with_gap(mut o: nwdb_engine::EngineOptions, gap: u64) -> nwdb_engine::EngineOptions {
    o.store.as_mut().unwrap().claim_id_gap = gap;
    o.flush_interval = Duration::from_secs(3600);
    o
}

/// The part ids a writer reserves while its uploads fail must stay within
/// half the claim gap of what it has committed: a newer writer claims one gap
/// above the manifest, and the older one's ids must stay below that.
#[test]
fn a_writer_cut_off_from_the_bucket_keeps_its_reserved_ids_within_half_the_gap() {
    const GAP: u64 = 16;
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let e = open(with_gap(bopts(dir.path(), &b), GAP));
    // One flush that works tells how many uploads one attempt makes.
    ingest(&e, &one(1)).unwrap();
    e.flush().unwrap();
    let files = b.faulty.calls(Call::PutFile);
    assert!(files >= 1);

    ingest(&e, &one(2)).unwrap();
    let versions = b.versions().len();
    for _ in 0..60 {
        let c = b.faulty.calls(Call::PutFile);
        for n in 1..=files {
            b.faulty.fail_nth(Call::PutFile, c + n, Fault::Before);
        }
        let err = e.flush().unwrap_err();
        assert!(!matches!(err, Error::Fatal(_)), "{err}");
    }
    let committed = b.manifest().next_part_id;
    assert!(
        b.versions().len() >= versions + 3,
        "next_part_id was raised {} times by 60 failed attempts",
        b.versions().len() - versions
    );

    // With the bucket back the flush goes through, on an id that is within
    // half the gap of the committed value.
    e.flush().unwrap();
    let newest = b.manifest().parts.iter().map(|p| p.part_id).max().unwrap();
    assert!(
        newest <= committed + GAP / 2 + 1,
        "the part has id {newest}, the committed next_part_id was {committed}, gap {GAP}"
    );
    ingest(&e, &one(3)).unwrap();
    e.flush().unwrap();
    assert_eq!(traces(&e), [1u128, 2, 3].into_iter().collect());
    e.shutdown().unwrap();
}

/// A writer that another writer has fenced, and whose uploads fail, learns it
/// at the commit that raises its ids, before that attempt uploads anything.
#[test]
fn a_fenced_writer_that_drifts_past_half_the_gap_stops_before_it_uploads() {
    const GAP: u64 = 16;
    let b = Bucket::memory();
    let d1 = tempfile::tempdir().unwrap();
    let mut o = with_gap(bopts(d1.path(), &b), GAP);
    let own = Arc::new(nwdb_store::testing::Faulty::new(b.raw.clone()));
    o.store.as_mut().unwrap().remote = own.clone();
    let e1 = open(o);
    ingest(&e1, &one(1)).unwrap();
    e1.flush().unwrap();
    let files = own.calls(Call::PutFile);

    let d2 = tempfile::tempdir().unwrap();
    copy_dir(d1.path(), d2.path());
    let e2 = open(with_gap(bopts(d2.path(), &b), GAP));
    let versions = b.versions();

    ingest(&e1, &one(2)).unwrap();
    let mut attempts = 0;
    let err = loop {
        attempts += 1;
        assert!(attempts < 40, "the fenced writer was never stopped");
        let c = own.calls(Call::PutFile);
        for n in 1..=files {
            own.fail_nth(Call::PutFile, c + n, Fault::Before);
        }
        let puts = e1.request_counts().unwrap().puts;
        let err = e1.flush().unwrap_err();
        if matches!(err, Error::Fatal(_)) {
            assert_eq!(
                e1.request_counts().unwrap().puts,
                puts,
                "the attempt that was stopped uploaded"
            );
            break err;
        }
    };
    assert!(attempts > 1, "{err}");
    assert!(e1.stats().fatal);
    assert_eq!(b.versions(), versions, "the fenced writer wrote a version");
    e2.shutdown().unwrap();
    let _ = e1.shutdown();
}

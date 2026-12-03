//! Checks of the write side of logs: what is acknowledged is listed once
//! with its key through flushes (failing ones too), merges, retention and
//! restarts, whatever the times; start-up over damaged or missing log parts
//! and over a directory of the previous release.

mod common;
mod support;

use std::collections::BTreeSet;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::*;
use nwdb_core::{Error, PartKind, window_start};
use nwdb_engine::{Engine, EngineOptions, LogKey, LogQuery, Stage};
use nwdb_manifest::ManifestState;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use support::{copy_dir, disk_state, tree};

/// The window of the test engine.
const W: i64 = 1_000;

fn key(time_ns: i64, arrival: u64, seq: u32) -> LogKey {
    LogKey {
        time_ns,
        arrival,
        seq,
    }
}

fn shown_keys(e: &Engine) -> Vec<LogKey> {
    page_all_logs(&e.snapshot(), &all_logs())
        .into_iter()
        .map(|r| r.0)
        .collect()
}

fn desc(rows: &[(LogKey, TLog)]) -> Vec<(LogKey, TLog)> {
    let mut v = rows.to_vec();
    v.sort_by_key(|r| std::cmp::Reverse(r.0));
    v
}

fn log_metas(dir: &Path) -> Vec<nwdb_core::PartMeta> {
    disk_state(dir)
        .0
        .parts
        .iter()
        .filter(|p| p.kind == PartKind::Logs)
        .cloned()
        .collect()
}

/// Ingests the rows as one record and returns its log position.
fn put(e: &Engine, model: &mut LogModel, rows: Vec<TLog>, per_batch: usize) -> u64 {
    ingest_logs(e, &rows, per_batch).unwrap();
    let lsn = e.stats().acked_lsn;
    for (i, r) in rows.into_iter().enumerate() {
        model.rows.push((key(r.time, lsn, i as u32), r));
    }
    lsn
}

/// Options with a clock the test moves and a retention of `retention`.
fn clocked(dir: &Path, now: &Arc<AtomicI64>, retention: i64) -> EngineOptions {
    let mut o = compact_opts(dir);
    o.compaction.min_parts = 2;
    o.retention = Some(Duration::from_nanos(retention as u64));
    o.maintenance_interval = Duration::from_secs(3600);
    let now = now.clone();
    o.clock = Some(Arc::new(move || now.load(Ordering::SeqCst)));
    o
}

/// Applies retention to the model as a pass at `now` does: rows in parts (not
/// in `buffered` records) whose window has ended by `now - retention` go.
fn expire(model: &mut LogModel, buffered: &BTreeSet<u64>, now: i64, retention: i64) {
    let cutoff = i128::from(now) - i128::from(retention);
    model.rows.retain(|(k, r)| {
        let end = i128::from(window_start(r.time, W)) + i128::from(W);
        buffered.contains(&k.arrival) || end > cutoff
    });
}

/// The statistics of log parts agree with the manifest on disk.
fn check_stats(e: &Engine, dir: &Path, model: &LogModel, buffered: &BTreeSet<u64>, what: &str) {
    let s = e.stats();
    let in_buffer = model
        .rows
        .iter()
        .filter(|(k, _)| buffered.contains(&k.arrival))
        .count();
    assert_eq!(s.logs_buffered, in_buffer, "{what}: logs_buffered");
    assert_eq!(
        s.log_rows as usize,
        model.rows.len() - in_buffer,
        "{what}: log_rows"
    );
    let metas = log_metas(dir);
    assert_eq!(metas.len(), s.log_parts, "{what}: log_parts");
    assert_eq!(
        metas.iter().map(|m| m.size_bytes()).sum::<u64>(),
        s.log_bytes,
        "{what}: log_bytes"
    );
    assert_eq!(
        metas.iter().map(|m| m.rows).sum::<u64>(),
        s.log_rows,
        "{what}: rows in the manifest"
    );
}

/// A record whose time is `i64::MAX` is acknowledged and stored. The OTLP door
/// files a record by `time_unix_nano as i64`, so a sender's
/// 0x7fff_ffff_ffff_ffff arrives as exactly this. It must be listed like any
/// other record: the promise is that every acknowledged, unexpired record is
/// returned by a full paging.
#[test]
fn a_record_at_the_largest_time_is_listed() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    ingest_logs(&e, &[TLog::new(i64::MAX), TLog::new(i64::MAX - 1)], 0).unwrap();
    let want = vec![key(i64::MAX, 1, 0), key(i64::MAX - 1, 1, 1)];
    assert_eq!(e.stats().logs_buffered, 2);
    assert_eq!(
        shown_keys(&e),
        want,
        "in the buffer: the engine holds two records and lists one"
    );
    e.flush().unwrap();
    assert_eq!(e.stats().log_rows, 2);
    assert_eq!(shown_keys(&e), want, "in a part");
    e.shutdown().unwrap();
}

/// Times at both ends of the range and around zero go through flushes,
/// merges, retention with the clock at the start and at the end of the range,
/// and restarts: the window arithmetic never overflows, the right windows
/// expire, the statistics agree with the manifest, and every other record is
/// listed once with its key.
#[test]
fn extreme_times_survive_flush_merge_retention_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(0));
    let retention = 3 * W;
    let o = clocked(dir.path(), &now, retention);
    let mut e = open(o.clone());
    let mut model = LogModel { rows: Vec::new() };
    let none = BTreeSet::new();
    let times = [
        i64::MIN,
        i64::MIN + 1,
        i64::MIN + 900,
        -W - 1,
        -1,
        1,
        5 * W,
        i64::MAX / 2,
        i64::MAX - 2 * W,
        i64::MAX - 2,
        i64::MAX - 1,
    ];
    for round in 0..3 {
        let rows: Vec<TLog> = times.iter().map(|&t| TLog::new(t)).collect();
        put(&e, &mut model, rows, round);
        e.flush().unwrap();
        e.run_maintenance().unwrap();
        expire(&mut model, &none, 0, retention);
        assert_eq!(
            page_all_logs(&e.snapshot(), &all_logs()),
            desc(&model.rows),
            "round {round}"
        );
        check_stats(&e, dir.path(), &model, &none, &format!("round {round}"));
    }
    compact_fully(&e);
    check_stats(&e, dir.path(), &model, &none, "compacted");
    e.shutdown().unwrap();
    drop(e);
    e = open(o.clone());
    e.run_maintenance().unwrap();
    assert_eq!(page_all_logs(&e.snapshot(), &all_logs()), desc(&model.rows));

    // The clock at the far end: everything but the last windows expires.
    for t in [i64::MAX / 2 + 10 * W, i64::MAX - 1] {
        now.store(t, Ordering::SeqCst);
        e.run_maintenance().unwrap();
        expire(&mut model, &none, t, retention);
        assert_eq!(
            page_all_logs(&e.snapshot(), &all_logs()),
            desc(&model.rows),
            "clock {t}"
        );
        check_stats(&e, dir.path(), &model, &none, &format!("clock {t}"));
    }
    assert!(!model.rows.is_empty());
    assert!(e.stats().last_maintenance_error.is_none());
    e.shutdown().unwrap();
    assert!(disk_state(dir.path()).1.is_empty());
}

/// One record whose rows fall into an expired window and into a live one:
/// both rows are shown while buffered, the flush files each by its own time,
/// retention removes the expired one, and the live ones keep their keys
/// (`seq` included) through a crash and a clean restart; nothing expired
/// comes back.
#[test]
fn one_record_over_an_expired_and_a_live_window_keeps_its_live_rows() {
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(10 * W));
    let retention = 3 * W;
    let o = clocked(dir.path(), &now, retention);
    let e = open(o.clone());
    let mut model = LogModel { rows: Vec::new() };
    let rows = vec![
        TLog::new(2 * W + 1),
        TLog::new(9 * W + 5),
        TLog::new(2 * W + 2),
        TLog::new(9 * W + 5),
    ];
    let lsn = put(&e, &mut model, rows, 1);
    assert_eq!(shown_keys(&e).len(), 4);
    e.flush().unwrap();
    e.run_maintenance().unwrap();
    let live = vec![key(9 * W + 5, lsn, 3), key(9 * W + 5, lsn, 1)];
    assert_eq!(shown_keys(&e), live);
    drop(e);
    let e = open(o.clone());
    e.run_maintenance().unwrap();
    assert_eq!(shown_keys(&e), live, "after a crash");
    e.shutdown().unwrap();
    drop(e);
    let e = open(o);
    e.run_maintenance().unwrap();
    assert_eq!(shown_keys(&e), live, "after a clean restart");
    let windows: BTreeSet<i64> = log_metas(dir.path())
        .iter()
        .map(|m| m.window_start_ns)
        .collect();
    assert_eq!(windows, BTreeSet::from([9 * W]));
    e.shutdown().unwrap();
}

/// A random walk that mixes span, annotation and log records, flushes that
/// fail at a chosen stage (the freeze, the n-th written part of any kind,
/// before the commit) or because retention moved under them, flushes that
/// succeed, merges, retention with a moving clock, crashes and clean
/// restarts. After every step the listing equals the model, the statistics
/// agree with the manifest, the buffered bytes are zero whenever everything
/// was flushed, and a failed flush leaves no part directory behind.
#[test]
fn a_mixed_walk_with_failing_flushes_equals_the_model() {
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(10 * W));
    let retention = 3 * W;
    let fail_at: Arc<Mutex<Option<(Stage, usize)>>> = Arc::new(Mutex::new(None));
    let written = Arc::new(AtomicUsize::new(0));
    let mut o = clocked(dir.path(), &now, retention);
    {
        let (fail_at, written) = (fail_at.clone(), written.clone());
        o.stage_hook = Some(Arc::new(move |stage| {
            if stage == Stage::FlushFrozen {
                written.store(0, Ordering::SeqCst);
            }
            let n = if stage == Stage::PartWritten {
                written.fetch_add(1, Ordering::SeqCst) + 1
            } else {
                0
            };
            let mut f = fail_at.lock().unwrap();
            if let Some((s, k)) = *f
                && s == stage
                && (stage != Stage::PartWritten || n == k)
            {
                *f = None;
                return Err(Error::unavailable("injected"));
            }
            Ok(())
        }));
    }
    let mut e = open(o.clone());
    let mut rng = StdRng::seed_from_u64(0x005e_ed0f_1065);
    let mut model = LogModel { rows: Vec::new() };
    let mut buffered: BTreeSet<u64> = BTreeSet::new();
    let mut all_flushed = true;
    let mut traces: Vec<u128> = Vec::new();
    let mut failed_flushes = 0;
    for step in 0..220 {
        let clock = now.load(Ordering::SeqCst);
        match rng.random_range(0..12) {
            0..=3 => {
                let base = match rng.random_range(0..5) {
                    // Late: in a window that has expired already.
                    0 => (clock / W - 4 - rng.random_range(0..3)) * W,
                    1 => 1_000_000_000 + rng.random_range(0..3) * W,
                    _ => (clock / W + rng.random_range(-1..3)) * W,
                };
                let rows: Vec<TLog> = (0..rng.random_range(1..8))
                    .map(|_| {
                        let mut r = TLog::new(base + rng.random_range(0..3));
                        r.trace = rng.random_bool(0.3).then(|| rng.random_range(1..5u128));
                        r
                    })
                    .collect();
                let lsn = put(&e, &mut model, rows, rng.random_range(0..4));
                buffered.insert(lsn);
                all_flushed = false;
            }
            4 => {
                let t = traces.len() as u128 + 1;
                let start = (clock / W + rng.random_range(-4..2)) * W + 7;
                ingest(
                    &e,
                    &[TSpan::new(t, 1, start).root(), TSpan::new(t, 2, start + 1)],
                )
                .unwrap();
                traces.push(t);
                all_flushed = false;
            }
            5 if !traces.is_empty() => {
                let t = traces[rng.random_range(0..traces.len())];
                let r = annotate(&e, vec![score(t, None, "q", "s", step as f64)]);
                if r.accepted > 0 {
                    all_flushed = false;
                }
            }
            6 | 7 => {
                // A flush that fails at a chosen point, if the flush gets
                // there (a flush with fewer parts does not).
                let stage = match rng.random_range(0..3) {
                    0 => (Stage::FlushFrozen, 0),
                    1 => (Stage::PartWritten, rng.random_range(1..6)),
                    _ => (Stage::AllPartsWritten, 0),
                };
                *fail_at.lock().unwrap() = Some(stage);
                let flushed = e.flush();
                *fail_at.lock().unwrap() = None;
                match flushed {
                    Ok(()) => {
                        buffered.clear();
                        all_flushed = true;
                        e.run_maintenance().unwrap();
                        expire(&mut model, &buffered, clock, retention);
                    }
                    Err(Error::Unavailable(_)) => {
                        failed_flushes += 1;
                        assert_eq!(
                            disk_state(dir.path()).1,
                            Vec::<String>::new(),
                            "step {step}: a failed flush at {stage:?} left part directories"
                        );
                    }
                    Err(other) => panic!("step {step}: {other}"),
                }
            }
            8 => {
                let mut tries = 0;
                while let Err(err) = e.flush() {
                    assert!(matches!(err, Error::Unavailable(_)), "{err}");
                    tries += 1;
                    assert!(tries < 20, "step {step}: the flush keeps failing");
                }
                buffered.clear();
                all_flushed = true;
                e.run_maintenance().unwrap();
                expire(&mut model, &buffered, clock, retention);
            }
            9 => {
                now.fetch_add(rng.random_range(0..3 * W), Ordering::SeqCst);
                let clock = now.load(Ordering::SeqCst);
                e.run_maintenance().unwrap();
                expire(&mut model, &buffered, clock, retention);
            }
            10 => {
                if rng.random_bool(0.5) {
                    e.shutdown().unwrap();
                    buffered.clear();
                    all_flushed = true;
                }
                drop(e);
                e = open(o.clone());
                e.run_maintenance().unwrap();
                expire(&mut model, &buffered, clock, retention);
            }
            _ => {
                e.run_maintenance().unwrap();
                expire(&mut model, &buffered, clock, retention);
            }
        }
        let what = format!("step {step}");
        assert_eq!(
            page_all_logs(&e.snapshot(), &all_logs()),
            desc(&model.rows),
            "{what}"
        );
        check_stats(&e, dir.path(), &model, &buffered, &what);
        let s = e.stats();
        if all_flushed {
            assert_eq!(s.buffered_bytes, 0, "{what}: {s:?}");
        }
        assert!(!s.fatal, "{what}: {s:?}");
    }
    assert!(failed_flushes >= 10, "{failed_flushes}");
    e.shutdown().unwrap();
    assert!(disk_state(dir.path()).1.is_empty());
}

/// A database with spans, annotations and log parts in two windows, shut
/// down cleanly.
fn make_db(dir: &Path) {
    let e = open(opts(dir));
    ingest(&e, &one(1)).unwrap();
    ingest_logs(&e, &[TLog::new(1), TLog::new(2)], 0).unwrap();
    e.flush().unwrap();
    let mut traced = TLog::new(5 * W + 3);
    traced.trace = Some(7);
    ingest_logs(&e, &[TLog::new(3), traced, TLog::new(5 * W + 1)], 1).unwrap();
    e.flush().unwrap();
    e.shutdown().unwrap();
}

fn part_dir(dir: &Path, id: u64) -> std::path::PathBuf {
    dir.join("parts").join(nwdb_core::part_dir_name(id))
}

/// The manifest naming a log part whose directory is missing, or whose
/// directory is that of another log part: the start is refused and nothing
/// on disk changes.
#[test]
fn a_missing_or_swapped_log_part_refuses_start_up_and_changes_nothing() {
    let refuse = |dir: &Path, what: &str| {
        let before = tree(dir);
        let r = Engine::open(opts(dir), decoders());
        assert!(r.is_err(), "{what}: the start was not refused");
        assert_eq!(
            tree(dir),
            before,
            "{what}: the refused start changed the directory"
        );
    };
    let dir = tempfile::tempdir().unwrap();
    make_db(dir.path());
    let ids: Vec<u64> = log_metas(dir.path()).iter().map(|m| m.part_id).collect();
    assert_eq!(ids.len(), 3);
    std::fs::remove_dir_all(part_dir(dir.path(), ids[0])).unwrap();
    refuse(dir.path(), "missing");

    let dir = tempfile::tempdir().unwrap();
    make_db(dir.path());
    let ids: Vec<u64> = log_metas(dir.path()).iter().map(|m| m.part_id).collect();
    let (a, b) = (part_dir(dir.path(), ids[1]), part_dir(dir.path(), ids[2]));
    let swap = dir.path().join("swap");
    std::fs::rename(&a, &swap).unwrap();
    std::fs::rename(&b, &a).unwrap();
    std::fs::rename(&swap, &b).unwrap();
    refuse(dir.path(), "swapped");
}

/// A byte flipped at the start, the middle or the end of each file of a log
/// part: the start is refused with nothing changed, or the engine opens and a
/// listing, a text query, a trace query and a pass with merges either work or
/// fail with an error. Nothing panics and the engine is not put in the fatal
/// state by damaged data.
#[test]
fn a_damaged_log_part_never_panics_and_never_makes_the_engine_fatal() {
    let base = tempfile::tempdir().unwrap();
    make_db(base.path());
    // A third log part in window 0, so a merge has two inputs there.
    {
        let e = open(opts(base.path()));
        ingest_logs(&e, &[TLog::new(4)], 0).unwrap();
        e.shutdown().unwrap();
    }
    let metas = log_metas(base.path());
    let mut failures = Vec::new();
    for m in &metas {
        for file in m.files.keys() {
            let len = m.files[file];
            for at in [0, len / 2, len.saturating_sub(1)] {
                let tmp = tempfile::tempdir().unwrap();
                copy_dir(base.path(), tmp.path());
                let path = part_dir(tmp.path(), m.part_id).join(file);
                let mut bytes = std::fs::read(&path).unwrap();
                bytes[at as usize] ^= 0x5a;
                std::fs::write(&path, &bytes).unwrap();
                let what = format!("part {} {file} byte {at}", m.part_id);
                let before = tree(tmp.path());
                let outcome = catch_unwind(AssertUnwindSafe(|| {
                    let mut o = compact_opts(tmp.path());
                    o.compaction.min_parts = 2;
                    match Engine::open(o, decoders()) {
                        Err(_) => {
                            assert_eq!(tree(tmp.path()), before, "{what}: refused start changed");
                        }
                        Ok(e) => {
                            let queries = [
                                all_logs(),
                                LogQuery {
                                    text: Some(nwdb_engine::textindex::parse("body").unwrap()),
                                    ..all_logs()
                                },
                                LogQuery {
                                    trace_id: Some(tid(7)),
                                    ..all_logs()
                                },
                            ];
                            for q in &queries {
                                let _ = e.list_logs(q);
                            }
                            let _ = e.run_maintenance();
                            let s = e.stats();
                            assert!(
                                !s.fatal,
                                "{what}: damaged data made the engine fatal: {s:?}"
                            );
                            let _ = e.shutdown();
                        }
                    }
                }));
                if let Err(p) = outcome {
                    let msg = p
                        .downcast_ref::<String>()
                        .cloned()
                        .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()))
                        .unwrap_or_default();
                    failures.push(format!("{what}: {msg}"));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// A directory of the previous release: manifest files of format 2, span and
/// annotation parts, no log parts, records left in the log. It opens, replays,
/// takes log records, flushes them, and opens again with all of it.
#[test]
fn a_directory_of_the_previous_release_opens_and_takes_logs() {
    let dir = tempfile::tempdir().unwrap();
    {
        let e = open(opts(dir.path()));
        ingest(&e, &one(1)).unwrap();
        annotate(&e, vec![score(1, None, "q", "s", 1.0)]);
        e.flush().unwrap();
        ingest(&e, &one(2)).unwrap();
        // A crash: trace 2 is only in the log.
        drop(e);
    }
    let mdir = dir.path().join("manifest");
    let mut rewritten = 0;
    for f in std::fs::read_dir(&mdir).unwrap() {
        let path = f.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        let Ok(mut state) = ManifestState::decode(&name, &std::fs::read(&path).unwrap()) else {
            continue;
        };
        assert!(state.parts.iter().all(|p| p.kind != PartKind::Logs));
        state.format_version = 2;
        std::fs::write(&path, state.encode().unwrap()).unwrap();
        rewritten += 1;
    }
    assert!(rewritten >= 2);
    assert_eq!(disk_state(dir.path()).0.format_version, 2);

    let e = open(opts(dir.path()));
    assert!(e.get_trace(tid(1)).unwrap().is_some());
    assert!(e.get_trace(tid(2)).unwrap().is_some());
    assert_eq!(brief(&shown(&e, 1)).len(), 1);
    ingest_logs(&e, &[TLog::new(10), TLog::new(3 * W)], 0).unwrap();
    let want = shown_keys(&e);
    assert_eq!(want.len(), 2);
    e.flush().unwrap();
    e.shutdown().unwrap();
    drop(e);
    let state = disk_state(dir.path()).0;
    assert_eq!(state.format_version, 4);
    let e = open(opts(dir.path()));
    assert_eq!(shown_keys(&e), want);
    assert!(e.get_trace(tid(2)).unwrap().is_some());
    assert_eq!(e.stats().log_parts, 2);
    e.shutdown().unwrap();
}

/// A log part with a damaged table in a window whose span parts also want a
/// merge: the log merge fails as damage (not fatal, nothing left on disk, not
/// tried again in the pass), and the span merge of the same window goes on.
#[test]
fn a_damaged_log_part_does_not_hold_back_the_span_merge_of_its_window() {
    let dir = tempfile::tempdir().unwrap();
    {
        let e = open(opts(dir.path()));
        for k in 0..3 {
            ingest_logs(&e, &[TLog::new(k)], 0).unwrap();
            if k < 2 {
                ingest(&e, &[TSpan::new(10 + k as u128, 1, k).root()]).unwrap();
            }
            e.flush().unwrap();
        }
        e.shutdown().unwrap();
    }
    let metas = log_metas(dir.path());
    assert_eq!(metas.len(), 3);
    let damaged = &metas[1];
    let path = part_dir(dir.path(), damaged.part_id).join(nwdb_segment::LOGS_FILE);
    let mut bytes = std::fs::read(&path).unwrap();
    // In the data pages, which open does not read: a byte in the tail would
    // be refused at open.
    bytes[64] ^= 0xff;
    std::fs::write(&path, bytes).unwrap();

    let mut o = compact_opts(dir.path());
    o.compaction.min_parts = 2;
    let e = open(o);
    assert_eq!(e.stats().parts, 2);
    let r = e.run_maintenance();
    assert!(r.is_err(), "the damage was not reported");
    let s = e.stats();
    assert!(!s.fatal, "{s:?}");
    assert_eq!(
        s.parts, 1,
        "the span merge of the window was held back: {s:?}"
    );
    assert_eq!(s.log_parts, 3);
    assert!(
        s.last_compaction_error
            .as_deref()
            .is_some_and(|m| m.contains("damaged")),
        "{s:?}"
    );
    let merges = s.merges_done;
    e.run_maintenance().unwrap();
    assert_eq!(
        e.stats().merges_done,
        merges,
        "the damaged window was tried again"
    );
    e.shutdown().unwrap();
    assert!(disk_state(dir.path()).1.is_empty());
}

/// Log batches a sender built wrongly: nulls in a column that allows none,
/// a column of the wrong type, `arrival` and `seq` already set by the sender.
/// The first two are refused with nothing logged; the last is stored with
/// the engine's own `arrival` and `seq`.
#[test]
fn malformed_log_batches_are_refused_and_sender_keys_are_replaced() {
    use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, UInt32Array, UInt64Array};
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let rows = [TLog::new(5), TLog::new(5)];
    let good = to_log_batches(&rows, 0).remove(0);
    let with = |name: &str, col: ArrayRef| {
        let i = good.schema().index_of(name).unwrap();
        let mut cols = good.columns().to_vec();
        cols[i] = col;
        let mut fields: Vec<_> = good
            .schema()
            .fields()
            .iter()
            .map(|f| (**f).clone())
            .collect();
        fields[i] = arrow_schema::Field::new(name, cols[i].data_type().clone(), true);
        RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), cols).unwrap()
    };
    let null_time = with("time_ns", Arc::new(Int64Array::from(vec![Some(5), None])));
    let wrong_type = with("seq", Arc::new(UInt64Array::from(vec![0u64, 1])));
    for (what, b) in [("null time", null_time), ("wrong type", wrong_type)] {
        let r = e.ingest(LOG_TAG, encode_logs(&rows, 0), vec![b], |_| {
            panic!("a refused request was acknowledged")
        });
        assert!(matches!(r, Err(Error::InvalidArgument(_))), "{what}: {r:?}");
    }
    assert_eq!(e.stats().records_ingested, 0);
    let preset = with(
        "arrival",
        Arc::new(UInt64Array::from(vec![99u64, 99])) as ArrayRef,
    );
    let i = preset.schema().index_of("seq").unwrap();
    let mut cols = preset.columns().to_vec();
    cols[i] = Arc::new(UInt32Array::from(vec![7u32, 7]));
    let preset = RecordBatch::try_new(preset.schema(), cols).unwrap();
    assert_eq!(preset.column(i).len(), 2);
    let (tx, rx) = std::sync::mpsc::channel();
    e.ingest(LOG_TAG, encode_logs(&rows, 0), vec![preset], move |r| {
        tx.send(r).unwrap()
    })
    .unwrap();
    rx.recv().unwrap().unwrap();
    let want = vec![key(5, 1, 1), key(5, 1, 0)];
    assert_eq!(shown_keys(&e), want);
    e.flush().unwrap();
    assert_eq!(shown_keys(&e), want);
    drop(e);
    let e = open(opts(dir.path()));
    assert_eq!(shown_keys(&e), want);
    e.shutdown().unwrap();
}

/// A flush that carries annotations is refused at its commit when a retention
/// replacement that "removed parts" landed while it wrote, because the windows
/// of its annotations were decided from the list of span parts before that.
/// Removing a log part cannot change any such decision: an annotation's window
/// depends on the span parts that hold its trace and on nothing else, and the
/// README says a log record "needs no retention epoch". Here retention removes
/// only the log part of a late record, in an unrelated window, while a flush of
/// one annotation writes its parts: the flush must commit.
#[test]
fn removing_only_a_log_part_does_not_fail_a_flush_of_annotations() {
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(0));
    let mut o = clocked(dir.path(), &now, 3 * W);
    let engine: Arc<Mutex<Option<Engine>>> = Arc::new(Mutex::new(None));
    let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    {
        let (engine, armed, now) = (engine.clone(), armed.clone(), now.clone());
        o.stage_hook = Some(Arc::new(move |stage| {
            if stage == Stage::AllPartsWritten && armed.swap(false, Ordering::SeqCst) {
                // The clock passes the end of the log record's window, and a
                // pass removes its part while this flush is between its
                // writes and its commit.
                now.store(7 * W, Ordering::SeqCst);
                let e = engine.lock().unwrap().clone().unwrap();
                std::thread::spawn(move || e.run_maintenance())
                    .join()
                    .unwrap()
                    .unwrap();
            }
            Ok(())
        }));
    }
    let e = open(o);
    *engine.lock().unwrap() = Some(e.clone());
    // A log record in window 2 (expires once the clock is past 6 windows) and
    // a trace in window 20 (far from expiring).
    ingest_logs(&e, &[TLog::new(2 * W + 1)], 0).unwrap();
    ingest(&e, &[TSpan::new(1, 1, 20 * W).root()]).unwrap();
    e.flush().unwrap();
    e.run_maintenance().unwrap();
    assert_eq!((e.stats().parts, e.stats().log_parts), (1, 1));

    annotate(&e, vec![score(1, None, "q", "s", 1.0)]);
    armed.store(true, Ordering::SeqCst);
    let flushed = e.flush();
    let s = e.stats();
    // The pass removed the log part and nothing else.
    assert_eq!(
        (s.retention_parts_removed, s.log_parts, s.parts),
        (1, 0, 1),
        "{s:?}"
    );
    assert!(
        flushed.is_ok(),
        "the flush of one annotation failed although retention removed only a log part: {:?}",
        flushed
    );
    assert_eq!(s.annotation_parts, 1);
    engine.lock().unwrap().take();
    e.shutdown().unwrap();
}

/// The reverse of the test above: when the replacement removes a span part as
/// well as the log part, the epoch moves and the flush of annotations is refused.
#[test]
fn removing_a_span_part_and_a_log_part_still_fails_a_flush_of_annotations() {
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(0));
    let mut o = clocked(dir.path(), &now, 3 * W);
    let engine: Arc<Mutex<Option<Engine>>> = Arc::new(Mutex::new(None));
    let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    {
        let (engine, armed, now) = (engine.clone(), armed.clone(), now.clone());
        o.stage_hook = Some(Arc::new(move |stage| {
            if stage == Stage::AllPartsWritten && armed.swap(false, Ordering::SeqCst) {
                // The clock passes the end of the log record's window, and a
                // pass removes its part while this flush is between its
                // writes and its commit.
                now.store(7 * W, Ordering::SeqCst);
                let e = engine.lock().unwrap().clone().unwrap();
                std::thread::spawn(move || e.run_maintenance())
                    .join()
                    .unwrap()
                    .unwrap();
            }
            Ok(())
        }));
    }
    let e = open(o);
    *engine.lock().unwrap() = Some(e.clone());
    // A log record in window 2 (expires once the clock is past 6 windows) and
    // a trace in window 20 (far from expiring).
    ingest_logs(&e, &[TLog::new(2 * W + 1)], 0).unwrap();
    ingest(
        &e,
        &[
            TSpan::new(1, 1, 20 * W).root(),
            TSpan::new(2, 1, 2 * W).root(),
        ],
    )
    .unwrap();
    e.flush().unwrap();
    e.run_maintenance().unwrap();
    assert_eq!((e.stats().parts, e.stats().log_parts), (2, 1));

    annotate(&e, vec![score(1, None, "q", "s", 1.0)]);
    armed.store(true, Ordering::SeqCst);
    let flushed = e.flush();
    // The pass removed a span part and the log part: the flush is refused
    // and retried, as before.
    let s = e.stats();
    assert_eq!(
        (s.retention_parts_removed, s.log_parts, s.parts),
        (2, 0, 1),
        "{s:?}"
    );
    assert!(matches!(flushed, Err(Error::Unavailable(_))), "{flushed:?}");
    e.flush().unwrap();
    assert_eq!(e.stats().annotation_parts, 1);
    engine.lock().unwrap().take();
    e.shutdown().unwrap();
}

/// Shutdown while the maintenance thread is in a merge of log parts, before
/// the merge has written anything and after its output is written: shutdown
/// returns, and after a restart every row is there once and no directory is
/// left over.
#[test]
fn shutdown_during_a_log_merge_leaves_a_recoverable_directory() {
    for at in [Stage::MergeStarting, Stage::MergeWritten] {
        let dir = tempfile::tempdir().unwrap();
        let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        let tx = Mutex::new(tx);
        let mut o = compact_opts(dir.path());
        o.compaction.min_parts = 2;
        o.compaction.background = true;
        {
            let armed = armed.clone();
            o.stage_hook = Some(Arc::new(move |stage| {
                if stage == at && armed.swap(false, Ordering::SeqCst) {
                    let _ = tx.lock().unwrap().send(());
                    // Shutdown sets the stop flag meanwhile.
                    std::thread::sleep(Duration::from_millis(300));
                }
                Ok(())
            }));
        }
        let e = open(o.clone());
        let mut model = LogModel { rows: Vec::new() };
        put(&e, &mut model, vec![TLog::new(1), TLog::new(2)], 0);
        e.flush().unwrap();
        put(&e, &mut model, vec![TLog::new(1), TLog::new(3)], 1);
        armed.store(true, Ordering::SeqCst);
        e.flush().unwrap();
        rx.recv_timeout(Duration::from_secs(30))
            .expect("no merge started");
        e.shutdown().unwrap();
        drop(e);
        // No merge of its own after the restart, so the check below is not a
        // race with one.
        o.compaction.background = false;
        let e = open(o);
        assert_eq!(
            page_all_logs(&e.snapshot(), &all_logs()),
            desc(&model.rows),
            "{at:?}"
        );
        e.shutdown().unwrap();
        assert_eq!(disk_state(dir.path()).1, Vec::<String>::new(), "{at:?}");
    }
}

/// Real concurrency instead of hooks: three threads send log records (some
/// late, so their parts expire at once), one sends spans and annotates them,
/// the flusher flushes by size and age, the maintenance thread merges and
/// applies retention, and a reader pages through fresh snapshots. Every
/// snapshot shows each record once, and every record acknowledged before the
/// snapshot was taken, unless it is late; after a crash every record that is
/// not late is there once.
#[test]
fn concurrent_ingest_flush_merge_and_retention_show_each_record_once() {
    use std::sync::atomic::AtomicBool;
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(100 * W));
    let mut o = clocked(dir.path(), &now, 3 * W);
    o.buffer_bytes = 256 << 10;
    o.flush_interval = Duration::from_millis(20);
    o.maintenance_interval = Duration::from_millis(30);
    o.compaction.background = true;
    let e = open(o.clone());
    // Bodies of acknowledged records that are not late.
    let acked: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let mut threads = Vec::new();
    for w in 0..3u64 {
        let (e, acked) = (e.clone(), acked.clone());
        threads.push(std::thread::spawn(move || {
            let mut rng = StdRng::seed_from_u64(w);
            for i in 0..1000 {
                let late = rng.random_bool(0.2);
                let rows: Vec<TLog> = (0..rng.random_range(1..4))
                    .map(|j| {
                        let window = if late {
                            90
                        } else {
                            99 + rng.random_range(0..3)
                        };
                        TLog {
                            body: format!("{}w{w}-{i}-{j}", if late { "late-" } else { "" })
                                .into_bytes(),
                            ..TLog::new(window * W + rng.random_range(0..4))
                        }
                    })
                    .collect();
                let bodies: Vec<String> = rows
                    .iter()
                    .map(|r| String::from_utf8(r.body.clone()).unwrap())
                    .collect();
                loop {
                    let acked = acked.clone();
                    let bodies = bodies.clone();
                    let r = e.ingest(
                        LOG_TAG,
                        encode_logs(&rows, 1),
                        to_log_batches(&rows, 1),
                        move |r| {
                            r.unwrap();
                            if !late {
                                acked.lock().unwrap().extend(bodies);
                            }
                        },
                    );
                    match r {
                        Ok(()) => break,
                        Err(Error::Unavailable(_)) => std::thread::sleep(Duration::from_millis(1)),
                        Err(other) => panic!("{other}"),
                    }
                }
                std::thread::sleep(Duration::from_millis(4));
            }
        }));
    }
    {
        let (e, stop) = (e.clone(), stop.clone());
        threads.push(std::thread::spawn(move || {
            let mut t = 0u128;
            while !stop.load(Ordering::SeqCst) {
                t += 1;
                let start = (99 + (t % 3) as i64) * W;
                if ingest_retry(&e, &[TSpan::new(t, 1, start).root()]).is_err() {
                    break;
                }
                let _ = e.annotate(vec![score(t, None, "q", "s", 1.0)], |_| {});
                std::thread::sleep(Duration::from_millis(2));
            }
        }));
    }
    let mut checked = 0;
    while !threads.iter().take(3).all(|t| t.is_finished()) {
        let before: Vec<String> = acked.lock().unwrap().clone();
        let rows = page_all_logs(&e.snapshot(), &all_logs());
        let mut seen = BTreeSet::new();
        for r in &rows {
            let b = String::from_utf8(r.1.body.clone()).unwrap();
            assert!(seen.insert(b.clone()), "{b} is shown twice");
        }
        for b in &before {
            assert!(
                seen.contains(b),
                "{b} was acknowledged before the snapshot and is missing"
            );
        }
        checked += 1;
    }
    stop.store(true, Ordering::SeqCst);
    for t in threads {
        t.join().unwrap();
    }
    // Everything into parts, and a pass over it.
    for _ in 0..50 {
        if e.flush().is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    e.run_maintenance().unwrap();
    let s = e.stats();
    eprintln!("checked {checked} snapshots; {s:?}");
    assert!(checked > 5, "{checked}");
    assert!(s.flushes > 2, "{s:?}");
    assert!(s.retention_parts_removed > 0, "{s:?}");
    assert!(!s.fatal, "{s:?}");
    let all: BTreeSet<String> = acked.lock().unwrap().iter().cloned().collect();
    // A crash, then the same check.
    drop(e);
    let e = open(o);
    let rows = page_all_logs(&e.snapshot(), &all_logs());
    let mut seen = BTreeSet::new();
    for r in &rows {
        let b = String::from_utf8(r.1.body.clone()).unwrap();
        assert!(
            seen.insert(b.clone()),
            "{b} is shown twice after the restart"
        );
    }
    let missing: Vec<&String> = all.iter().filter(|b| !seen.contains(*b)).collect();
    assert!(
        missing.is_empty(),
        "{} missing after the restart: {:?}",
        missing.len(),
        &missing[..missing.len().min(5)]
    );
    e.shutdown().unwrap();
    assert!(disk_state(dir.path()).1.is_empty());
}

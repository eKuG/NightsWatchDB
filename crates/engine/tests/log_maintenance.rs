//! Log parts in compaction, retention and the statistics: merges keep the
//! listing equal to a model (before, during, after, with searches running),
//! retention removes the parts of an expired window of every kind in one
//! manifest version, a flush into an expired window is swept, late and future
//! records, and a random walk that mixes all of it with restarts.

mod common;
mod search_model;
mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::*;
use nwdb_core::{PartKind, TraceId, window_start};
use nwdb_engine::{Engine, LogKey, LogQuery, Stage};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use search_model::{Lines, gen_query, matches, message};
use support::disk_state;

/// The keys a snapshot showed at each stage.
type Seen = Vec<(Stage, Vec<LogKey>)>;

/// The window of the test engine.
const W: i64 = 1_000;

/// Far in the future: a window of its own.
const FUTURE: i64 = 1_000_000_000_000;

fn key(time_ns: i64, arrival: u64, seq: u32) -> LogKey {
    LogKey {
        time_ns,
        arrival,
        seq,
    }
}

fn desc(rows: &[(LogKey, TLog)]) -> Vec<(LogKey, TLog)> {
    let mut v = rows.to_vec();
    v.sort_by_key(|r| std::cmp::Reverse(r.0));
    v
}

fn all_keys(e: &Engine) -> Vec<LogKey> {
    page_all_logs(&e.snapshot(), &all_logs())
        .into_iter()
        .map(|r| r.0)
        .collect()
}

/// Ingests `rows` as one record and adds them to the model, whose arrival
/// numbers follow `lsn`.
fn put(e: &Engine, model: &mut LogModel, lsn: &mut u64, rows: Vec<TLog>, per_batch: usize) {
    ingest_logs(e, &rows, per_batch).unwrap();
    *lsn += 1;
    for (i, r) in rows.into_iter().enumerate() {
        model.rows.push((key(r.time, *lsn, i as u32), r));
    }
}

fn random_rows(rng: &mut StdRng, base: i64) -> Vec<TLog> {
    (0..rng.random_range(1..9))
        .map(|_| {
            let mut r = TLog::new(base + rng.random_range(0..4));
            r.severity = [0, 1, 5, 9, 13, 17, 21, 24][rng.random_range(0..8)];
            r.service = rng
                .random_bool(0.8)
                .then(|| format!("s{}", rng.random_range(0..3)));
            r.trace = rng.random_bool(0.5).then(|| rng.random_range(1..4u128));
            r.body = vec![b'x'; rng.random_range(0..40)];
            r
        })
        .collect()
}

/// A random query over the model, with a byte bound half of the time.
fn random_query(rng: &mut StdRng, model: &LogModel) -> LogQuery {
    let mut q = all_logs();
    let time = |rng: &mut StdRng| match model.rows.is_empty() {
        true => 0,
        false => model.rows[rng.random_range(0..model.rows.len())].1.time,
    };
    if rng.random_bool(0.4) {
        q.from_ns = time(rng).saturating_sub(rng.random_range(0..3));
    }
    if rng.random_bool(0.4) {
        q.to_ns = time(rng).saturating_add(rng.random_range(0..3));
    }
    if rng.random_bool(0.4) {
        q.service = Some(format!("s{}", rng.random_range(0..3)));
    }
    if rng.random_bool(0.4) {
        q.severity_min = Some(rng.random_range(0..25));
    }
    if rng.random_bool(0.3) {
        q.trace_id = Some(TraceId(u128::from(rng.random_range(1..4u8)).to_be_bytes()));
    }
    if rng.random_bool(0.5) && !model.rows.is_empty() {
        q.before = Some(model.rows[rng.random_range(0..model.rows.len())].0);
    }
    q.limit = [1, 2, 3, 7, 50, 1000][rng.random_range(0..6)];
    if rng.random_bool(0.5) {
        q.max_bytes = rng.random_range(0..200);
    }
    q
}

/// The first page and the whole paging of `q` equal the model's.
fn check_query(e: &Engine, model: &LogModel, q: &LogQuery, what: &str) {
    let snap = e.snapshot();
    let page = snap.list_logs(q).unwrap();
    let (want, more) = model.page(q);
    assert_eq!(from_log_batches(&page.batches), want, "{what}: {q:?}");
    assert_eq!(page.next.is_some(), more, "{what}: {q:?}");
    let mut expected = Vec::new();
    let mut before = q.before;
    loop {
        let mut qq = q.clone();
        qq.before = before;
        let (p, more) = model.page(&qq);
        expected.extend(p.iter().cloned());
        if !more {
            break;
        }
        before = Some(p.last().unwrap().0);
    }
    assert_eq!(page_all_logs(&snap, q), expected, "{what}: paging {q:?}");
}

fn log_metas(dir: &std::path::Path) -> Vec<nwdb_core::PartMeta> {
    disk_state(dir)
        .0
        .parts
        .iter()
        .filter(|p| p.kind == PartKind::Logs)
        .cloned()
        .collect()
}

/// Merges of log parts, with spans and annotation parts merging in the same
/// passes: the listing is the model before, and after, and the statistics
/// follow.
#[test]
fn merges_of_log_parts_keep_the_listing_equal_to_the_model() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(compact_opts(dir.path()));
    let mut rng = StdRng::seed_from_u64(0x3c01);
    let mut model = LogModel { rows: Vec::new() };
    let mut lsn = 0u64;
    for round in 0..7u128 {
        for w in 0..4 {
            put(
                &e,
                &mut model,
                &mut lsn,
                random_rows(&mut rng, w * W + 10),
                rng.random_range(0..4),
            );
        }
        // Spans and annotations in the same windows, so every kind has parts
        // to merge.
        ingest(
            &e,
            &[TSpan::new(round + 1, 1, (round as i64 % 4) * W + 5).root()],
        )
        .unwrap();
        lsn += 1;
        e.flush().unwrap();
        annotate(&e, vec![score(round + 1, None, "q", "s", 1.0)]);
        lsn += 1;
        e.flush().unwrap();
    }
    assert_eq!(e.stats().log_parts, 28);
    assert!(e.stats().windows_with_many_parts >= 4 + 3);
    let want = desc(&model.rows);
    assert_eq!(page_all_logs(&e.snapshot(), &all_logs()), want);
    for k in 0..20 {
        let q = random_query(&mut rng, &model);
        check_query(&e, &model, &q, &format!("before the merges, query {k}"));
    }

    compact_fully(&e);
    let s = e.stats();
    assert_eq!(s.log_parts, 4, "one part for each window: {s:?}");
    assert_eq!(s.log_rows as usize, model.rows.len());
    assert_eq!(s.logs_buffered, 0);
    assert!(s.merges_done >= 4, "{s:?}");
    assert_eq!(s.windows_with_many_parts, 0);
    assert_eq!(page_all_logs(&e.snapshot(), &all_logs()), want);
    for k in 0..40 {
        let q = random_query(&mut rng, &model);
        check_query(&e, &model, &q, &format!("after the merges, query {k}"));
    }
    // The statistics are the manifest's.
    let metas = log_metas(dir.path());
    assert_eq!(metas.len(), s.log_parts);
    assert_eq!(metas.iter().map(|m| m.rows).sum::<u64>(), s.log_rows);
    assert_eq!(
        metas.iter().map(|m| m.size_bytes()).sum::<u64>(),
        s.log_bytes
    );
    assert!(metas.iter().all(|m| m.level > 0));
    assert!(disk_state(dir.path()).1.is_empty());

    // After a restart the same.
    e.shutdown().unwrap();
    let e = open(compact_opts(dir.path()));
    assert_eq!(page_all_logs(&e.snapshot(), &all_logs()), want);
    assert_eq!(e.stats().log_parts, 4);
    e.shutdown().unwrap();
}

/// A snapshot taken at each stage of a merge of log parts sees each record
/// once, and a snapshot taken before the merge never changes.
#[test]
fn a_snapshot_at_each_stage_of_a_log_merge_sees_each_record_once() {
    let dir = tempfile::tempdir().unwrap();
    let seen: Arc<Mutex<Seen>> = Arc::default();
    let engine: Arc<Mutex<Option<Engine>>> = Arc::default();
    let armed = Arc::new(AtomicBool::new(false));
    let mut o = compact_opts(dir.path());
    let (s2, e2, a2) = (seen.clone(), engine.clone(), armed.clone());
    o.stage_hook = Some(Arc::new(move |stage| {
        if a2.load(Ordering::SeqCst) {
            let e = e2.lock().unwrap().clone();
            if let Some(e) = e {
                s2.lock().unwrap().push((stage, all_keys(&e)));
            }
        }
        Ok(())
    }));
    let e = open(o);
    *engine.lock().unwrap() = Some(e.clone());
    let mut model = LogModel { rows: Vec::new() };
    let mut lsn = 0;
    let mut rng = StdRng::seed_from_u64(0x3c02);
    for _ in 0..5 {
        for w in 0..2 {
            put(&e, &mut model, &mut lsn, random_rows(&mut rng, w * W), 0);
        }
        e.flush().unwrap();
    }
    // Some rows stay in the buffer through the merge.
    put(&e, &mut model, &mut lsn, random_rows(&mut rng, 0), 0);
    let want: Vec<LogKey> = desc(&model.rows).iter().map(|r| r.0).collect();
    let before = e.snapshot();
    armed.store(true, Ordering::SeqCst);
    e.run_maintenance().unwrap();
    armed.store(false, Ordering::SeqCst);

    let seen = seen.lock().unwrap();
    let stages: Vec<Stage> = seen.iter().map(|(s, _)| *s).collect();
    for expected in [
        Stage::MergeStarting,
        Stage::MergeWritten,
        Stage::ReplaceMapBuilt,
        Stage::BeforeReplaceCommit,
        Stage::ReplaceCommitted,
        Stage::ReplacePublished,
        Stage::PartDirDeleted,
    ] {
        assert!(stages.contains(&expected), "{expected:?} in {stages:?}");
    }
    assert!(seen.iter().all(|(_, k)| *k == want), "{seen:?}");
    assert_eq!(all_keys(&e), want);
    assert_eq!(e.stats().log_parts, 2);
    let old: Vec<LogKey> = page_all_logs(&before, &all_logs())
        .iter()
        .map(|r| r.0)
        .collect();
    assert_eq!(old, want, "a snapshot taken before the merge changed");
    drop(seen);
    *engine.lock().unwrap() = None;
    e.shutdown().unwrap();
}

/// The pieces of a log body under the test splitter: its non-empty lines.
fn pieces(body: &[u8]) -> Vec<Vec<u8>> {
    body.split(|&b| b == b'\n')
        .filter(|l| !l.is_empty())
        .map(<[u8]>::to_vec)
        .collect()
}

/// Searches that run while records arrive, flushes run and merges replace
/// parts: each answer is the model's over the log up to the position the
/// snapshot searched, whatever happens meanwhile.
#[test]
fn searches_during_flushes_and_log_merges_see_a_consistent_prefix_of_the_log() {
    const BATCHES: usize = 40;
    let mut rng = StdRng::seed_from_u64(0x3c03);
    // Record b is the b-th record: three rows, in eight windows, equal times
    // among them.
    let mut batches: Vec<Vec<TLog>> = Vec::new();
    for b in 0..BATCHES {
        let rows: Vec<TLog> = (0..3)
            .map(|k| {
                let text = (0..rng.random_range(1..4))
                    .map(|_| message(&mut rng))
                    .collect::<Vec<_>>()
                    .join("\n");
                TLog {
                    body: text.into_bytes(),
                    ..TLog::new((b % 8) as i64 * W + (k % 2) as i64)
                }
            })
            .collect();
        batches.push(rows);
    }
    let batches = Arc::new(batches);

    let dir = tempfile::tempdir().unwrap();
    let mut o = compact_opts(dir.path());
    o.splitter = Some(Arc::new(Lines));
    let e = open(o);
    let stop = Arc::new(AtomicBool::new(false));
    let searches = Arc::new(AtomicUsize::new(0));

    let mut searchers = Vec::new();
    for r in 0..4u64 {
        let (e, stop, batches, searches) =
            (e.clone(), stop.clone(), batches.clone(), searches.clone());
        searchers.push(std::thread::spawn(move || {
            let mut rng = StdRng::seed_from_u64(100 + r);
            while !stop.load(Ordering::SeqCst) {
                let query = gen_query(&mut rng, 3);
                let q = LogQuery {
                    text: Some(query.clone()),
                    limit: [5, 1000][rng.random_range(0..2)],
                    ..all_logs()
                };
                let snap = e.snapshot();
                let page = snap.list_logs(&q).unwrap();
                let through = page.searched_through_lsn.unwrap() as usize;
                let mut model = LogModel { rows: Vec::new() };
                for (b, rows) in batches[..through].iter().enumerate() {
                    for (i, r) in rows.iter().enumerate() {
                        if matches(&query, &pieces(&r.body)) {
                            model
                                .rows
                                .push((key(r.time, b as u64 + 1, i as u32), r.clone()));
                        }
                    }
                }
                let (want, more) = model.page(&q);
                assert_eq!(
                    from_log_batches(&page.batches),
                    want,
                    "through lsn {through}: {q:?}"
                );
                assert_eq!(page.next.is_some(), more);
                searches.fetch_add(1, Ordering::SeqCst);
            }
        }));
    }

    for (b, rows) in batches.iter().enumerate() {
        ingest_logs(&e, rows, 0).unwrap();
        assert_eq!(e.stats().acked_lsn, b as u64 + 1);
        if b % 3 == 2 {
            e.flush().unwrap();
        }
        if b % 6 == 5 {
            e.run_maintenance().unwrap();
        }
    }
    e.flush().unwrap();
    let floor = searches.load(Ordering::SeqCst);
    while searches.load(Ordering::SeqCst) < floor + 8 && !searchers.iter().any(|s| s.is_finished())
    {
        std::thread::yield_now();
    }
    stop.store(true, Ordering::SeqCst);
    for s in searchers {
        s.join().unwrap();
    }
    assert!(e.stats().merges_done >= 3, "{:?}", e.stats());
    assert!(searches.load(Ordering::SeqCst) >= 20);
    e.shutdown().unwrap();
}

/// Options with retention of one window and a clock the test moves.
fn retention_opts(dir: &std::path::Path, now: &Arc<AtomicI64>) -> nwdb_engine::EngineOptions {
    let mut o = opts(dir);
    o.retention = Some(Duration::from_nanos(W as u64));
    o.maintenance_interval = Duration::from_secs(3600);
    o.wal.sync = nwdb_wal::SyncMode::Data;
    let now = now.clone();
    o.clock = Some(Arc::new(move || now.load(Ordering::SeqCst)));
    o
}

/// The part kinds live in each window, from the manifest.
fn kinds_by_window(dir: &std::path::Path) -> BTreeMap<i64, Vec<PartKind>> {
    let mut out: BTreeMap<i64, Vec<PartKind>> = BTreeMap::new();
    for p in &disk_state(dir).0.parts {
        out.entry(p.window_start_ns / W).or_default().push(p.kind);
    }
    for v in out.values_mut() {
        v.sort();
    }
    out
}

/// The parts of an expired window of all three kinds go in one manifest
/// version.
#[test]
fn retention_removes_span_annotation_and_log_parts_in_one_manifest_version() {
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(0));
    let e = open(retention_opts(dir.path(), &now));
    ingest(
        &e,
        &[
            TSpan::new(1, 1, 10).root(),
            TSpan::new(2, 1, 5 * W + 10).root(),
        ],
    )
    .unwrap();
    e.flush().unwrap();
    annotate(
        &e,
        vec![score(1, None, "q", "s", 1.0), score(2, None, "q", "s", 1.0)],
    );
    ingest_logs(
        &e,
        &[TLog::new(10), TLog::new(11), TLog::new(5 * W + 10)],
        0,
    )
    .unwrap();
    e.flush().unwrap();
    let all = vec![PartKind::Spans, PartKind::Annotations, PartKind::Logs];
    let both = BTreeMap::from([(0, all.clone()), (5, all.clone())]);
    assert_eq!(kinds_by_window(dir.path()), both);
    let (before, _) = disk_state(dir.path());
    assert_eq!(e.stats().log_parts, 2);
    let want: Vec<LogKey> = all_keys(&e);

    // Nothing is expired yet.
    e.run_maintenance().unwrap();
    assert_eq!(disk_state(dir.path()).0.version, before.version);

    now.store(2 * W, Ordering::SeqCst);
    e.run_maintenance().unwrap();
    let (after, unreferenced) = disk_state(dir.path());
    assert_eq!(after.version, before.version + 1, "one manifest version");
    assert!(unreferenced.is_empty(), "{unreferenced:?}");
    assert_eq!(kinds_by_window(dir.path()), BTreeMap::from([(5, all)]));
    let s = e.stats();
    assert_eq!(
        (
            s.parts,
            s.annotation_parts,
            s.log_parts,
            s.retention_parts_removed
        ),
        (1, 1, 1, 3)
    );
    assert_eq!((s.log_rows, s.logs_buffered), (1, 0));
    assert_eq!(s.log_bytes, log_metas(dir.path())[0].size_bytes());
    assert_eq!(all_keys(&e), want[..1]);
    e.shutdown().unwrap();
}

/// A flush that publishes a log part into an expired window while retention
/// prepares its replacement: the replacement removes that part too.
#[test]
fn a_log_part_published_into_an_expired_window_during_retention_is_swept() {
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(0));
    let slot: Arc<Mutex<Option<Engine>>> = Arc::default();
    let armed = Arc::new(AtomicBool::new(false));
    let fired = Arc::new(AtomicBool::new(false));
    let mut o = retention_opts(dir.path(), &now);
    o.stage_hook = Some({
        let (slot, armed, fired) = (slot.clone(), armed.clone(), fired.clone());
        Arc::new(move |s| {
            if s == Stage::ReplaceMapBuilt && armed.swap(false, Ordering::SeqCst) {
                // A late record of the expiring window, flushed meanwhile.
                let e = slot.lock().unwrap().clone().unwrap();
                ingest_logs(&e, &[TLog::new(20)], 0).unwrap();
                e.flush().unwrap();
                fired.store(true, Ordering::SeqCst);
            }
            Ok(())
        })
    });
    let e = open(o);
    *slot.lock().unwrap() = Some(e.clone());
    ingest_logs(&e, &[TLog::new(10), TLog::new(5 * W)], 0).unwrap();
    e.flush().unwrap();
    assert_eq!(e.stats().log_parts, 2);

    armed.store(true, Ordering::SeqCst);
    now.store(2 * W, Ordering::SeqCst);
    // The maintenance thread may run the pass first; either way it is over
    // when this returns.
    let _ = e.run_maintenance();
    assert!(fired.load(Ordering::SeqCst), "the hook did not run");
    let s = e.stats();
    assert_eq!((s.log_parts, s.log_rows), (1, 1), "{s:?}");
    assert_eq!(s.retention_parts_removed, 2);
    assert_eq!(
        kinds_by_window(dir.path()),
        BTreeMap::from([(5, vec![PartKind::Logs])])
    );
    assert!(disk_state(dir.path()).1.is_empty());
    assert_eq!(all_keys(&e), [key(5 * W, 1, 1)]);
    slot.lock().unwrap().take();
    e.shutdown().unwrap();
}

/// A record whose time is in an expired window is shown from its
/// acknowledgement, flushed into a part of its window and removed by the next
/// pass; a record in the future is kept until its window expires.
#[test]
fn late_records_are_removed_by_the_next_pass_and_future_ones_are_kept() {
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(2 * W));
    let o = retention_opts(dir.path(), &now);
    let e = open(o.clone());
    // Window 0 is expired, window 1 is not (its end is above the cut-off),
    // the last is far in the future.
    let rows = [TLog::new(10), TLog::new(W + 10), TLog::new(FUTURE + 1)];
    ingest_logs(&e, &rows, 0).unwrap();
    assert_eq!(all_keys(&e).len(), 3, "shown from the acknowledgement");
    e.flush().unwrap();
    // A pass removes the late record's part, and no other.
    e.run_maintenance().unwrap();
    let s = e.stats();
    assert_eq!((s.log_parts, s.log_rows), (2, 2));
    assert_eq!(all_keys(&e), [key(FUTURE + 1, 1, 2), key(W + 10, 1, 1)]);

    // A late record that arrives after that is again shown until the next
    // flush and pass, and a restart does not change it.
    ingest_logs(&e, &[TLog::new(5)], 0).unwrap();
    assert_eq!(all_keys(&e).len(), 3);
    drop(e);
    let e = open(o);
    assert_eq!(all_keys(&e).len(), 3);
    e.flush().unwrap();
    e.run_maintenance().unwrap();
    assert_eq!(all_keys(&e).len(), 2);

    // The future record stays through passes while the clock is below its
    // window, and goes once the clock passes it.
    for t in [2 * W, 100 * W, FUTURE] {
        now.store(t, Ordering::SeqCst);
        e.run_maintenance().unwrap();
    }
    assert_eq!(all_keys(&e), [key(FUTURE + 1, 1, 2)]);
    now.store(FUTURE + 2 * W, Ordering::SeqCst);
    e.run_maintenance().unwrap();
    assert!(all_keys(&e).is_empty());
    assert_eq!(e.stats().log_parts, 0);
    assert!(disk_state(dir.path()).1.is_empty());
    e.shutdown().unwrap();
}

/// Random records with equal times in many windows, flushes, merges,
/// retention passes with a clock that moves, clean restarts and crashes (the
/// engine dropped without a shutdown): after every step the listing for
/// random filters, and paged to the end with a byte bound, is the model's.
///
/// The model removes the rows that are in parts and in an expired window at
/// each pass; rows in the buffer stay until they are flushed. A flush is
/// followed by a pass at once, so that what the maintenance thread may have
/// done meanwhile cannot show.
#[test]
fn a_random_walk_with_logs_equals_the_model() {
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(0));
    let retention = 3 * W;
    let mut o = compact_opts(dir.path());
    o.wal.sync = nwdb_wal::SyncMode::Data;
    o.retention = Some(Duration::from_nanos(retention as u64));
    o.maintenance_interval = Duration::from_secs(3600);
    o.clock = Some({
        let now = now.clone();
        Arc::new(move || now.load(Ordering::SeqCst))
    });
    o.compaction.min_parts = 2;
    let mut e = open(o.clone());
    let mut rng = StdRng::seed_from_u64(0x3c07);
    let mut model = LogModel { rows: Vec::new() };
    // Arrivals of the rows that are in the buffer.
    let mut buffered: BTreeSet<u64> = BTreeSet::new();
    let mut lsn = 0u64;
    let mut passes_that_removed = 0;
    let mut merges = 0;
    for step in 0..160 {
        let clock = now.load(Ordering::SeqCst);
        let before = model.rows.len();
        match rng.random_range(0..10) {
            0..=4 => {
                // Times near the clock, some late, some far in the future.
                let base = match rng.random_range(0..6) {
                    0 => (clock / W - rng.random_range(0..5)).max(0) * W,
                    1 => FUTURE + rng.random_range(0..3) * W,
                    _ => (clock / W + rng.random_range(0..4)) * W,
                };
                let rows = random_rows(&mut rng, base);
                put(&e, &mut model, &mut lsn, rows, rng.random_range(0..4));
                buffered.insert(lsn);
            }
            5 | 6 => {
                e.flush().unwrap();
                buffered.clear();
                // A pass at once.
                merges += run_pass(&e, &mut model, &buffered, clock, retention);
            }
            7 => {
                // The clock moves, by up to three windows, and a pass runs.
                now.fetch_add(rng.random_range(0..3 * W), Ordering::SeqCst);
                let clock = now.load(Ordering::SeqCst);
                merges += run_pass(&e, &mut model, &buffered, clock, retention);
            }
            8 => {
                // A clean restart flushes; a crash does not.
                if rng.random_bool(0.5) {
                    e.shutdown().unwrap();
                    buffered.clear();
                }
                drop(e);
                e = open(o.clone());
                // The first pass of the new engine may run at once; the next
                // explicit one settles it.
                merges += run_pass(&e, &mut model, &buffered, clock, retention);
            }
            _ => merges += run_pass(&e, &mut model, &buffered, clock, retention),
        }
        passes_that_removed += usize::from(model.rows.len() < before);
        for _ in 0..3 {
            let q = random_query(&mut rng, &model);
            check_query(&e, &model, &q, &format!("step {step}"));
        }
        let s = e.stats();
        assert_eq!(
            s.logs_buffered,
            buffered_rows(&model, &buffered),
            "step {step}"
        );
        assert_eq!(
            s.log_rows as usize,
            model.rows.len() - s.logs_buffered,
            "step {step}"
        );
        let metas = log_metas(dir.path());
        assert_eq!(metas.len(), s.log_parts, "step {step}");
        assert_eq!(
            metas.iter().map(|m| m.size_bytes()).sum::<u64>(),
            s.log_bytes
        );
    }
    assert!(passes_that_removed >= 3, "{passes_that_removed}");
    assert!(merges >= 3, "{merges}");
    e.shutdown().unwrap();
    assert!(disk_state(dir.path()).1.is_empty());
}

fn buffered_rows(model: &LogModel, buffered: &BTreeSet<u64>) -> usize {
    model
        .rows
        .iter()
        .filter(|(k, _)| buffered.contains(&k.arrival))
        .count()
}

/// Runs a pass and applies it to the model: rows in parts whose window has
/// ended by `now - retention` are gone. Returns how many merges it did.
fn run_pass(
    e: &Engine,
    model: &mut LogModel,
    buffered: &BTreeSet<u64>,
    now: i64,
    retention: i64,
) -> u64 {
    let merged = e.stats().merges_done;
    e.run_maintenance().unwrap();
    let cutoff = i128::from(now) - i128::from(retention);
    model.rows.retain(|(k, r)| {
        let end = i128::from(window_start(r.time, W)) + i128::from(W);
        buffered.contains(&k.arrival) || end > cutoff
    });
    e.stats().merges_done - merged
}

//! Log parts in the engine: what a flush writes from the buffered log rows,
//! start-up over them, and the read over parts and buffer together (the order,
//! every filter, `text`, the page cap, and the work counters that show the
//! early stop, the trace index and the late reading of values).

mod common;
mod search_model;
mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::*;
use nwdb_core::{Error, PartKind, window_start};
use nwdb_engine::{Engine, LogKey, LogListStats, LogQuery, Stage};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use search_model::{Lines, gen_query, matches, message};
use support::{disk_state, tree};

/// The keys a snapshot showed at each stage.
type Seen = Vec<(Stage, Vec<LogKey>)>;

/// The window of the test engine.
const W: i64 = 1_000;

/// Times in many windows: far past, near zero, and far future.
const BASES: [i64; 6] = [
    -9_000_000_000,
    0,
    1_000,
    2_500,
    1_000_000_000_000,
    i64::MAX / 2,
];

fn key(time_ns: i64, arrival: u64, seq: u32) -> LogKey {
    LogKey {
        time_ns,
        arrival,
        seq,
    }
}

fn all_keys(e: &Engine) -> Vec<LogKey> {
    page_all_logs(&e.snapshot(), &all_logs())
        .into_iter()
        .map(|r| r.0)
        .collect()
}

fn sorted_desc(rows: &[(LogKey, TLog)]) -> Vec<(LogKey, TLog)> {
    let mut v = rows.to_vec();
    v.sort_by_key(|r| std::cmp::Reverse(r.0));
    v
}

/// The log parts of the manifest on disk.
fn log_metas(dir: &std::path::Path) -> Vec<nwdb_core::PartMeta> {
    disk_state(dir)
        .0
        .parts
        .iter()
        .filter(|p| p.kind == PartKind::Logs)
        .cloned()
        .collect()
}

fn random_rows(rng: &mut StdRng, base: i64) -> Vec<TLog> {
    (0..rng.random_range(1..12))
        .map(|_| {
            let mut r = TLog::new(base + rng.random_range(0..4));
            r.severity = [0, 1, 5, 9, 13, 17, 21, 24][rng.random_range(0..8)];
            r.service = rng
                .random_bool(0.8)
                .then(|| format!("s{}", rng.random_range(0..3)));
            r.trace = rng.random_bool(0.5).then(|| rng.random_range(1..4u128));
            r.body = vec![b'x'; rng.random_range(0..200)];
            r
        })
        .collect()
}

/// Random records, equal times common, in many windows, with flushes and
/// restarts between: after every step the engine shows exactly the model, and
/// a flush writes one part for each window of the buffered rows.
#[test]
fn flush_then_list_equals_the_model() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.wal.sync = nwdb_wal::SyncMode::Data;
    let mut e = open(o.clone());
    let mut rng = StdRng::seed_from_u64(0x10_90);
    let mut model = LogModel { rows: Vec::new() };
    let mut buffered: Vec<TLog> = Vec::new();
    let mut lsn = 0u64;
    for step in 0..90 {
        let base = BASES[rng.random_range(0..BASES.len())];
        let rows = random_rows(&mut rng, base);
        ingest_logs(&e, &rows, rng.random_range(0..4)).unwrap();
        lsn += 1;
        for (i, r) in rows.iter().enumerate() {
            model.rows.push((key(r.time, lsn, i as u32), r.clone()));
        }
        buffered.extend(rows);
        if rng.random_bool(0.2) {
            ingest(&e, &one(step)).unwrap();
            lsn += 1;
        }
        if rng.random_bool(0.3) {
            let before = e.stats().log_parts;
            e.flush().unwrap();
            let windows: BTreeSet<i64> = buffered.iter().map(|r| window_start(r.time, W)).collect();
            assert_eq!(e.stats().log_parts - before, windows.len(), "step {step}");
            buffered.clear();
            assert_eq!(e.stats().logs_buffered, 0);
        }
        if rng.random_bool(0.1) {
            // A clean shutdown flushes; dropping is a crash for the buffer.
            if rng.random_bool(0.5) {
                e.shutdown().unwrap();
                buffered.clear();
            }
            drop(e);
            e = open(o.clone());
        }
        assert_eq!(
            page_all_logs(&e.snapshot(), &all_logs()),
            sorted_desc(&model.rows),
            "step {step}"
        );
        let s = e.stats();
        assert_eq!(s.log_rows as usize + s.logs_buffered, model.rows.len());
        assert_eq!(s.logs_buffered, buffered.len());
    }
    e.shutdown().unwrap();
    drop(e);
    let e = open(o);
    assert_eq!(
        page_all_logs(&e.snapshot(), &all_logs()),
        sorted_desc(&model.rows)
    );
    let s = e.stats();
    assert_eq!(
        (s.logs_buffered, s.log_rows as usize),
        (0, model.rows.len())
    );
    // On disk: each part's rows are inside its window, and they add up.
    let metas = log_metas(dir.path());
    assert_eq!(metas.len(), s.log_parts);
    for m in &metas {
        assert!(m.min_start_ns >= m.window_start_ns, "{m:?}");
        assert!(m.max_end_ns - m.window_start_ns < m.window_ns, "{m:?}");
        assert_eq!(m.window_ns, W);
    }
    assert_eq!(metas.iter().map(|m| m.rows).sum::<u64>(), s.log_rows);
    assert!(disk_state(dir.path()).1.is_empty());
    e.shutdown().unwrap();
}

/// A flush with only log rows writes log parts, advances the position, and
/// leaves nothing buffered; a second flush with nothing writes nothing.
#[test]
fn a_flush_with_only_logs_works() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    ingest_logs(&e, &[TLog::new(10), TLog::new(5), TLog::new(5)], 2).unwrap();
    assert!(e.stats().buffered_bytes > 0);
    e.flush().unwrap();
    let s = e.stats();
    assert_eq!((s.parts, s.annotation_parts, s.log_parts), (0, 0, 1));
    assert_eq!((s.logs_buffered, s.log_rows, s.flushed_lsn), (0, 3, 1));
    assert_eq!(s.buffered_bytes, 0);
    assert!(s.log_bytes > 0);
    let (state, unreferenced) = disk_state(dir.path());
    assert_eq!(state.wal_flushed_lsn, 1);
    assert!(unreferenced.is_empty());
    let want = vec![key(10, 1, 0), key(5, 1, 2), key(5, 1, 1)];
    assert_eq!(all_keys(&e), want);
    let version = state.version;
    e.flush().unwrap();
    assert_eq!(disk_state(dir.path()).0.version, version);
    e.shutdown().unwrap();
    let e = open(opts(dir.path()));
    assert_eq!(all_keys(&e), want);
    assert_eq!(e.stats().log_parts, 1);
    e.shutdown().unwrap();
}

/// The flusher counts log rows like span rows: by size and by age.
#[test]
fn the_flusher_flushes_log_rows_by_size_and_by_age() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.buffer_bytes = 4_000;
    let e = open(o);
    let big = TLog {
        body: vec![b'q'; 10_000],
        ..TLog::new(1)
    };
    ingest_logs(&e, &[big], 0).unwrap();
    nwdb_testkit::wait_for("a flush by size", Duration::from_secs(30), || {
        e.stats().log_parts == 1
    });
    assert_eq!(e.stats().logs_buffered, 0);
    e.shutdown().unwrap();

    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.flush_interval = Duration::from_millis(50);
    let e = open(o);
    ingest_logs(&e, &[TLog::new(1)], 0).unwrap();
    nwdb_testkit::wait_for("a flush by age", Duration::from_secs(30), || {
        e.stats().log_parts == 1
    });
    e.shutdown().unwrap();
}

/// A flush with spans, annotations and logs commits one manifest version that
/// adds a part of each kind and moves the position.
#[test]
fn one_manifest_version_holds_all_three_kinds() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    ingest(&e, &one(1)).unwrap();
    e.flush().unwrap();
    let (before, _) = disk_state(dir.path());

    ingest(&e, &one(2)).unwrap();
    annotate(&e, vec![score(1, None, "q", "s", 1.0)]);
    ingest_logs(&e, &[TLog::new(3), TLog::new(5 * W)], 0).unwrap();
    e.flush().unwrap();
    let (after, unreferenced) = disk_state(dir.path());
    assert!(unreferenced.is_empty());
    assert_eq!(after.version, before.version + 1, "one manifest version");
    assert_eq!(after.wal_flushed_lsn, before.wal_flushed_lsn + 3);
    let old: BTreeSet<u64> = before.parts.iter().map(|p| p.part_id).collect();
    let mut added: BTreeMap<PartKind, usize> = BTreeMap::new();
    for p in after.parts.iter().filter(|p| !old.contains(&p.part_id)) {
        *added.entry(p.kind).or_default() += 1;
    }
    // Two windows of logs.
    assert_eq!(
        added,
        BTreeMap::from([
            (PartKind::Spans, 1),
            (PartKind::Annotations, 1),
            (PartKind::Logs, 2)
        ])
    );
    let ids: Vec<u64> = after.parts.iter().map(|p| p.part_id).collect();
    assert!(ids.len() == BTreeSet::from_iter(ids.iter()).len());
    e.shutdown().unwrap();
}

/// A log part of another format version refuses the start, by version, and
/// nothing on disk changes.
#[test]
fn a_log_part_of_another_format_version_refuses_start_up() {
    let make = || {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        ingest(&e, &one(1)).unwrap();
        ingest_logs(&e, &[TLog::new(1)], 0).unwrap();
        e.shutdown().unwrap();
        dir
    };
    let refuse = |dir: &std::path::Path, version: u32| {
        let before = tree(dir);
        let err = Engine::open(opts(dir), decoders())
            .err()
            .expect("a log part of another version was accepted");
        let Error::Corrupt(m) = &err else {
            panic!("{err}")
        };
        assert!(
            m.contains(&format!("format version {version}")) && m.contains("no migration"),
            "{m}"
        );
        assert_eq!(tree(dir), before, "the refused start changed the directory");
    };

    // In the manifest.
    let dir = make();
    let mut state = (*disk_state(dir.path()).0).clone();
    for p in state.parts.iter_mut().filter(|p| p.kind == PartKind::Logs) {
        p.format_version = 7;
    }
    let file = dir
        .path()
        .join("manifest")
        .join(format!("{:020}.json", state.version));
    std::fs::write(&file, state.encode().unwrap()).unwrap();
    refuse(dir.path(), 7);

    // In the footer of the part's own index.
    let dir = make();
    let id = log_metas(dir.path())[0].part_id;
    let index = dir
        .path()
        .join("parts")
        .join(nwdb_core::part_dir_name(id))
        .join(nwdb_segment::LOG_INDEX_FILE);
    let mut bytes = std::fs::read(&index).unwrap();
    let at = bytes.len() - 156 + 4;
    bytes[at..at + 4].copy_from_slice(&9u32.to_le_bytes());
    std::fs::write(&index, bytes).unwrap();
    let before = tree(dir.path());
    let err = Engine::open(opts(dir.path()), decoders())
        .err()
        .expect("accepted");
    assert!(err.to_string().contains("version 9"), "{err}");
    assert_eq!(tree(dir.path()), before);

    // Undamaged, it opens.
    let dir = make();
    let e = open(opts(dir.path()));
    assert_eq!(all_keys(&e), [key(1, 2, 0)]);
    e.shutdown().unwrap();
}

/// A log part directory the manifest does not reference is removed at
/// start-up, as for the other kinds.
#[test]
fn an_unreferenced_log_part_directory_is_removed_at_start_up() {
    let dir = tempfile::tempdir().unwrap();
    let fail = Arc::new(AtomicBool::new(true));
    let mut o = opts(dir.path());
    let f = fail.clone();
    o.stage_hook = Some(Arc::new(move |stage| {
        if stage == Stage::AllPartsWritten && f.load(Ordering::SeqCst) {
            return Err(Error::fatal("injected"));
        }
        Ok(())
    }));
    let e = open(o.clone());
    ingest_logs(&e, &[TLog::new(1), TLog::new(2 * W)], 0).unwrap();
    assert!(e.flush().is_err());
    // A fatal flush leaves the finished parts for the restart.
    drop(e);
    assert_eq!(disk_state(dir.path()).1.len(), 2);
    fail.store(false, Ordering::SeqCst);
    let e = open(o);
    assert!(disk_state(dir.path()).1.is_empty());
    assert_eq!(all_keys(&e), [key(2 * W, 1, 1), key(1, 1, 0)]);
    assert_eq!(e.stats().log_parts, 0);
    e.shutdown().unwrap();
}

/// A snapshot taken at each stage of a flush that writes all three kinds sees
/// each log record once, and a snapshot taken before it never changes.
#[test]
fn a_snapshot_at_each_stage_of_a_flush_sees_each_log_record_once() {
    let dir = tempfile::tempdir().unwrap();
    let seen: Arc<Mutex<Seen>> = Arc::default();
    let engine: Arc<Mutex<Option<Engine>>> = Arc::default();
    let armed = Arc::new(AtomicBool::new(false));
    let mut o = opts(dir.path());
    let (s2, e2, a2) = (seen.clone(), engine.clone(), armed.clone());
    o.stage_hook = Some(Arc::new(move |stage| {
        if a2.load(Ordering::SeqCst)
            && !matches!(
                stage,
                Stage::OpenChecked | Stage::IdsRaised | Stage::ReplayFinished
            )
        {
            let e = e2.lock().unwrap().clone();
            if let Some(e) = e {
                s2.lock().unwrap().push((stage, all_keys(&e)));
            }
        }
        Ok(())
    }));
    let e = open(o);
    *engine.lock().unwrap() = Some(e.clone());

    ingest(&e, &one(1)).unwrap();
    ingest_logs(&e, &[TLog::new(1), TLog::new(2)], 1).unwrap();
    e.flush().unwrap();
    ingest(&e, &one(2)).unwrap();
    annotate(&e, vec![score(1, None, "q", "s", 1.0)]);
    ingest_logs(&e, &[TLog::new(2), TLog::new(7 * W), TLog::new(-3 * W)], 2).unwrap();
    let before = e.snapshot();
    let want = all_keys(&e);
    assert_eq!(want.len(), 5);
    armed.store(true, Ordering::SeqCst);
    e.flush().unwrap();
    armed.store(false, Ordering::SeqCst);

    let seen = seen.lock().unwrap();
    let stages: Vec<Stage> = seen.iter().map(|(s, _)| *s).collect();
    for expected in [
        Stage::FlushFrozen,
        Stage::PartWritten,
        Stage::AllPartsWritten,
        Stage::Committed,
        Stage::Published,
        Stage::LogRotated,
        Stage::Trimmed,
    ] {
        assert!(stages.contains(&expected), "{expected:?} in {stages:?}");
    }
    assert!(seen.iter().all(|(_, k)| *k == want), "{seen:?}");
    assert_eq!(all_keys(&e), want);
    assert_eq!(
        page_all_logs(&before, &all_logs())
            .iter()
            .map(|r| r.0)
            .collect::<Vec<_>>(),
        want,
        "a snapshot taken before the flush changed"
    );
    drop(seen);
    *engine.lock().unwrap() = None;
    e.shutdown().unwrap();
}

/// Snapshots taken while records arrive and flushes run: each shows every
/// record acknowledged before it was taken, each once.
#[test]
fn snapshots_taken_during_concurrent_flushes_see_each_record_once() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let acked = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (e, acked, stop) = (e.clone(), acked.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut i = 0usize;
            while !stop.load(Ordering::SeqCst) && i < 400 {
                let r = TLog {
                    body: i.to_string().into_bytes(),
                    ..TLog::new((i as i64 % 7) * W + i as i64 % 3)
                };
                ingest_logs(&e, &[r], 0).unwrap();
                acked.store(i + 1, Ordering::SeqCst);
                i += 1;
                std::thread::sleep(Duration::from_millis(1));
            }
        })
    };
    let flusher = {
        let (e, stop) = (e.clone(), stop.clone());
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                e.flush().unwrap();
                std::thread::sleep(Duration::from_millis(2));
            }
        })
    };
    let mut checked = 0;
    while acked.load(Ordering::SeqCst) < 400 {
        let n = acked.load(Ordering::SeqCst);
        let rows = page_all_logs(&e.snapshot(), &all_logs());
        let bodies: Vec<usize> = rows
            .iter()
            .map(|r| {
                String::from_utf8(r.1.body.clone())
                    .unwrap()
                    .parse()
                    .unwrap()
            })
            .collect();
        let set: BTreeSet<usize> = bodies.iter().copied().collect();
        assert_eq!(set.len(), bodies.len(), "a record is shown twice");
        assert!(
            (0..n).all(|i| set.contains(&i)),
            "a record acknowledged before the snapshot is missing"
        );
        checked += 1;
    }
    stop.store(true, Ordering::SeqCst);
    writer.join().unwrap();
    flusher.join().unwrap();
    assert!(checked > 3);
    assert!(e.stats().flushes > 1);
    assert_eq!(all_keys(&e).len(), 400);
    e.shutdown().unwrap();
}

// The model of text search over parts.

fn text_opts(dir: &std::path::Path) -> nwdb_engine::EngineOptions {
    let mut o = opts(dir);
    o.splitter = Some(Arc::new(Lines));
    o.wal.sync = nwdb_wal::SyncMode::Data;
    o
}

/// The pieces of a log body under the test splitter: its non-empty lines
/// (a log part keeps every cut, however short).
fn pieces(body: &[u8]) -> Vec<Vec<u8>> {
    body.split(|&b| b == b'\n')
        .filter(|l| !l.is_empty())
        .map(<[u8]>::to_vec)
        .collect()
}

/// `text` over parts, with the other filters and paging: only the rows that
/// are in parts are searched, and `searched_through_lsn` is the position of
/// the last flush.
#[test]
fn text_over_log_parts_agrees_with_a_model() {
    let dir = tempfile::tempdir().unwrap();
    let o = text_opts(dir.path());
    let mut e = open(o.clone());
    let mut rng = StdRng::seed_from_u64(0x7e47);
    let mut model = LogModel { rows: Vec::new() };
    let mut lsn = 0u64;
    let mut checked = 0;
    for step in 0..70 {
        let base = BASES[rng.random_range(0..BASES.len())];
        let rows: Vec<TLog> = random_rows(&mut rng, base)
            .into_iter()
            .map(|mut r| {
                let lines: Vec<String> = (0..rng.random_range(0..4))
                    .map(|_| message(&mut rng))
                    .collect();
                r.body = lines.join("\n").into_bytes();
                r
            })
            .collect();
        ingest_logs(&e, &rows, rng.random_range(0..3)).unwrap();
        lsn += 1;
        for (i, r) in rows.into_iter().enumerate() {
            model.rows.push((key(r.time, lsn, i as u32), r));
        }
        if rng.random_bool(0.3) {
            e.flush().unwrap();
        }
        if rng.random_bool(0.08) {
            drop(e);
            e = open(o.clone());
        }
        let flushed = e.stats().flushed_lsn;
        for _ in 0..3 {
            let query = gen_query(&mut rng, 2);
            let mut q = all_logs();
            q.text = Some(query.clone());
            q.limit = [1, 3, 10, 1000][rng.random_range(0..4)];
            if rng.random_bool(0.3) {
                q.service = Some(format!("s{}", rng.random_range(0..3)));
            }
            if rng.random_bool(0.3) {
                q.severity_min = Some(rng.random_range(0..25));
            }
            if rng.random_bool(0.2) {
                q.trace_id = Some(tid(rng.random_range(1..4)));
            }
            if rng.random_bool(0.3) {
                q.from_ns = BASES[rng.random_range(0..BASES.len())];
            }
            let searched = LogModel {
                rows: model
                    .rows
                    .iter()
                    .filter(|(k, r)| k.arrival <= flushed && matches(&query, &pieces(&r.body)))
                    .cloned()
                    .collect(),
            };
            let snap = e.snapshot();
            let page = snap.list_logs(&q).unwrap();
            assert_eq!(page.searched_through_lsn, Some(flushed));
            let (want, more) = searched.page(&q);
            assert_eq!(from_log_batches(&page.batches), want, "step {step}: {q:?}");
            assert_eq!(page.next.is_some(), more, "step {step}: {q:?}");
            assert_eq!(
                page_all_logs(&snap, &q),
                searched.all(&q),
                "step {step}: {q:?}"
            );
            checked += usize::from(!want.is_empty());
        }
    }
    assert!(checked > 20, "{checked} queries found something");
    e.shutdown().unwrap();
}

// The page cap over parts.

/// The values of a row in a part are measured as the part measures them: the
/// lengths of its texts and blobs, and four bytes for each of the seven origin
/// columns.
#[test]
fn page_cap_over_parts() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut rows: Vec<TLog> = (0..5).map(TLog::new).collect();
    for r in &mut rows {
        r.service = None;
        r.body = vec![b'b'; 10];
    }
    ingest_logs(&e, &rows, 0).unwrap();
    e.flush().unwrap();
    assert_eq!(e.stats().logs_buffered, 0);
    let snap = e.snapshot();
    let with = |limit, max_bytes| LogQuery {
        limit,
        max_bytes,
        ..all_logs()
    };
    let one_row = 10 + 28;
    for (limit, max_bytes, want_rows) in [
        (1000, u64::MAX, 5),
        (2, u64::MAX, 2),
        (1000, 2 * one_row, 2),
        (1000, 2 * one_row - 1, 1),
        (1000, 5 * one_row, 5),
        (1000, 0, 1),
    ] {
        let (page, stats) = snap.list_logs_with_stats(&with(limit, max_bytes)).unwrap();
        let got = from_log_batches(&page.batches);
        assert_eq!(got.len(), want_rows, "{limit} {max_bytes}");
        assert_eq!(stats.value_bytes_read, want_rows as u64 * one_row);
        assert_eq!(page.next.is_some(), want_rows < 5);
        if want_rows < 5 {
            assert_eq!(page.next, Some(got.last().unwrap().0));
        }
    }
    // A record larger than the bound comes alone, and paging goes on.
    ingest_logs(
        &e,
        &[TLog {
            body: vec![b'z'; 500],
            service: None,
            ..TLog::new(9)
        }],
        0,
    )
    .unwrap();
    e.flush().unwrap();
    let snap = e.snapshot();
    let page = snap.list_logs(&with(1000, 100)).unwrap();
    let got = from_log_batches(&page.batches);
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].1.body.len(), 500);
    assert_eq!(page_all_logs(&snap, &with(1000, 100)).len(), 6);
    e.shutdown().unwrap();
}

// The work counters.

/// `parts` flushes of `rows` log records each, every flush in its own window
/// and later than the one before: part `p` holds the times
/// `p * W .. p * W + rows`. Rows with `i % 10 == 3` belong to trace 7; the
/// bodies are 100 bytes and differ.
fn many_parts(dir: &std::path::Path, parts: i64, rows: i64) -> (Engine, LogModel) {
    let e = open(opts(dir));
    let mut model = LogModel { rows: Vec::new() };
    for p in 0..parts {
        let batch: Vec<TLog> = (0..rows)
            .map(|i| TLog {
                body: vec![b'a' + ((p * rows + i) % 26) as u8; 100],
                trace: (i % 10 == 3).then_some(7),
                ..TLog::new(p * W + i)
            })
            .collect();
        ingest_logs(&e, &batch, 0).unwrap();
        for (i, r) in batch.into_iter().enumerate() {
            model.rows.push((key(r.time, p as u64 + 1, i as u32), r));
        }
        e.flush().unwrap();
    }
    assert_eq!(e.stats().log_parts as i64, parts);
    (e, model)
}

fn stats_of(snap: &nwdb_engine::Snapshot, q: &LogQuery, model: &LogModel) -> LogListStats {
    let (page, stats) = snap.list_logs_with_stats(q).unwrap();
    let (want, more) = model.page(&LogQuery {
        max_bytes: u64::MAX,
        ..q.clone()
    });
    assert_eq!(from_log_batches(&page.batches), want);
    assert_eq!(page.next.is_some(), more);
    stats
}

/// A plain newest-first list over many parts reads one part, skips the rest
/// without opening them, evaluates nothing through the trace index, and loads
/// pieces only for the rows it returns.
#[test]
fn a_plain_list_over_many_parts_stops_early() {
    let dir = tempfile::tempdir().unwrap();
    let (e, model) = many_parts(dir.path(), 40, 50);
    let snap = e.snapshot();
    let q = LogQuery {
        limit: 10,
        ..all_logs()
    };
    let st = stats_of(&snap, &q, &model);
    assert_eq!(st.parts, 40);
    assert_eq!(st.parts_read, 1, "{st:?}");
    assert_eq!(st.parts_skipped_early, 39, "{st:?}");
    assert_eq!(st.row_groups_read, 1, "{st:?}");
    assert_eq!(st.key_rows_read, 50, "{st:?}");
    assert_eq!(st.trace_probes, 0, "{st:?}");
    assert_eq!(st.piece_blocks_loaded, 1, "{st:?}");
    assert!(st.value_bytes_read > 0);

    // More than one part holds the answer: two parts are read.
    let st = stats_of(
        &snap,
        &LogQuery {
            limit: 70,
            ..all_logs()
        },
        &model,
    );
    assert_eq!((st.parts_read, st.parts_skipped_early), (2, 38), "{st:?}");
    assert_eq!(st.piece_blocks_loaded, 2, "{st:?}");

    // A filter that matches nothing returns no row, so no piece is read; the
    // early stop never fires and every part is read.
    let none = LogQuery {
        service: Some("nobody".into()),
        ..q.clone()
    };
    let st = stats_of(&snap, &none, &model);
    assert_eq!((st.parts_read, st.parts_skipped_early), (40, 0), "{st:?}");
    assert_eq!(
        (st.piece_blocks_loaded, st.value_bytes_read),
        (0, 0),
        "{st:?}"
    );
    e.shutdown().unwrap();
}

/// A `before` deep in the past rules out the newer parts by their bounds and
/// reads from the part that holds it.
#[test]
fn a_list_with_before_deep_in_the_past_does_not_read_newer_parts() {
    let dir = tempfile::tempdir().unwrap();
    let (e, model) = many_parts(dir.path(), 40, 50);
    let snap = e.snapshot();
    let q = LogQuery {
        limit: 10,
        before: Some(key(5 * W + 20, 6, 20)),
        ..all_logs()
    };
    let st = stats_of(&snap, &q, &model);
    assert_eq!(st.parts_out_of_range, 34, "{st:?}");
    assert_eq!(st.parts_read, 1, "{st:?}");
    assert_eq!(st.parts_skipped_early, 5, "{st:?}");
    assert_eq!(st.row_groups_read, 1, "{st:?}");
    assert_eq!(st.trace_probes, 0, "{st:?}");
    assert_eq!(st.piece_blocks_loaded, 1, "{st:?}");

    // The time range prunes in the same way from below and above.
    let q = LogQuery {
        limit: 10,
        from_ns: 10 * W,
        to_ns: 12 * W,
        ..all_logs()
    };
    let st = stats_of(&snap, &q, &model);
    assert_eq!(st.parts_out_of_range, 38, "{st:?}");
    assert_eq!(st.parts_read, 1, "{st:?}");
    e.shutdown().unwrap();
}

/// A list of one trace asks the trace index, reads no row group on a walk,
/// and still stops early across parts.
#[test]
fn a_trace_list_uses_the_trace_index() {
    let dir = tempfile::tempdir().unwrap();
    let (e, model) = many_parts(dir.path(), 40, 50);
    let snap = e.snapshot();
    let q = LogQuery {
        limit: 5,
        trace_id: Some(tid(7)),
        ..all_logs()
    };
    let st = stats_of(&snap, &q, &model);
    // Five rows of the trace in each part: the newest part cannot fill the
    // page (five rows and one more are wanted), the second can.
    assert_eq!(st.trace_probes, 2, "{st:?}");
    assert_eq!(st.row_groups_read, 0, "{st:?}");
    assert_eq!(st.parts_read, 2, "{st:?}");
    assert_eq!(st.parts_skipped_early, 38, "{st:?}");
    assert!(st.key_rows_read < 100, "{st:?}");
    // The five rows returned are ten rows apart, so each is read on its own
    // (a gap would read the values of rows that are not returned), and each
    // read takes the one block of the part.
    assert_eq!(st.piece_blocks_loaded, 5, "{st:?}");

    // A filter that rejects the newest rows makes it ask for more of them.
    let q = LogQuery {
        limit: 2,
        trace_id: Some(tid(7)),
        before: Some(key(30 * W, 31, 0)),
        ..all_logs()
    };
    let st = stats_of(&snap, &q, &model);
    assert!(st.trace_probes >= 1 && st.row_groups_read == 0, "{st:?}");
    // The same with every other filter, paged to the end.
    let all = page_all_logs(
        &snap,
        &LogQuery {
            limit: 7,
            trace_id: Some(tid(7)),
            ..all_logs()
        },
    );
    assert_eq!(all.len(), 200);
    e.shutdown().unwrap();
}

/// In one part of several row groups, a newest-first list reads the newest
/// group only, and a `before` inside an older group reads that group only: the
/// groups above it are ruled out by their statistics.
#[test]
fn a_list_reads_only_the_row_groups_it_needs() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    // 40,000 rows in one window: groups of 16,384, 16,384 and 7,232 rows.
    let rows: Vec<TLog> = (0..40_000).map(|i| TLog::new(i / 41)).collect();
    ingest_logs(&e, &rows, 0).unwrap();
    e.flush().unwrap();
    assert_eq!(e.stats().log_parts, 1);
    let model = LogModel {
        rows: rows
            .into_iter()
            .enumerate()
            .map(|(i, r)| (key(r.time, 1, i as u32), r))
            .collect(),
    };
    let snap = e.snapshot();
    let q = LogQuery {
        limit: 10,
        ..all_logs()
    };
    let st = stats_of(&snap, &q, &model);
    assert_eq!((st.parts_read, st.row_groups_read), (1, 1), "{st:?}");
    assert_eq!(st.key_rows_read, 40_000 - 2 * 16_384, "{st:?}");

    let q = LogQuery {
        limit: 10,
        before: Some(model.rows[20_000].0),
        ..all_logs()
    };
    let st = stats_of(&snap, &q, &model);
    assert_eq!((st.parts_read, st.row_groups_read), (1, 1), "{st:?}");
    assert_eq!(st.key_rows_read, 16_384, "{st:?}");
    e.shutdown().unwrap();
}

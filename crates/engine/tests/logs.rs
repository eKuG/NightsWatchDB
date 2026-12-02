//! Log records in the engine: ingest and replay, the keys, the read over the
//! buffer and the log parts, what a flush does with them, and admission.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::*;
use nwdb_core::{Error, TraceId};
use nwdb_engine::{LogKey, LogQuery, Stage};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

/// The keys a snapshot showed at a stage.
type Seen = Vec<(Stage, Vec<LogKey>)>;

fn key(time_ns: i64, arrival: u64, seq: u32) -> LogKey {
    LogKey {
        time_ns,
        arrival,
        seq,
    }
}

fn keys(e: &nwdb_engine::Engine) -> Vec<LogKey> {
    page_all_logs(&e.snapshot(), &all_logs())
        .into_iter()
        .map(|r| r.0)
        .collect()
}

#[test]
fn a_log_record_is_visible_when_ingest_is_acknowledged() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    ingest_logs(&e, &[TLog::new(10), TLog::new(10), TLog::new(5)], 2).unwrap();
    // Arrival is the record's log position and seq the index in the record
    // across its batches (here 2 + 1 rows).
    let rows = page_all_logs(&e.snapshot(), &all_logs());
    let got: Vec<LogKey> = rows.iter().map(|r| r.0).collect();
    assert_eq!(got, [key(10, 1, 1), key(10, 1, 0), key(5, 1, 2)]);
    assert_eq!(e.stats().logs_buffered, 3);
    assert_eq!(
        (e.stats().log_parts, e.stats().log_bytes, e.stats().log_rows),
        (0, 0, 0)
    );
    ingest_logs(&e, &[TLog::new(10)], 0).unwrap();
    let got = keys(&e);
    assert_eq!(got[0], key(10, 2, 0));
    assert_eq!(e.stats().logs_buffered, 4);
    e.shutdown().unwrap();
}

#[test]
fn a_record_of_two_tables_is_refused_at_ingest() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut mixed = to_log_batches(&[TLog::new(1)], 0);
    mixed.extend(to_batches(&[TSpan::new(1, 1, 1)]));
    let called = Arc::new(AtomicBool::new(false));
    let c = called.clone();
    let r = e.ingest(LOG_TAG, encode_logs(&[TLog::new(1)], 0), mixed, move |_| {
        c.store(true, Ordering::SeqCst)
    });
    assert!(matches!(r, Err(Error::InvalidArgument(_))), "{r:?}");
    std::thread::sleep(Duration::from_millis(50));
    assert!(!called.load(Ordering::SeqCst));
    assert_eq!(e.stats().records_ingested, 0);
    assert_eq!(e.stats().logs_buffered, 0);
    e.shutdown().unwrap();
}

#[test]
fn a_mixed_record_on_disk_is_corrupt_at_replay() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    // The decoder of this tag returns a log batch and a span batch, while the
    // request that was logged held only log batches.
    let rows = [TLog::new(1)];
    let (tx, rx) = std::sync::mpsc::channel();
    e.ingest(
        MIXED_TAG,
        encode_logs(&rows, 0),
        to_log_batches(&rows, 0),
        move |r| {
            let _ = tx.send(r);
        },
    )
    .unwrap();
    rx.recv_timeout(Duration::from_secs(30)).unwrap().unwrap();
    drop(e);
    let again = nwdb_engine::Engine::open(opts(dir.path()), decoders());
    assert!(matches!(again, Err(Error::Corrupt(_))), "{:?}", again.err());
}

#[test]
fn replay_gives_the_same_keys() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut rng = StdRng::seed_from_u64(7);
    for _ in 0..30 {
        let n = rng.random_range(1..8);
        let rows: Vec<TLog> = (0..n).map(|_| TLog::new(rng.random_range(0..5))).collect();
        ingest_logs(&e, &rows, rng.random_range(0..4)).unwrap();
        if rng.random_bool(0.3) {
            ingest(&e, &one(rng.random_range(1..50))).unwrap();
        }
    }
    let before = page_all_logs(&e.snapshot(), &all_logs());
    assert!(before.len() > 30);
    // Dropping the engine is a crash as far as the buffer goes.
    drop(e);
    let e = open(opts(dir.path()));
    assert_eq!(page_all_logs(&e.snapshot(), &all_logs()), before);
    e.shutdown().unwrap();
    // A clean shutdown flushes, and the next start replays the same keys.
    let e = open(opts(dir.path()));
    assert_eq!(page_all_logs(&e.snapshot(), &all_logs()), before);
    e.shutdown().unwrap();
}

/// What the engine should hold, and the engine.
struct World {
    e: Option<nwdb_engine::Engine>,
    o: nwdb_engine::EngineOptions,
    spans: Model,
    logs: Vec<(LogKey, TLog)>,
    lsn: u64,
}

impl World {
    fn e(&self) -> &nwdb_engine::Engine {
        self.e.as_ref().unwrap()
    }

    fn span(&mut self, t: u128) {
        ingest(self.e(), &one(t)).unwrap();
        self.spans.add(&one(t));
        self.lsn += 1;
    }

    fn log(&mut self, time: i64, n: usize) {
        let rows: Vec<TLog> = (0..n).map(|i| TLog::new(time + i as i64 % 2)).collect();
        ingest_logs(self.e(), &rows, 2).unwrap();
        self.lsn += 1;
        for (i, r) in rows.into_iter().enumerate() {
            self.logs.push((key(r.time, self.lsn, i as u32), r));
        }
    }

    /// Kills the engine without a shutdown and starts it again.
    fn crash(&mut self) {
        self.e = None;
        self.e = Some(open(self.o.clone()));
    }

    fn check(&self, what: &str) {
        let mut want = self.logs.clone();
        want.sort_by_key(|r| std::cmp::Reverse(r.0));
        assert_eq!(
            page_all_logs(&self.e().snapshot(), &all_logs()),
            want,
            "{what}: logs"
        );
        self.spans.check(self.e(), what);
    }
}

/// Every flush and every restart keeps each log record once, in a part or in
/// the buffer, whatever the spans around them did.
#[test]
fn a_crash_loses_no_log_and_repeats_none_whatever_was_flushed() {
    let dir = tempfile::tempdir().unwrap();
    // One record per log file, so a trim removes exactly what it may.
    let mut o = small_files(dir.path());
    o.wal.sync = nwdb_wal::SyncMode::Data;
    let mut w = World {
        e: Some(open(o.clone())),
        o,
        spans: Model::default(),
        logs: Vec::new(),
        lsn: 0,
    };
    w.span(1);
    w.log(100, 3);
    w.span(2);
    w.e().flush().unwrap();
    w.check("after the first flush");
    w.span(3);
    w.log(200, 2);
    w.span(4);
    w.e().flush().unwrap();
    w.log(300, 1);
    w.span(5);
    w.check("before the first crash");
    w.crash();
    w.check("after the first crash");
    // The restart did not flush: do it, then crash again.
    w.e().flush().unwrap();
    w.crash();
    w.check("after a flush and a crash");
    w.log(400, 2);
    w.span(6);
    w.e().flush().unwrap();
    w.e().flush().unwrap();
    w.log(500, 1);
    w.check("after more records");
    w.crash();
    w.check("after the third crash");
    // A clean shutdown, which flushes, and a start after it.
    w.e().shutdown().unwrap();
    w.e = Some(open(w.o.clone()));
    w.check("after a clean shutdown");
    w.crash();
    w.check("and a crash again");
    w.e().shutdown().unwrap();
}

/// The failure path of a flush puts the frozen log rows back, and a flush that
/// failed changes nothing for a restart.
#[test]
fn a_failed_flush_keeps_the_logs() {
    let dir = tempfile::tempdir().unwrap();
    let fail = Arc::new(AtomicBool::new(true));
    let mut o = small_files(dir.path());
    let f = fail.clone();
    o.stage_hook = Some(Arc::new(move |stage| {
        if stage == Stage::AllPartsWritten && f.load(Ordering::SeqCst) {
            return Err(Error::unavailable("injected"));
        }
        Ok(())
    }));
    let e = open(o.clone());
    ingest_logs(&e, &[TLog::new(1), TLog::new(2)], 1).unwrap();
    ingest(&e, &one(1)).unwrap();
    assert!(e.flush().is_err());
    assert_eq!(keys(&e), [key(2, 1, 1), key(1, 1, 0)]);
    assert_eq!(e.stats().logs_buffered, 2);
    drop(e);
    fail.store(false, Ordering::SeqCst);
    let e = open(o.clone());
    assert_eq!(keys(&e), [key(2, 1, 1), key(1, 1, 0)]);
    e.flush().unwrap();
    ingest(&e, &one(2)).unwrap();
    e.flush().unwrap();
    drop(e);
    let e = open(o);
    assert_eq!(keys(&e), [key(2, 1, 1), key(1, 1, 0)]);
    e.shutdown().unwrap();
}

/// A snapshot taken while a flush runs sees each log row once.
#[test]
fn a_snapshot_during_a_flush_sees_each_log_row_once() {
    let dir = tempfile::tempdir().unwrap();
    let seen: Arc<Mutex<Seen>> = Arc::default();
    let engine: Arc<Mutex<Option<nwdb_engine::Engine>>> = Arc::default();
    let mut o = opts(dir.path());
    let (s2, e2) = (seen.clone(), engine.clone());
    o.stage_hook = Some(Arc::new(move |stage| {
        if matches!(stage, Stage::FlushFrozen | Stage::Committed) {
            let e = e2.lock().unwrap().clone();
            if let Some(e) = e {
                let k = page_all_logs(&e.snapshot(), &all_logs())
                    .into_iter()
                    .map(|r| r.0);
                s2.lock().unwrap().push((stage, k.collect()));
            }
        }
        Ok(())
    }));
    let e = open(o);
    *engine.lock().unwrap() = Some(e.clone());
    ingest_logs(&e, &[TLog::new(1), TLog::new(2)], 1).unwrap();
    ingest(&e, &one(1)).unwrap();
    e.flush().unwrap();
    let want = vec![key(2, 1, 1), key(1, 1, 0)];
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    assert!(seen.iter().all(|(_, k)| *k == want), "{seen:?}");
    assert_eq!(keys(&e), want);
    drop(seen);
    *engine.lock().unwrap() = None;
    e.shutdown().unwrap();
}

#[derive(Clone)]
struct LogModel {
    /// Every record: its rows and its arrival.
    rows: Vec<(LogKey, TLog)>,
}

impl LogModel {
    fn matches(&self, q: &LogQuery, k: &LogKey, r: &TLog) -> bool {
        (q.from_ns..q.to_ns).contains(&k.time_ns)
            && q.before.is_none_or(|b| *k < b)
            && q.service
                .as_ref()
                .is_none_or(|s| r.service.as_ref() == Some(s))
            && q.severity_min
                .is_none_or(|n| r.severity != 0 && r.severity >= n)
            && q.trace_id
                .is_none_or(|t| r.trace == Some(u128::from_be_bytes(t.0)))
    }

    /// Every matching row, newest first.
    fn all(&self, q: &LogQuery) -> Vec<(LogKey, TLog)> {
        let mut v: Vec<_> = self
            .rows
            .iter()
            .filter(|(k, r)| self.matches(q, k, r))
            .cloned()
            .collect();
        v.sort_by_key(|r| std::cmp::Reverse(r.0));
        v
    }

    /// The first page: the rows the limit and the byte bound allow, and
    /// whether more match.
    fn page(&self, q: &LogQuery) -> (Vec<(LogKey, TLog)>, bool) {
        let all = self.all(q);
        let mut taken = 0;
        let mut bytes = 0u64;
        for (_, r) in all.iter().take(q.limit) {
            if taken > 0 && bytes + r.value_bytes() > q.max_bytes {
                break;
            }
            bytes += r.value_bytes();
            taken += 1;
        }
        (all[..taken].to_vec(), taken < all.len())
    }
}

/// Times in many windows of the test engine (1,000 ns wide): far past, near
/// zero, and far future.
const BASES: [i64; 6] = [
    -9_000_000_000,
    0,
    1_000,
    2_500,
    1_000_000_000_000,
    i64::MAX / 2,
];

/// A random query over the model. A byte bound other than the largest is
/// chosen only if `finite_bytes`: rows in parts are measured as a part
/// measures them (see `page_cap_over_parts`).
fn random_query(rng: &mut StdRng, model: &LogModel, finite_bytes: bool) -> LogQuery {
    let mut q = all_logs();
    let time = |rng: &mut StdRng| match model.rows.is_empty() {
        true => 0,
        false => model.rows[rng.random_range(0..model.rows.len())].1.time,
    };
    if rng.random_bool(0.5) {
        q.from_ns = time(rng).saturating_sub(rng.random_range(0..3));
    }
    if rng.random_bool(0.5) {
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
        let mut k = model.rows[rng.random_range(0..model.rows.len())].0;
        if rng.random_bool(0.2) {
            k.seq += 1;
        }
        q.before = Some(k);
    }
    q.limit = [1, 2, 3, 7, 50, 1000][rng.random_range(0..6)];
    if finite_bytes && rng.random_bool(0.5) {
        q.max_bytes = rng.random_range(0..60);
    }
    q
}

/// The model against the engine over parts and buffer together: random
/// records in many windows with equal times common, flushes and restarts at
/// random, and every filter, with `before` paging to the end.
#[test]
fn list_logs_agrees_with_a_model() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.wal.sync = nwdb_wal::SyncMode::Data;
    let mut e = open(o.clone());
    let mut rng = StdRng::seed_from_u64(0x10_65);
    let mut model = LogModel { rows: Vec::new() };
    let mut lsn = 0u64;
    for step in 0..160 {
        let n = rng.random_range(1..9);
        let base = BASES[rng.random_range(0..BASES.len())];
        let rows: Vec<TLog> = (0..n)
            .map(|_| {
                let mut r = TLog::new(base + rng.random_range(0..8));
                r.severity = [0, 1, 5, 9, 13, 17, 21, 24][rng.random_range(0..8)];
                r.service = rng
                    .random_bool(0.8)
                    .then(|| format!("s{}", rng.random_range(0..3)));
                r.trace = rng.random_bool(0.5).then(|| rng.random_range(1..4u128));
                r.body = vec![b'x'; rng.random_range(0..12)];
                r
            })
            .collect();
        ingest_logs(&e, &rows, rng.random_range(0..4)).unwrap();
        lsn += 1;
        for (i, r) in rows.into_iter().enumerate() {
            model.rows.push((key(r.time, lsn, i as u32), r));
        }
        if rng.random_bool(0.2) {
            ingest(&e, &one(step)).unwrap();
            lsn += 1;
        }
        if rng.random_bool(0.2) {
            e.flush().unwrap();
        }
        if rng.random_bool(0.07) {
            if rng.random_bool(0.5) {
                e.shutdown().unwrap();
            }
            drop(e);
            e = open(o.clone());
        }
        let in_parts = e.stats().log_parts > 0;
        for _ in 0..4 {
            let q = random_query(&mut rng, &model, !in_parts);
            let snap = e.snapshot();
            let page = snap.list_logs(&q).unwrap();
            let (want, more) = model.page(&q);
            let got = from_log_batches(&page.batches);
            assert_eq!(got, want, "step {step}: {q:?}");
            assert_eq!(page.next.is_some(), more, "step {step}: {q:?}");
            assert_eq!(page.next, more.then(|| want.last().unwrap().0));
            assert_eq!(page.searched_through_lsn, None);
            // Paging to the end returns every match once, in order. The byte
            // bound is the same for each page.
            let paged = page_all_logs(&snap, &q);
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
            assert_eq!(paged, expected, "step {step}: paging {q:?}");
            if q.max_bytes == u64::MAX && q.limit == 1000 {
                assert_eq!(paged, model.all(&q));
            }
        }
    }
    let stats = e.stats();
    assert_eq!(
        stats.log_rows as usize + stats.logs_buffered,
        model.rows.len()
    );
    e.shutdown().unwrap();
}

#[test]
fn limit_and_max_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut rows: Vec<TLog> = (0..5).map(TLog::new).collect();
    for r in &mut rows {
        r.service = None;
        r.body = vec![b'b'; 10];
    }
    ingest_logs(&e, &rows, 0).unwrap();
    let snap = e.snapshot();
    let with = |limit, max_bytes| LogQuery {
        limit,
        max_bytes,
        ..all_logs()
    };
    for bad in [0, 1001, usize::MAX] {
        assert!(
            matches!(
                snap.list_logs(&with(bad, 100)),
                Err(Error::InvalidArgument(_))
            ),
            "limit {bad}"
        );
    }
    assert_eq!(snap.list_logs(&with(1000, u64::MAX)).unwrap().next, None);
    let page = snap.list_logs(&with(2, u64::MAX)).unwrap();
    assert_eq!(from_log_batches(&page.batches).len(), 2);
    assert_eq!(page.next, Some(key(3, 1, 3)));
    // Exactly the limit and nothing more: no next.
    assert_eq!(snap.list_logs(&with(5, u64::MAX)).unwrap().next, None);
    // 25 bytes hold two records of 10.
    let page = snap.list_logs(&with(1000, 25)).unwrap();
    assert_eq!(from_log_batches(&page.batches).len(), 2);
    assert_eq!(page.next, Some(key(3, 1, 3)));
    // 50 bytes hold all five.
    let page = snap.list_logs(&with(1000, 50)).unwrap();
    assert_eq!(from_log_batches(&page.batches).len(), 5);
    assert_eq!(page.next, None);
    // 0 bytes: one record at least.
    let page = snap.list_logs(&with(1000, 0)).unwrap();
    assert_eq!(from_log_batches(&page.batches).len(), 1);
    assert_eq!(page.next, Some(key(4, 1, 4)));
    // A record larger than the bound comes alone, and paging goes on.
    ingest_logs(
        &e,
        &[TLog {
            body: vec![b'z'; 100],
            service: None,
            ..TLog::new(9)
        }],
        0,
    )
    .unwrap();
    let snap = e.snapshot();
    let page = snap.list_logs(&with(1000, 25)).unwrap();
    let got = from_log_batches(&page.batches);
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].1.body.len(), 100);
    assert_eq!(page.next, Some(key(9, 2, 0)));
    let paged = page_all_logs(&snap, &with(1000, 25));
    assert_eq!(paged.len(), 6);
    e.shutdown().unwrap();
}

#[test]
fn text_does_not_search_the_buffer() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let q = LogQuery {
        text: Some(nwdb_engine::textindex::parse("body").unwrap()),
        ..all_logs()
    };
    let page = e.list_logs(&q).unwrap();
    assert!(page.batches.is_empty());
    assert_eq!(page.next, None);
    assert_eq!(page.searched_through_lsn, Some(0));

    ingest(&e, &one(1)).unwrap();
    e.flush().unwrap();
    ingest_logs(&e, &[TLog::new(1)], 0).unwrap();
    // The log is searched up to the span record; the log record just after it
    // is in the buffer.
    let page = e.list_logs(&q).unwrap();
    assert!(page.batches.is_empty());
    assert_eq!(page.searched_through_lsn, Some(1));
    // Without text it is there.
    assert_eq!(keys(&e), [key(1, 2, 0)]);
    // A flush puts it in a part, which the search then covers.
    e.flush().unwrap();
    let page = e.list_logs(&q).unwrap();
    assert_eq!(from_log_batches(&page.batches).len(), 1);
    assert_eq!(page.searched_through_lsn, Some(2));
    assert_eq!(keys(&e), [key(1, 2, 0)]);
    e.shutdown().unwrap();
}

#[test]
fn log_requests_are_admitted_like_span_requests() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.max_buffered_bytes = 60_000;
    let e = open(o);
    let big = |t| TLog {
        body: vec![b'q'; 10_000],
        ..TLog::new(t)
    };
    let mut accepted = 0;
    let refused = loop {
        let called = Arc::new(AtomicBool::new(false));
        let c2 = called.clone();
        let rows = [big(accepted)];
        match e.ingest(
            LOG_TAG,
            encode_logs(&rows, 0),
            to_log_batches(&rows, 0),
            move |_| c2.store(true, Ordering::SeqCst),
        ) {
            Ok(()) => {
                nwdb_testkit::wait_for("ack", Duration::from_secs(30), || {
                    called.load(Ordering::SeqCst)
                });
                accepted += 1;
            }
            Err(Error::Unavailable(_)) => break called,
            Err(other) => panic!("unexpected {other:?}"),
        }
        assert!(accepted < 1000, "never pushed back");
    };
    std::thread::sleep(Duration::from_millis(50));
    assert!(
        !refused.load(Ordering::SeqCst),
        "callback called on refusal"
    );
    assert!(accepted >= 1);
    assert_eq!(e.stats().logs_buffered, accepted as usize);
    assert!(e.stats().buffered_bytes > 0);
    // Spans are refused too: the buffers count together.
    let mut big_span = TSpan::new(1, 1, 1).root();
    big_span.attrs = vec![0; 50_000];
    assert!(matches!(
        e.ingest(
            TAG,
            encode(&[big_span.clone()]),
            to_batches(&[big_span]),
            |_| {}
        ),
        Err(Error::Unavailable(_))
    ));
    // A flush makes room: the rows are in parts and nothing is counted as
    // buffered any more.
    e.flush().unwrap();
    let stats = e.stats();
    assert_eq!(stats.logs_buffered, 0);
    assert_eq!(stats.log_rows, accepted as u64);
    assert_eq!(stats.buffered_bytes, 0);
    ingest(&e, &[TSpan::new(1, 1, 1).root()]).unwrap();
    e.shutdown().unwrap();
}

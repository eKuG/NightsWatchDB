//! Reading parts through the bucket: a start from an empty disk, the same
//! answers with every part off the local disk, the deletes of removed parts,
//! the local tier and its bound, and what a failing bucket does to a query.

mod bucket_support;
mod common;
mod search_model;
mod support;

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bucket_support::{Bucket, bopts, local_part_dirs, traces};
use common::*;
use nwdb_core::{Error, part_dir_name};
use nwdb_engine::textindex::parse;
use nwdb_engine::{CompactionOptions, Engine, EngineOptions, SearchQuery, Stage};
use nwdb_store::testing::{Call, Fault};
use search_model::Lines;
use support::tree;

fn open_err(o: EngineOptions) -> Error {
    match Engine::open(o, decoders()) {
        Ok(_) => panic!("the start was not refused"),
        Err(e) => e,
    }
}

/// Bucket-mode options with the line splitter (so text search finds words),
/// merging on when two parts are enough (only when a test runs maintenance),
/// and `local_bytes` for the local tier.
fn mo(dir: &std::path::Path, b: &Bucket, local_bytes: u64) -> EngineOptions {
    let mut o = bopts(dir, b);
    o.splitter = Some(Arc::new(Lines));
    o.compaction = CompactionOptions {
        enabled: true,
        min_parts: 2,
        quiet: Duration::ZERO,
        retry_backoff: Duration::ZERO,
        background: false,
        ..CompactionOptions::default()
    };
    o.store.as_mut().unwrap().local_bytes = local_bytes;
    o
}

/// The same engine in local mode.
fn lo(dir: &std::path::Path) -> EngineOptions {
    let mut o = compact_opts(dir);
    o.splitter = Some(Arc::new(Lines));
    o.compaction.min_parts = 2;
    o
}

/// Spans, logs, metrics and annotations in three rounds, a flush after each
/// kind of round, so that every window has several parts of every kind.
fn fill(e: &Engine) {
    let mut n = 0u128;
    for round in 0..3u64 {
        let mut spans = Vec::new();
        let first = n + 1;
        for w in 0..3i64 {
            for k in 0..2i64 {
                n += 1;
                for sp in 0..3u64 {
                    let at = w * 1_000 + k * 100 + sp as i64 * 10;
                    let mut s = TSpan::new(n, n as u64 * 10 + sp, at);
                    if sp == 0 {
                        s = s.root();
                    }
                    s.service = Some(format!("svc{}", n % 3));
                    s.operation = (sp % 2 == 0).then(|| "chat".to_string());
                    s.model = (sp == 0).then(|| "m1".to_string());
                    s.input = Some(n as i64);
                    s.output = Some(2);
                    if n.is_multiple_of(5) {
                        s.error_type = Some("timeout".into());
                        s.status = 2;
                    }
                    s.attrs =
                        format!("request {n} handled by worker {sp}\nmarker alpha{n} round{round}")
                            .into_bytes();
                    spans.push(s);
                }
            }
        }
        ingest(e, &spans).unwrap();
        let logs: Vec<TLog> = (0..6)
            .map(|i| {
                let mut l = TLog::new((i as i64 % 3) * 1_000 + 7 * i as i64 + round as i64);
                l.service = Some(format!("svc{}", i % 2));
                l.trace = Some(first + i as u128);
                l.body = format!("log line {i} of round {round} needle{}", i % 2).into_bytes();
                l
            })
            .collect();
        ingest_logs(e, &logs, 3).unwrap();
        let points: Vec<TMetric> = (0..6)
            .map(|i| {
                TMetric::gauge(
                    "m",
                    &format!("a{}", i % 2),
                    metric_time(round * 6 + i),
                    (round * 10 + i) as i64,
                )
            })
            .collect();
        ingest_metrics(e, &points, 3).unwrap();
        e.flush().unwrap();
        // An annotation sits in a part of its own once its trace is in one.
        let items: Vec<_> = (first..first + 4)
            .map(|t| score(t, None, "q", "c", (t as f64) + round as f64))
            .collect();
        annotate(e, items);
        e.flush().unwrap();
    }
}

fn merge_all(e: &Engine) {
    compact_fully(e);
}

/// What the engine answers to a spread of queries, as text, in order.
fn answers(e: &Engine) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    let mut push = |k: String, v: String| out.push((k, v));
    let s = e.snapshot();
    push("list".into(), format!("{:?}", s.list_traces(&list_all())));
    for (what, q) in [
        (
            "svc1",
            nwdb_engine::ListQuery {
                service: Some("svc1".into()),
                ..list_all()
            },
        ),
        (
            "error",
            nwdb_engine::ListQuery {
                error: Some(true),
                ..list_all()
            },
        ),
        (
            "model",
            nwdb_engine::ListQuery {
                model: Some("m1".into()),
                ..list_all()
            },
        ),
        (
            "window",
            nwdb_engine::ListQuery {
                from_ns: 1_000,
                to_ns: 2_000,
                limit: 4,
                ..list_all()
            },
        ),
        (
            "annotated",
            nwdb_engine::ListQuery {
                annotation: Some(filter("q")),
                ..list_all()
            },
        ),
    ] {
        push(format!("list {what}"), format!("{:?}", s.list_traces(&q)));
    }
    for t in 1..=18u128 {
        let spans = s.get_trace(tid(t)).unwrap().map(|b| {
            let mut v = from_batches(&b);
            v.sort_by_key(|x| x.span);
            v
        });
        push(format!("trace {t}"), format!("{spans:?}"));
        push(
            format!("annotations {t}"),
            format!("{:?}", brief(&shown(e, t))),
        );
    }
    push(
        "tokens".into(),
        format!(
            "{:?}",
            s.aggregate_tokens(&nwdb_engine::AggQuery {
                from_ns: i64::MIN,
                to_ns: i64::MAX,
                operation: None,
            })
        ),
    );
    for text in ["alpha7", "worker", "\"handled by\"", "round1 alpha1"] {
        let q = SearchQuery {
            query: parse(text).unwrap(),
            from_ns: i64::MIN,
            to_ns: i64::MAX,
            limit: 1_000,
        };
        push(format!("search {text}"), format!("{:?}", s.search(&q)));
    }
    let logs = all_logs();
    push("logs".into(), format!("{:?}", page_all_logs(&s, &logs)));
    for (what, q) in [
        (
            "needle1",
            nwdb_engine::LogQuery {
                text: Some(parse("needle1").unwrap()),
                ..all_logs()
            },
        ),
        (
            "phrase",
            nwdb_engine::LogQuery {
                text: Some(parse("\"of round 2\"").unwrap()),
                ..all_logs()
            },
        ),
        (
            "of a trace",
            nwdb_engine::LogQuery {
                trace_id: Some(tid(3)),
                ..all_logs()
            },
        ),
        (
            "svc0",
            nwdb_engine::LogQuery {
                service: Some("svc0".into()),
                ..all_logs()
            },
        ),
    ] {
        push(
            format!("logs {what}"),
            format!("{:?}", page_all_logs(&s, &q)),
        );
    }
    let w = nwdb_core::METRIC_WINDOW_NS;
    for f in [
        nwdb_engine::MetricFn::Last,
        nwdb_engine::MetricFn::Max,
        nwdb_engine::MetricFn::Count,
    ] {
        let a = query_all(&s, "m", (0, 3 * w, w), f);
        push(
            format!("metric {f:?}"),
            a.map_or_else(|e| e.to_string(), |a| answer_text(&a)),
        );
    }
    push(
        "series".into(),
        format!("{:?}", series_of(&s, "m", 0, 3 * w)),
    );
    out
}

fn counts_line(c: &nwdb_store::Counts) -> String {
    format!("{c:?}")
}

#[test]
fn a_node_with_an_empty_disk_answers_what_the_first_engine_answered() {
    let b = Bucket::memory();
    let d1 = tempfile::tempdir().unwrap();
    let e = open(mo(d1.path(), &b, u64::MAX));
    fill(&e);
    merge_all(&e);
    let want = answers(&e);
    assert!(e.stats().merges_done > 0);
    e.shutdown().unwrap();
    let objects = b.part_objects();
    let named = b.manifest().parts.len();
    assert!(named >= 4, "{named}");

    let d2 = tempfile::tempdir().unwrap();
    let mut o = mo(d2.path(), &b, u64::MAX);
    o.store.as_mut().unwrap().take_over = true;
    let e2 = open(o);
    let started = e2.request_counts().unwrap();
    eprintln!(
        "start from an empty disk, {named} parts: {}",
        counts_line(&started)
    );
    assert_eq!(started.puts, 0, "the start uploaded");
    assert_eq!(started.deletes, 0, "the start deleted");
    assert!(
        local_part_dirs(d2.path()).is_empty(),
        "the start copied a part to the disk"
    );
    assert_eq!(answers(&e2), want);
    assert_eq!(b.part_objects(), objects, "a part object changed");
    e2.shutdown().unwrap();
}

/// A part per window, `n` windows, so no merge applies.
fn n_parts(dir: &std::path::Path, b: &Bucket, n: i64) {
    let e = open(mo(dir, b, u64::MAX));
    for w in 0..n {
        ingest(&e, &[TSpan::new(w as u128 + 1, 1, w * 1_000 + 5).root()]).unwrap();
        e.flush().unwrap();
    }
    e.shutdown().unwrap();
}

#[test]
fn what_a_start_from_an_empty_disk_asks_of_the_bucket_grows_with_the_parts() {
    let mut per = Vec::new();
    for n in [2i64, 8, 16] {
        let b = Bucket::memory();
        let d1 = tempfile::tempdir().unwrap();
        n_parts(d1.path(), &b, n);
        let d2 = tempfile::tempdir().unwrap();
        let mut o = mo(d2.path(), &b, u64::MAX);
        o.store.as_mut().unwrap().take_over = true;
        let e = open(o);
        let c = e.request_counts().unwrap();
        eprintln!(
            "start from an empty disk, {n} span parts: {}",
            counts_line(&c)
        );
        assert_eq!(c.puts, 0);
        assert_eq!(c.deletes, 0);
        // The manifest's listing, the check of the parts, the claim's read-back
        // and the sweep.
        assert_eq!(c.lists, 4, "{c:?}");
        assert_eq!(c.gets, 1, "{c:?}");
        assert_eq!(c.conditional_puts, 1, "{c:?}");
        per.push((n as u64, c.reads()));
        assert_eq!(traces(&e).len() as i64, n);
        e.shutdown().unwrap();
    }
    // Every part costs the same handful of ranged reads and nothing else
    // grows with the number of parts.
    let (n0, r0) = per[0];
    let (n1, r1) = per[2];
    let per_part = (r1 - r0) / (n1 - n0);
    assert_eq!(per_part, 10, "{per:?}");
    assert_eq!(
        r0 - per_part * n0,
        r1 - per_part * n1,
        "not linear: {per:?}"
    );
}

#[test]
fn the_same_answers_with_every_part_off_the_local_disk() {
    let ld = tempfile::tempdir().unwrap();
    let le = open(lo(ld.path()));
    fill(&le);
    merge_all(&le);
    let want = answers(&le);
    le.shutdown().unwrap();

    let b = Bucket::memory();
    let d = tempfile::tempdir().unwrap();
    let e = open(mo(d.path(), &b, u64::MAX));
    fill(&e);
    merge_all(&e);
    assert_eq!(answers(&e), want, "bucket mode, parts on the disk");
    e.shutdown().unwrap();

    // Reopened with no room on the disk: the first pass evicts every part.
    let e = open(mo(d.path(), &b, 0));
    e.run_maintenance().unwrap();
    assert!(local_part_dirs(d.path()).is_empty());
    assert_eq!(parts_bytes(d.path()), 0);
    let before = e.request_counts().unwrap();
    let got = answers(&e);
    let after = e.request_counts().unwrap();
    assert_eq!(got, want, "every part off the local disk");
    assert!(
        after.reads() > before.reads(),
        "the queries read nothing from the bucket"
    );
    assert_eq!(after.puts, before.puts);
    e.shutdown().unwrap();
}

#[test]
fn a_trace_by_id_on_an_evicted_part_costs_requests_once() {
    let b = Bucket::memory();
    let d = tempfile::tempdir().unwrap();
    let e = open(mo(d.path(), &b, u64::MAX));
    fill(&e);
    merge_all(&e);
    e.shutdown().unwrap();
    let e = open(mo(d.path(), &b, 0));
    e.run_maintenance().unwrap();
    assert!(local_part_dirs(d.path()).is_empty());

    let c0 = e.request_counts().unwrap();
    let cold = e.get_trace(tid(7)).unwrap().unwrap();
    let c1 = e.request_counts().unwrap();
    let warm = e.get_trace(tid(7)).unwrap().unwrap();
    let c2 = e.request_counts().unwrap();
    eprintln!(
        "trace by id, evicted, cold: {} requests ({} ranges), {} bytes; warm: {} requests",
        c1.reads() - c0.reads(),
        (c1.ranges - c0.ranges),
        c1.bytes_down - c0.bytes_down,
        c2.reads() - c1.reads()
    );
    assert_eq!(from_batches(&cold).len(), from_batches(&warm).len());
    assert!(c1.reads() > c0.reads(), "a cold read asked nothing");
    assert_eq!(c2.reads(), c1.reads(), "a warm read asked the bucket");
    e.shutdown().unwrap();
}

/// A database with one flushed part, shut down.
fn one_part(dir: &std::path::Path, b: &Bucket) -> (u64, String, u64) {
    let e = open(mo(dir, b, u64::MAX));
    ingest(&e, &one(1)).unwrap();
    e.shutdown().unwrap();
    let m = b.manifest();
    let p = &m.parts[0];
    let (name, size) = p.files.iter().next().unwrap();
    (p.part_id, name.clone(), *size)
}

#[test]
fn a_remote_part_whose_object_is_missing_or_changed_refuses_the_start() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let (id, name, size) = one_part(dir.path(), &b);
    // The part is remote on the next start: its directory is gone.
    std::fs::remove_dir_all(dir.path().join("parts").join(part_dir_name(id))).unwrap();
    let key = format!("parts/{}/{name}", part_dir_name(id));
    let original = b.raw.get(&key).unwrap().unwrap();
    let versions = b.versions();
    let local = tree(dir.path());

    b.raw.delete(std::slice::from_ref(&key)).unwrap();
    let err = open_err(mo(dir.path(), &b, u64::MAX));
    assert!(
        matches!(&err, Error::Corrupt(m) if m.contains(&key) && m.contains("missing")),
        "{err}"
    );
    assert_eq!(b.versions(), versions);
    assert_eq!(tree(dir.path()), local);

    b.put(&key, &vec![0u8; size as usize + 3]);
    let err = open_err(mo(dir.path(), &b, u64::MAX));
    assert!(
        matches!(&err, Error::Corrupt(m) if m.contains(&key) && m.contains(&format!("{}", size + 3))),
        "{err}"
    );

    b.put(&key, &original);
    let e = open(mo(dir.path(), &b, u64::MAX));
    assert_eq!(traces(&e), [1u128].into_iter().collect());
    e.shutdown().unwrap();
}

#[test]
fn a_partial_local_directory_of_a_named_part_is_removed_and_the_part_read_remotely() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let (id, name, _) = one_part(dir.path(), &b);
    let pd = dir.path().join("parts").join(part_dir_name(id));
    std::fs::remove_file(pd.join(&name)).unwrap();
    let e = open(mo(dir.path(), &b, u64::MAX));
    assert!(!pd.exists(), "the partial directory was left");
    assert_eq!(traces(&e), [1u128].into_iter().collect());
    assert!(
        e.request_counts().unwrap().reads() > 0,
        "the part was read from the disk"
    );
    e.shutdown().unwrap();
}

/// Two parts in one window, merged: returns their ids and the engine.
fn two_parts_then_merge(dir: &std::path::Path, b: &Bucket) -> (Engine, Vec<u64>) {
    let e = open(mo(dir, b, u64::MAX));
    for t in 1..=2u128 {
        ingest(&e, &[TSpan::new(t, 1, 5).root()]).unwrap();
        e.flush().unwrap();
    }
    let inputs: Vec<u64> = b.manifest().parts.iter().map(|p| p.part_id).collect();
    assert_eq!(inputs.len(), 2);
    (e, inputs)
}

fn has_objects(b: &Bucket, id: u64) -> bool {
    b.part_ids().contains(&id)
}

#[test]
fn merged_away_parts_are_deleted_once_no_snapshot_holds_them() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let (e, inputs) = two_parts_then_merge(dir.path(), &b);
    let snap = e.snapshot();
    e.run_maintenance().unwrap();
    assert_eq!(e.stats().merges_done, 1);
    let named: BTreeSet<u64> = b.manifest().parts.iter().map(|p| p.part_id).collect();
    assert_eq!(named.len(), 1);
    for id in &inputs {
        assert!(!named.contains(id));
        assert!(
            has_objects(&b, *id),
            "{id} deleted while a snapshot holds it"
        );
    }
    // The snapshot still reads them.
    assert_eq!(snap.list_traces(&list_all()).unwrap().len(), 2);

    // Dropping the snapshot is not enough: the pass deletes.
    drop(snap);
    for id in &inputs {
        assert!(has_objects(&b, *id), "deleted outside a pass");
    }
    e.run_maintenance().unwrap();
    for id in &inputs {
        assert!(!has_objects(&b, *id), "{id} was not deleted");
    }
    b.assert_parts_are_exactly_the_manifest("after the delete");
    e.shutdown().unwrap();
    // After a restart the bucket's parts are the manifest's parts.
    open(mo(dir.path(), &b, u64::MAX)).shutdown().unwrap();
    b.assert_parts_are_exactly_the_manifest("after the restart");
}

#[test]
fn a_failed_delete_is_retried_by_a_later_pass() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let (e, inputs) = two_parts_then_merge(dir.path(), &b);
    b.faulty.fail_next(Call::Delete, Fault::Before);
    e.run_maintenance().unwrap();
    assert_eq!(e.stats().merges_done, 1);
    // One delete call per part: the failed one left its part's objects.
    assert!(
        inputs.iter().any(|id| has_objects(&b, *id)),
        "the failed delete deleted"
    );
    assert!(!e.stats().fatal);
    e.run_maintenance().unwrap();
    for id in &inputs {
        assert!(!has_objects(&b, *id), "{id}: not retried");
    }
    e.shutdown().unwrap();
}

#[test]
fn a_clean_shutdown_deletes_what_a_snapshot_held_back() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let (e, inputs) = two_parts_then_merge(dir.path(), &b);
    let snap = e.snapshot();
    e.run_maintenance().unwrap();
    drop(snap);
    e.shutdown().unwrap();
    for id in &inputs {
        assert!(!has_objects(&b, *id), "{id}: shutdown left it");
    }
}

#[test]
fn a_snapshot_taken_before_retention_removed_an_evicted_part_reads_it_to_the_end() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(10_000));
    let with_clock = |o: &mut EngineOptions| {
        let n = now.clone();
        o.retention = Some(Duration::from_nanos(20_000));
        o.clock = Some(Arc::new(move || n.load(Ordering::SeqCst)));
    };
    let mut o = mo(dir.path(), &b, 0);
    with_clock(&mut o);
    let e = open(o);
    ingest(&e, &[TSpan::new(1, 1, 100).root()]).unwrap();
    ingest(&e, &[TSpan::new(2, 1, 5_100).root()]).unwrap();
    e.flush().unwrap();
    e.run_maintenance().unwrap();
    assert!(
        local_part_dirs(dir.path()).is_empty(),
        "the parts are local"
    );
    let old: Vec<u64> = b
        .manifest()
        .parts
        .iter()
        .filter(|p| p.window_start_ns == 0)
        .map(|p| p.part_id)
        .collect();
    assert_eq!(old.len(), 1);
    let snap = e.snapshot();

    now.store(22_000, Ordering::SeqCst);
    e.run_maintenance().unwrap();
    assert_eq!(b.manifest().parts.len(), 1, "retention removed nothing");
    assert!(has_objects(&b, old[0]), "deleted while a snapshot holds it");
    // The snapshot reads the removed, evicted part from the bucket.
    let got = snap.get_trace(tid(1)).unwrap().unwrap();
    assert_eq!(from_batches(&got).len(), 1);
    assert_eq!(snap.list_traces(&list_all()).unwrap().len(), 2);
    assert_eq!(traces(&e), [2u128].into_iter().collect());

    drop(snap);
    e.run_maintenance().unwrap();
    assert!(!has_objects(&b, old[0]), "not deleted after the snapshot");
    b.assert_parts_are_exactly_the_manifest("after retention");
    e.shutdown().unwrap();
}

/// Total bytes of the committed parts of the manifest.
fn named_bytes(b: &Bucket) -> u64 {
    b.manifest().parts.iter().map(|p| p.size_bytes()).sum()
}

fn big_span(t: u128, w: i64) -> TSpan {
    let mut s = TSpan::new(t, 1, w * 1_000 + 5).root();
    s.attrs = (0..40)
        .map(|i| format!("line {i} of trace {t} with some words to keep it from squeezing"))
        .collect::<Vec<_>>()
        .join("\n")
        .into_bytes();
    s
}

#[test]
fn the_local_tier_stays_under_its_bound_and_gives_up_the_oldest_windows_first() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let e = open(mo(dir.path(), &b, u64::MAX));
    for w in 0..8i64 {
        ingest(&e, &[big_span(w as u128 + 1, w)]).unwrap();
        e.flush().unwrap();
    }
    e.shutdown().unwrap();
    let total = named_bytes(&b);
    assert_eq!(parts_bytes(dir.path()), total);

    let bound = total / 2;
    let e = open(mo(dir.path(), &b, bound));
    e.run_maintenance().unwrap();
    let on_disk = parts_bytes(dir.path());
    assert!(on_disk <= bound, "{on_disk} bytes on disk, bound {bound}");
    assert!(on_disk > 0, "everything was evicted");
    // The parts that stayed are the newest windows.
    let local: BTreeSet<String> = local_part_dirs(dir.path()).into_iter().collect();
    let mut kept = Vec::new();
    let mut gone = Vec::new();
    for p in &b.manifest().parts {
        if local.contains(&part_dir_name(p.part_id)) {
            kept.push(p.window_start_ns);
        } else {
            gone.push(p.window_start_ns);
        }
    }
    assert!(!gone.is_empty() && !kept.is_empty());
    assert!(
        gone.iter().max() < kept.iter().min(),
        "kept {kept:?}, evicted {gone:?}"
    );
    // Evicted or not, every trace answers.
    assert_eq!(traces(&e).len(), 8);
    for t in 1..=8u128 {
        assert_eq!(
            from_batches(&e.get_trace(tid(t)).unwrap().unwrap()).len(),
            1
        );
    }
    // Nothing is left over from the eviction.
    assert!(
        local_part_dirs(dir.path())
            .iter()
            .all(|n| !n.ends_with(".tmp"))
    );
    e.shutdown().unwrap();
}

#[test]
fn queries_never_fail_or_differ_while_parts_are_evicted() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let e = open(mo(dir.path(), &b, u64::MAX));
    for w in 0..6i64 {
        ingest(&e, &[big_span(w as u128 + 1, w)]).unwrap();
        e.flush().unwrap();
    }
    e.shutdown().unwrap();
    let bound = named_bytes(&b) / 3;
    let mut o = mo(dir.path(), &b, bound);
    o.flush_interval = Duration::from_secs(3600);
    let e = open(o);

    let known: Arc<Mutex<Vec<u128>>> = Arc::new(Mutex::new((1..=6).collect()));
    let stop = Arc::new(AtomicBool::new(false));
    let readers: Vec<_> = (0..3)
        .map(|r| {
            let (e, known, stop) = (e.clone(), known.clone(), stop.clone());
            std::thread::spawn(move || {
                let mut rounds = 0u64;
                while !stop.load(Ordering::SeqCst) {
                    let ids = known.lock().unwrap().clone();
                    let listed = traces(&e);
                    for t in &ids {
                        assert!(listed.contains(t), "reader {r}: trace {t} is not listed");
                    }
                    let t = ids[(rounds as usize + r) % ids.len()];
                    let got = e
                        .get_trace(tid(t))
                        .unwrap_or_else(|err| panic!("reader {r}: trace {t}: {err}"))
                        .unwrap_or_else(|| panic!("reader {r}: trace {t} is gone"));
                    let mut spans = from_batches(&got);
                    assert_eq!(spans.len(), 1);
                    let s = spans.pop().unwrap();
                    let w = ids.iter().position(|x| *x == t).unwrap() as i64;
                    assert_eq!(s.attrs, big_span(t, w).attrs, "reader {r}: trace {t}");
                    rounds += 1;
                }
                rounds
            })
        })
        .collect();
    // Writing more makes every flush's pass evict the oldest parts again.
    for w in 6..14i64 {
        ingest(&e, &[big_span(w as u128 + 1, w)]).unwrap();
        e.flush().unwrap();
        e.run_maintenance().unwrap();
        known.lock().unwrap().push(w as u128 + 1);
    }
    stop.store(true, Ordering::SeqCst);
    let rounds: u64 = readers.into_iter().map(|h| h.join().unwrap()).sum();
    assert!(rounds > 0);
    assert!(parts_bytes(dir.path()) <= bound);
    assert!(!e.stats().fatal);
    e.shutdown().unwrap();
}

#[test]
fn a_merge_with_an_evicted_input_is_skipped_and_one_with_local_inputs_runs() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let e = open(mo(dir.path(), &b, u64::MAX));
    // Two parts in window 0 and two in window 5, merging not yet run.
    for (t, w) in [(1u128, 0i64), (2, 0), (3, 5), (4, 5)] {
        ingest(&e, &[big_span(t, w)]).unwrap();
        e.flush().unwrap();
    }
    e.shutdown().unwrap();
    let m = b.manifest();
    let newer: u64 = m
        .parts
        .iter()
        .filter(|p| p.window_start_ns == 5_000)
        .map(|p| p.size_bytes())
        .sum();
    let old_ids: BTreeSet<u64> = m
        .parts
        .iter()
        .filter(|p| p.window_start_ns == 0)
        .map(|p| p.part_id)
        .collect();

    // Room for the newer window only: the older one leaves the disk first.
    let e = open(mo(dir.path(), &b, newer));
    e.run_maintenance().unwrap();
    assert_eq!(e.stats().merges_done, 1, "the window on the disk merges");
    let now: BTreeSet<u64> = b.manifest().parts.iter().map(|p| p.part_id).collect();
    assert!(
        old_ids.is_subset(&now),
        "a window with evicted parts was merged"
    );
    assert_eq!(now.len(), 3);
    assert_eq!(traces(&e).len(), 4);
    e.shutdown().unwrap();
}

#[test]
fn a_part_renamed_for_eviction_and_not_removed_is_cleaned_up_at_the_next_start() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let (id, ..) = one_part(dir.path(), &b);
    // What a crash after the rename leaves.
    let pd = dir.path().join("parts");
    std::fs::rename(
        pd.join(part_dir_name(id)),
        pd.join(format!("{}.tmp", part_dir_name(id))),
    )
    .unwrap();
    let e = open(mo(dir.path(), &b, u64::MAX));
    assert!(
        local_part_dirs(dir.path()).is_empty(),
        "{:?}",
        local_part_dirs(dir.path())
    );
    assert_eq!(traces(&e), [1u128].into_iter().collect());
    e.shutdown().unwrap();
}

#[test]
fn a_crash_after_an_eviction_restarts_with_the_part_remote() {
    let dir = tempfile::tempdir().unwrap();
    let b = Bucket::file();
    let env = vec![
        ("NWDB_ABORT_AT", format!("{:?}:1", Stage::PartEvicted)),
        ("NWDB_STORE_URL", b.url()),
        ("NWDB_LOCAL_BYTES", "1".to_string()),
    ];
    let run = support::run_child(dir.path(), 0, 0, &env, None);
    run.assert_aborted_at("PartEvicted");
    assert!(!run.acked.is_empty());
    let acked: BTreeSet<u64> = run.acked.iter().copied().collect();
    let named = b.manifest();
    assert!(!named.parts.is_empty());
    b.assert_named_parts_present("after the crash");

    // The part that was evicted has no directory and no leftover name.
    let dirs = local_part_dirs(dir.path());
    assert!(dirs.iter().all(|n| !n.ends_with(".tmp")), "{dirs:?}");
    assert!(
        named
            .parts
            .iter()
            .any(|p| !dirs.contains(&part_dir_name(p.part_id))),
        "no part left the disk"
    );
    let e = open(mo(dir.path(), &b, u64::MAX));
    let present = support::present_ids(&e);
    for id in &acked {
        assert!(present.contains(id), "acknowledged record {id} is lost");
    }
    assert!(
        e.request_counts().unwrap().reads() > 0,
        "nothing was read remotely"
    );
    e.shutdown().unwrap();
    b.assert_parts_are_exactly_the_manifest("after the restart");
}

#[test]
fn a_failed_ranged_read_fails_that_query_only() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let e = open(mo(dir.path(), &b, u64::MAX));
    fill(&e);
    merge_all(&e);
    e.shutdown().unwrap();
    let e = open(mo(dir.path(), &b, 0));
    e.run_maintenance().unwrap();
    assert!(local_part_dirs(dir.path()).is_empty());

    // Every read of the next query fails, whichever call it makes.
    for n in 1..=8 {
        b.faulty.fail_nth(
            Call::GetRange,
            b.faulty.calls(Call::GetRange) + n,
            Fault::Before,
        );
        b.faulty.fail_nth(
            Call::GetRanges,
            b.faulty.calls(Call::GetRanges) + n,
            Fault::Before,
        );
    }
    let err = e
        .snapshot()
        .list_traces(&list_all())
        .expect_err("the query succeeded although every read failed");
    assert!(
        !matches!(err, Error::Corrupt(_) | Error::Fatal(_)),
        "a failed fetch read as {err:?}"
    );
    assert!(!e.stats().fatal);
    // Later queries use up the failures that are left, then the same query
    // works and answers as it did.
    let mut listed = None;
    for _ in 0..40 {
        match e.snapshot().list_traces(&list_all()) {
            Ok(v) => {
                listed = Some(v);
                break;
            }
            Err(err) => assert!(
                !matches!(err, Error::Corrupt(_) | Error::Fatal(_)),
                "a failed fetch read as {err:?}"
            ),
        }
    }
    assert_eq!(listed.expect("the query never succeeded").len(), 18);
    assert!(e.stats().last_compaction_error.is_none());
    e.run_maintenance().unwrap();
    e.shutdown().unwrap();
}

#[test]
fn an_unreachable_bucket_refuses_the_start_and_changes_nothing() {
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let e = open(mo(dir.path(), &b, u64::MAX));
    ingest(&e, &one(1)).unwrap();
    e.flush().unwrap();
    ingest(&e, &one(2)).unwrap();
    drop(e);
    let local = tree(dir.path());
    let objects = b.snapshot();
    for call in [Call::List, Call::Get, Call::GetRange, Call::GetRanges] {
        for n in 1..=40 {
            b.faulty
                .fail_nth(call, b.faulty.calls(call) + n, Fault::Before);
        }
    }
    let err = open_err(mo(dir.path(), &b, u64::MAX));
    assert!(!matches!(err, Error::Corrupt(_)), "{err:?}");
    assert_eq!(tree(dir.path()), local, "the disk changed");
    assert_eq!(b.snapshot(), objects, "the bucket changed");
}

#[test]
fn a_second_engine_on_an_empty_disk_fences_the_first_and_nothing_it_names_is_deleted() {
    let b = Bucket::memory();
    let d1 = tempfile::tempdir().unwrap();
    let (e1, inputs) = two_parts_then_merge(d1.path(), &b);
    // A merge whose inputs a snapshot holds: the first engine has deletes
    // waiting that its own last commit made due.
    let snap = e1.snapshot();
    e1.run_maintenance().unwrap();
    assert_eq!(e1.stats().merges_done, 1);

    let d2 = tempfile::tempdir().unwrap();
    let mut o = mo(d2.path(), &b, u64::MAX);
    o.store.as_mut().unwrap().take_over = true;
    let e2 = open(o);
    let spans = |e: &Engine| {
        let s = e.snapshot();
        (
            format!("{:?}", s.list_traces(&list_all())),
            (1..=2u128)
                .map(|t| from_batches(&s.get_trace(tid(t)).unwrap().unwrap()))
                .collect::<Vec<_>>(),
        )
    };
    let want = spans(&e2);
    let named = b.manifest();
    let named_ids: BTreeSet<u64> = named.parts.iter().map(|p| p.part_id).collect();

    // The snapshot goes; the first engine's pass deletes the parts its own
    // commit removed, and nothing else.
    drop(snap);
    e1.run_maintenance().unwrap();
    for id in &inputs {
        assert!(!has_objects(&b, *id));
    }
    b.assert_named_parts_present("after the first engine's deletes");
    assert_eq!(b.manifest().parts.len(), named_ids.len());
    assert_eq!(spans(&e2), want);

    // Its next commit is fatal.
    ingest(&e1, &one(9)).unwrap();
    assert!(e1.flush().is_err());
    assert!(e1.stats().fatal);
    b.assert_named_parts_present("after the fenced flush");
    assert_eq!(spans(&e2), want);
    drop(e1);
    e2.shutdown().unwrap();
}

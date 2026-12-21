//! `Snapshot::whole_traces` at its edges: odd ranges and timestamps, the
//! engine changing under a walk, the caps against what is really read, the
//! memory a walk holds, stops and errors in each phase, and a randomised
//! comparison with the engine's own reads under flushes, merges and retention.

mod bucket_support;
mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use bucket_support::{Bucket, bopts, local_part_dirs};
use common::*;
use nwdb_core::{Error, Result, TraceId, col, span_schema};
use nwdb_engine::{Engine, ListQuery, ScanLimits, Snapshot, WholeLimits, WholeStats};
use nwdb_store::testing::{Call, Fault};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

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

fn all_columns() -> Vec<String> {
    span_schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

type Walked = BTreeMap<u128, Vec<TSpan>>;

/// Walks with every column and reads each trace back into spans; a trace
/// handed out twice or a span twice in one trace fails here.
fn try_walk(snap: Snapshot, from: i64, to: i64, l: &WholeLimits) -> Result<(Walked, WholeStats)> {
    let names = all_columns();
    let cols: Vec<&str> = names.iter().map(String::as_str).collect();
    let mut out = Walked::new();
    let stats = snap.whole_traces(from, to, &cols, l, |t| {
        let id = u128::from_be_bytes(t.trace_id.0);
        let all: Vec<Vec<TSpan>> = t
            .batches
            .iter()
            .map(|b| from_batches(std::slice::from_ref(b)))
            .collect();
        let mut seen = BTreeSet::new();
        let mut spans = Vec::new();
        for &(b, r) in t.rows {
            let s = all[b as usize][r as usize].clone();
            assert_eq!(s.trace, id, "a row of another trace");
            assert!(seen.insert(s.span), "span {} of trace {id} twice", s.span);
            spans.push(s);
        }
        spans.sort_by_key(|s| (s.start, s.span));
        assert!(out.insert(id, spans).is_none(), "trace {id} twice");
        Ok(())
    })?;
    Ok((out, stats))
}

fn walk(snap: &Snapshot, from: i64, to: i64) -> (Walked, WholeStats) {
    try_walk(snap.clone(), from, to, &limits()).unwrap()
}

fn expected(m: &Model, from: i64, to: i64) -> Walked {
    let mut by_trace: Walked = BTreeMap::new();
    for s in m.unique() {
        by_trace.entry(s.trace).or_default().push(s.clone());
    }
    by_trace.retain(|_, v| {
        let start = v.iter().map(|s| s.start).min().unwrap();
        start >= from && start < to
    });
    for v in by_trace.values_mut() {
        v.sort_by_key(|s| (s.start, s.span));
    }
    by_trace
}

fn listed(snap: &Snapshot, from: i64, to: i64) -> BTreeSet<u128> {
    let q = ListQuery {
        from_ns: from,
        to_ns: to,
        ..list_all()
    };
    snap.list_traces(&q)
        .unwrap()
        .iter()
        .map(|s| u128::from_be_bytes(s.trace_id.0))
        .collect()
}

fn check(snap: &Snapshot, m: &Model, from: i64, to: i64, what: &str) -> WholeStats {
    let (got, stats) = walk(snap, from, to);
    assert_eq!(got, expected(m, from, to), "{what}: [{from}, {to})");
    assert_eq!(
        got.keys().copied().collect::<BTreeSet<_>>(),
        listed(snap, from, to),
        "{what}: the ids of list_traces for [{from}, {to})"
    );
    assert_eq!(stats.traces, got.len() as u64, "{what}");
    assert_eq!(
        stats.spans,
        got.values().map(|v| v.len() as u64).sum::<u64>(),
        "{what}"
    );
    stats
}

/// The walk of `[from, to)` is the trace list's ids and `get_trace` of each,
/// field for field: the engine's own reads are the model.
fn agrees_with_the_reads(snap: &Snapshot, from: i64, to: i64, what: &str) -> WholeStats {
    let (got, st) = walk(snap, from, to);
    assert_eq!(
        got.keys().copied().collect::<BTreeSet<_>>(),
        listed(snap, from, to),
        "{what}: [{from}, {to})"
    );
    for (t, spans) in &got {
        let mut want = from_batches(&snap.get_trace(TraceId(t.to_be_bytes())).unwrap().unwrap());
        want.sort_by_key(|s| (s.start, s.span));
        assert_eq!(spans, &want, "{what}: trace {t}");
    }
    st
}

fn span(trace: u128, id: u64, start: i64, tag: &str) -> TSpan {
    let mut s = TSpan::new(trace, id, start);
    s.name = format!("{tag}-{trace}-{id}");
    s.service = Some(format!("svc-{tag}"));
    s
}

fn ing(e: &Engine, m: &mut Model, spans: &[TSpan]) {
    ingest(e, spans).unwrap();
    m.add(spans);
}

/// Runs `f` on its own thread and fails if it takes a minute: what a walk's
/// callback starts must not wait for the walk.
fn within<T: Send + 'static>(what: &str, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(Duration::from_secs(60))
        .unwrap_or_else(|_| panic!("{what} waited for the walk"))
}

#[test]
fn membership_edges_match_the_model_and_the_list() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut m = Model::default();
    // An empty engine walks nothing.
    let (got, st) = walk(&e.snapshot(), i64::MIN, i64::MAX);
    assert!(got.is_empty());
    assert_eq!(
        st,
        WholeStats {
            covered_from_ns: i64::MIN,
            ..WholeStats::default()
        }
    );
    // Only the buffer.
    ing(&e, &mut m, &[span(9, 1, 7_000, "buf")]);
    check(&e.snapshot(), &m, i64::MIN, i64::MAX, "only the buffer");

    // Trace 1: three flushes into three windows, its earliest span last, in
    // the part written last.
    ing(&e, &mut m, &[span(1, 2, 2_500, "a")]);
    e.flush().unwrap();
    ing(&e, &mut m, &[span(1, 3, 1_500, "b")]);
    e.flush().unwrap();
    ing(&e, &mut m, &[span(1, 1, 500, "c")]);
    e.flush().unwrap();
    // Trace 2: two spans in a part, its earliest span in the buffer.
    ing(
        &e,
        &mut m,
        &[span(2, 2, 3_100, "a"), span(2, 3, 3_200, "a")],
    );
    e.flush().unwrap();
    // Trace 3: one span id in two parts, arrived in order, and in the buffer.
    ing(&e, &mut m, &[span(3, 1, 4_000, "first")]);
    e.flush().unwrap();
    ing(
        &e,
        &mut m,
        &[span(3, 1, 4_000, "second"), span(3, 2, 4_010, "x")],
    );
    e.flush().unwrap();
    // Trace 4: a negative and a zero start; trace 5 is in a part and in the
    // buffer with spans before and after window boundaries.
    ing(&e, &mut m, &[span(4, 1, -1_500, "n"), span(4, 2, 0, "z")]);
    ing(&e, &mut m, &[span(5, 2, 999, "p")]);
    e.flush().unwrap();
    ing(
        &e,
        &mut m,
        &[
            span(2, 1, 3_000, "late"),
            span(3, 1, 4_000, "third"),
            span(5, 1, 1_000, "q"),
            span(6, 1, 6_000, "buf"),
        ],
    );
    let snap = e.snapshot();
    let starts = [
        -1_500i64, 0, 500, 999, 1_000, 1_500, 2_500, 3_000, 3_100, 4_000, 6_000, 7_000,
    ];
    let mut ranges = vec![
        (i64::MIN, i64::MAX),
        (i64::MIN, i64::MIN + 1),
        (i64::MAX - 1, i64::MAX),
        (-1_000_000, -10_000),
        (10_000, 20_000),
    ];
    for s in starts {
        ranges.extend([
            (s, s + 1),
            (s - 1, s),
            (s - 1, s + 1),
            (s + 1, i64::MAX),
            (i64::MIN, s),
            (s, i64::MAX),
        ]);
    }
    for (from, to) in ranges {
        check(&snap, &m, from, to, "membership");
    }
}

/// Starts at the ends of `i64`: the minute arithmetic of the plan and the
/// windows of the parts at the extremes.
#[test]
fn extreme_timestamps_match_the_model() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut m = Model::default();
    let lo = i64::MIN;
    let hi = i64::MAX - 20;
    ing(
        &e,
        &mut m,
        &[span(1, 1, lo, "lo"), span(1, 2, lo + 5, "lo")],
    );
    ing(&e, &mut m, &[span(2, 1, hi, "hi")]);
    ing(&e, &mut m, &[span(3, 1, -1, "m"), span(3, 2, hi - 1, "m")]);
    e.flush().unwrap();
    ing(
        &e,
        &mut m,
        &[span(2, 2, hi + 1, "hi2"), span(4, 1, hi - MINUTE, "b")],
    );
    let snap = e.snapshot();
    for (from, to) in [
        (i64::MIN, i64::MAX),
        (lo, lo + 1),
        (lo + 1, i64::MAX),
        (hi, i64::MAX),
        (hi + 1, i64::MAX),
        (-1, 0),
        (hi - MINUTE, hi),
    ] {
        check(&snap, &m, from, to, "extremes");
    }
    // A cap that keeps only the newest minute moves `covered_from` to a
    // minute boundary after the old data, and the answer is exact there.
    let mut l = limits();
    l.max_spans = 2;
    let (got, st) = try_walk(snap.clone(), i64::MIN, i64::MAX, &l).unwrap();
    assert_eq!(st.covered_from_ns.rem_euclid(MINUTE), 0, "{st:?}");
    assert!(st.covered_from_ns < i64::MAX - 20, "{st:?}");
    assert_eq!(got, expected(&m, st.covered_from_ns, i64::MAX));
}

/// The walk owns its snapshot: a flush, a merge and retention that removes
/// windows the walk has still to read, all run from inside its callback,
/// neither wait for it nor change its answer.
#[test]
fn flush_merge_and_retention_inside_the_callback_change_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(1_000));
    let mut o = compact_opts(dir.path());
    o.retention = Some(Duration::from_nanos(3_000));
    let clock = now.clone();
    o.clock = Some(Arc::new(move || clock.load(Ordering::SeqCst)));
    o.maintenance_interval = Duration::from_secs(3600);
    let e = open(o);
    let mut m = Model::default();
    for round in 0..3i64 {
        let spans: Vec<TSpan> = (0..4i64)
            .flat_map(|w| {
                (1..=3u128).map(move |t| {
                    span(
                        t + 10 * w as u128,
                        round as u64 + 1,
                        w * 1_000 + round * 10 + t as i64,
                        "r",
                    )
                })
            })
            .collect();
        ing(&e, &mut m, &spans);
        e.flush().unwrap();
    }
    ing(
        &e,
        &mut m,
        &[span(1, 9, 5, "late"), span(99, 1, 3_500, "buf")],
    );
    let snap = e.snapshot();
    let parts_before = local_part_dirs(dir.path()).len();
    let (want, _) = walk(&snap, i64::MIN, i64::MAX);
    assert_eq!(want, expected(&m, i64::MIN, i64::MAX));

    let mut calls = 0;
    let mut out = Walked::new();
    let names = all_columns();
    let cols: Vec<&str> = names.iter().map(String::as_str).collect();
    let engine = e.clone();
    let parts_dir = dir.path().to_path_buf();
    let mut parts_during = 0;
    let now2 = now.clone();
    let st = snap
        .clone()
        .whole_traces(i64::MIN, i64::MAX, &cols, &limits(), |t| {
            calls += 1;
            if calls == 1 {
                let e = engine.clone();
                let now = now2.clone();
                within("flush, merge and retention", move || {
                    e.flush().unwrap();
                    compact_fully(&e);
                    now.store(6_500, Ordering::SeqCst);
                    e.run_maintenance().unwrap();
                });
                parts_during = local_part_dirs(&parts_dir).len();
            }
            let all: Vec<Vec<TSpan>> = t
                .batches
                .iter()
                .map(|b| from_batches(std::slice::from_ref(b)))
                .collect();
            let mut spans: Vec<TSpan> = t
                .rows
                .iter()
                .map(|&(b, r)| all[b as usize][r as usize].clone())
                .collect();
            spans.sort_by_key(|s| (s.start, s.span));
            out.insert(u128::from_be_bytes(t.trace_id.0), spans);
            Ok(())
        })
        .unwrap();
    eprintln!("part directories before {parts_before}, during the walk {parts_during}; {st:?}");
    assert!(
        parts_during < parts_before,
        "the directories of the parts the walk reads are gone"
    );
    assert_eq!(out, want, "the answer of the snapshot");
}

/// The plan counts the evicted reads from memory; a part evicted after the
/// plan, while the walk runs, is counted when it is read, and the walk fails
/// with the "unavailable, try again" error when the count passes the cap.
/// Eviction may also run on its own after a flush, so the plan can already
/// see some parts off the disk; whatever it saw, the reads stay under the cap.
#[test]
fn eviction_during_the_walk_keeps_the_evicted_read_cap() {
    let b = Bucket::memory();
    let d = tempfile::tempdir().unwrap();
    let mut o = bopts(d.path(), &b);
    o.store.as_mut().unwrap().local_bytes = 0;
    o.maintenance_interval = Duration::from_secs(3600);
    let e = open(o);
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
    let snap = e.snapshot();
    let mut l = limits();
    l.max_evicted_reads = 1;
    let before = e.request_counts().unwrap().reads();
    let mut calls = 0;
    let engine = e.clone();
    let got = snap.whole_traces(0, 6 * MINUTE, &[col::SPAN_ID], &l, |_| {
        calls += 1;
        if calls == 1 {
            let e = engine.clone();
            within("eviction", move || e.run_maintenance().unwrap());
        }
        Ok(())
    });
    let reads = e.request_counts().unwrap().reads() - before;
    eprintln!("cap 1 evicted read; bucket reads {reads}; {got:?}");
    match got {
        // Everything was off the disk before the plan: nothing to show.
        Err(Error::InvalidArgument(_)) => {}
        Err(Error::Unavailable(m)) => {
            assert!(m.contains("left the disk"), "{m}");
        }
        Err(other) => panic!("{other}"),
        Ok(st) => assert!(
            st.evicted_reads <= l.max_evicted_reads,
            "evicted reads {} over the cap {}: {st:?}",
            st.evicted_reads,
            l.max_evicted_reads
        ),
    }
    e.shutdown().unwrap();
}

/// A stop set while a bucket read is slow ends the walk only after that
/// read: the overrun is one read of one holder. An unavailable bucket read
/// gives the error kind other reads give for it.
#[test]
fn stop_inside_a_slow_read_and_an_unavailable_read() {
    // Six traces, each with a half in each of two parts, both off the disk.
    let evicted = |d: &Path, b: &Bucket| {
        let mut o = bopts(d, b);
        o.store.as_mut().unwrap().local_bytes = 0;
        let e = open(o);
        for half in 0..2u64 {
            let spans: Vec<TSpan> = (0..6i64)
                .map(|k| TSpan::new(k as u128 + 1, half + 1, k * MINUTE + 100 + half as i64))
                .collect();
            ingest(&e, &spans).unwrap();
            e.flush().unwrap();
        }
        e.run_maintenance().unwrap();
        assert!(local_part_dirs(d).is_empty());
        e
    };
    let b = Bucket::memory();
    let d = tempfile::tempdir().unwrap();
    let e = evicted(d.path(), &b);
    b.faulty.delay(Call::GetRange, Duration::from_millis(400));
    b.faulty.delay(Call::GetRanges, Duration::from_millis(400));
    let l = limits();
    let stop = l.scan.stop.clone();
    let setter = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(150));
        stop.store(true, Ordering::SeqCst);
        Instant::now()
    });
    let got = e
        .snapshot()
        .whole_traces(0, 6 * MINUTE, &[col::SPAN_ID], &l, |_| Ok(()));
    let ended = Instant::now();
    let set_at = setter.join().unwrap();
    eprintln!(
        "stopped {:?} after the flag was set; {:?}",
        ended.saturating_duration_since(set_at),
        got.as_ref().map(|s| s.traces)
    );
    assert!(matches!(got, Err(Error::Unavailable(_))), "{got:?}");
    assert!(ended.saturating_duration_since(set_at) < Duration::from_secs(5));
    drop(e);

    // Another bucket, nothing cached yet: the next ranged read fails.
    let b = Bucket::memory();
    let d = tempfile::tempdir().unwrap();
    let e = evicted(d.path(), &b);
    let snap = e.snapshot();
    for call in [Call::GetRange, Call::GetRanges] {
        b.faulty.fail_next(call, Fault::Before);
    }
    let walked = snap
        .clone()
        .whole_traces(0, 6 * MINUTE, &[col::SPAN_ID], &limits(), |_| Ok(()));
    for call in [Call::GetRange, Call::GetRanges] {
        b.faulty.fail_next(call, Fault::Before);
    }
    let read = snap.get_trace(TraceId(6u128.to_be_bytes()));
    eprintln!(
        "walk: {walked:?}; get_trace: {:?}",
        read.as_ref().map(|r| r.is_some())
    );
    let (Err(w), Err(r)) = (&walked, &read) else {
        panic!("no failure: walk {walked:?}, read ok {}", read.is_ok());
    };
    assert_eq!(
        std::mem::discriminant(w),
        std::mem::discriminant(r),
        "{w} / {r}"
    );
    // The kind is `Io` carrying the bucket's unavailability, as for
    // `get_trace`; the server's status for it is its own mapping.
    e.shutdown().unwrap();
}

/// What the walk holds for the trace in hand is its rows, whatever their
/// size: one trace of 64 spans of 128 KiB each is held whole under a state
/// limit of 256 KiB. The span caps count spans, not bytes.
#[test]
fn a_trace_in_hand_is_bounded_in_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    for chunk in 0..8u64 {
        let spans: Vec<TSpan> = (0..8u64)
            .map(|k| {
                let mut s = span(1, chunk * 8 + k + 1, 100 + (chunk * 8 + k) as i64, "big");
                s.attrs = vec![b'a' + (k as u8); 128 << 10];
                s
            })
            .collect();
        ingest(&e, &spans).unwrap();
    }
    e.flush().unwrap();
    let mut l = limits();
    l.scan.state_bytes = 256 << 10;
    let mut held = 0usize;
    let got = e.snapshot().whole_traces(0, 1_000, &[col::ATTRS], &l, |t| {
        held = held.max(t.batches.iter().map(|b| b.get_array_memory_size()).sum());
        Ok(())
    });
    eprintln!(
        "state limit {} bytes, held for one trace {held} bytes, {got:?}",
        l.scan.state_bytes
    );
    match got {
        Err(Error::InvalidArgument(_)) => {}
        Ok(st) if st.traces_over_cap == 1 => {}
        Ok(_) => assert!(
            held <= 4 * l.scan.state_bytes,
            "one trace held {held} bytes under a state limit of {}",
            l.scan.state_bytes
        ),
        Err(other) => panic!("{other}"),
    }
}

/// Every buffered row is listed whatever the range (32 bytes a row), but the
/// copies of the traces outside the range are not chosen, so 20,000 rows that
/// start far outside it do not refuse a walk of a range that holds none of
/// them under a limit of 1 MiB.
#[test]
fn buffered_rows_outside_the_range_do_not_refuse_a_walk() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut m = Model::default();
    let parts: Vec<TSpan> = (1..=5u128)
        .map(|t| span(t, 1, 100 * t as i64, "p"))
        .collect();
    ing(&e, &mut m, &parts);
    e.flush().unwrap();
    let rows = 20_000u128;
    for chunk in 0..10u128 {
        let spans: Vec<TSpan> = (0..rows / 10)
            .map(|k| {
                let t = 1_000 + chunk * (rows / 10) + k;
                TSpan::new(t, 1, 10_000_000 + t as i64)
            })
            .collect();
        ingest(&e, &spans).unwrap();
    }
    let snap = e.snapshot();
    // The least state that lets the walk run, found by halving.
    let (mut lo, mut hi) = (1usize, 1usize << 30);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let mut l = limits();
        l.scan.state_bytes = mid;
        if try_walk(snap.clone(), 0, 1_000, &l).is_ok() {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    let buffered = e.stats().buffered_bytes;
    eprintln!(
        "{rows} buffered rows outside the range: the walk of [0, 1000) needs {lo} bytes of \
         state ({} a row); the buffer holds {buffered} bytes ({} a row)",
        lo as u128 / rows,
        buffered as u128 / rows
    );
    let mut l = limits();
    l.scan.state_bytes = 1 << 20;
    let (got, _) = try_walk(snap.clone(), 0, 1_000, &l)
        .unwrap_or_else(|err| panic!("a range without buffered traces: {err}"));
    assert_eq!(got, expected(&m, 0, 1_000));
}

/// A trace over the byte limit is dropped and counted with those over the
/// cap, and the walk goes on with the others. One trace of 64 spans of 128 KiB
/// is in one part; another is split over two parts, each half small enough but
/// the two together not.
#[test]
fn a_trace_over_the_byte_limit_is_dropped_and_the_walk_goes_on() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let big = |trace: u128, first: u64, n: u64| -> Vec<TSpan> {
        (0..n)
            .map(|k| {
                let mut s = TSpan::new(trace, first + k, 100 + (first + k) as i64);
                s.attrs = vec![b'a'; 128 << 10];
                s
            })
            .collect()
    };
    let mut spans = big(1, 1, 64);
    spans.extend((2..=4u128).map(|t| TSpan::new(t, 1, 200 + t as i64)));
    spans.extend(big(5, 1, 2));
    ingest(&e, &spans).unwrap();
    e.flush().unwrap();
    // The other half of trace 5, in a second part.
    ingest(&e, &big(5, 3, 2)).unwrap();
    e.flush().unwrap();
    let mut l = limits();
    l.scan.state_bytes = 320 << 10;
    let mut seen = BTreeSet::new();
    let st = e
        .snapshot()
        .whole_traces(0, 1_000, &[col::ATTRS], &l, |t| {
            seen.insert(u128::from_be_bytes(t.trace_id.0));
            Ok(())
        })
        .unwrap();
    assert_eq!(seen, BTreeSet::from([2, 3, 4]), "{st:?}");
    assert_eq!(st.traces_over_cap, 2, "{st:?}");
    assert_eq!(st.spans_in_traces_over_cap, 64 + 4, "{st:?}");
    assert_eq!(st.traces, 3);
    // The same limit with room for everything hands out all five.
    l.scan.state_bytes = 1 << 30;
    let (all, _) = try_walk(e.snapshot(), 0, 1_000, &l).unwrap();
    assert_eq!(all.len(), 5);
}

/// A buffer filled to its limit can be walked under a state limit in the
/// proportion the server has. The server's limit is 256 MiB and the engine's
/// default buffers hold up to 512 MiB (two flush thresholds of 256 MiB); here
/// both are divided by 256: 1 MiB of state, 2 MiB of buffer, and the flush
/// threshold is above the limit so that nothing flushes. The buffer is filled
/// with traces of `spans` small spans until the engine refuses more, and the
/// whole range is walked. The walk holds 32 bytes for each buffered row and
/// 1 KiB for each buffered batch (one for each request), and nothing for a
/// trace of its own, so the shape of the traces does not change what it
/// needs.
fn full_buffer_is_walkable(spans: u64) {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.max_buffered_bytes = 2 << 20;
    o.buffer_bytes = 4 << 20;
    let e = open(o);
    let mut traces = 0u128;
    // About 500 spans in each request: a request has a fixed cost of its own.
    let per_request = (500 / spans) as u128;
    loop {
        let batch: Vec<TSpan> = (traces + 1..=traces + per_request)
            .flat_map(|t| {
                (0..spans).map(move |k| TSpan::new(t, k + 1, 100 + (t as u64 * spans + k) as i64))
            })
            .collect();
        if ingest(&e, &batch).is_err() {
            break;
        }
        traces += per_request;
    }
    let buffered = e.stats().buffered_bytes;
    assert!(
        buffered > (2 << 20) * 9 / 10,
        "the buffer is full: {buffered} bytes"
    );
    assert_eq!(e.stats().parts, 0, "nothing flushed");
    let snap = e.snapshot();
    let rows = traces as u64 * spans;
    let least = |to: i64| {
        let (mut lo, mut hi) = (1usize, 1usize << 30);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let mut l = limits();
            l.scan.state_bytes = mid;
            if try_walk(snap.clone(), 0, to, &l).is_ok() {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }
        lo
    };
    let all = least(i64::MAX);
    eprintln!(
        "{spans}-span traces: {rows} buffered rows ({buffered} bytes, {} a row): the walk needs \
         {all} bytes of state, {} a row; with a range that holds none of them {} bytes",
        buffered as u64 / rows,
        all as u64 / rows,
        least(1)
    );
    let batches = (traces / per_request) as usize;
    let rows_bytes = rows as usize * 32 + batches * 1_024;
    assert!(
        (rows_bytes..rows_bytes + 4_096).contains(&all),
        "{all} bytes for {rows} rows of 32 bytes and {batches} batches of 1 KiB"
    );
    let mut l = limits();
    l.scan.state_bytes = 1 << 20;
    let (got, st) = try_walk(snap.clone(), 0, i64::MAX, &l)
        .unwrap_or_else(|err| panic!("a full buffer under a state limit of 1 MiB: {err}"));
    assert_eq!((st.traces, st.spans), (traces as u64, rows));
    assert_eq!(got.len() as u128, traces);
}

#[test]
fn a_full_buffer_is_walkable_under_the_scaled_state_limit() {
    full_buffer_is_walkable(20);
}

#[test]
fn a_full_buffer_of_one_span_traces_is_walkable_under_the_scaled_state_limit() {
    full_buffer_is_walkable(1);
}

/// A stop and an error of the callback in each phase, and a damaged part:
/// the error is the one other reads give, and nothing stays held or locked.
#[test]
fn stops_and_errors_in_each_phase_leave_nothing_held() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut m = Model::default();
    ing(
        &e,
        &mut m,
        &[
            span(1, 1, 100, "a"),
            span(2, 1, 200, "a"),
            span(3, 1, 300, "a"),
        ],
    );
    e.flush().unwrap();
    ing(
        &e,
        &mut m,
        &[
            span(2, 2, 210, "b"),
            span(3, 2, 310, "b"),
            span(4, 1, 400, "b"),
        ],
    );
    e.flush().unwrap();
    ing(&e, &mut m, &[span(1, 2, 110, "c"), span(5, 1, 500, "c")]);

    // The calls: traces 1 and 5 from the buffer, then 2 and 3 (split, from
    // the first part), then 4 from the second part.
    for (at, stop) in [
        (1, true),
        (2, true),
        (3, true),
        (4, true),
        (1, false),
        (3, false),
        (5, false),
    ] {
        let snap = e.snapshot();
        let refs = snap.buffer_refs();
        let before: Vec<usize> = refs.iter().map(|w| w.strong_count()).collect();
        let l = limits();
        let flag = l.scan.stop.clone();
        let mut calls = 0;
        let got = snap.whole_traces(0, 1_000, &[col::SPAN_ID], &l, |_| {
            calls += 1;
            if calls == at {
                if stop {
                    flag.store(true, Ordering::SeqCst);
                } else {
                    return Err(Error::invalid_argument("mine"));
                }
            }
            Ok(())
        });
        match (&got, stop) {
            (Err(Error::Unavailable(_)), true) => {}
            (Err(Error::InvalidArgument(msg)), false) if msg.contains("mine") => {}
            other => panic!("call {at}, stop {stop}: {other:?}"),
        }
        assert_eq!(calls, at, "call {at}, stop {stop}: the walk went on");
        // The walk consumed the snapshot: no view of a buffered column is
        // left behind.
        let after: Vec<usize> = refs.iter().map(|w| w.strong_count()).collect();
        assert_eq!(after, before, "call {at}, stop {stop}");
    }
    let e2 = e.clone();
    within("a flush after the stopped walks", move || {
        e2.flush().unwrap()
    });
    check(&e.snapshot(), &m, 0, 1_000, "after the stopped walks");

    // A damaged part: a byte of the first data page of a span file flipped
    // under an open snapshot, as the merge tests damage a part.
    let snap = e.snapshot();
    let mut files: Vec<_> = std::fs::read_dir(dir.path().join("parts"))
        .unwrap()
        .map(|d| d.unwrap().path().join("spans.parquet"))
        .filter(|p| p.exists())
        .collect();
    files.sort();
    let mut bytes = std::fs::read(&files[0]).unwrap();
    bytes[64] ^= 0xff;
    std::fs::write(&files[0], &bytes).unwrap();
    let walked = try_walk(snap.clone(), 0, 1_000, &limits());
    let read = snap.get_trace(TraceId(1u128.to_be_bytes()));
    eprintln!(
        "damaged part: walk {:?}, get_trace {:?}",
        walked.as_ref().err(),
        read.as_ref().err()
    );
    let (Err(w), Err(r)) = (&walked, &read) else {
        panic!(
            "the damage went unseen: walk ok {}, read ok {}",
            walked.is_ok(),
            read.is_ok()
        );
    };
    assert_eq!(
        std::mem::discriminant(w),
        std::mem::discriminant(r),
        "{w} / {r}"
    );
}

/// Random spans over windows, flushes, merges and retention at random
/// points, copies of spans: every walk of a random range is what the trace
/// list and `get_trace` give on the same snapshot.
#[test]
fn random_flush_merge_retention_agree_with_the_reads() {
    let mut walked = 0u64;
    let mut failed = Vec::new();
    for seed in 0..300u64 {
        match std::panic::catch_unwind(|| random_case(seed)) {
            Ok(w) => walked += w,
            Err(_) => failed.push(seed),
        }
    }
    assert!(failed.is_empty(), "failing seeds: {failed:?}");
    assert!(walked > 1_000, "the cases walk few traces: {walked}");
}

fn random_case(seed: u64) -> u64 {
    let mut rng = StdRng::seed_from_u64(seed ^ 0x5eed_0fed_9e00);
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(0));
    let mut o = compact_opts(dir.path());
    o.retention = Some(Duration::from_nanos(4_000));
    let clock = now.clone();
    o.clock = Some(Arc::new(move || clock.load(Ordering::SeqCst)));
    o.maintenance_interval = Duration::from_secs(3600);
    let e = open(o);
    let mut sent: Vec<TSpan> = Vec::new();
    let mut walked = 0;
    for step in 0..rng.random_range(4..14) {
        let t = rng.random_range(1..=8u128);
        let s = rng.random_range(1..=4u64);
        let base = now.load(Ordering::SeqCst);
        let mut record = vec![span(t, s, base + rng.random_range(-2_000..3_000), "o")];
        if !sent.is_empty() && rng.random_bool(0.3) {
            let mut again = sent[rng.random_range(0..sent.len())].clone();
            again.name = format!("dup{seed}-{step}");
            record.push(again);
        }
        let _ = ingest(&e, &record);
        sent.extend(record);
        match rng.random_range(0..6) {
            0 | 1 => e.flush().unwrap(),
            2 => {
                let _ = e.run_maintenance();
            }
            3 => {
                now.fetch_add(rng.random_range(500..2_500), Ordering::SeqCst);
                let _ = e.run_maintenance();
            }
            _ => {}
        }
        if rng.random_bool(0.3) {
            let snap = e.snapshot();
            let a = rng.random_range(-3_000..20_000);
            let st = agrees_with_the_reads(&snap, a, a + rng.random_range(1..5_000), "random");
            walked += st.traces;
        }
    }
    let snap = e.snapshot();
    walked += agrees_with_the_reads(&snap, i64::MIN, i64::MAX, "random, all").traces;
    walked
}

/// Random traces over eight minutes, split over flushes and the buffer,
/// walked under random caps: `covered_from` is `from` or a later minute
/// boundary, the caps hold, and the answer is exactly the uncapped walk of
/// `[covered_from, to)` less the traces over the per-trace cap.
#[test]
fn random_caps_answer_exactly_the_covered_range() {
    let mut failed = Vec::new();
    let mut capped = 0;
    for seed in 0..200u64 {
        match std::panic::catch_unwind(|| caps_case(seed)) {
            Ok(moved) => capped += u64::from(moved),
            Err(_) => failed.push(seed),
        }
    }
    assert!(failed.is_empty(), "failing seeds: {failed:?}");
    assert!(capped > 20, "few cases moved `covered_from`: {capped}");
}

fn caps_case(seed: u64) -> bool {
    let mut rng = StdRng::seed_from_u64(seed);
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.window_ns = MINUTE;
    let e = open(o);
    let mut sent = BTreeSet::new();
    for _ in 0..rng.random_range(5..40) {
        let t = rng.random_range(1..=12u128);
        let s = rng.random_range(1..=4u64);
        if !sent.insert((t, s)) {
            continue;
        }
        ingest(&e, &[span(t, s, rng.random_range(0..8 * MINUTE), "c")]).unwrap();
        if rng.random_bool(0.3) {
            e.flush().unwrap();
        }
    }
    let snap = e.snapshot();
    let from = rng.random_range(-MINUTE..4 * MINUTE);
    let to = from + rng.random_range(1..9 * MINUTE);
    let mut l = limits();
    l.max_spans = rng.random_range(0..24);
    l.max_split_reads = rng.random_range(0..8);
    l.max_trace_spans = rng.random_range(1..6);
    match try_walk(snap.clone(), from, to, &l) {
        Err(Error::InvalidArgument(msg)) => {
            assert!(msg.contains("newest minute"), "seed {seed}: {msg}");
            false
        }
        Err(other) => panic!("seed {seed}: {other}"),
        Ok((got, st)) => {
            let c = st.covered_from_ns;
            assert!(
                c == from || (c > from && c.rem_euclid(MINUTE) == 0 && c < to),
                "seed {seed}: [{from}, {to}) {st:?}"
            );
            assert!(st.spans <= l.max_spans, "seed {seed}: {st:?} {l:?}");
            assert!(
                st.split_reads <= l.max_split_reads,
                "seed {seed}: {st:?} {l:?}"
            );
            let (all, _) = walk(&snap, c, to);
            let want: Walked = all
                .into_iter()
                .filter(|(_, v)| v.len() <= l.max_trace_spans as usize)
                .collect();
            assert_eq!(got, want, "seed {seed}: [{c}, {to})");
            c != from
        }
    }
}

//! `Snapshot::whole_traces` against its state limit in the shapes that cost
//! it most: a full buffer of traces with few spans, a trace with large rows
//! among small ones in one batch, a trace in hand while the records of the
//! buffers are held, a piece of a split trace that is too large to be held,
//! and a buffered trace far over the span cap.

mod common;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use common::*;
use nwdb_core::{Error, col};
use nwdb_engine::{ScanLimits, WholeLimits};

fn limits(state_bytes: usize) -> WholeLimits {
    WholeLimits {
        scan: ScanLimits {
            stop: Arc::new(AtomicBool::new(false)),
            state_bytes,
        },
        max_spans: u64::MAX,
        max_split_reads: u64::MAX,
        max_evicted_reads: u64::MAX,
        max_trace_spans: u32::MAX,
    }
}

fn fat(trace: u128, span: u64, start: i64) -> TSpan {
    let mut s = TSpan::new(trace, span, start);
    s.attrs = vec![b'a'; 128 << 10];
    s
}

/// The proportion of the server, as in `whole_edges`: 1 MiB of state for
/// 2 MiB of buffer, nothing flushed, the whole range walked. The buffer is
/// filled with traces of one span and then of five spans. The walk holds 32
/// bytes for each buffered row whatever the shape of the traces.
#[test]
fn a_full_buffer_of_short_traces_is_walkable_under_the_scaled_state_limit() {
    for spans in [1u64, 5] {
        let dir = tempfile::tempdir().unwrap();
        let mut o = opts(dir.path());
        o.max_buffered_bytes = 2 << 20;
        o.buffer_bytes = 4 << 20;
        let e = open(o);
        let per_request = 500 / spans as u128;
        let mut traces = 0u128;
        loop {
            let batch: Vec<TSpan> = (traces + 1..=traces + per_request)
                .flat_map(|t| (0..spans).map(move |k| TSpan::new(t, k + 1, 100 + t as i64)))
                .collect();
            if ingest(&e, &batch).is_err() {
                break;
            }
            traces += per_request;
        }
        let buffered = e.stats().buffered_bytes;
        assert!(
            buffered > (2 << 20) * 9 / 10,
            "the buffer is full: {buffered}"
        );
        assert_eq!(e.stats().parts, 0, "nothing flushed");
        let rows = traces as u64 * spans;
        let got = e
            .snapshot()
            .whole_traces(0, i64::MAX, &[col::SPAN_ID], &limits(1 << 20), |_| Ok(()));
        eprintln!(
            "{spans}-span traces: {rows} buffered rows, {buffered} bytes ({} a row): {:?}",
            buffered as u64 / rows,
            got.as_ref().map(|s| s.traces)
        );
        let st = got.unwrap_or_else(|err| {
            panic!("a full buffer of {spans}-span traces under a state limit of 1 MiB: {err}")
        });
        assert_eq!((st.traces, st.spans), (traces as u64, rows));
        e.shutdown().unwrap();
    }
}

/// A trace of 64 rows of 128 KiB in one batch with 4,000 traces of one small
/// row each: its bytes are 32 times the state limit, but a share of the
/// batch in proportion to its rows is a sixtieth of the batch. The rule is
/// the bytes of the trace's rows.
#[test]
fn a_trace_of_large_rows_among_small_ones_is_dropped_for_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    for chunk in 0..8u64 {
        let spans: Vec<TSpan> = (0..8u64)
            .map(|k| {
                let n = chunk * 8 + k;
                fat(1, n + 1, 100 + n as i64)
            })
            .collect();
        ingest(&e, &spans).unwrap();
    }
    for chunk in 0..4u128 {
        let spans: Vec<TSpan> = (0..1_000u128)
            .map(|k| {
                let t = 1_000 + chunk * 1_000 + k;
                TSpan::new(t, 1, 200 + (t % 700) as i64)
            })
            .collect();
        ingest(&e, &spans).unwrap();
    }
    e.flush().unwrap();
    assert_eq!(e.stats().parts, 1, "one part, one window");
    let l = limits(256 << 10);
    let mut seen = BTreeSet::new();
    let mut largest = 0usize;
    let st = e
        .snapshot()
        .whole_traces(0, 1_000, &[col::ATTRS], &l, |t| {
            if u128::from_be_bytes(t.trace_id.0) == 1 {
                largest = largest.max(t.rows.len());
            }
            seen.insert(u128::from_be_bytes(t.trace_id.0));
            Ok(())
        })
        .unwrap();
    eprintln!(
        "state limit {} bytes; trace 1 handed out: {} ({largest} rows); {st:?}",
        l.scan.state_bytes,
        seen.contains(&1)
    );
    assert!(
        !seen.contains(&1),
        "8 MiB of rows held under 256 KiB: {st:?}"
    );
    assert_eq!(st.traces_over_cap, 1, "{st:?}");
    assert_eq!(seen.len(), 4_000);
}

/// While the buffer phase runs, the walk holds the records of the buffers, and
/// the README says that a trace is over the cap when its bytes pass the state
/// limit "with what the walk holds besides". Here 3,001 buffered rows take
/// about 94 KiB of records under a limit of 576 KiB, and a buffered trace has
/// a piece of about 512 KiB in a part: the piece alone fits, with the records
/// it does not, so the trace is dropped (or the walk refused), not handed out.
#[test]
fn the_records_of_the_buffers_count_toward_the_bytes_of_a_trace() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let big: Vec<TSpan> = (1..=4u64).map(|k| fat(1, k + 1, 100 + k as i64)).collect();
    ingest(&e, &big).unwrap();
    e.flush().unwrap();
    let mut root = TSpan::new(1, 1, 50);
    root.parent = None;
    ingest(&e, &[root]).unwrap();
    for chunk in 0..3u128 {
        let spans: Vec<TSpan> = (0..1_000u128)
            .map(|k| {
                let t = 1_000 + chunk * 1_000 + k;
                TSpan::new(t, 1, 200 + (t % 700) as i64)
            })
            .collect();
        ingest(&e, &spans).unwrap();
    }
    let l = limits(576 << 10);
    let mut seen = BTreeSet::new();
    let mut held = 0usize;
    let got = e
        .snapshot()
        .whole_traces(0, 10_000, &[col::ATTRS], &l, |t| {
            if u128::from_be_bytes(t.trace_id.0) == 1 {
                held = t.batches.iter().map(|b| b.get_array_memory_size()).sum();
            }
            seen.insert(u128::from_be_bytes(t.trace_id.0));
            Ok(())
        });
    eprintln!(
        "state limit {} bytes; trace 1 held {held} bytes beside the records of 3,001 \
         buffered rows; {got:?}",
        l.scan.state_bytes
    );
    match got {
        Err(Error::InvalidArgument(_)) => {}
        Ok(st) => {
            assert!(
                !seen.contains(&1),
                "trace 1 was handed out with {held} bytes beside the records: {st:?}"
            );
            assert_eq!(st.traces_over_cap, 1, "{st:?}");
        }
        Err(other) => panic!("{other}"),
    }
}

/// A piece of a split trace that cannot fit is read up to the limit and let
/// go: the walk counts the read, drops the trace and counts it over the cap.
/// Two shapes:
/// the trace is in the buffer with its large piece in a part (the buffer
/// phase), and it is in two parts, the large piece in the later one (the part
/// phase). The state limit is 128 KiB and the piece about 512 KiB.
#[test]
fn a_piece_too_large_to_fit_is_read_up_to_the_limit_and_dropped() {
    for in_buffer in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        let big: Vec<TSpan> = (1..=4u64).map(|k| fat(1, k + 1, 100 + k as i64)).collect();
        ingest(&e, &big).unwrap();
        e.flush().unwrap();
        let mut root = TSpan::new(1, 1, 50);
        root.parent = None;
        ingest(&e, &[root]).unwrap();
        ingest(&e, &[TSpan::new(2, 1, 60)]).unwrap();
        if !in_buffer {
            e.flush().unwrap();
            assert_eq!(e.stats().parts, 2, "the trace is in two parts");
        }
        let l = limits(128 << 10);
        let mut seen = BTreeSet::new();
        let st = e
            .snapshot()
            .whole_traces(0, 10_000, &[col::ATTRS], &l, |t| {
                seen.insert(u128::from_be_bytes(t.trace_id.0));
                Ok(())
            })
            .unwrap();
        eprintln!("in the buffer {in_buffer}: {st:?}");
        assert_eq!(seen, BTreeSet::from([2]), "{st:?}");
        assert_eq!(st.traces_over_cap, 1, "{st:?}");
        assert_eq!(st.spans_in_traces_over_cap, 5, "{st:?}");
        assert_eq!(st.split_reads, 1, "the piece was read, once: {st:?}");
        e.shutdown().unwrap();
    }
}

/// The piece is read, and what is held is checked against the real bytes of
/// the rows. Sweeping the state limit for a buffered trace with a piece of
/// 512 KiB in a part finds a limit below which the piece is read and then
/// dropped by its real bytes (one read, the trace over the cap) and a limit
/// from which the trace is handed out.
#[test]
fn the_real_bytes_of_a_read_decide_whether_the_trace_is_handed_out() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let big: Vec<TSpan> = (1..=4u64).map(|k| fat(1, k + 1, 100 + k as i64)).collect();
    ingest(&e, &big).unwrap();
    e.flush().unwrap();
    let mut root = TSpan::new(1, 1, 50);
    root.parent = None;
    ingest(&e, &[root]).unwrap();
    let snap = e.snapshot();
    let run = |limit: usize| {
        snap.clone()
            .whole_traces(0, 10_000, &[col::ATTRS], &limits(limit), |_| Ok(()))
            .map_or((0, 0, 0), |st| {
                (st.traces, st.traces_over_cap, st.split_reads)
            })
    };
    // The least limit for which the trace is handed out, by halving.
    let (mut lo, mut hi) = (1usize, 1usize << 24);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if run(mid).0 == 1 {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    let handed = lo;
    eprintln!("the trace is handed out from a limit of {handed}");
    assert_eq!(run(handed), (1, 0, 1));
    assert_eq!(
        run(handed - 1),
        (0, 1, 1),
        "read, then dropped by the real bytes"
    );
    assert!(handed > 512 << 10, "the piece is 512 KiB: {handed}");
    e.shutdown().unwrap();
}

/// A buffered trace with more than twice `max_trace_spans` records is counted
/// over the cap without its copies being chosen, in the plan and in the walk:
/// the state it needs stays near 32 bytes a row, where choosing the copies of
/// its 3,000 rows would take 80 bytes a row more (240 KB) on top.
#[test]
fn a_buffered_trace_far_over_the_span_cap_costs_only_its_records() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let runaway: Vec<TSpan> = (0..3_000u64)
        .map(|k| TSpan::new(1, k + 1, 100 + k as i64))
        .collect();
    ingest(&e, &runaway).unwrap();
    let others: Vec<TSpan> = (2..=11u128)
        .flat_map(|t| (1..=3u64).map(move |k| TSpan::new(t, k, 10_000 + t as i64)))
        .collect();
    ingest(&e, &others).unwrap();
    let rows = 3_000 + 30;
    // The records, 2 batches of 1 KiB, and room for the trace in hand.
    let mut l = limits(32 * rows + 2 * 1024 + 16 * 1024);
    l.max_trace_spans = 100;
    let mut seen = BTreeSet::new();
    let st = e
        .snapshot()
        .whole_traces(0, i64::MAX, &[col::SPAN_ID], &l, |t| {
            seen.insert(u128::from_be_bytes(t.trace_id.0));
            Ok(())
        })
        .unwrap();
    assert_eq!(seen, (2..=11).collect::<BTreeSet<u128>>(), "{st:?}");
    assert_eq!(st.traces_over_cap, 1, "{st:?}");
    assert_eq!(st.spans_in_traces_over_cap, 3_000, "{st:?}");
    assert_eq!(st.covered_from_ns, 0, "{st:?}");
    e.shutdown().unwrap();
}

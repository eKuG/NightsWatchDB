//! Tests of the log parts that need the engine's internals: the cut of a
//! window at the part cap (the cap is lowered for the test thread) and the
//! budget of a text query, which the public call does not let a test set.

// The other in-crate tests include the same support files.
#[allow(clippy::duplicate_mod)]
#[path = "../tests/common/mod.rs"]
mod common;
#[allow(clippy::duplicate_mod)]
#[path = "../tests/search_model/mod.rs"]
mod search_model;

use std::sync::Arc;

use common::*;
use nwdb_core::PartKind;
use nwdb_segment::SearchLimits;
use nwdb_textindex::parse;
use search_model::Lines;

use crate::flush::LOG_PART_ROWS;
use crate::{LogKey, LogQuery};

const W: i64 = 1_000;

fn key(time_ns: i64, arrival: u64, seq: u32) -> LogKey {
    LogKey {
        time_ns,
        arrival,
        seq,
    }
}

/// More rows than the cap in one window are written as several parts, each
/// within the cap, in order; every row is listed once, before and after a
/// restart.
#[test]
fn a_window_above_the_part_cap_is_cut_into_parts() {
    LOG_PART_ROWS.with(|c| c.set(3));
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut model = LogModel { rows: Vec::new() };
    // Ten rows in window 0, equal times among them, four in window 1.
    let mut lsn = 0;
    for chunk in [vec![5, 5, 1, 7, 5, 2], vec![W + 1, 9, 9, 3, W, W, W + 1, 5]] {
        let rows: Vec<TLog> = chunk.into_iter().map(TLog::new).collect();
        ingest_logs(&e, &rows, 3).unwrap();
        lsn += 1;
        for (i, r) in rows.into_iter().enumerate() {
            model.rows.push((key(r.time, lsn, i as u32), r));
        }
    }
    e.flush().unwrap();
    let want = {
        let mut v = model.rows.clone();
        v.sort_by_key(|r| std::cmp::Reverse(r.0));
        v
    };
    assert_eq!(page_all_logs(&e.snapshot(), &all_logs()), want);

    let check = |e: &crate::Engine| {
        let state = e.inner().manifest.current();
        let mut metas: Vec<_> = state
            .parts
            .iter()
            .filter(|p| p.kind == PartKind::Logs)
            .collect();
        metas.sort_by_key(|p| p.part_id);
        // Window 0 has ten rows (three parts of three and one of one), window
        // 1 has four (a part of three and a part of one).
        let shape: Vec<(i64, u64)> = metas.iter().map(|p| (p.window_start_ns, p.rows)).collect();
        assert_eq!(
            shape,
            [(0, 3), (0, 3), (0, 3), (0, 1), (W, 3), (W, 1)],
            "{shape:?}"
        );
        // Parts of a window do not overlap and follow each other in key order.
        for w in metas.windows(2) {
            if w[0].window_start_ns == w[1].window_start_ns {
                assert!(w[0].max_end_ns <= w[1].min_start_ns);
            }
        }
        assert_eq!(e.stats().log_rows, 14);
    };
    check(&e);
    e.shutdown().unwrap();
    drop(e);
    let e = open(opts(dir.path()));
    assert_eq!(page_all_logs(&e.snapshot(), &all_logs()), want);
    check(&e);
    e.shutdown().unwrap();
    LOG_PART_ROWS.with(|c| c.set(10_000_000));
}

/// The limit on the bytes read to confirm a phrase is one budget for the
/// whole text query: each log part gets what the parts before it left.
#[test]
fn the_budget_for_confirming_a_phrase_is_shared_by_all_log_parts() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.splitter = Some(Arc::new(Lines));
    let e = open(o);
    // Three parts. Every body has the two words in the wrong order, so the
    // index names its piece as a candidate for the phrase and the text must
    // be read to find that it does not match.
    let mut per_part = 0u64;
    for part in 0..3i64 {
        let mut bytes = 0u64;
        let rows: Vec<TLog> = (0..20)
            .map(|k| {
                let body = format!("beta alpha {part}-{k:03} filler");
                bytes += body.len() as u64;
                TLog {
                    body: body.into_bytes(),
                    ..TLog::new(part * W + k)
                }
            })
            .collect();
        per_part = bytes;
        ingest_logs(&e, &rows, 0).unwrap();
        e.flush().unwrap();
    }
    let snap = e.snapshot();
    assert_eq!(snap.vis.log_parts.len(), 3);
    let q = LogQuery {
        text: Some(parse("\"alpha beta\"").unwrap()),
        ..all_logs()
    };
    let limits = |max_confirm_bytes: u64| SearchLimits {
        max_confirm_bytes,
        ..SearchLimits::default()
    };

    // Room for all three parts: nothing found, and every part's reads counted.
    let (page, stats) = snap.list_logs_limited(&q, limits(3 * per_part)).unwrap();
    assert!(page.batches.is_empty());
    assert_eq!(stats.parts_read, 3);
    assert_eq!(stats.confirm_bytes, 3 * per_part);

    // Enough for two parts and not three: a fresh budget for each part would
    // pass; one budget for the query does not.
    let err = snap
        .list_logs_limited(&q, limits(2 * per_part + 1))
        .unwrap_err();
    assert!(matches!(err, nwdb_core::Error::InvalidArgument(_)), "{err}");
    assert!(
        snap.list_logs_limited(&q, limits(per_part)).is_err(),
        "one part's worth is not enough for three"
    );
    e.shutdown().unwrap();
}

/// Merges of log parts never pass the row cap. A window whose parts cannot be
/// joined without passing it stays in several parts, and is not counted by
/// `windows_with_many_parts`: nothing more will happen to it, and a script
/// that waits for the counter would wait for ever.
#[test]
fn merges_of_log_parts_stop_at_the_row_cap() {
    LOG_PART_ROWS.with(|c| c.set(5));
    let dir = tempfile::tempdir().unwrap();
    let e = open(compact_opts(dir.path()));
    let mut model = LogModel { rows: Vec::new() };
    // Window 0 gets three parts of four rows (no two fit under 5), window 1
    // three of two (two fit, then no more), window 2 two of one (both fit).
    let rounds: [Vec<(i64, i64)>; 3] = [
        vec![(0, 4), (1, 2), (2, 1)],
        vec![(0, 4), (1, 2), (2, 1)],
        vec![(0, 4), (1, 2)],
    ];
    for (round, windows) in rounds.iter().enumerate() {
        let mut rows = Vec::new();
        for &(w, n) in windows {
            rows.extend((0..n).map(|i| TLog::new(w * W + i)));
        }
        ingest_logs(&e, &rows, 0).unwrap();
        for (i, r) in rows.into_iter().enumerate() {
            model
                .rows
                .push((key(r.time, round as u64 + 1, i as u32), r));
        }
        e.flush().unwrap();
    }
    assert_eq!(e.stats().log_parts, 8);
    // Window 0 is stuck at the cap; windows 1 and 2 are not settled.
    assert_eq!(e.stats().windows_with_many_parts, 2);

    compact_fully(&e);
    let s = e.stats();
    assert_eq!((s.merges_done, s.parts_merged_away), (2, 4), "{s:?}");
    assert_eq!(s.windows_with_many_parts, 0);
    // [4, 4, 4], [4, 2] and [2].
    assert_eq!((s.log_parts, s.log_rows), (6, 20));
    let state = e.inner().manifest.current();
    let mut shape: Vec<(i64, u64)> = state
        .parts
        .iter()
        .filter(|p| p.kind == PartKind::Logs)
        .map(|p| (p.window_start_ns / W, p.rows))
        .collect();
    shape.sort();
    assert_eq!(shape, [(0, 4), (0, 4), (0, 4), (1, 2), (1, 4), (2, 2)]);
    let mut want = model.rows.clone();
    want.sort_by_key(|r| std::cmp::Reverse(r.0));
    assert_eq!(page_all_logs(&e.snapshot(), &all_logs()), want);
    // More passes change nothing.
    e.run_maintenance().unwrap();
    assert_eq!(e.stats().merges_done, 2);
    e.shutdown().unwrap();
    LOG_PART_ROWS.with(|c| c.set(10_000_000));
}

/// A merge of log parts that fails is not tried again in the same pass, nor
/// in the next one until the backoff has passed, as for the other kinds; and
/// nothing is lost.
#[test]
fn a_failed_merge_of_log_parts_backs_off() {
    let dir = tempfile::tempdir().unwrap();
    let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut o = compact_opts(dir.path());
    o.compaction.retry_backoff = std::time::Duration::from_secs(3600);
    let s2 = starts.clone();
    o.stage_hook = Some(Arc::new(move |stage| {
        if stage == crate::Stage::MergeStarting {
            s2.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            return Err(nwdb_core::Error::invalid_argument("refused"));
        }
        Ok(())
    }));
    let e = open(o);
    for k in 0..3 {
        ingest_logs(&e, &[TLog::new(k)], 0).unwrap();
        e.flush().unwrap();
    }
    assert!(e.run_maintenance().is_err());
    assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(e.stats().last_compaction_error.unwrap().contains("refused"));
    // The next pass leaves the window alone.
    e.run_maintenance().unwrap();
    assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(e.stats().log_parts, 3);
    assert_eq!(page_all_logs(&e.snapshot(), &all_logs()).len(), 3);
    e.shutdown().unwrap();
}

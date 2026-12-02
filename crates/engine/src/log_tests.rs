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

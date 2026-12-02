//! Checks of the compaction policy for log parts against the row cap and
//! the piece ceiling, and of `windows_with_many_parts`, the counter a script
//! waits on. The row cap is lowered for the test thread, so these live inside
//! the crate.
//!
//! Promise (README, Compaction, "Row cap"): a window of log parts of which two
//! can be joined under the row cap and the piece ceiling is merged, and a
//! window of which no two can be joined is not counted by
//! `windows_with_many_parts`, "since nothing more will happen to it". So after
//! enough passes the counter is 0, whatever the sizes, rows and pieces.

#[allow(clippy::duplicate_mod)]
#[path = "../tests/common/mod.rs"]
mod common;

use common::*;
use nwdb_core::PartKind;

use crate::LogKey;
use crate::flush::LOG_PART_ROWS;

fn key(time_ns: i64, arrival: u64, seq: u32) -> LogKey {
    LogKey {
        time_ns,
        arrival,
        seq,
    }
}

/// Bytes that neither compress nor repeat.
fn noise(seed: u64, len: usize) -> Vec<u8> {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

/// Ingests each group of rows as one record and flushes it into its own part;
/// returns the rows with their keys.
fn one_part_each(e: &crate::Engine, groups: &[Vec<TLog>]) -> Vec<(LogKey, TLog)> {
    let mut out = Vec::new();
    for (n, rows) in groups.iter().enumerate() {
        ingest_logs(e, rows, 0).unwrap();
        for (i, r) in rows.iter().enumerate() {
            out.push((key(r.time, n as u64 + 1, i as u32), r.clone()));
        }
        e.flush().unwrap();
    }
    out.sort_by_key(|r| std::cmp::Reverse(r.0));
    out
}

/// `(rows, size on disk, pieces)` of each live log part, smallest size first.
fn shape(e: &crate::Engine) -> Vec<(u64, u64, u64)> {
    let mut v: Vec<(u64, u64, u64)> = e
        .inner()
        .manifest
        .current()
        .parts
        .iter()
        .filter(|p| p.kind == PartKind::Logs)
        .map(|p| (p.rows, p.size_bytes(), p.payload.pieces))
        .collect();
    v.sort_by_key(|p| p.1);
    v
}

/// Two parts of six small rows and two parts of one large row, one window, a
/// cap of ten rows. The two one-row parts fit together (two rows), and so does
/// a six-row part with a one-row part; the policy sorts by size and drops the
/// largest by size until the rows fit, which drops both one-row parts first and
/// then a six-row part, and gives up. The window is never merged, and the
/// counter says for ever that it is not settled.
#[test]
fn a_window_whose_parts_fit_under_the_row_cap_in_pairs_is_merged_and_settles() {
    LOG_PART_ROWS.with(|c| c.set(10));
    let dir = tempfile::tempdir().unwrap();
    let mut o = compact_opts(dir.path());
    // Only the final rule: every window is quiet at once.
    o.compaction.min_parts = 32;
    let e = open(o);
    let groups = vec![
        (0..6).map(TLog::new).collect::<Vec<_>>(),
        (10..16).map(TLog::new).collect(),
        vec![TLog {
            body: noise(1, 64 << 10),
            ..TLog::new(100)
        }],
        vec![TLog {
            body: noise(2, 64 << 10),
            ..TLog::new(200)
        }],
    ];
    let want = one_part_each(&e, &groups);
    let before = shape(&e);
    // The premise: the parts of fewest rows are the largest on disk.
    assert_eq!(
        before.iter().map(|p| p.0).collect::<Vec<_>>(),
        [6, 6, 1, 1],
        "{before:?}"
    );

    for _ in 0..20 {
        e.run_maintenance().unwrap();
    }
    let s = e.stats();
    let after = shape(&e);
    assert!(
        s.merges_done >= 1,
        "two parts of one row fit under a cap of ten rows together, yet no merge was made in \
         20 passes; parts (rows, bytes, pieces) {after:?}; windows_with_many_parts {}",
        s.windows_with_many_parts
    );
    assert!(after.iter().all(|p| p.0 <= 10), "{after:?}");
    assert_eq!(
        s.windows_with_many_parts, 0,
        "the window never settles: parts (rows, bytes, pieces) {after:?}"
    );
    assert_eq!(page_all_logs(&e.snapshot(), &all_logs()), want);
    e.shutdown().unwrap();
    LOG_PART_ROWS.with(|c| c.set(10_000_000));
}

/// Two parts of one row and 40 pieces, two parts of ten rows and ten pieces,
/// one window, a cap of ten rows and a ceiling of 50 pieces. No two parts fit
/// both: the one-row parts have 80 pieces together, the ten-row parts 20 rows,
/// and any mixed pair 11 rows. Nothing is merged, rightly; but the counter
/// asks the two parts of fewest rows (2 rows) and the two of fewest pieces (20
/// pieces) separately, finds both under their limits, and counts the window as
/// not settled for ever.
#[test]
fn a_window_where_no_pair_fits_both_limits_is_not_counted() {
    LOG_PART_ROWS.with(|c| c.set(10));
    let dir = tempfile::tempdir().unwrap();
    let mut o = compact_opts(dir.path());
    o.max_pieces = 50;
    let e = open(o);
    // The test splitter cuts a body into pieces of 64 bytes: 2,560 bytes of
    // noise are 40 distinct pieces; a short body is one piece.
    let groups = vec![
        vec![TLog {
            body: noise(1, 40 * 64),
            ..TLog::new(1)
        }],
        vec![TLog {
            body: noise(2, 40 * 64),
            ..TLog::new(2)
        }],
        (100..110).map(TLog::new).collect(),
        (200..210).map(TLog::new).collect(),
    ];
    let want = one_part_each(&e, &groups);
    let mut premise: Vec<(u64, u64)> = shape(&e).iter().map(|p| (p.0, p.2)).collect();
    premise.sort();
    assert_eq!(premise, [(1, 40), (1, 40), (10, 10), (10, 10)]);

    for _ in 0..5 {
        e.run_maintenance().unwrap();
    }
    let s = e.stats();
    assert_eq!(s.merges_done, 0, "no pair fits both limits: {s:?}");
    assert_eq!(s.log_parts, 4);
    assert_eq!(
        s.windows_with_many_parts, 0,
        "a window of which no two parts can be joined is counted as not settled, so a script \
         that waits for the counter waits for ever"
    );
    assert_eq!(page_all_logs(&e.snapshot(), &all_logs()), want);
    e.shutdown().unwrap();
    LOG_PART_ROWS.with(|c| c.set(10_000_000));
}

//! The number of read calls a log listing makes over parts: the rows of a part
//! are sized in one call and the values of the rows kept are read in one call,
//! whatever their positions; the rows of a trace or a search are read in
//! chunks taken from the newest, never all; a part that cannot hold a row of
//! the trace costs one index block and no read of the table.

mod common;
mod search_model;

use std::sync::Arc;

use common::*;
use nwdb_engine::{Engine, LogListStats, LogQuery, Snapshot};
use search_model::Lines;

/// A window of a million, so that a part can hold thousands of rows.
const W: i64 = 1_000_000;

fn engine(dir: &std::path::Path) -> Engine {
    let mut o = opts(dir);
    o.window_ns = W;
    o.splitter = Some(Arc::new(Lines));
    open(o)
}

/// Writes one part: the rows of `rows`, each built from its index, at the
/// times `part * W + i`.
fn part(e: &Engine, part: i64, rows: i64, make: impl Fn(i64, &mut TLog)) {
    let batch: Vec<TLog> = (0..rows)
        .map(|i| {
            let mut r = TLog::new(part * W + i);
            r.body = format!("line {part} {i} {}", "x".repeat(80)).into_bytes();
            make(i, &mut r);
            r
        })
        .collect();
    ingest_logs(e, &batch, 0).unwrap();
    e.flush().unwrap();
}

fn list(snap: &Snapshot, q: &LogQuery) -> (Vec<TLog>, LogListStats) {
    let (page, stats) = snap.list_logs_with_stats(q).unwrap();
    let rows = from_log_batches(&page.batches)
        .into_iter()
        .map(|r| r.1)
        .collect();
    (rows, stats)
}

fn query(limit: usize) -> LogQuery {
    LogQuery {
        limit,
        ..all_logs()
    }
}

/// A newest-first list sizes the candidates of a part in one call and reads
/// the values of the rows kept in one call, for each part that contributes.
#[test]
fn a_plain_list_sizes_and_reads_once_for_each_part() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    for p in 0..40 {
        part(&e, p, 50, |_, _| {});
    }
    let snap = e.snapshot();

    let (rows, st) = list(&snap, &query(10));
    assert_eq!(rows.len(), 10);
    assert_eq!((st.parts_read, st.parts_skipped_early), (1, 39), "{st:?}");
    assert_eq!(
        (st.key_reads, st.size_reads, st.value_reads),
        (1, 1, 1),
        "{st:?}"
    );
    assert_eq!(st.value_rows_read, 10, "{st:?}");
    assert_eq!(st.piece_blocks_loaded, 1, "{st:?}");

    // Two parts hold the page: two of each call.
    let (rows, st) = list(&snap, &query(70));
    assert_eq!(rows.len(), 70);
    assert_eq!(st.parts_read, 2, "{st:?}");
    assert_eq!(
        (st.key_reads, st.size_reads, st.value_reads),
        (2, 2, 2),
        "{st:?}"
    );
    assert_eq!(st.value_rows_read, 70, "{st:?}");
    e.shutdown().unwrap();
}

/// A filter that keeps rows far apart still reads each part's candidates in
/// one call, and the values of the rows kept in one.
#[test]
fn a_selective_filter_reads_scattered_rows_in_one_call() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    for p in 0..40 {
        part(&e, p, 50, |i, r| {
            if i % 10 == 3 {
                r.service = Some("rare".into());
            }
        });
    }
    let snap = e.snapshot();
    let q = LogQuery {
        service: Some("rare".into()),
        ..query(5)
    };
    let (rows, st) = list(&snap, &q);
    assert_eq!(rows.len(), 5);
    // Five rows in the newest part, a sixth is wanted to know that more match.
    assert_eq!((st.parts_read, st.parts_skipped_early), (2, 38), "{st:?}");
    assert_eq!((st.key_reads, st.size_reads), (2, 2), "{st:?}");
    // The sixth candidate is not kept: values come from the first part only,
    // the five rows in one call, which loads the one piece block once.
    assert_eq!((st.value_reads, st.value_rows_read), (1, 5), "{st:?}");
    assert_eq!(st.piece_blocks_loaded, 1, "{st:?}");
    e.shutdown().unwrap();
}

/// A part that holds no row of the trace costs one block of its index and no
/// read of its table.
#[test]
fn a_part_without_the_trace_costs_one_index_block() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    for p in 0..40 {
        part(&e, p, 50, |i, r| {
            r.trace = match i % 10 {
                3 => Some(5),
                7 => Some(9),
                // The wanted trace is in two parts only.
                5 if p == 10 || p == 11 => Some(7),
                _ => None,
            };
        });
    }
    let snap = e.snapshot();
    let q = LogQuery {
        trace_id: Some(tid(7)),
        ..query(100)
    };
    let (rows, st) = list(&snap, &q);
    assert_eq!(rows.len(), 10);
    assert_eq!((st.parts_read, st.trace_probes), (40, 40), "{st:?}");
    assert_eq!(st.index_blocks_read, 40, "{st:?}");
    assert_eq!(
        (st.key_reads, st.size_reads, st.value_reads),
        (2, 2, 2),
        "{st:?}"
    );
    assert_eq!(st.key_rows_read, 10, "{st:?}");
    assert_eq!(st.row_groups_read, 0, "{st:?}");

    // A trace that is in no part reads no table at all.
    let q = LogQuery {
        trace_id: Some(tid(8)),
        ..query(100)
    };
    let (rows, st) = list(&snap, &q);
    assert!(rows.is_empty());
    assert_eq!(st.index_blocks_read, 40, "{st:?}");
    assert_eq!(
        (
            st.key_reads,
            st.size_reads,
            st.value_reads,
            st.piece_blocks_loaded
        ),
        (0, 0, 0, 0),
        "{st:?}"
    );

    // A page filled from the newest part probes no other.
    let q = LogQuery {
        trace_id: Some(tid(5)),
        ..query(3)
    };
    let (rows, st) = list(&snap, &q);
    assert_eq!(rows.len(), 3);
    assert_eq!((st.trace_probes, st.parts_skipped_early), (1, 39), "{st:?}");
    assert_eq!(st.index_blocks_read, 1, "{st:?}");
    e.shutdown().unwrap();
}

/// A search with thousands of matches reads the key columns of rows taken
/// from the newest end, about the page, not of every match.
#[test]
fn a_text_list_reads_key_columns_of_about_the_page() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    // Every body holds the word; one row in ten is of the service `rare`.
    for p in 0..3 {
        part(&e, p, 5_000, |i, r| {
            r.body = format!("needle {p} {i} {}", "y".repeat(80)).into_bytes();
            if i % 10 == 3 {
                r.service = Some("rare".into());
            }
        });
    }
    let snap = e.snapshot();
    let text = nwdb_textindex::parse("needle").unwrap();
    let q = LogQuery {
        text: Some(text.clone()),
        ..query(20)
    };
    let (rows, st) = list(&snap, &q);
    assert_eq!(rows.len(), 20);
    assert_eq!((st.parts_read, st.parts_skipped_early), (1, 2), "{st:?}");
    assert_eq!(
        (st.key_reads, st.size_reads, st.value_reads),
        (1, 1, 1),
        "{st:?}"
    );
    assert_eq!(st.key_rows_read, 4 * 21, "{st:?}");
    for (n, r) in rows.iter().enumerate() {
        assert_eq!(r.time, 2 * W + 4_999 - n as i64);
    }

    // A filter that rejects nine rows in ten takes more chunks, each larger,
    // and still reads a small part of the matches.
    let q = LogQuery {
        text: Some(text),
        service: Some("rare".into()),
        ..query(20)
    };
    let (rows, st) = list(&snap, &q);
    assert_eq!(rows.len(), 20);
    assert!(rows.iter().all(|r| r.service.as_deref() == Some("rare")));
    assert!(st.key_reads <= 4, "{st:?}");
    assert!(st.key_rows_read < 1_000, "{st:?}");
    assert_eq!((st.size_reads, st.value_reads), (1, 1), "{st:?}");
    e.shutdown().unwrap();
}

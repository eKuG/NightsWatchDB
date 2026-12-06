//! Tests of scans that need the engine's internals: which piece blocks a scan
//! of logs reads.

// The other in-crate tests include the same support file.
#[allow(clippy::duplicate_mod)]
#[path = "../tests/common/mod.rs"]
mod common;

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use common::*;
use nwdb_core::{col, log_schema};

use crate::{ScanLimits, Snapshot};

fn blocks_loaded(snap: &Snapshot) -> u64 {
    snap.vis
        .log_parts
        .iter()
        .map(|p| p.reader.payload_blocks_loaded())
        .sum()
}

fn drain(snap: &Snapshot, cols: &[&str]) -> usize {
    let limits = ScanLimits {
        stop: Arc::new(AtomicBool::new(false)),
        state_bytes: 1 << 20,
    };
    snap.clone()
        .scan_logs(i64::MIN, i64::MAX, cols, limits)
        .unwrap()
        .map(|b| b.unwrap().num_rows())
        .sum()
}

/// A scan reads a piece block only for `body` or `attrs`.
#[test]
fn a_log_scan_reads_no_piece_unless_body_or_attrs_is_asked_for() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    for part in 0..3i64 {
        let rows: Vec<TLog> = (0..50)
            .map(|i| {
                let mut r = TLog::new(part * 1_000 + i);
                r.body = format!("part {part} row {i} {}", "z".repeat(200)).into_bytes();
                r
            })
            .collect();
        ingest_logs(&e, &rows, 0).unwrap();
        e.flush().unwrap();
    }
    ingest_logs(&e, &[TLog::new(9_000)], 0).unwrap();
    let snap = e.snapshot();
    assert_eq!(snap.vis.log_parts.len(), 3);

    let schema = log_schema();
    let others: Vec<&str> = schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .filter(|n| *n != col::BODY && *n != col::ATTRS)
        .collect();
    assert_eq!(drain(&snap, &others), 151);
    assert_eq!(drain(&snap, &[]), 151);
    assert_eq!(drain(&snap, &[col::TIME_NS]), 151);
    assert_eq!(blocks_loaded(&snap), 0, "a piece was read");

    assert_eq!(drain(&snap, &[col::BODY]), 151);
    assert!(blocks_loaded(&snap) > 0, "body was not rebuilt from pieces");
    e.shutdown().unwrap();
}

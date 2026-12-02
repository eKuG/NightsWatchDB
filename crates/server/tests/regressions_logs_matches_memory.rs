//! How much heap `GET /api/v1/logs` needs when many stored records match
//! `trace_id` or `q` and the other filters reject every one of them.
//!
//! Two traces are flushed into one part: `aye` with a few records and `bee`
//! with eight times more, every record at severity 1. A listing of each
//! trace with `severity_min=FATAL` returns nothing; so does a search for each
//! word with that filter.
//!
//! By `trace_id` the cost must not depend on the number of records of the
//! trace: the heap the larger one grows by must not exceed the smaller one's
//! by more than a fixed slack. By `q` the search holds the row numbers of
//! what the word matches in the part: 4 bytes a record held, and about 8 to 12
//! a record at the peak while they are collected (the decoded ids, the rows and
//! a growing vector), which the README states: the larger search may cost that
//! much more and nothing beyond it. The engine's own share is pinned by the
//! engine test `a_search_adds_nothing_to_the_matches_the_search_layer_holds`
//! (`crates/engine/tests/log_list_heap.rs`), which compares a listing with the
//! search alone.
//!
//! The allocator counts the whole process, so this is the only test of the
//! file.

mod common;
mod logs_common;

use logs_common::{get, logs};
use nwdb_server::Server;
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use opentelemetry_proto::tonic::logs::v1::LogRecord;
use std::time::{Duration, Instant};

#[global_allocator]
static ALLOC: Counting = Counting;

const MIB: isize = 1 << 20;
const SMALL: usize = 50_000;
const LARGE: usize = 400_000;
const AYE: [u8; 16] = [0xaa; 16];
const BEE: [u8; 16] = [0xbb; 16];

fn hex(id: [u8; 16]) -> String {
    id.iter().map(|b| format!("{b:02x}")).collect()
}

async fn send_trace(server: &Server, t: u64, trace: [u8; 16], word: &str, n: usize) {
    let mut sent = 0;
    while sent < n {
        let batch = (n - sent).min(50_000);
        let records = (sent..sent + batch)
            .map(|i| LogRecord {
                trace_id: trace.to_vec(),
                ..logs_common::record(t + i as u64, 1, word)
            })
            .collect();
        logs_common::send(server, "svc", records).await;
        sent += batch;
    }
}

/// The heap a request grew by at its peak, and how long it took. The reply
/// is an empty page.
async fn cost(server: &Server, target: String) -> (isize, Duration) {
    let base = live();
    reset_peak();
    let start = Instant::now();
    let r = get(server, &target).await;
    let took = start.elapsed();
    let grown = peak() - base;
    assert!(logs(&r).is_empty(), "{target}: nothing passes the filter");
    (grown, took)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listing_holds_no_more_for_a_longer_trace_and_only_row_numbers_for_more_matches() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = common::opts(dir.path());
    o.engine.flush_interval = Duration::from_secs(3600);
    o.engine.compaction.enabled = false;
    o.max_inflight_bytes = 1 << 30;
    let server = Server::start(o).await.unwrap();
    let t = common::now_ns() - 600_000_000_000;
    send_trace(&server, t, AYE, "aye", SMALL).await;
    send_trace(&server, t + 1_000_000, BEE, "bee", LARGE).await;
    logs_common::flush(&server).await;
    assert_eq!(server.engine().stats().log_rows, (SMALL + LARGE) as u64);

    let mut failures = Vec::new();
    // Bytes a matching record may cost beyond the fixed slack.
    const SEARCH_BYTES_A_MATCH: isize = 12;
    for (what, small, large, a_match) in [
        (
            "trace_id",
            format!("trace_id={}", hex(AYE)),
            format!("trace_id={}", hex(BEE)),
            0,
        ),
        (
            "q",
            "q=aye".to_owned(),
            "q=bee".to_owned(),
            SEARCH_BYTES_A_MATCH,
        ),
    ] {
        let target = |f: &str| format!("/api/v1/logs?{f}&severity_min=FATAL&limit=1");
        let (g_small, t_small) = cost(&server, target(&small)).await;
        let (g_large, t_large) = cost(&server, target(&large)).await;
        eprintln!(
            "{what}: {SMALL} matching records: heap +{} KiB in {t_small:?}; {LARGE} matching \
             records: heap +{} KiB in {t_large:?}",
            g_small >> 10,
            g_large >> 10
        );
        if g_large > g_small + MIB + a_match * (LARGE - SMALL) as isize {
            failures.push(format!(
                "{what}: an empty page costs {} KiB of heap when {SMALL} records match and {} \
                 KiB when {LARGE} match",
                g_small >> 10,
                g_large >> 10
            ));
        }
    }
    server.shutdown().await.unwrap();
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

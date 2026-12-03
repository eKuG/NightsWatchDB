//! One `GET /api/v1/metrics/query` holds its cells (groups x buckets) and the
//! chunks of its reply, whatever the data: at 100 groups and 2000 buckets that
//! is a few MiB, and a query with more groups than the limit is refused after
//! the engine has listed 101 of them, not after it has read them all.
//!
//! The allocator counts the whole process, so this is the only test of the
//! file.

mod common;
mod metrics_common;

use metrics_common::*;
use nwdb_server::Server;
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

#[global_allocator]
static ALLOC: Counting = Counting;

const MIB: usize = 1 << 20;
const GROUPS: usize = 100;
const BUCKETS: usize = 2000;
/// The chunks in flight of a streamed reply: 5 of 64 KiB.
const CHUNKS: usize = 5 * 64 * 1024;
/// Slack for everything of fixed size (the HTTP connection, the buffers a read
/// of a part takes, the key map of the groups).
const FIXED: usize = 2 * MIB;
/// Bytes a cell may take while a query runs: the value the answer holds
/// (16) and the state the engine keeps for it (about 32 measured, 48 allowed).
const CELL: usize = 48;
/// What a query refused for its groups may grow the heap by: it has listed
/// 101 groups and read the series of a part, not the 5000 series' cells.
const REFUSED: usize = 6 * MIB;

/// Reads the reply without keeping it; returns the status line and size.
fn fetch_counting(addr: std::net::SocketAddr, target: &str) -> (bool, usize) {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(120))).unwrap();
    write!(
        s,
        "GET {target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut buf = vec![0u8; 64 * 1024];
    let (mut total, mut ok) = (0usize, false);
    loop {
        let n = s.read(&mut buf).unwrap();
        if n == 0 {
            break;
        }
        if total == 0 {
            ok = buf.starts_with(b"HTTP/1.1 200");
        }
        total += n;
    }
    (ok, total)
}

async fn grown(addr: std::net::SocketAddr, target: String) -> (isize, bool, usize) {
    let base = live();
    reset_peak();
    let (ok, reply) = tokio::task::spawn_blocking(move || fetch_counting(addr, &target))
        .await
        .unwrap();
    (peak() - base, ok, reply)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn metric_query_heap_is_bounded_at_100_groups_and_2000_buckets() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = common::opts(dir.path());
    o.engine.flush_interval = Duration::from_secs(3600);
    o.engine.compaction.enabled = false;
    o.max_inflight_bytes = 1 << 30;
    let server = Server::start(o).await.unwrap();

    // 2000 buckets of a minute, ending a little ago; 100 series of 20 points
    // each, in 20 different buckets (and about 17 windows of the engine).
    let to = t0();
    let from = to - (BUCKETS as i64) * 60 * SECOND;
    let wide = (0..GROUPS)
        .flat_map(|g| {
            (0..20).map(move |j| {
                let time = from + (j * 100 + 1) * 60 * SECOND;
                int_point(time, 0, 1, vec![kv("g", &g.to_string())])
            })
        })
        .collect();
    // 5000 series of one point each: more groups than the limit.
    let many = (0..5000)
        .map(|g| int_point(from + 60 * SECOND, 0, 1, vec![kv("g", &g.to_string())]))
        .collect();
    send(
        &server,
        "svc",
        vec![gauge("wide", "1", wide), gauge("many", "1", many)],
    )
    .await;

    let api = server.api_addr();
    let query = |name: &str, f: &str| {
        format!(
            "/api/v1/metrics/query?name={name}&fn={f}&by=g&from={from}&to={to}&step=60000000000"
        )
    };
    let mut report = Vec::new();
    for flushed in [false, true] {
        if flushed {
            flush(&server).await;
        }
        for f in ["count", "last"] {
            let (g, ok, reply) = grown(api, query("wide", f)).await;
            assert!(ok, "{f}: not a 200");
            let bound = GROUPS * BUCKETS * CELL + CHUNKS + FIXED;
            report.push(format!(
                "flushed {flushed} {f}: the heap grew by {} KiB for a reply of {} KiB (bound {} KiB)",
                g >> 10,
                reply >> 10,
                bound >> 10
            ));
            assert!(g as usize <= bound, "{}", report.last().unwrap());
        }
        // More groups than the limit: a 400, and the work stops there.
        let (g, ok, reply) = grown(api, query("many", "count")).await;
        report.push(format!(
            "flushed {flushed} 5000 groups: the heap grew by {} KiB for a reply of {reply} bytes",
            g >> 10
        ));
        assert!(!ok && reply < 1024, "{}", report.last().unwrap());
        assert!((g as usize) <= REFUSED, "{}", report.last().unwrap());
    }
    for line in &report {
        eprintln!("{line}");
    }
    server.shutdown().await.unwrap();
}

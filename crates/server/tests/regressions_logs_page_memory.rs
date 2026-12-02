//! One `GET /api/v1/logs` holds its page and, when the page comes from a
//! part, the text it is read from, "which is of the same size", plus the
//! chunks in flight (README, "Heap of one request"). A page whose newest
//! record is a little under the 4 MiB page bound and whose next records are
//! small is the shape that makes the page's builders double just past the
//! bound: the page then takes twice its values while it is built.
//!
//! The allocator counts the whole process, so this is the only test of the
//! file.

mod common;
mod logs_common;

use nwdb_server::Server;
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

#[global_allocator]
static ALLOC: Counting = Counting;

const MIB: usize = 1 << 20;
/// The chunks in flight of a streamed reply: 5 of 64 KiB.
const CHUNKS: usize = 5 * 64 * 1024;
/// Slack for everything of fixed size (key columns of one group, parquet
/// pages, the HTTP connection).
const FIXED: usize = MIB;

/// Reads the reply without keeping it and returns its size and the number of
/// records in it.
fn fetch_counting(addr: std::net::SocketAddr, target: &str) -> (usize, usize) {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(120))).unwrap();
    write!(
        s,
        "GET {target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut buf = vec![0u8; 64 * 1024];
    let (mut total, mut records, mut tail) = (0usize, 0usize, Vec::<u8>::new());
    let mut ok = false;
    loop {
        let n = s.read(&mut buf).unwrap();
        if n == 0 {
            break;
        }
        if total == 0 {
            ok = buf.starts_with(b"HTTP/1.1 200");
        }
        total += n;
        tail.extend_from_slice(&buf[..n]);
        let needle = b"{\"key\":\"";
        records += tail.windows(needle.len()).filter(|w| *w == needle).count();
        let from = tail.len().saturating_sub(needle.len() - 1);
        tail.drain(..from);
    }
    assert!(ok, "not a 200");
    (total, records)
}

async fn grown(addr: std::net::SocketAddr, target: &'static str) -> (isize, usize, usize) {
    let base = live();
    reset_peak();
    let (reply, records) = tokio::task::spawn_blocking(move || fetch_counting(addr, target))
        .await
        .unwrap();
    (peak() - base, reply, records)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "the engine's page builder and trace walk are being changed"]
async fn a_listing_holds_no_more_than_its_page_and_the_text_it_is_read_from() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = common::opts(dir.path());
    o.engine.flush_interval = Duration::from_secs(3600);
    o.engine.compaction.enabled = false;
    o.max_inflight_bytes = 1 << 30;
    let server = Server::start(o).await.unwrap();
    let t = common::now_ns() - 600_000_000_000;

    // Twenty small records, then the newest one: a body 8 KiB under the
    // page bound. The page holds all 21 (about 4 MiB of values).
    let small: Vec<_> = (0..20)
        .map(|i| logs_common::record(t + i, 9, &format!("s{i} {}", "y".repeat(100))))
        .collect();
    logs_common::send(&server, "svc", small).await;
    let big_len = 4 * MIB - 8 * 1024;
    let big = logs_common::record(t + 100, 9, &"x".repeat(big_len));
    logs_common::send(&server, "svc", vec![big]).await;
    let page_values = big_len + 20 * 110;

    let api = server.api_addr();
    let (buffered, reply_b, records_b) = grown(api, "/api/v1/logs?limit=1000").await;
    logs_common::flush(&server).await;
    let (flushed, reply_f, records_f) = grown(api, "/api/v1/logs?limit=1000").await;
    server.shutdown().await.unwrap();

    assert_eq!(
        (records_b, records_f),
        (21, 21),
        "the page holds every record"
    );
    let ratio = |g: isize| g as f64 / page_values as f64;
    eprintln!(
        "page of {page_values} bytes of values: from the buffer the heap grew by {buffered} \
         ({:.2} x the page, reply {reply_b}), from a part by {flushed} ({:.2} x, reply {reply_f})",
        ratio(buffered),
        ratio(flushed)
    );
    // From the buffer: the page and the chunks.
    let bound_b = page_values + CHUNKS + FIXED;
    // From a part: the page, the text it is read from, and the chunks.
    let bound_f = 2 * page_values + CHUNKS + FIXED;
    assert!(
        buffered as usize <= bound_b && flushed as usize <= bound_f,
        "a page of {} KiB of values: the heap grew by {} KiB from the buffer (bound {} KiB) and \
         by {} KiB from a part (bound {} KiB)",
        page_values >> 10,
        buffered >> 10,
        bound_b >> 10,
        flushed >> 10,
        bound_f >> 10
    );
}

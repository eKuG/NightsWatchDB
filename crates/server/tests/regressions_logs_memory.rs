//! One `GET /api/v1/logs` holds a page and no more: the page stops at 4 MiB of
//! values (plus the one record that a page always has), however many records
//! match and however large they are, and the reply is streamed from it. The
//! allocator counts the whole process, so this is the only test of the file.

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

/// What one request cost: the heap it grew by at its peak, the size of the
/// reply and the number of records in it.
struct Cost {
    grown: isize,
    reply: usize,
    records: usize,
}

/// Counts the reply without keeping it, so that the client adds nothing to the
/// heap; the records are counted by their `"key":`, which no body here has.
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
        // A marker may straddle two reads.
        tail.extend_from_slice(&buf[..n]);
        let needle = b"{\"key\":\"";
        records += tail.windows(needle.len()).filter(|w| *w == needle).count();
        let keep = needle.len() - 1;
        let from = tail.len().saturating_sub(keep);
        tail.drain(..from);
    }
    assert!(ok, "not a 200");
    (total, records)
}

async fn measure(addr: std::net::SocketAddr, target: &'static str) -> Cost {
    let base = live();
    reset_peak();
    let (reply, records) = tokio::task::spawn_blocking(move || fetch_counting(addr, target))
        .await
        .unwrap();
    Cost {
        grown: peak() - base,
        reply,
        records,
    }
}

/// `n` records of `body_len` bytes each, sent four to a request; listed from
/// the buffer and again from a part.
async fn run(n: usize, body_len: usize) -> (Cost, Cost) {
    let dir = tempfile::tempdir().unwrap();
    let mut o = common::opts(dir.path());
    o.engine.flush_interval = Duration::from_secs(3600);
    o.engine.compaction.enabled = false;
    // One record of 32 MiB is charged 28 times its size while it is decoded.
    o.max_inflight_bytes = 4 << 30;
    let server = Server::start(o).await.unwrap();
    let t = common::now_ns() - 600_000_000_000;
    let mut sent = 0;
    while sent < n {
        let batch = (n - sent).min(4);
        let records = (sent..sent + batch)
            .map(|i| {
                let mut body = format!("r{i} ");
                body.push_str(&"x".repeat(body_len - body.len()));
                logs_common::record(t + i as u64, 9, &body)
            })
            .collect();
        logs_common::send(&server, "svc", records).await;
        sent += batch;
    }
    let api = server.api_addr();
    let buffered = measure(api, "/api/v1/logs?limit=1000").await;
    logs_common::flush(&server).await;
    let flushed = measure(api, "/api/v1/logs?limit=1000").await;
    server.shutdown().await.unwrap();
    (buffered, flushed)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listing_holds_a_page_and_not_what_matches() {
    // 40 MiB match; the page is the newest 3 (4 MiB of values holds three
    // records of 1 MiB and a few bytes each).
    let (buffered, flushed) = run(40, MIB).await;
    for (what, c) in [("buffered", &buffered), ("flushed", &flushed)] {
        eprintln!(
            "40 x 1 MiB {what}: {} records, reply {} bytes, heap grew by {} bytes",
            c.records, c.reply, c.grown
        );
        assert_eq!(c.records, 3, "{what}: the page stops at 4 MiB of values");
        assert!(c.reply < 4 * MIB + 4096, "{what}: reply {}", c.reply);
        // The page (3 MiB), the part's text while it is read into the page, and
        // the chunks in flight (7.1 MiB measured); the 40 MiB that match are
        // never held.
        assert!(
            c.grown < 12 * MIB as isize,
            "{what}: the heap grew by {} MiB for a page of 3 MiB",
            c.grown >> 20
        );
    }

    // One record of 32 MiB is the page: the reply is its size, and the heap
    // is twice that at most: the part's text and the page (64 MiB measured).
    let (buffered, flushed) = run(1, 32 * MIB).await;
    for (what, c) in [("buffered", &buffered), ("flushed", &flushed)] {
        eprintln!(
            "1 x 32 MiB {what}: {} records, reply {} bytes, heap grew by {} bytes",
            c.records, c.reply, c.grown
        );
        assert_eq!(c.records, 1);
        assert!(c.reply > 32 * MIB && c.reply < 33 * MIB, "{what}");
        assert!(
            c.grown < 80 * MIB as isize,
            "{what}: the heap grew by {} MiB for one record of 32 MiB",
            c.grown >> 20
        );
    }
}

//! A log listing reads its page before the first byte is sent and then lets go
//! of the database snapshot: a client that reads slowly keeps nothing but the
//! page alive.
//!
//! The engine at this point removes no log part (retention and merging do not
//! cover them yet), so the test cannot watch a removed file; it watches what
//! else a snapshot pins: the buffered rows that a flush has moved into a part.
//! The allocator counts the whole process, so this is the only test of the
//! file.

mod common;
mod logs_common;

use nwdb_server::Server;
use nwdb_testkit::alloc::{Counting, live};
use serde_json::Value;
use std::io::Read;
use std::net::TcpStream;
use std::time::{Duration, Instant};

#[global_allocator]
static ALLOC: Counting = Counting;

const MIB: isize = 1 << 20;

/// Waits for the heap to be at most `limit`; returns whether it was.
async fn heap_at_most(limit: isize) -> bool {
    let deadline = Instant::now() + Duration::from_secs(5);
    while live() > limit {
        if Instant::now() > deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    true
}

/// 40 MiB of log rows are in the buffer. A client reads the headers of a
/// listing (a page of 3 MiB of them, 18 MB as JSON: control characters take six
/// bytes each, more than the pipeline and the socket buffers hold, so the task
/// that writes the reply is still waiting for the client) and then reads
/// nothing. A flush moves the rows into a part: the buffer's memory must be
/// freed although the reply is not finished, which it is not if the reply
/// holds the snapshot the page was read from.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_reads_slowly_does_not_keep_the_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = common::opts(dir.path());
    o.engine.flush_interval = Duration::from_secs(3600);
    o.engine.compaction.enabled = false;
    o.max_inflight_bytes = 1 << 30;
    let server = Server::start(o).await.unwrap();
    let t = common::now_ns() - 600_000_000_000;
    let body = "\u{1}".repeat(1 << 20);
    for k in 0..10u64 {
        let records = (0..4).map(|i| logs_common::record(t + k * 4 + i, 9, &body));
        logs_common::send(&server, "svc", records.collect()).await;
    }
    drop(body);
    assert_eq!(server.engine().stats().logs_buffered, 40);
    let buffered = live();

    // A client that has the headers and reads nothing more.
    let api = server.api_addr();
    let mut client = tokio::task::spawn_blocking(move || {
        let mut s = TcpStream::connect(api).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
        std::io::Write::write_all(
            &mut s,
            b"GET /api/v1/logs?limit=1000 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .unwrap();
        let mut head = Vec::new();
        let mut one = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            s.read_exact(&mut one).unwrap();
            head.push(one[0]);
        }
        assert!(head.starts_with(b"HTTP/1.1 200"));
        s
    })
    .await
    .unwrap();

    // To show that the heap does tell: a snapshot of ours pins the buffer
    // across the flush.
    let held = server.engine().snapshot();
    logs_common::flush(&server).await;
    assert_eq!(server.engine().stats().logs_buffered, 0);
    assert!(server.engine().stats().log_parts > 0);
    assert!(
        !heap_at_most(buffered - 30 * MIB).await,
        "a held snapshot does not pin the buffer: the check shows nothing"
    );
    drop(held);

    // The reply's own snapshot is gone already, so the buffer is freed now,
    // while the client has read nothing.
    assert!(
        heap_at_most(buffered - 30 * MIB).await,
        "the buffer is still held ({} MiB of {} MiB freed) while a client reads slowly",
        (buffered - live()) >> 20,
        buffered >> 20
    );

    // The reply is whole all the same: the page, as it was read.
    let body = tokio::task::spawn_blocking(move || {
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).unwrap();
        common::dechunk(&rest)
    })
    .await
    .unwrap();
    server.shutdown().await.unwrap();
    assert!(body.len() > 12 << 20, "the reply is {} bytes", body.len());
    let v: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(v["logs"].as_array().unwrap().len(), 3);
    assert!(v["next"].is_string());
}

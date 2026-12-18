//! A ranged read whose connection drops in the middle of the body is a failure
//! to reach the store, not an object that is lost or short.

#![cfg(feature = "cloud")]

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;

use nwdb_core::{Error, PartFiles, is_unavailable};
use nwdb_store::{BlockCache, DeleteQueue, ObjectRemote, PartSet, Remote};

/// A server that answers every request with the headers of a 1000-byte object
/// and closes the connection after the first 10 bytes of the body, as a load
/// balancer or a reset connection does.
fn dropping_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(mut conn) = conn else { continue };
            let mut seen = Vec::new();
            let mut buf = [0u8; 4096];
            while !seen.windows(4).any(|w| w == b"\r\n\r\n") {
                match conn.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => seen.extend_from_slice(&buf[..n]),
                }
            }
            let _ = conn.write_all(
                b"HTTP/1.1 206 Partial Content\r\n\
                  Content-Length: 1000\r\n\
                  Content-Range: bytes 0-999/1000\r\n\
                  ETag: \"e\"\r\n\
                  Last-Modified: Thu, 17 Dec 2026 00:00:00 GMT\r\n\
                  Accept-Ranges: bytes\r\n\
                  \r\n\
                  0123456789",
            );
            let _ = conn.flush();
        }
    });
    format!("http://{addr}")
}

#[test]
fn a_body_cut_off_by_the_network_is_not_a_damaged_part() {
    let endpoint = dropping_server();
    let remote: Arc<dyn Remote> = Arc::new(
        ObjectRemote::new(
            "s3://bucket/db",
            [
                ("aws_endpoint", endpoint.as_str()),
                ("aws_allow_http", "true"),
                ("aws_skip_signature", "true"),
                ("aws_region", "us-east-1"),
            ],
        )
        .unwrap(),
    );
    let set = PartSet::new(
        remote,
        Arc::new(BlockCache::new(1 << 20)),
        Arc::new(DeleteQueue::new()),
        7,
        vec![("f".to_string(), 1000)],
        None,
    );
    let file = set.open("f").unwrap();
    let mut buf = vec![0u8; 1000];
    let e = file.read_exact_at(&mut buf, 0).unwrap_err();
    let (kind, unavailable, text) = (e.kind(), is_unavailable(&e), e.to_string());
    let mapped = Error::read_failed("f", e);
    assert!(
        unavailable && matches!(mapped, Error::Io(_)),
        "a connection that dropped in the middle of the body reads as {mapped:?} \
         (source error kind {kind:?}, marked unavailable: {unavailable}): {text}"
    );
}

//! Tokens, the limits of new connections and TLS on the OTLP door.

mod arrow_common;
mod common;

use arrow_common::{BatchStatus, cases, grpc};
use bytes::{Buf, Bytes, BytesMut};
use common::{Feed, connect, opts};
use http::{Request, Response};
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::client::conn::http2::SendRequest;
use hyper_util::rt::{TokioExecutor, TokioIo};
use nwdb_access::{Access, Settings, TlsFiles};
use nwdb_server::{Server, ServerOptions};
use nwdb_testkit::mem;
use nwdb_testkit::tls::{certificate, connect as tls_connect};
use prost::Message;
use std::io::{ErrorKind, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;

const INGEST: &str = "ingest-0123456789abcdef0123456789abcdef";
const READ: &str = "read-0123456789abcdef0123456789abcdef00";

const PATHS: [&str; 7] = [
    "/opentelemetry.proto.collector.trace.v1.TraceService/Export",
    "/opentelemetry.proto.collector.logs.v1.LogsService/Export",
    "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export",
    "/opentelemetry.proto.collector.profiles.v1development.ProfilesService/Export",
    "/opentelemetry.proto.experimental.arrow.v1.ArrowTracesService/ArrowTraces",
    "/opentelemetry.proto.experimental.arrow.v1.ArrowLogsService/ArrowLogs",
    "/opentelemetry.proto.experimental.arrow.v1.ArrowMetricsService/ArrowMetrics",
];
const NO_SUCH_PATH: &str = "/opentelemetry.proto.collector.none.v1.NoService/None";

/// The credentials file of a test, with both tokens.
fn credentials(dir: &Path) -> PathBuf {
    let path = dir.join("credentials");
    std::fs::write(&path, format!("in ingest {INGEST}\nout read {READ}\n")).unwrap();
    path
}

fn access(auth_file: Option<PathBuf>, tls: Option<TlsFiles>) -> Arc<Access> {
    Access::open(&Settings {
        auth_file,
        token: None,
        tls,
    })
    .unwrap()
}

/// Options of a server that needs a token, on a data directory below `dir`.
fn protected(dir: &Path) -> ServerOptions {
    let mut o = opts(&dir.join("data"));
    o.access = access(Some(credentials(dir)), None);
    o.drain_timeout = Duration::from_millis(500);
    o
}

fn request<B>(path: &str, tokens: &[&str], body: B) -> Request<B> {
    let mut req = Request::post(format!("http://localhost{path}"))
        .header("content-type", "application/grpc")
        .header("te", "trailers");
    for token in tokens {
        req = req.header("authorization", format!("Bearer {token}"));
    }
    req.body(body).unwrap()
}

/// The status of a reply, from its headers or its trailers.
async fn status(response: Response<Incoming>) -> (u8, String) {
    let (parts, body) = response.into_parts();
    let trailers = body.collect().await.unwrap().trailers().cloned();
    let of = |h: &http::HeaderMap| {
        let code = h.get("grpc-status")?.to_str().unwrap().parse().unwrap();
        let message = h.get("grpc-message").map(|v| v.to_str().unwrap());
        Some((code, message.unwrap_or_default().to_owned()))
    };
    of(&parts.headers)
        .or_else(|| trailers.as_ref().and_then(of))
        .expect("no grpc-status")
}

/// A request body with `chunks` that stays open as long as the sender lives.
fn feed(chunks: &[Bytes]) -> (mpsc::UnboundedSender<Bytes>, Feed) {
    let (tx, rx) = mpsc::unbounded_channel();
    for c in chunks {
        tx.send(c.clone()).unwrap();
    }
    (tx, Feed(rx))
}

/// Sends `request` and waits for its status, at most 5 s.
async fn send(sender: &mut SendRequest<Feed>, request: Request<Feed>) -> (u8, String) {
    tokio::time::timeout(Duration::from_secs(5), async {
        sender.ready().await.unwrap();
        status(sender.send_request(request).await.unwrap()).await
    })
    .await
    .expect("no reply in time")
}

/// A whole call: the body is `body` and ends.
async fn call(
    sender: &mut SendRequest<Feed>,
    path: &str,
    tokens: &[&str],
    body: Bytes,
) -> (u8, String) {
    let (tx, rx) = feed(&[body]);
    drop(tx);
    send(sender, request(path, tokens, rx)).await
}

/// An empty export request, with the token that may send it.
async fn export(sender: &mut SendRequest<Feed>, tokens: &[&str]) -> u8 {
    call(sender, PATHS[0], tokens, grpc(false, b"")).await.0
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(10), "{what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Whether the server has closed `s`; reads what it sent before.
fn is_closed(s: &mut TcpStream) -> bool {
    s.set_read_timeout(Some(Duration::from_millis(1))).unwrap();
    let mut buf = [0u8; 1024];
    loop {
        match s.read(&mut buf) {
            Ok(0) => return true,
            Ok(_) => {}
            Err(e) => return !matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_path_needs_a_token_with_the_ingest_right() {
    let dir = tempfile::tempdir().unwrap();
    let open = Server::start(opts(&dir.path().join("open"))).await.unwrap();
    let server = Server::start(protected(dir.path())).await.unwrap();
    let mut today = connect::<Feed>(open.otlp_grpc_addr()).await;
    let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
    for path in PATHS.into_iter().chain([NO_SUCH_PATH]) {
        // An export takes one empty message, an Arrow stream may end at once.
        let body = if path.ends_with("/Export") {
            grpc(false, b"")
        } else {
            Bytes::new()
        };
        let unknown = (
            16,
            "no valid credential: send the header authorization: Bearer <token>".to_owned(),
        );
        for tokens in [&[][..], &["wrong-0123456789abcdef0123456789abcdef"]] {
            let got = call(&mut send, path, tokens, body.clone()).await;
            assert_eq!(got, unknown, "{path} {tokens:?}");
        }
        let got = call(&mut send, path, &[READ], body.clone()).await;
        let no_right = "the credential does not have the ingest right".to_owned();
        assert_eq!(got, (7, no_right), "{path}");
        let expected = call(&mut today, path, &[], body.clone()).await;
        let got = call(&mut send, path, &[INGEST], body).await;
        assert_eq!(got, expected, "{path}");
        assert_eq!(got.0, if path == NO_SUCH_PATH { 12 } else { 0 }, "{path}");
    }
    server.shutdown().await.unwrap();
    open.shutdown().await.unwrap();
}

#[test]
fn the_list_of_paths_is_the_list_of_the_door() {
    let sources = [
        include_str!("../src/door.rs"),
        include_str!("../src/door/arrow.rs"),
    ];
    let mut served: Vec<&str> = sources
        .iter()
        .flat_map(|s| s.split('"'))
        .filter(|s| {
            s.starts_with("/opentelemetry.")
                && (s.ends_with("/Export")
                    || s.starts_with("/opentelemetry.proto.experimental.arrow."))
        })
        .collect();
    served.sort_unstable();
    served.dedup();
    let mut listed = PATHS.to_vec();
    listed.sort_unstable();
    assert_eq!(served, listed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_call_takes_no_call_slot() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.max_calls = 1;
    o.budget_wait = Duration::from_secs(30);
    o.stall_timeout = Duration::from_secs(60);
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let mut quiet = connect::<Feed>(addr).await;
    let (_tx, body) = feed(&[]);
    quiet.ready().await.unwrap();
    let _held = tokio::spawn(quiet.send_request(request(PATHS[0], &[INGEST], body)));
    until("the slot is not taken", || server.door_room()[0].0 == 0).await;

    let mut other = connect::<Feed>(addr).await;
    let start = Instant::now();
    assert_eq!(export(&mut other, &[]).await, 16);
    assert!(start.elapsed() < Duration::from_secs(2));
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_arrow_stream_takes_no_place_and_asks_no_stream_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.max_arrow_streams = 1;
    o.budget_wait = Duration::from_secs(30);
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let case = cases()
        .into_iter()
        .find(|c| c.arrow_path() == PATHS[4])
        .unwrap();

    let mut quiet = connect::<Feed>(addr).await;
    let (tx, body) = feed(&[]);
    quiet.ready().await.unwrap();
    // The reply headers come with the first status.
    let reply = tokio::spawn(quiet.send_request(request(PATHS[4], &[INGEST], body)));
    until("the place is not taken", || server.door_room()[4].0 == 0).await;

    let mut other = connect::<Feed>(addr).await;
    let start = Instant::now();
    let got = call(&mut other, PATHS[4], &[], Bytes::new()).await;
    assert_eq!(got.0, 16);
    assert!(start.elapsed() < Duration::from_secs(2));

    tx.send(grpc(false, &case.messages[0])).unwrap();
    let answered = tokio::time::timeout(Duration::from_secs(5), async {
        let response = reply.await.unwrap().unwrap();
        let mut body = response.into_body();
        let mut data = BytesMut::new();
        loop {
            let frame = body.frame().await.expect("the stream ended").unwrap();
            data.extend_from_slice(&frame.into_data().expect("the stream ended"));
            if data.len() >= 5
                && data.len() >= 5 + u32::from_be_bytes(data[1..5].try_into().unwrap()) as usize
            {
                data.advance(5);
                return BatchStatus::decode(data.freeze()).unwrap();
            }
        }
    })
    .await
    .expect("the open stream does not answer");
    assert_eq!(answered.status_code, 0);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_calls_that_announce_large_messages_hold_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.first_request_timeout = Duration::from_secs(60);
    let server = Server::start(o).await.unwrap();
    let mut sender = connect::<Feed>(server.otlp_grpc_addr()).await;
    // A message of 64 MiB, of which the first 64 KiB are sent.
    let mut head = vec![0u8];
    head.extend_from_slice(&(64u32 << 20).to_be_bytes());
    head.resize(64 << 10, 0);
    let head = Bytes::from(head);
    let room = server.door_room();
    let mut before = 0;
    // The first calls warm up the connection and the allocator.
    for i in 0..1100 {
        if i == 100 {
            before = mem::memory().1;
        }
        let (tx, body) = feed(std::slice::from_ref(&head));
        let (code, _) = send(&mut sender, request(PATHS[0], &[], body)).await;
        assert_eq!(code, 16, "call {i}");
        drop(tx);
    }
    assert_eq!(server.door_room(), room);
    let grown = mem::memory().1.saturating_sub(before);
    assert!(grown < 16 << 20, "resident memory grew by {grown} bytes");
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silent_connections_do_not_keep_the_others_out() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.otlp_max_connections = 8;
    o.otlp_max_unaccepted = 2;
    // Long, so that only the number of new connections closes one.
    o.first_request_timeout = Duration::from_secs(60);
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let mut old = connect::<Feed>(addr).await;
    assert_eq!(export(&mut old, &[INGEST]).await, 0);

    let stop = Arc::new(AtomicBool::new(false));
    let calls = tokio::spawn({
        let stop = stop.clone();
        async move {
            while !stop.load(Ordering::Relaxed) {
                assert_eq!(export(&mut old, &[INGEST]).await, 0);
            }
            old
        }
    });
    let mut silent: Vec<TcpStream> = (0..20).map(|_| TcpStream::connect(addr).unwrap()).collect();
    let mut new = connect::<Feed>(addr).await;
    assert_eq!(export(&mut new, &[INGEST]).await, 0);
    stop.store(true, Ordering::Relaxed);
    let mut old = calls.await.unwrap();
    assert_eq!(export(&mut old, &[INGEST]).await, 0);

    // Two places: the 19th and 20th took those of the 17th and 18th, and the
    // client that came after them took that of the 19th.
    until("the oldest silent connections are open", || {
        silent[..19].iter_mut().all(is_closed)
    })
    .await;
    assert!(!is_closed(&mut silent[19]), "the newest one is closed");
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_connection_without_an_accepted_call_is_closed_in_time() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.first_request_timeout = Duration::from_millis(500);
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();

    let start = Instant::now();
    let mut silent = TcpStream::connect(addr).unwrap();
    let mut refused = connect::<Feed>(addr).await;
    let mut accepted = connect::<Feed>(addr).await;
    // Accepted at its head, and longer than the limit before it ends.
    let (tx, body) = feed(&[]);
    accepted.ready().await.unwrap();
    let long = tokio::spawn(accepted.send_request(request(PATHS[0], &[INGEST], body)));
    assert_eq!(export(&mut refused, &[]).await, 16);
    while !refused.is_closed() {
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "refused calls only"
        );
        let (tx, body) = feed(&[]);
        drop(tx);
        if refused.ready().await.is_ok() {
            let _ = refused.send_request(request(PATHS[0], &[], body)).await;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    until("the silent connection is open", || is_closed(&mut silent)).await;
    assert!(start.elapsed() < Duration::from_secs(2), "silent");

    tokio::time::sleep(Duration::from_secs(2).saturating_sub(start.elapsed())).await;
    tx.send(grpc(false, b"")).unwrap();
    drop(tx);
    assert_eq!(status(long.await.unwrap().unwrap()).await.0, 0);
    assert_eq!(export(&mut accepted, &[INGEST]).await, 0);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_authorization_headers_count_as_none() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(protected(dir.path())).await.unwrap();
    let mut sender = connect::<Feed>(server.otlp_grpc_addr()).await;
    assert_eq!(export(&mut sender, &[INGEST, INGEST]).await, 16);
    assert_eq!(export(&mut sender, &[INGEST]).await, 0);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn with_a_certificate_the_door_speaks_tls_only() {
    let dir = tempfile::tempdir().unwrap();
    let made = certificate(dir.path(), "server");
    let tls = TlsFiles {
        cert: made.cert.clone(),
        key: made.key,
    };
    let mut o = protected(dir.path());
    o.access = access(Some(credentials(dir.path())), Some(tls));
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();

    let io = tls_connect(addr, &made.cert, &[b"h2"]).await.unwrap();
    let (mut sender, conn) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(io))
            .await
            .unwrap();
    tokio::spawn(conn);
    assert_eq!(export(&mut sender, &[INGEST]).await, 0);
    assert_eq!(export(&mut sender, &[]).await, 16);

    // A client without TLS gets no HTTP/2 back, and the connection ends.
    let mut plain = tokio::net::TcpStream::connect(addr).await.unwrap();
    plain
        .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0")
        .await
        .unwrap();
    let mut got = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), plain.read_to_end(&mut got))
        .await
        .expect("the plain connection stays open");
    // At most a TLS alert, never an HTTP/2 SETTINGS frame.
    assert!(got.is_empty() || got[0] == 0x15, "{got:?}");
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_does_not_wait_for_a_handshake() {
    let dir = tempfile::tempdir().unwrap();
    let made = certificate(dir.path(), "server");
    let tls = TlsFiles {
        cert: made.cert.clone(),
        key: made.key,
    };
    let mut o = protected(dir.path());
    o.access = access(Some(credentials(dir.path())), Some(tls));
    o.drain_timeout = Duration::from_secs(30);
    let server = Server::start(o).await.unwrap();
    let mut stalled = Vec::new();
    for (addr, alpn) in [
        (server.otlp_grpc_addr(), &b"h2"[..]),
        (server.api_addr(), b"http/1.1"),
    ] {
        // The start of a ClientHello, and no more.
        let mut s = TcpStream::connect(addr).unwrap();
        s.write_all(&[0x16, 0x03, 0x01, 0x00, 0xff]).unwrap();
        stalled.push(s);
        // Connections are accepted in order: once this one is served, so is
        // the stalled one.
        tls_connect(addr, &made.cert, &[alpn]).await.unwrap();
    }
    let start = Instant::now();
    server.shutdown().await.unwrap();
    assert!(start.elapsed() < Duration::from_secs(3));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_credentials_nothing_changes() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.first_request_timeout = Duration::from_millis(100);
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let mut silent = TcpStream::connect(addr).unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut sender = connect::<Feed>(addr).await;
    assert_eq!(export(&mut sender, &[]).await, 0);
    assert!(!is_closed(&mut silent));
    drop(silent);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_token_is_refused_on_a_kept_connection() {
    let dir = tempfile::tempdir().unwrap();
    let file = credentials(dir.path());
    let o = protected(dir.path());
    let held = o.access.clone();
    let server = Server::start(o).await.unwrap();
    let mut sender = connect::<Feed>(server.otlp_grpc_addr()).await;
    assert_eq!(export(&mut sender, &[INGEST]).await, 0);
    std::fs::write(&file, format!("out read {READ}\n")).unwrap();
    tokio::task::spawn_blocking(move || held.reload())
        .await
        .unwrap();
    assert_eq!(export(&mut sender, &[INGEST]).await, 16);
    server.shutdown().await.unwrap();
}

/// 1,024 connections that never send a token, while a good client works.
async fn flood(tls: bool) {
    let dir = tempfile::tempdir().unwrap();
    let made = certificate(dir.path(), "server");
    let files = tls.then(|| TlsFiles {
        cert: made.cert.clone(),
        key: made.key.clone(),
    });
    let mut o = protected(dir.path());
    o.access = access(Some(credentials(dir.path())), files);
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let silent: Vec<TcpStream> = (0..1024)
        .map(|_| TcpStream::connect(addr).unwrap())
        .collect();
    let start = Instant::now();
    let mut sender = if tls {
        let io = tls_connect(addr, &made.cert, &[b"h2"]).await.unwrap();
        let (sender, conn) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(io))
                .await
                .unwrap();
        tokio::spawn(conn);
        sender
    } else {
        connect::<Feed>(addr).await
    };
    for _ in 0..20 {
        assert_eq!(export(&mut sender, &[INGEST]).await, 0);
    }
    println!(
        "tls {tls}: 20 calls among 1,024 silent in {:?}",
        start.elapsed()
    );
    assert!(start.elapsed() < Duration::from_secs(5));
    drop(silent);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_thousand_silent_connections_leave_room() {
    flood(false).await;
    flood(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handshake_of_one_byte_a_second_is_cut_at_the_limit() {
    let dir = tempfile::tempdir().unwrap();
    let made = certificate(dir.path(), "server");
    let tls = TlsFiles {
        cert: made.cert,
        key: made.key,
    };
    let mut o = protected(dir.path());
    o.access = access(Some(credentials(dir.path())), Some(tls));
    o.first_request_timeout = Duration::from_secs(3);
    let server = Server::start(o).await.unwrap();
    let mut slow = TcpStream::connect(server.otlp_grpc_addr()).unwrap();
    let start = Instant::now();
    for byte in [0x16, 0x03, 0x01, 0x00, 0xff, 0x01, 0x00, 0x00] {
        if is_closed(&mut slow) || slow.write_all(&[byte]).is_err() {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert!(is_closed(&mut slow));
    println!("closed after {:?}", start.elapsed());
    assert!(start.elapsed() < Duration::from_secs(6));
    server.shutdown().await.unwrap();
}

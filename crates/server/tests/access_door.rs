//! Tokens, the limits of new connections and TLS on the OTLP door.

mod arrow_common;
mod common;

use arrow_common::{BatchStatus, Case, cases, grpc, load, sync_gate};
use bytes::{Buf, Bytes, BytesMut};
use common::{Feed, connect, opts};
use http::{Request, Response};
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::client::conn::http2::SendRequest;
use hyper_util::rt::{TokioExecutor, TokioIo};
use nwdb_access::{Access, Listener, Settings, TlsFiles};
use nwdb_server::{Server, ServerOptions};
use nwdb_testkit::tls::{certificate, connect as tls_connect};
use prost::Message;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;

const INGEST: &str = "ingest-0123456789abcdef0123456789abcdef";
const READ: &str = "read-0123456789abcdef0123456789abcdef00";
/// The token that takes the place of `INGEST` in a file written again.
const NEXT: &str = "next-0123456789abcdef0123456789abcdef00";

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
/// How an Arrow stream ends whose token was removed.
const TOKEN_GONE: &str = "the token of this stream is no longer valid; open a new one with a \
                          valid token and send the batches without a status again";

/// The credentials file of a test, with both tokens.
fn credentials(dir: &Path) -> PathBuf {
    let path = dir.join("credentials");
    std::fs::write(&path, format!("in ingest {INGEST}\nout read {READ}\n")).unwrap();
    path
}

/// Writes the credentials file of a running server again, with `NEXT` for
/// `INGEST`, and has the server read it.
async fn replace_token(dir: &Path, access: Arc<Access>) {
    let line = format!("next ingest,read {NEXT}\n");
    std::fs::write(dir.join("credentials"), line).unwrap();
    tokio::task::spawn_blocking(move || access.reload())
        .await
        .unwrap();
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
/// A connection has long for its first accepted call, so that no test has to
/// send it soon; a test of that limit sets its own.
fn protected(dir: &Path) -> ServerOptions {
    let mut o = opts(&dir.join("data"));
    o.access = access(Some(credentials(dir)), None);
    o.drain_timeout = Duration::from_millis(500);
    o.first_request_timeout = Duration::from_secs(60);
    o
}

/// The same with a second token, `NEXT`, that may also read.
fn protected_twice(dir: &Path) -> ServerOptions {
    let mut o = protected(dir);
    let file = dir.join("credentials");
    let both = format!("in ingest {INGEST}\nnext ingest,read {NEXT}\n");
    std::fs::write(&file, both).unwrap();
    o.access = access(Some(file), None);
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

fn grpc_status(headers: &http::HeaderMap) -> Option<(u8, String)> {
    let code = headers.get("grpc-status")?.to_str().unwrap();
    let message = headers.get("grpc-message").map(|v| v.to_str().unwrap());
    Some((
        code.parse().unwrap(),
        message.unwrap_or_default().to_owned(),
    ))
}

/// The status of a reply, from its headers or its trailers.
async fn status(response: Response<Incoming>) -> (u8, String) {
    let (parts, body) = response.into_parts();
    let trailers = body.collect().await.unwrap().trailers().cloned();
    grpc_status(&parts.headers)
        .or_else(|| trailers.as_ref().and_then(grpc_status))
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

/// More than anything takes that does not wait, also on a machine that is busy
/// with something else, and less than what a call waits for in every test where
/// it must not wait.
const SOON: Duration = Duration::from_secs(30);

/// Sends `request` and waits for its status.
async fn send(sender: &mut SendRequest<Feed>, request: Request<Feed>) -> (u8, String) {
    tokio::time::timeout(SOON, async {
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

/// A connection inside TLS.
async fn tls_client(addr: SocketAddr, cert: &Path) -> SendRequest<Feed> {
    let io = tls_connect(addr, cert, &[b"h2"]).await.unwrap();
    let (sender, conn) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(io))
            .await
            .unwrap();
    tokio::spawn(conn);
    sender
}

/// Some traces as an Arrow stream of more than one message.
fn traces() -> Case {
    cases()
        .into_iter()
        .find(|c| c.arrow_path() == PATHS[4] && c.messages.len() > 1)
        .unwrap()
}

/// An open Arrow stream.
struct Stream {
    tx: mpsc::UnboundedSender<Bytes>,
    body: Incoming,
    data: BytesMut,
}

impl Stream {
    /// Opens a stream with `token` and stores `first`: the reply begins with
    /// the first status.
    async fn open(sender: &mut SendRequest<Feed>, token: &str, first: &[u8]) -> Self {
        let (tx, body) = feed(&[grpc(false, first)]);
        sender.ready().await.unwrap();
        let reply = sender.send_request(request(PATHS[4], &[token], body));
        let reply = tokio::time::timeout(SOON, reply).await;
        let mut stream = Self {
            tx,
            body: reply.expect("no reply in time").unwrap().into_body(),
            data: BytesMut::new(),
        };
        stream.stored().await;
        stream
    }

    /// Waits until the next batch is stored.
    async fn stored(&mut self) {
        let end = self.next().await;
        assert!(end.is_none(), "the stream ended: {end:?}");
    }

    /// Waits for the end, which is one in order: the number of batches that
    /// are stored before it, and the code and message of the stream.
    async fn end(mut self) -> (u64, u8, String) {
        let mut stored = 0;
        loop {
            match self.next().await {
                None => stored += 1,
                Some((code, why)) => return (stored, code, why),
            }
        }
    }

    /// Waits for the status of the next batch, which is stored, or for the end
    /// of the stream in its trailers.
    async fn next(&mut self) -> Option<(u8, String)> {
        tokio::time::timeout(SOON, async {
            loop {
                if self.data.len() >= 5 {
                    let len = u32::from_be_bytes(self.data[1..5].try_into().unwrap()) as usize;
                    if self.data.len() >= 5 + len {
                        self.data.advance(5);
                        let status = BatchStatus::decode(self.data.split_to(len)).unwrap();
                        assert_eq!(status.status_code, 0, "{}", status.status_message);
                        return None;
                    }
                }
                let frame = self.body.frame().await.expect("the stream is cut");
                match frame.expect("the stream is cut").into_data() {
                    Ok(data) => self.data.extend_from_slice(&data),
                    Err(frame) => return grpc_status(&frame.into_trailers().unwrap()),
                }
            }
        })
        .await
        .expect("the open stream does not answer")
    }
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < SOON, "{what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Waits until the server has told the connection to end, while calls that are
/// refused come on it: `sender` notices it with the next call.
async fn until_told_to_end(sender: &mut SendRequest<Feed>, tokens: &[&[&str]]) {
    let start = Instant::now();
    let mut tokens = tokens.iter().cycle();
    while !sender.is_closed() {
        assert!(start.elapsed() < SOON, "refused calls keep the connection");
        if sender.ready().await.is_ok() {
            let (_, body) = feed(&[]);
            let call = request(PATHS[0], tokens.next().unwrap(), body);
            if let Ok(refused) = sender.send_request(call).await {
                assert_eq!(status(refused).await.0, 16);
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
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
    o.budget_wait = Duration::from_secs(60);
    o.stall_timeout = Duration::from_secs(120);
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let mut quiet = connect::<Feed>(addr).await;
    let (_tx, body) = feed(&[]);
    quiet.ready().await.unwrap();
    let _held = tokio::spawn(quiet.send_request(request(PATHS[0], &[INGEST], body)));
    until("the slot is not taken", || server.door_room()[0].0 == 0).await;

    let mut other = connect::<Feed>(addr).await;
    assert_eq!(export(&mut other, &[]).await, 16);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_arrow_stream_takes_no_place_and_asks_no_stream_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.max_arrow_streams = 1;
    o.budget_wait = Duration::from_secs(60);
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let case = traces();

    // A stream that has stored a batch and owes no status is asked to end at
    // once when a new one needs its place.
    let mut quiet = connect::<Feed>(addr).await;
    let mut stream = Stream::open(&mut quiet, INGEST, &case.messages[0]).await;
    assert_eq!(server.door_room()[4].0, 0, "the place is not taken");

    let mut other = connect::<Feed>(addr).await;
    let got = call(&mut other, PATHS[4], &[], Bytes::new()).await;
    assert_eq!(got.0, 16);

    stream.tx.send(grpc(false, &case.messages[1])).unwrap();
    stream.stored().await;
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_calls_that_announce_large_messages_hold_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.max_inflight_bytes = 1 << 20;
    o.budget_wait = Duration::from_secs(60);
    o.stall_timeout = Duration::from_secs(120);
    o.receive_timeout = Duration::from_secs(120);
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();
    // The head of a message of 64 MiB takes the whole pool of bytes read.
    let mut head = vec![0u8];
    head.extend_from_slice(&(64u32 << 20).to_be_bytes());
    let mut accepted = connect::<Feed>(addr).await;
    let (_tx, body) = feed(&[Bytes::from(head.clone())]);
    accepted.ready().await.unwrap();
    let _held = tokio::spawn(accepted.send_request(request(PATHS[0], &[INGEST], body)));
    until("the pool is not taken", || server.door_room()[1].0 == 0).await;
    let room = server.door_room();

    // The same head without a token, and the first 64 KiB of the message.
    let mut refused = connect::<Feed>(addr).await;
    head.resize(64 << 10, 0);
    let head = Bytes::from(head);
    for i in 0..100 {
        let (_tx, body) = feed(std::slice::from_ref(&head));
        let (code, _) = send(&mut refused, request(PATHS[0], &[], body)).await;
        assert_eq!(code, 16, "call {i}");
    }
    assert_eq!(server.door_room(), room);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silent_connections_do_not_keep_the_others_out() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.otlp_max_connections = 8;
    o.otlp_max_unaccepted = 2;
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
    const LIMIT: Duration = Duration::from_secs(5);
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    // The first calls below have to come within it.
    o.first_request_timeout = LIMIT;
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();

    // An attempt that takes half of the limit was held up and shows nothing.
    // That is decided before its outcome is looked at.
    let mut attempts = 0..5;
    let (start, mut silent, mut refused, mut accepted, tx, long) = loop {
        assert!(attempts.next().is_some(), "held up in every attempt");
        let start = Instant::now();
        let begun = tokio::spawn(async move {
            let silent = TcpStream::connect(addr).unwrap();
            let mut refused = connect::<Feed>(addr).await;
            let mut accepted = connect::<Feed>(addr).await;
            // Accepted at its head, and longer than the limit before it ends.
            let (tx, body) = feed(&[]);
            accepted.ready().await.unwrap();
            let long = tokio::spawn(accepted.send_request(request(PATHS[0], &[INGEST], body)));
            assert_eq!(export(&mut refused, &[]).await, 16);
            (start, silent, refused, accepted, tx, long)
        });
        let begun = begun.await;
        if start.elapsed() < LIMIT / 2 {
            break begun.unwrap();
        }
    };
    until_told_to_end(&mut refused, &[&[]]).await;
    until("the silent connection is open", || is_closed(&mut silent)).await;

    tokio::time::sleep(Duration::from_secs(8).saturating_sub(start.elapsed())).await;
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

    let mut sender = tls_client(addr, &made.cert).await;
    assert_eq!(export(&mut sender, &[INGEST]).await, 0);
    assert_eq!(export(&mut sender, &[]).await, 16);

    // A client without TLS gets no HTTP/2 back, and the connection ends.
    let mut plain = tokio::net::TcpStream::connect(addr).await.unwrap();
    plain
        .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0")
        .await
        .unwrap();
    let mut got = Vec::new();
    let _ = tokio::time::timeout(SOON, plain.read_to_end(&mut got))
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
    assert!(start.elapsed() < Duration::from_secs(8));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_credentials_no_token_is_needed_and_no_connection_is_ended() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.first_request_timeout = Duration::from_millis(100);
    o.otlp_recheck = Duration::from_millis(20);
    o.otlp_recheck_grace = Duration::ZERO;
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let mut silent = TcpStream::connect(addr).unwrap();
    let mut sender = connect::<Feed>(addr).await;
    assert_eq!(export(&mut sender, &[]).await, 0);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(export(&mut sender, &[]).await, 0);
    assert!(!is_closed(&mut silent));
    drop(silent);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_certificate_without_credentials_asks_for_no_token() {
    let dir = tempfile::tempdir().unwrap();
    let made = certificate(dir.path(), "server");
    let mut o = opts(&dir.path().join("data"));
    o.access = access(
        None,
        Some(TlsFiles {
            cert: made.cert.clone(),
            key: made.key,
        }),
    );
    let server = Server::start(o).await.unwrap();
    let mut sender = tls_client(server.otlp_grpc_addr(), &made.cert).await;
    assert_eq!(export(&mut sender, &[]).await, 0);
    drop(sender);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_token_is_refused_on_a_kept_connection() {
    let dir = tempfile::tempdir().unwrap();
    let o = protected(dir.path());
    let held = o.access.clone();
    let server = Server::start(o).await.unwrap();
    let mut sender = connect::<Feed>(server.otlp_grpc_addr()).await;
    assert_eq!(export(&mut sender, &[INGEST]).await, 0);
    replace_token(dir.path(), held).await;
    assert_eq!(export(&mut sender, &[INGEST]).await, 16);
    server.shutdown().await.unwrap();
}

/// The holder of a removed token cannot keep its connection, which is the only
/// one here, with nothing but answers to the server's pings.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_connection_ends_when_its_token_is_removed() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.otlp_max_connections = 1;
    o.otlp_recheck = Duration::from_millis(100);
    let held = o.access.clone();
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let mut removed = connect::<Feed>(addr).await;
    assert_eq!(export(&mut removed, &[INGEST]).await, 0);

    replace_token(dir.path(), held.clone()).await;
    let mut next = connect::<Feed>(addr).await;
    assert_eq!(export(&mut next, &[NEXT]).await, 0);
    until("its client sees no end", || removed.is_closed()).await;
    assert_eq!(held.refused(Listener::Otlp), 1, "one end is one refusal");
    server.shutdown().await.unwrap();
}

/// The holder of a removed token cannot keep its connection by calls either.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_calls_do_not_keep_the_connection_of_a_removed_token() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.otlp_recheck = Duration::from_millis(300);
    let held = o.access.clone();
    let server = Server::start(o).await.unwrap();
    let mut removed = connect::<Feed>(server.otlp_grpc_addr()).await;
    assert_eq!(export(&mut removed, &[INGEST]).await, 0);
    replace_token(dir.path(), held).await;
    until_told_to_end(&mut removed, &[&[INGEST], &[]]).await;
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_open_arrow_stream_ends_when_its_token_is_removed() {
    let dir = tempfile::tempdir().unwrap();
    let case = traces();
    let mut o = protected(dir.path());
    o.otlp_max_connections = 1;
    o.otlp_recheck = Duration::from_millis(100);
    // Neither of these ends the stream while the test runs.
    o.otlp_recheck_grace = Duration::from_secs(600);
    o.arrow_idle_timeout = Duration::from_secs(600);
    let held = o.access.clone();
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let mut removed = connect::<Feed>(addr).await;
    let stream = Stream::open(&mut removed, INGEST, &case.messages[0]).await;

    replace_token(dir.path(), held).await;
    let end = (0, 14, TOKEN_GONE.to_owned());
    assert_eq!(stream.end().await, end);
    // With its last stream the connection has ended too, and gives its place.
    let mut next = connect::<Feed>(addr).await;
    assert_eq!(export(&mut next, &[NEXT]).await, 0);
    until("the stream keeps its place", || {
        let (free, total) = server.door_room()[4];
        free == total
    })
    .await;
    server.shutdown().await.unwrap();
}

/// Two senders share a connection, as they do behind a proxy. The last
/// accepted call came with the token that is removed; the stream of the other
/// one goes on, and so does the connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_with_a_valid_token_is_not_cut_with_another_one() {
    let dir = tempfile::tempdir().unwrap();
    let case = traces();
    let mut o = protected_twice(dir.path());
    o.otlp_recheck = Duration::from_millis(50);
    o.otlp_recheck_grace = Duration::from_millis(100);
    let held = o.access.clone();
    let server = Server::start(o).await.unwrap();
    let mut shared = connect::<Feed>(server.otlp_grpc_addr()).await;
    let mut stream = Stream::open(&mut shared, NEXT, &case.messages[0]).await;
    assert_eq!(export(&mut shared, &[INGEST]).await, 0);

    replace_token(dir.path(), held.clone()).await;
    until("the removed token is not looked at", || {
        held.refused(Listener::Otlp) > 0
    })
    .await;
    // Some ten looks more, and five times the grace.
    tokio::time::sleep(Duration::from_millis(500)).await;
    stream.tx.send(grpc(false, &case.messages[1])).unwrap();
    stream.stored().await;
    assert_eq!(export(&mut shared, &[INGEST]).await, 16);
    assert_eq!(export(&mut shared, &[NEXT]).await, 0);
    server.shutdown().await.unwrap();
}

/// The stream of a removed token ends although calls with a valid one keep its
/// connection. It ends in order: each batch that was read whole is stored and
/// has its status, so its sender sends none of them again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_stream_of_a_removed_token_ends_on_a_connection_that_stays() {
    let dir = tempfile::tempdir().unwrap();
    let case = load("traces-stream-dict-growth");
    let mut o = protected_twice(dir.path());
    o.otlp_recheck = Duration::from_millis(100);
    o.arrow_idle_timeout = Duration::from_secs(600);
    let gate = sync_gate(&mut o);
    let held = o.access.clone();
    let server = Server::start(o).await.unwrap();
    let api = server.api_addr();
    let mut shared = connect::<Feed>(server.otlp_grpc_addr()).await;
    let mut stream = Stream::open(&mut shared, INGEST, &case.messages[0]).await;
    let done = Arc::new(AtomicBool::new(false));
    let calls = tokio::spawn({
        let done = done.clone();
        async move {
            while !done.load(Ordering::Relaxed) {
                assert_eq!(export(&mut shared, &[NEXT]).await, 0);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            shared
        }
    });
    // The server has read all of these, and none is durable, when it looks at
    // the token.
    let (late, in_hand) = case.messages[1..].split_last().unwrap();
    let before = server.engine().stats().records_ingested;
    gate.store(true, Ordering::SeqCst);
    for message in in_hand {
        stream.tx.send(grpc(false, message)).unwrap();
    }
    let in_hand = in_hand.len() as u64;
    until("the batches are not read", || {
        server.engine().stats().records_ingested == before + in_hand
    })
    .await;
    replace_token(dir.path(), held.clone()).await;
    until("the removed token is not looked at", || {
        held.refused(Listener::Otlp) > 0
    })
    .await;
    // The end waits for the batches.
    let early = tokio::time::timeout(Duration::from_millis(300), stream.next()).await;
    // Its sender does not stop by itself, but nothing more is read.
    let _ = stream.tx.send(grpc(false, late));
    gate.store(false, Ordering::SeqCst);
    assert!(early.is_err(), "a status or the end: {early:?}");
    let end = (in_hand, 14, TOKEN_GONE.to_owned());
    assert_eq!(stream.end().await, end);
    done.store(true, Ordering::Relaxed);
    let mut shared = calls.await.unwrap();
    assert_eq!(export(&mut shared, &[NEXT]).await, 0);

    let token = format!("Authorization: Bearer {NEXT}\r\n");
    let s = common::http(api, "GET", "/api/v1/stats", &token).await;
    let s = s.json();
    assert_eq!(s["arrow_batches_ok"], in_hand + 1, "{s}");
    assert_eq!(s["arrow_batches_without_status_partly_stored"], 0, "{s}");
    assert_eq!(s["arrow_streams_ended_asked"], 1, "{s}");
    server.shutdown().await.unwrap();
}

/// The connection is judged by its last accepted call, not by its first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_connection_whose_token_was_changed_stays() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected_twice(dir.path());
    o.otlp_recheck = Duration::from_millis(50);
    o.otlp_recheck_grace = Duration::from_millis(100);
    let held = o.access.clone();
    let server = Server::start(o).await.unwrap();
    let mut changed = connect::<Feed>(server.otlp_grpc_addr()).await;
    assert_eq!(export(&mut changed, &[INGEST]).await, 0);
    assert_eq!(export(&mut changed, &[NEXT]).await, 0);
    replace_token(dir.path(), held).await;
    // Some ten looks, and five times the grace.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!changed.is_closed());
    assert_eq!(export(&mut changed, &[NEXT]).await, 0);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_in_flight_ends_before_the_connection_of_a_removed_token() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.otlp_recheck = Duration::from_millis(100);
    o.otlp_recheck_grace = Duration::from_secs(600);
    o.stall_timeout = Duration::from_secs(600);
    let held = o.access.clone();
    let server = Server::start(o).await.unwrap();
    let calls = server.door_room()[0].0;
    let mut sender = connect::<Feed>(server.otlp_grpc_addr()).await;
    let (tx, body) = feed(&[]);
    sender.ready().await.unwrap();
    let call = tokio::spawn(sender.send_request(request(PATHS[0], &[INGEST], body)));
    until("the call has not begun", || {
        server.door_room()[0].0 == calls - 1
    })
    .await;

    replace_token(dir.path(), held).await;
    // Once it is told to end, the connection takes no further call.
    until_told_to_end(&mut sender, &[&[]]).await;
    tx.send(grpc(false, b"")).unwrap();
    drop(tx);
    assert_eq!(status(call.await.unwrap().unwrap()).await.0, 0);
    server.shutdown().await.unwrap();
}

/// A call that does not end keeps the connection of a removed token, which is
/// the only one here, no longer than the grace.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_that_does_not_end_is_dropped_after_the_grace() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.otlp_max_connections = 1;
    o.otlp_recheck = Duration::from_millis(100);
    o.otlp_recheck_grace = Duration::from_millis(500);
    o.stall_timeout = Duration::from_secs(600);
    let held = o.access.clone();
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let mut removed = connect::<Feed>(addr).await;
    let (_tx, body) = feed(&[]);
    removed.ready().await.unwrap();
    let call = tokio::spawn(removed.send_request(request(PATHS[0], &[INGEST], body)));
    until("the call has not begun", || {
        let (free, total) = server.door_room()[0];
        free < total
    })
    .await;

    replace_token(dir.path(), held).await;
    let mut next = connect::<Feed>(addr).await;
    assert_eq!(export(&mut next, &[NEXT]).await, 0);
    let end = tokio::time::timeout(SOON, call).await;
    let end = end.expect("its client sees no end").unwrap();
    assert!(end.is_err(), "the call was answered");
    until("the call keeps its slot", || {
        let (free, total) = server.door_room()[0];
        free == total
    })
    .await;
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_connection_stays_as_long_as_its_token() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected_twice(dir.path());
    o.otlp_recheck = Duration::from_millis(50);
    let held = o.access.clone();
    let server = Server::start(o).await.unwrap();
    let mut removed = connect::<Feed>(server.otlp_grpc_addr()).await;
    assert_eq!(export(&mut removed, &[INGEST]).await, 0);
    let mut kept = connect::<Feed>(server.otlp_grpc_addr()).await;
    assert_eq!(export(&mut kept, &[NEXT]).await, 0);

    replace_token(dir.path(), held).await;
    until("a removed token is still looked for", || {
        removed.is_closed()
    })
    .await;
    // Some ten more looks at the other one.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!kept.is_closed());
    assert_eq!(export(&mut kept, &[NEXT]).await, 0);
    server.shutdown().await.unwrap();
}

/// Together with the 30 s between two readings of the credentials file, this is
/// how soon a removed token stops. The grace is longer than all the waits of a
/// unary call: for its slot, for the bytes-read pool, for its message and, at
/// most twice, for the decoding pool. The rest is for decoding and the log.
#[test]
fn the_defaults_are_30_s_between_two_looks_and_a_grace_longer_than_a_calls_waits() {
    let o = ServerOptions::new("unused");
    assert_eq!(o.otlp_recheck, Duration::from_secs(30));
    let waits = o.receive_timeout + 4 * o.budget_wait;
    assert!(o.otlp_recheck_grace > waits);
}

/// The only place is taken by a call that does not end, and a second client
/// has been accepted and waits for the place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_does_not_wait_for_a_client_that_waits_for_a_place() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.otlp_max_connections = 1;
    o.stall_timeout = Duration::from_secs(600);
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let mut first = connect::<Feed>(addr).await;
    assert_eq!(export(&mut first, &[INGEST]).await, 0);
    let (_tx, body) = feed(&[]);
    first.ready().await.unwrap();
    let _call = tokio::spawn(first.send_request(request(PATHS[0], &[INGEST], body)));
    until("the call has not begun", || {
        let (free, total) = server.door_room()[0];
        free < total
    })
    .await;
    let mut second = TcpStream::connect(addr).unwrap();
    // Time for the accept loop to take it. Too little of it can only let the
    // test pass.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!is_closed(&mut second));

    let stopped = tokio::time::timeout(SOON, server.shutdown()).await;
    stopped.expect("it waits for the place").unwrap();
    until("the second client is open", || is_closed(&mut second)).await;
}

/// More connections than the server has places, none of which sends a token,
/// while a good client works. The limit of new connections makes room for it,
/// not the limit of a handshake: then many of these would have failed by the
/// end.
async fn flood(tls: bool) {
    let dir = tempfile::tempdir().unwrap();
    let made = certificate(dir.path(), "server");
    let files = tls.then(|| TlsFiles {
        cert: made.cert.clone(),
        key: made.key.clone(),
    });
    let mut o = protected(dir.path());
    o.access = access(Some(credentials(dir.path())), files);
    o.otlp_max_connections = 64;
    o.otlp_max_unaccepted = 16;
    let held = o.access.clone();
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let silent: Vec<TcpStream> = (0..100)
        .map(|_| TcpStream::connect(addr).unwrap())
        .collect();
    let start = Instant::now();
    let mut sender = if tls {
        tls_client(addr, &made.cert).await
    } else {
        connect::<Feed>(addr).await
    };
    for _ in 0..20 {
        assert_eq!(export(&mut sender, &[INGEST]).await, 0);
    }
    assert!(start.elapsed() < Duration::from_secs(30));
    let failed = held.handshakes_failed();
    assert!(failed <= 16, "{failed} handshakes have failed");
    drop(silent);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn more_silent_connections_than_places_leave_room() {
    flood(false).await;
    flood(true).await;
}

/// Accepted clients and silent connections fill every place. A new client
/// takes the place of a silent connection, never that of another client.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn with_no_place_free_a_silent_connection_makes_room() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.otlp_max_connections = 4;
    o.otlp_max_unaccepted = 2;
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let mut clients = Vec::new();
    for _ in 0..2 {
        clients.push(connect::<Feed>(addr).await);
        assert_eq!(export(clients.last_mut().unwrap(), &[INGEST]).await, 0);
    }
    let _silent: Vec<TcpStream> = (0..10).map(|_| TcpStream::connect(addr).unwrap()).collect();
    // The third client finds two silent ones, as many as may be new. The
    // fourth finds one, less than that, but no free place.
    for _ in 0..2 {
        clients.push(connect::<Feed>(addr).await);
        assert_eq!(export(clients.last_mut().unwrap(), &[INGEST]).await, 0);
    }
    // The fifth waits until one of the four has gone.
    let mut fifth = connect::<Feed>(addr).await;
    let mut served = tokio::spawn(async move { export(&mut fifth, &[INGEST]).await });
    let early = tokio::time::timeout(Duration::from_millis(500), &mut served).await;
    assert!(early.is_err(), "more clients than places");
    for client in &mut clients {
        assert_eq!(export(client, &[INGEST]).await, 0);
    }
    clients.pop();
    assert_eq!(served.await.unwrap(), 0);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn new_connections_have_half_of_the_places() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.otlp_max_connections = 4;
    o.otlp_max_unaccepted = 100;
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let mut silent: Vec<TcpStream> = (0..3).map(|_| TcpStream::connect(addr).unwrap()).collect();
    // The third closes the first, although there is a place for it.
    until("three are open", || is_closed(&mut silent[0])).await;
    assert!(!silent[1..].iter_mut().any(is_closed));
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silent_connection_makes_room_where_there_is_one_place() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.otlp_max_connections = 1;
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let mut silent = TcpStream::connect(addr).unwrap();
    let mut client = connect::<Feed>(addr).await;
    assert_eq!(export(&mut client, &[INGEST]).await, 0);
    until("the silent connection is open", || is_closed(&mut silent)).await;
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_token_is_a_bearer_token_in_any_case_and_not_a_password() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(protected(dir.path())).await.unwrap();
    let mut sender = connect::<Feed>(server.otlp_grpc_addr()).await;
    // The user `x` with `INGEST` as the password: the API would take it.
    let basic = "Basic eDppbmdlc3QtMDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=";
    let password = nwdb_access::token_of(basic.as_bytes(), true);
    assert_eq!(password.as_deref(), Some(INGEST.as_bytes()));
    for (value, code) in [
        (basic.to_owned(), 16),
        (format!("bearer {INGEST}"), 0),
        (format!("BEARER {INGEST}"), 0),
    ] {
        let (tx, body) = feed(&[grpc(false, b"")]);
        drop(tx);
        let mut request = request(PATHS[0], &[], body);
        let header = value.parse().unwrap();
        request.headers_mut().insert("authorization", header);
        assert_eq!(send(&mut sender, request).await.0, code, "{value}");
    }
    server.shutdown().await.unwrap();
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
    // This ends after 8 s, before the 10 s that any handshake may take.
    for byte in [0x16, 0x03, 0x01, 0x00, 0xff, 0x01, 0x00, 0x00] {
        if is_closed(&mut slow) || slow.write_all(&[byte]).is_err() {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert!(is_closed(&mut slow));
    server.shutdown().await.unwrap();
}

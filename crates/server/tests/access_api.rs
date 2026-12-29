//! Tokens, the limits of new connections and TLS on the API.

mod common;

use common::{ingest, opts};
use nwdb_access::{Access, Listener, Settings, TlsFiles};
use nwdb_server::{Server, ServerOptions};
use nwdb_testkit::proto::ld;
use nwdb_testkit::tls::{certificate, connect as tls_connect};
use std::io::{ErrorKind, Read};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpSocket, TcpStream as Socket};

const INGEST: &str = "ingest-0123456789abcdef0123456789abcdef";
const READ: &str = "read-0123456789abcdef0123456789abcdef00";
/// A second token that may read, where a test needs one.
const NEXT: &str = "next-0123456789abcdef0123456789abcdef00";
const WRONG: &str = "wrong-0123456789abcdef0123456789abcdef";
const JSON: &str = "Content-Type: application/json\r\n";
const STATS: &str = "/api/v1/stats";
const ANNOTATIONS: &str = "/api/v1/annotations";
const ANNOTATION: &str = r#"{"annotations":[{"trace_id":"01010101010101010101010101010101","name":"quality","source":"judge","value":1}]}"#;

/// Every route but `/healthz`, with its method.
const ROUTES: [(&str, &str); 15] = [
    ("GET", STATS),
    ("GET", "/api/v1/traces"),
    ("GET", "/api/v1/traces/{trace_id}"),
    ("GET", "/api/v1/tokens"),
    ("GET", "/api/v1/graph"),
    ("GET", "/api/v1/entities"),
    ("GET", "/api/v1/profiles/types"),
    ("GET", "/api/v1/profiles/flamegraph"),
    ("GET", "/api/v1/search"),
    ("GET", "/api/v1/logs"),
    ("GET", "/api/v1/metrics"),
    ("GET", "/api/v1/metrics/series"),
    ("GET", "/api/v1/metrics/query"),
    ("GET", "/api/v1/metrics/exemplars"),
    ("POST", ANNOTATIONS),
];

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

fn protected(dir: &Path) -> ServerOptions {
    let mut o = opts(&dir.join("data"));
    o.access = access(Some(credentials(dir)), None);
    o.drain_timeout = Duration::from_millis(500);
    // No test has to send its first request soon, but within the 10 s of the
    // HTTP library; a test of this limit sets its own.
    o.first_request_timeout = Duration::from_secs(60);
    o
}

/// Writes the credentials file of a running server again, and has the server
/// read it.
async fn replace_tokens(dir: &Path, lines: String, access: Arc<Access>) {
    std::fs::write(dir.join("credentials"), lines).unwrap();
    tokio::task::spawn_blocking(move || access.reload())
        .await
        .unwrap();
}

fn bearer(token: &str) -> String {
    format!("Authorization: Bearer {token}\r\n")
}

fn basic(user: &str, password: &str) -> String {
    const SET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in format!("{user}:{password}").as_bytes().chunks(3) {
        let n = chunk.iter().enumerate();
        let n = n.fold(0u32, |n, (i, &b)| n | u32::from(b) << (16 - 8 * i));
        for i in 0..4 {
            out.push(if i <= chunk.len() {
                SET[(n >> (18 - 6 * i)) as usize & 63] as char
            } else {
                '='
            });
        }
    }
    format!("Authorization: Basic {out}\r\n")
}

struct Reply {
    status: u16,
    /// The response head, in lower case.
    head: String,
    body: String,
}

impl Reply {
    fn closes(&self) -> bool {
        self.head.contains("\r\nconnection: close")
    }
}

/// One request on a connection that stays open, and its response, read by its
/// `Content-Length`. `headers` are lines that end in `\r\n`.
async fn on<S: AsyncRead + AsyncWrite + Unpin>(
    s: &mut S,
    method: &str,
    path: &str,
    headers: &str,
    body: &str,
) -> Reply {
    let host = if headers.contains("Host:") {
        ""
    } else {
        "Host: localhost\r\n"
    };
    let request = format!(
        "{method} {path} HTTP/1.1\r\n{host}{headers}Content-Length: {}\r\n\r\n{body}",
        body.len()
    );
    s.write_all(request.as_bytes()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(20), response(s, method == "HEAD"))
        .await
        .expect("no response in time")
}

async fn response<S: AsyncRead + Unpin>(s: &mut S, head_only: bool) -> Reply {
    let mut raw = Vec::new();
    while !raw.ends_with(b"\r\n\r\n") {
        raw.push(s.read_u8().await.expect("the response is cut short"));
    }
    let head = String::from_utf8(raw).unwrap().to_lowercase();
    let status = head[9..12].parse().unwrap();
    let length = head
        .lines()
        .find_map(|l| l.strip_prefix("content-length: "))
        .map_or(0, |v| v.parse().unwrap());
    let mut body = vec![0; if head_only { 0 } else { length }];
    s.read_exact(&mut body).await.unwrap();
    Reply {
        status,
        head,
        body: String::from_utf8(body).unwrap(),
    }
}

/// One request on a connection of its own.
async fn once(addr: SocketAddr, method: &str, path: &str, headers: &str, body: &str) -> Reply {
    let mut s = Socket::connect(addr).await.unwrap();
    on(&mut s, method, path, headers, body).await
}

/// Connections that hold every slot: writes whose body never comes, but `other`
/// slots are held already. And a read that waits for a slot, sent over half a
/// second ago.
async fn hold_every_slot(addr: SocketAddr, other: usize) -> (Vec<Socket>, Socket) {
    let head = format!(
        "POST {ANNOTATIONS} HTTP/1.1\r\nHost: localhost\r\n{JSON}{}Content-Length: {}\r\n\r\n",
        bearer(INGEST),
        ANNOTATION.len()
    );
    let mut writes = Vec::new();
    for _ in other..64 {
        let mut s = Socket::connect(addr).await.unwrap();
        s.write_all(head.as_bytes()).await.unwrap();
        writes.push(s);
    }
    // A read that gets no answer shows that no slot is left. One alone may
    // only have been slow.
    let start = Instant::now();
    let mut waiting = 0;
    loop {
        let mut s = Socket::connect(addr).await.unwrap();
        let headers = bearer(READ);
        let probe = on(&mut s, "GET", "/api/v1/tokens", &headers, "");
        let answered = tokio::time::timeout(Duration::from_millis(500), probe).await;
        waiting = if answered.is_ok() { 0 } else { waiting + 1 };
        if waiting == 2 {
            return (writes, s);
        }
        assert!(start.elapsed() < SOON, "slots stay free");
    }
}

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

/// Long enough for everything that does not wait, also on a machine that is
/// busy with something else.
const SOON: Duration = Duration::from_secs(30);

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < SOON, "{what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_route_needs_a_token_with_its_right() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(protected(dir.path())).await.unwrap();
    let addr = server.api_addr();
    let unknown = r#"{"error":"no valid credential: send Authorization: Bearer <token>, or Basic with the token as the password"}"#;
    // Paths that are no route need a token too.
    let others = [("GET", "/nothing"), ("PUT", "/api/v1/traces")];
    for (method, route) in ROUTES.into_iter().chain(others) {
        let path = route.replace("{trace_id}", "01010101010101010101010101010101");
        let post = method == "POST";
        let body = if post { ANNOTATION } else { "" };
        for token in [String::new(), bearer(WRONG)] {
            let r = once(addr, method, &path, &format!("{JSON}{token}"), body).await;
            assert_eq!((r.status, r.body.as_str()), (401, unknown), "{path}");
            assert!(r.closes(), "{path}");
            let challenge =
                "\r\nwww-authenticate: basic realm=\"nightswatchdb\", charset=\"utf-8\"";
            assert!(r.head.contains(challenge), "{}", r.head);
        }
        let (lacking, has, right) = if post {
            (READ, INGEST, "ingest")
        } else {
            (INGEST, READ, "read")
        };
        let r = once(
            addr,
            method,
            &path,
            &(JSON.to_owned() + &bearer(lacking)),
            body,
        )
        .await;
        let error = format!(r#"{{"error":"the credential does not have the {right} right"}}"#);
        assert_eq!((r.status, r.body), (403, error), "{path}");
        assert_eq!(r.head.contains("\r\nconnection: close"), post, "{path}");
        let r = once(addr, method, &path, &(JSON.to_owned() + &bearer(has)), body).await;
        assert!(![401, 403].contains(&r.status), "{path}: {}", r.status);
    }
    for method in ["OPTIONS", "HEAD", "CONNECT", "DELETE"] {
        let r = once(addr, method, "/api/v1/traces", "", "").await;
        assert_eq!(r.status, 401, "{method}");
    }
    let r = once(addr, "CONNECT", "localhost:443", "", "").await;
    assert_eq!(r.status, 401);
    server.shutdown().await.unwrap();
}

#[test]
fn the_list_of_routes_is_the_list_of_the_api() {
    // The routes of the module's own tests are not routes of the server.
    let whole = include_str!("../src/api.rs");
    let source = whole.split("\nmod tests {").next().unwrap();
    let mut served: Vec<&str> = source
        .split(".route(")
        .skip(1)
        .filter_map(|after| after.trim_start().strip_prefix('"')?.split('"').next())
        .filter(|r| !["/healthz", "/api/v1/test/body"].contains(r))
        .collect();
    served.sort_unstable();
    let mut listed: Vec<&str> = ROUTES.iter().map(|r| r.1).collect();
    listed.sort_unstable();
    assert_eq!(served, listed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_request_does_not_wait_for_a_slot() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    // Twice the slots, so that no write is closed before it has its slot.
    o.api_max_unaccepted = 128;
    let server = Server::start(o).await.unwrap();
    let addr = server.api_addr();
    let _held = hold_every_slot(addr, 0).await;
    let start = Instant::now();
    assert_eq!(
        once(addr, "GET", "/api/v1/tokens", "", "").await.status,
        401
    );
    assert!(start.elapsed() < Duration::from_secs(10));
    server.shutdown().await.unwrap();
}

/// It was accepted before it waits, so the wait may be longer than the time a
/// connection has for its first request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_that_waits_for_a_slot_keeps_its_connection() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.api_max_unaccepted = 128;
    // The writes hold their slots for as long as the test needs.
    o.api_body_timeout = Duration::from_secs(120);
    o.first_request_timeout = Duration::from_secs(5);
    let server = Server::start(o).await.unwrap();
    let (mut writes, mut read) = hold_every_slot(server.api_addr(), 0).await;
    let mut byte = [0];
    let early = tokio::time::timeout(Duration::from_secs(8), read.read(&mut byte)).await;
    assert!(early.is_err(), "closed or answered: {early:?}");
    // One write ends and gives its slot to the read.
    writes[0].write_all(ANNOTATION.as_bytes()).await.unwrap();
    assert_eq!(response(&mut read, false).await.status, 200);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silent_connections_do_not_keep_the_others_out() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.api_max_connections = 8;
    o.api_max_unaccepted = 2;
    let server = Server::start(o).await.unwrap();
    let addr = server.api_addr();
    let mut old = Socket::connect(addr).await.unwrap();
    let token = bearer(READ);
    assert_eq!(on(&mut old, "GET", STATS, &token, "").await.status, 200);

    let stop = Arc::new(AtomicBool::new(false));
    let calls = tokio::spawn({
        let (stop, token) = (stop.clone(), token.clone());
        async move {
            while !stop.load(Ordering::Relaxed) {
                assert_eq!(on(&mut old, "GET", STATS, &token, "").await.status, 200);
            }
            old
        }
    });
    let mut silent: Vec<TcpStream> = (0..20).map(|_| TcpStream::connect(addr).unwrap()).collect();
    assert_eq!(once(addr, "GET", STATS, &token, "").await.status, 200);
    stop.store(true, Ordering::Relaxed);
    let mut old = calls.await.unwrap();
    assert_eq!(on(&mut old, "GET", STATS, &token, "").await.status, 200);

    until("the oldest silent connections are open", || {
        silent[..19].iter_mut().all(is_closed)
    })
    .await;
    assert!(!is_closed(&mut silent[19]), "the newest one is closed");
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_connection_without_an_accepted_request_is_closed_in_time() {
    const LIMIT: Duration = Duration::from_secs(2);
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.first_request_timeout = LIMIT;
    let server = Server::start(o).await.unwrap();
    let addr = server.api_addr();

    // An attempt that takes half of the limit was held up and shows nothing.
    // That is decided before its outcome is looked at.
    let mut attempts = 0..5;
    let (start, mut silent, mut refused, mut accepted) = loop {
        assert!(attempts.next().is_some(), "held up in every attempt");
        let start = Instant::now();
        let begun = tokio::spawn(async move {
            let silent = TcpStream::connect(addr).unwrap();
            let mut refused = Socket::connect(addr).await.unwrap();
            let mut accepted = Socket::connect(addr).await.unwrap();
            // Accepted at its head, and longer than the limit before its body
            // ends.
            let head = format!(
                "POST {ANNOTATIONS} HTTP/1.1\r\nHost: localhost\r\n{JSON}{}Content-Length: {}\r\n\r\n",
                bearer(INGEST),
                ANNOTATION.len()
            );
            accepted.write_all(head.as_bytes()).await.unwrap();
            // A refusal that keeps the connection: a read with a token for
            // writes.
            let r = on(&mut refused, "GET", STATS, &bearer(INGEST), "").await;
            assert_eq!((r.status, r.closes()), (403, false));
            (start, silent, refused, accepted)
        });
        let begun = begun.await;
        if start.elapsed() < LIMIT / 2 {
            break begun.unwrap();
        }
    };
    let mut byte = [0];
    let end = tokio::time::timeout(Duration::from_secs(10), refused.read(&mut byte)).await;
    assert!(matches!(
        end.expect("refused requests only"),
        Ok(0) | Err(_)
    ));
    until("the silent connection is open", || is_closed(&mut silent)).await;
    // After 10 s without a request the HTTP library would end both.
    assert!(start.elapsed() < Duration::from_secs(10));

    tokio::time::sleep(Duration::from_secs(4).saturating_sub(start.elapsed())).await;
    accepted.write_all(ANNOTATION.as_bytes()).await.unwrap();
    assert_eq!(response(&mut accepted, false).await.status, 200);
    let r = on(&mut accepted, "GET", STATS, &bearer(READ), "").await;
    assert_eq!(r.status, 200);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn healthz_needs_no_token_and_keeps_no_connection_then() {
    let dir = tempfile::tempdir().unwrap();
    let open = Server::start(opts(&dir.path().join("open"))).await.unwrap();
    let server = Server::start(protected(dir.path())).await.unwrap();
    for path in ["/healthz", "http://elsewhere.example/healthz"] {
        let mut s = Socket::connect(open.api_addr()).await.unwrap();
        for _ in 0..2 {
            let r = on(&mut s, "GET", path, "", "").await;
            assert_eq!((r.status, r.body.as_str()), (200, "ok"), "{path}");
            assert!(!r.closes(), "{}", r.head);
        }
        let mut s = Socket::connect(server.api_addr()).await.unwrap();
        let r = on(&mut s, "GET", path, "", "").await;
        assert_eq!((r.status, r.body.as_str()), (200, "ok"), "{path}");
        assert!(r.closes(), "{}", r.head);
        // Well before the 10 s after which an idle connection ends anyway.
        let mut rest = Vec::new();
        let end = tokio::time::timeout(Duration::from_secs(5), s.read_to_end(&mut rest)).await;
        end.expect("the connection stays open").unwrap();
        assert!(rest.is_empty());
    }
    server.shutdown().await.unwrap();
    open.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_token_is_one_header_and_with_basic_the_password() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(protected(dir.path())).await.unwrap();
    let addr = server.api_addr();
    let two = bearer(READ) + &bearer(READ);
    assert_eq!(once(addr, "GET", STATS, &two, "").await.status, 401);
    let password = basic("someone", READ);
    assert_eq!(once(addr, "GET", STATS, &password, "").await.status, 200);
    let user = basic(READ, "");
    assert_eq!(once(addr, "GET", STATS, &user, "").await.status, 401);
    server.shutdown().await.unwrap();
}

/// A refused write with a second request behind it: the connection ends after
/// the refusal and the second is never answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_follows_a_refused_write_is_not_a_request() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(protected(dir.path())).await.unwrap();
    let addr = server.api_addr();
    let second = format!(
        "GET {STATS} HTTP/1.1\r\nHost: localhost\r\n{}\r\n",
        bearer(READ)
    );
    let requests = format!(
        "POST {ANNOTATIONS} HTTP/1.1\r\nHost: localhost\r\n{JSON}Content-Length: {}\r\n\r\n{second}{second}",
        second.len()
    );
    let mut s = Socket::connect(addr).await.unwrap();
    s.write_all(requests.as_bytes()).await.unwrap();
    assert_eq!(response(&mut s, false).await.status, 401);
    let mut rest = Vec::new();
    let _ = s.read_to_end(&mut rest).await;
    assert!(rest.is_empty(), "{}", String::from_utf8_lossy(&rest));

    // A sender that is still sending a large body can read the refusal.
    let mut got = 0;
    for _ in 0..20 {
        let s = Socket::connect(addr).await.unwrap();
        let (mut from, mut to) = s.into_split();
        let sending = tokio::spawn(async move {
            let head = format!(
                "POST {ANNOTATIONS} HTTP/1.1\r\nHost: localhost\r\n{JSON}Content-Length: {}\r\n\r\n",
                16 << 20
            );
            let _ = to.write_all(head.as_bytes()).await;
            let chunk = vec![b'a'; 64 << 10];
            for _ in 0..256 {
                if to.write_all(&chunk).await.is_err() {
                    break;
                }
            }
            to
        });
        let mut start = [0u8; 12];
        if from.read_exact(&mut start).await.is_ok() && &start == b"HTTP/1.1 401" {
            got += 1;
        }
        sending.await.unwrap();
    }
    assert!(got >= 1, "no sender of a large body reads its 401");
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn with_a_certificate_the_api_speaks_tls_only() {
    let dir = tempfile::tempdir().unwrap();
    let made = certificate(dir.path(), "server");
    let tls = TlsFiles {
        cert: made.cert.clone(),
        key: made.key,
    };
    let mut o = protected(dir.path());
    o.access = access(Some(credentials(dir.path())), Some(tls));
    let server = Server::start(o).await.unwrap();
    let addr = server.api_addr();

    let mut s = tls_connect(addr, &made.cert, &[b"http/1.1"]).await.unwrap();
    let r = on(&mut s, "GET", STATS, &bearer(READ), "").await;
    assert_eq!(r.status, 200);

    // A browser write: the origin of this server is an `https` one.
    let port = addr.port();
    for (scheme, status) in [("https", 200), ("http", 403)] {
        let mut s = tls_connect(addr, &made.cert, &[b"http/1.1"]).await.unwrap();
        let headers = format!(
            "Host: localhost:{port}\r\nOrigin: {scheme}://localhost:{port}\r\n{JSON}{}",
            bearer(INGEST)
        );
        let r = on(&mut s, "POST", ANNOTATIONS, &headers, ANNOTATION).await;
        assert_eq!(r.status, status, "{scheme}: {}", r.body);
    }

    let mut plain = Socket::connect(addr).await.unwrap();
    plain
        .write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut got = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), plain.read_to_end(&mut got))
        .await
        .expect("the plain connection stays open");
    // At most a TLS alert, never an HTTP response.
    assert!(got.is_empty() || got[0] == 0x15, "{got:?}");
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_credentials_no_token_is_needed_and_a_silent_connection_stays() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.first_request_timeout = Duration::from_millis(100);
    o.otlp_recheck = Duration::from_millis(20);
    o.otlp_recheck_grace = Duration::ZERO;
    let server = Server::start(o).await.unwrap();
    let addr = server.api_addr();
    let mut silent = TcpStream::connect(addr).unwrap();
    let mut s = Socket::connect(addr).await.unwrap();
    for _ in 0..2 {
        let r = on(&mut s, "GET", STATS, "", "").await;
        assert_eq!((r.status, r.closes()), (200, false));
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(!is_closed(&mut silent));
    drop(silent);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_token_is_refused_on_a_kept_connection() {
    let dir = tempfile::tempdir().unwrap();
    let o = protected(dir.path());
    let held = o.access.clone();
    let server = Server::start(o).await.unwrap();
    let mut s = Socket::connect(server.api_addr()).await.unwrap();
    let token = bearer(READ);
    assert_eq!(on(&mut s, "GET", STATS, &token, "").await.status, 200);
    let line = format!("in ingest {INGEST}\n");
    let mut removing = pin!(replace_tokens(dir.path(), line, held));
    // The requests go on, so that the connection is never idle for the 10 s
    // after which the HTTP library ends it.
    let mut status = 200;
    while status == 200
        && tokio::time::timeout(Duration::from_millis(100), &mut removing)
            .await
            .is_err()
    {
        status = on(&mut s, "GET", STATS, &token, "").await.status;
    }
    // The token is gone at the end of the removal, as a rule after the last of
    // them. A refusal among them has ended the connection.
    if status == 200 {
        status = on(&mut s, "GET", STATS, &token, "").await.status;
    }
    assert_eq!(status, 401);
    server.shutdown().await.unwrap();
}

/// Reads what is left of `s`, whose end comes well before the 10 s after which
/// the HTTP library ends an idle connection.
async fn rest(s: &mut (impl AsyncRead + Unpin), what: &str) -> Vec<u8> {
    let mut rest = Vec::new();
    let end = tokio::time::timeout(Duration::from_secs(8), s.read_to_end(&mut rest)).await;
    let _ = end.unwrap_or_else(|_| panic!("{what}: the connection stays open"));
    rest
}

/// What is answered without a look at the token ends the connection. If one
/// such answer kept it, the holder of a removed token could keep all the
/// connections it has, and their places, for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_answer_without_a_look_at_the_token_keeps_a_connection() {
    let dir = tempfile::tempdir().unwrap();
    let o = protected(dir.path());
    let held = o.access.clone();
    let server = Server::start(o).await.unwrap();
    let addr = server.api_addr();
    let accepted = async || {
        let mut s = Socket::connect(addr).await.unwrap();
        let r = on(&mut s, "GET", STATS, &bearer(READ), "").await;
        assert_eq!((r.status, r.closes()), (200, false));
        s
    };
    let long = "a".repeat(70_000);
    for (what, request, status) in [
        ("another host", "GET / HTTP/1.1\r\nHost: x.example\r\n", 421),
        ("no host", "GET / HTTP/1.1\r\n", 421),
        ("the health check", "GET /healthz HTTP/1.1\r\n", 200),
        ("no token", "GET / HTTP/1.1\r\nHost: localhost\r\n", 401),
        ("no request", "what is this\r\n", 400),
        ("a long target", &format!("GET /{long} HTTP/1.1\r\n"), 414),
    ] {
        let mut s = accepted().await;
        s.write_all(request.as_bytes()).await.unwrap();
        s.write_all(b"\r\n").await.unwrap();
        let answer = String::from_utf8(rest(&mut s, what).await).unwrap();
        let line = format!("HTTP/1.1 {status} ");
        assert!(answer.starts_with(&line), "{what}: {answer}");
        assert_eq!(answer.matches("HTTP/1.1").count(), 1, "{what}: {answer}");
    }

    let mut s = accepted().await;
    replace_tokens(dir.path(), format!("in ingest {INGEST}\n"), held).await;
    let r = on(&mut s, "GET", "/", "Host: x.example\r\n", "").await;
    assert_eq!((r.status, r.closes()), (421, true));
    assert!(rest(&mut s, "a removed token").await.is_empty());
    server.shutdown().await.unwrap();
}

/// The holder of a removed token need not send anything for the server to end
/// its connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_connection_ends_when_its_token_is_removed() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.otlp_recheck = Duration::from_millis(100);
    let held = o.access.clone();
    let server = Server::start(o).await.unwrap();
    let mut s = Socket::connect(server.api_addr()).await.unwrap();
    let r = on(&mut s, "GET", STATS, &bearer(READ), "").await;
    assert_eq!(r.status, 200);
    let line = format!("in ingest {INGEST}\n");
    replace_tokens(dir.path(), line, held.clone()).await;
    assert!(rest(&mut s, "a removed token").await.is_empty());
    assert_eq!(held.refused(Listener::Api), 1, "one end is one refusal");
    server.shutdown().await.unwrap();
}

/// An answer that is read a little at a time holds its slot, and with writes
/// that wait for their body no slot is left. It ends when its token is removed,
/// and the writes, whose token stays, do not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slowly_read_answer_ends_when_its_token_is_removed() {
    const SIZE: usize = 16 << 20;
    let dir = tempfile::tempdir().unwrap();
    // One span whose name is larger than all that is buffered on the way.
    let open = Server::start(opts(&dir.path().join("data"))).await.unwrap();
    let span = [ld(1, &[1; 16]), ld(2, &[2; 8]), ld(5, &vec![b'a'; SIZE])].concat();
    let payload = ld(1, &ld(2, &ld(2, &span)));
    ingest(open.otlp_grpc_addr(), payload, false).await;
    open.shutdown().await.unwrap();

    let mut o = protected(dir.path());
    let stay = format!("in ingest {INGEST}\nnext read {NEXT}\n");
    let file = dir.path().join("credentials");
    std::fs::write(&file, format!("{stay}out read {READ}\n")).unwrap();
    o.access = access(Some(file), None);
    o.api_max_unaccepted = 128;
    // Neither of these ends anything while the test runs.
    o.api_body_timeout = Duration::from_secs(600);
    o.api_write_timeout = Duration::from_secs(600);
    o.otlp_recheck = Duration::from_millis(100);
    o.otlp_recheck_grace = Duration::from_millis(500);
    let held = o.access.clone();
    let server = Server::start(o).await.unwrap();
    let addr = server.api_addr();

    let socket = TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(8 << 10).unwrap();
    let mut slow = socket.connect(addr).await.unwrap();
    let request = format!(
        "GET /api/v1/traces/{} HTTP/1.1\r\nHost: localhost\r\n{}\r\n",
        "01".repeat(16),
        bearer(READ)
    );
    slow.write_all(request.as_bytes()).await.unwrap();
    let mut start = [0; 12];
    slow.read_exact(&mut start).await.unwrap();
    assert_eq!(&start, b"HTTP/1.1 200");
    let hurry = Arc::new(AtomicBool::new(false));
    let reading = tokio::spawn({
        let hurry = hurry.clone();
        async move {
            let (mut buf, mut total) = ([0; 1 << 10], 0);
            while let Ok(n @ 1..) = slow.read(&mut buf).await {
                total += n;
                if !hurry.load(Ordering::Relaxed) {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            total
        }
    });
    let (mut writes, _waiting) = hold_every_slot(addr, 1).await;

    replace_tokens(dir.path(), stay, held).await;
    let r = once(addr, "GET", "/api/v1/tokens", &bearer(NEXT), "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    // What was on its way when the connection ended may still arrive.
    hurry.store(true, Ordering::Relaxed);
    let total = tokio::time::timeout(SOON, reading).await;
    let total = total.expect("the answer goes on").unwrap();
    assert!(total < SIZE, "the whole answer was sent");
    for s in &mut writes[..2] {
        s.write_all(ANNOTATION.as_bytes()).await.unwrap();
        assert_eq!(response(s, false).await.status, 200);
    }
    server.shutdown().await.unwrap();
}

/// A head of 200 KiB is refused and one of 100 KiB is served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_head_of_a_request_has_at_most_128_kib() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(protected(dir.path())).await.unwrap();
    let addr = server.api_addr();
    let headers = |kib: usize| {
        let lines = (0..kib / 10).map(|n| format!("X-{n}: {}\r\n", "a".repeat(10 << 10)));
        bearer(READ) + &lines.collect::<String>()
    };
    let r = once(addr, "GET", STATS, &headers(100), "").await;
    assert_eq!(r.status, 200);

    let request = format!(
        "GET {STATS} HTTP/1.1\r\nHost: localhost\r\n{}\r\n",
        headers(200)
    );
    // The connection ends with a part of the head unread, which may lose the
    // answer on its way. One that arrives is always this one.
    let mut refused = 0;
    for _ in 0..20 {
        let s = Socket::connect(addr).await.unwrap();
        let (mut from, mut to) = s.into_split();
        let request = request.clone();
        let sending = tokio::spawn(async move {
            let _ = to.write_all(request.as_bytes()).await;
            to
        });
        let mut start = [0; 12];
        if from.read_exact(&mut start).await.is_ok() {
            assert_eq!(&start, b"HTTP/1.1 431");
            rest(&mut from, "a long head").await;
            refused += 1;
        }
        sending.await.unwrap();
    }
    assert!(refused > 0, "no sender reads its 431");
    server.shutdown().await.unwrap();
}

/// Accepted clients and silent connections fill every place. A new client
/// takes the place of a silent connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn with_no_place_free_a_silent_connection_makes_room() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.api_max_connections = 4;
    o.api_max_unaccepted = 2;
    let server = Server::start(o).await.unwrap();
    let addr = server.api_addr();
    // Well before the 10 s after which an idle connection ends anyway.
    let served = async || {
        let mut s = Socket::connect(addr).await.unwrap();
        let headers = bearer(READ);
        let read = on(&mut s, "GET", STATS, &headers, "");
        let r = tokio::time::timeout(Duration::from_secs(5), read).await;
        assert_eq!(r.expect("no place").status, 200);
        s
    };
    let mut clients = [served().await, served().await];
    let _silent: Vec<TcpStream> = (0..10).map(|_| TcpStream::connect(addr).unwrap()).collect();
    // The third client finds two silent ones, as many as may be new.
    let _third = served().await;
    // The first two are not about to end for being idle.
    for client in &mut clients {
        let r = on(client, "GET", STATS, &bearer(READ), "").await;
        assert_eq!(r.status, 200);
    }
    // The fourth finds one silent one, less than may be new, but no free
    // place.
    let _fourth = served().await;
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
    let addr = server.api_addr();
    let mut s = tls_connect(addr, &made.cert, &[b"http/1.1"]).await.unwrap();
    assert_eq!(on(&mut s, "GET", STATS, "", "").await.status, 200);
    drop(s);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_host_is_checked_before_the_token() {
    let dir = tempfile::tempdir().unwrap();
    let o = protected(dir.path());
    let held = o.access.clone();
    let server = Server::start(o).await.unwrap();
    for token in [String::new(), bearer(WRONG), bearer(READ)] {
        let headers = format!("Host: elsewhere.example\r\n{token}");
        let r = once(server.api_addr(), "GET", STATS, &headers, "").await;
        assert_eq!(r.status, 421, "{}", r.body);
    }
    // Nor was one of them counted as refused.
    assert_eq!(held.refused(Listener::Api), 0);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_post_needs_the_ingest_right_and_a_token_may_have_both() {
    const BOTH: &str = "both-0123456789abcdef0123456789abcdef00";
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    let file = dir.path().join("credentials");
    let lines = format!("in ingest {INGEST}\nout read {READ}\nall ingest,read {BOTH}\n");
    std::fs::write(&file, lines).unwrap();
    o.access = access(Some(file), None);
    let server = Server::start(o).await.unwrap();
    let addr = server.api_addr();
    let headers = JSON.to_owned() + &bearer(BOTH);
    let r = once(addr, "POST", ANNOTATIONS, &headers, ANNOTATION).await;
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(once(addr, "GET", STATS, &headers, "").await.status, 200);
    // Also on a path that takes no POST.
    for (token, status) in [(READ, 403), (INGEST, 405), (BOTH, 405)] {
        let headers = JSON.to_owned() + &bearer(token);
        let r = once(addr, "POST", "/api/v1/traces", &headers, "{}").await;
        assert_eq!(r.status, status, "{}", r.body);
    }
    server.shutdown().await.unwrap();
}

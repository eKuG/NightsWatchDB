//! Tokens, the limits of new connections and TLS on the API.

mod common;

use common::opts;
use nwdb_access::{Access, Settings, TlsFiles};
use nwdb_server::{Server, ServerOptions};
use nwdb_testkit::tls::{certificate, connect as tls_connect};
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream as Socket;

const INGEST: &str = "ingest-0123456789abcdef0123456789abcdef";
const READ: &str = "read-0123456789abcdef0123456789abcdef00";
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
    o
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

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(10), "{what}");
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
    let server = Server::start(protected(dir.path())).await.unwrap();
    let addr = server.api_addr();
    // Writes that never send their body hold every slot.
    let head = format!(
        "POST {ANNOTATIONS} HTTP/1.1\r\nHost: localhost\r\n{JSON}{}Content-Length: 100\r\n\r\n",
        bearer(INGEST)
    );
    let _held: Vec<TcpStream> = (0..64)
        .map(|_| {
            let mut s = TcpStream::connect(addr).unwrap();
            s.write_all(head.as_bytes()).unwrap();
            s
        })
        .collect();
    // A read with a token shows when no slot is left: it gets no answer.
    let start = Instant::now();
    loop {
        let mut s = Socket::connect(addr).await.unwrap();
        let headers = bearer(READ);
        let probe = on(&mut s, "GET", "/api/v1/tokens", &headers, "");
        if tokio::time::timeout(Duration::from_millis(500), probe)
            .await
            .is_err()
        {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(10), "slots stay free");
    }
    let start = Instant::now();
    assert_eq!(
        once(addr, "GET", "/api/v1/tokens", "", "").await.status,
        401
    );
    assert!(start.elapsed() < Duration::from_secs(2));
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silent_connections_do_not_keep_the_others_out() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.api_max_connections = 8;
    o.api_max_unaccepted = 2;
    // Long, so that only the number of new connections closes one.
    o.first_request_timeout = Duration::from_secs(60);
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
    let dir = tempfile::tempdir().unwrap();
    let mut o = protected(dir.path());
    o.first_request_timeout = Duration::from_millis(500);
    let server = Server::start(o).await.unwrap();
    let addr = server.api_addr();

    let start = Instant::now();
    let mut silent = TcpStream::connect(addr).unwrap();
    let mut refused = Socket::connect(addr).await.unwrap();
    let mut accepted = Socket::connect(addr).await.unwrap();
    // Accepted at its head, and longer than the limit before its body ends.
    let head = format!(
        "POST {ANNOTATIONS} HTTP/1.1\r\nHost: localhost\r\n{JSON}{}Content-Length: {}\r\n\r\n",
        bearer(INGEST),
        ANNOTATION.len()
    );
    accepted.write_all(head.as_bytes()).await.unwrap();
    // A refusal that keeps the connection: a read with a token for writes.
    let r = on(&mut refused, "GET", STATS, &bearer(INGEST), "").await;
    assert_eq!((r.status, r.closes()), (403, false));
    let mut byte = [0];
    let end = tokio::time::timeout(Duration::from_secs(2), refused.read(&mut byte)).await;
    assert!(matches!(
        end.expect("refused requests only"),
        Ok(0) | Err(_)
    ));
    until("the silent connection is open", || is_closed(&mut silent)).await;
    assert!(start.elapsed() < Duration::from_secs(2));

    tokio::time::sleep(Duration::from_secs(2).saturating_sub(start.elapsed())).await;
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
    for (addr, closes) in [(open.api_addr(), false), (server.api_addr(), true)] {
        for path in ["/healthz", "http://elsewhere.example/healthz"] {
            let r = once(addr, "GET", path, "", "").await;
            assert_eq!((r.status, r.body.as_str()), (200, "ok"), "{path}");
            assert_eq!(r.closes(), closes, "{}", r.head);
        }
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
    println!("{got} of 20 senders of a large body read their 401");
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
async fn without_credentials_nothing_changes() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.first_request_timeout = Duration::from_millis(100);
    let server = Server::start(o).await.unwrap();
    let addr = server.api_addr();
    let mut silent = TcpStream::connect(addr).unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let r = once(addr, "GET", STATS, "", "").await;
    assert_eq!((r.status, r.closes()), (200, false));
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
    let mut s = Socket::connect(server.api_addr()).await.unwrap();
    let token = bearer(READ);
    assert_eq!(on(&mut s, "GET", STATS, &token, "").await.status, 200);
    std::fs::write(&file, format!("in ingest {INGEST}\n")).unwrap();
    tokio::task::spawn_blocking(move || held.reload())
        .await
        .unwrap();
    assert_eq!(on(&mut s, "GET", STATS, &token, "").await.status, 401);
    server.shutdown().await.unwrap();
}

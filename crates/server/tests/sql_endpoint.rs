//! The PostgreSQL wire endpoint of the binary, over a plain TCP socket. This
//! file does not use the SQL library: the endpoint is only in the binary, and
//! a client that speaks the protocol by hand is all that is needed here.
#![cfg(feature = "sql")]

use nwdb_testkit::proto::ld;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_nightswatchdb");
const EXPORT: &str = "/opentelemetry.proto.collector.trace.v1.TraceService/Export";
const SPANS: usize = 3;
const LIMIT: Duration = Duration::from_secs(90);

/// Kills the server if the test ends early, so that a failure never leaves it
/// running.
struct Guard(Child);

impl Drop for Guard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn start(dir: &std::path::Path) -> (Guard, SocketAddr, SocketAddr) {
    let mut child = Command::new(BIN)
        .args([
            "--otlp-grpc-addr",
            "127.0.0.1:0",
            "--api-addr",
            "127.0.0.1:0",
        ])
        .args(["--pg-addr", "127.0.0.1:0"])
        .arg("--data-dir")
        .arg(dir)
        // The test must not depend on the free space of the machine.
        .env("NWDB_MIN_FREE_BYTES", "0")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    let guard = Guard(child);
    let (door, pg) = loop {
        let line = lines.next().expect("exited before listening").unwrap();
        if let Some(rest) = line.strip_prefix("listening: OTLP gRPC on ") {
            let door = rest.split(',').next().unwrap();
            let pg = rest
                .split(", PostgreSQL on ")
                .nth(1)
                .expect("no SQL address");
            break (door.parse().unwrap(), pg.parse().unwrap());
        }
    };
    // Keep reading so the server never blocks on a full pipe.
    std::thread::spawn(move || lines.for_each(drop));
    (guard, door, pg)
}

/// One export call with `SPANS` spans that carry only their ids.
async fn export(door: SocketAddr) {
    use http_body_util::{BodyExt, Full};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    let spans: Vec<u8> = (0..SPANS as u8)
        .flat_map(|i| ld(2, &[ld(1, &[7; 16]), ld(2, &[i + 1; 8])].concat()))
        .collect();
    let request = ld(1, &ld(2, &spans));
    let mut message = vec![0u8];
    message.extend_from_slice(&(request.len() as u32).to_be_bytes());
    message.extend_from_slice(&request);
    let io = TokioIo::new(tokio::net::TcpStream::connect(door).await.unwrap());
    let (mut send, conn) = hyper::client::conn::http2::handshake(TokioExecutor::new(), io)
        .await
        .unwrap();
    tokio::spawn(conn);
    let req = http::Request::post(format!("http://localhost{EXPORT}"))
        .header("content-type", "application/grpc")
        .body(Full::new(bytes::Bytes::from(message)))
        .unwrap();
    let resp = send.send_request(req).await.unwrap();
    let (parts, body) = resp.into_parts();
    let trailers = body.collect().await.unwrap().trailers().cloned();
    let ok = |h: &http::HeaderMap| h.get("grpc-status").is_some_and(|v| v == "0");
    assert!(ok(&parts.headers) || trailers.as_ref().is_some_and(ok));
}

/// Reads one backend message: its type byte and its body.
fn message(s: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut head = [0u8; 5];
    s.read_exact(&mut head).unwrap();
    let len = u32::from_be_bytes(head[1..].try_into().unwrap()) as usize;
    let mut body = vec![0u8; len - 4];
    s.read_exact(&mut body).unwrap();
    (head[0], body)
}

fn send(s: &mut TcpStream, kind: Option<u8>, body: &[u8]) {
    let mut m: Vec<u8> = kind.into_iter().collect();
    m.extend_from_slice(&(body.len() as u32 + 4).to_be_bytes());
    m.extend_from_slice(body);
    s.write_all(&m).unwrap();
}

/// Start-up with trust authentication: reads up to the first ReadyForQuery.
fn connect(pg: SocketAddr) -> TcpStream {
    let mut s = TcpStream::connect(pg).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    let mut body = 196_608u32.to_be_bytes().to_vec();
    body.extend_from_slice(b"user\0any\0database\0nwdb\0\0");
    send(&mut s, None, &body);
    while message(&mut s).0 != b'Z' {}
    s
}

/// A simple query; the first column of every row as text.
fn query(s: &mut TcpStream, sql: &str) -> Vec<String> {
    send(s, Some(b'Q'), format!("{sql}\0").as_bytes());
    let mut rows = Vec::new();
    loop {
        let (kind, body) = message(s);
        match kind {
            b'D' => {
                let len = i32::from_be_bytes(body[2..6].try_into().unwrap()) as usize;
                rows.push(String::from_utf8(body[6..6 + len].to_vec()).unwrap());
            }
            b'E' => panic!("error reply: {}", String::from_utf8_lossy(&body)),
            b'Z' => return rows,
            _ => {}
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_answers_over_the_wire_and_the_server_stops_with_a_session_open() {
    let dir = tempfile::tempdir().unwrap();
    let (mut server, door, pg) = start(dir.path());
    let run = async {
        export(door).await;
        tokio::task::spawn_blocking(move || {
            let mut s = connect(pg);
            let until = Instant::now() + Duration::from_secs(20);
            loop {
                let got = query(&mut s, "select count(*) from spans");
                if got == [SPANS.to_string()] {
                    break;
                }
                assert!(Instant::now() < until, "count(*) stayed {got:?}");
                std::thread::sleep(Duration::from_millis(100));
            }
            s
        })
        .await
        .unwrap()
    };
    // The session stays open while the server is asked to stop.
    let mut open = tokio::time::timeout(LIMIT, run)
        .await
        .expect("no answer in time");

    let signalled = Command::new("kill")
        .args(["-TERM", &server.0.id().to_string()])
        .status()
        .unwrap();
    assert!(signalled.success());
    let began = Instant::now();
    let code = loop {
        if let Some(status) = server.0.try_wait().unwrap() {
            break status.code();
        }
        assert!(
            began.elapsed() < Duration::from_secs(30),
            "no exit after SIGTERM"
        );
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(code, Some(0));
    // The server is gone: the session sees the end of the stream or a reset.
    open.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut rest = Vec::new();
    let _ = open.read_to_end(&mut rest);
}

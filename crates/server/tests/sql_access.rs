//! The binary passes its credentials on to the SQL endpoint. A raw client over
//! a plain socket, so that the test binary does not link the SQL library; what
//! the endpoint does with the credentials is tested with the SQL crate.
#![cfg(feature = "sql")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::Duration;

const BIN: &str = env!("CARGO_BIN_EXE_nightswatchdb");
/// A test value, no secret.
const TOKEN: &str = "0123456789abcdef0123456789abcdef";

/// Kills the server when the test ends, however it ends.
struct Guard(Child);

impl Drop for Guard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The server with `NWDB_TOKEN` set, the addresses of its HTTP API and SQL endpoint, and the lines
/// it prints after them.
fn start(dir: &std::path::Path) -> (Guard, SocketAddr, SocketAddr, Receiver<String>) {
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
        .env("NWDB_TOKEN", TOKEN)
        // The test must not depend on the free space of the machine.
        .env("NWDB_MIN_FREE_BYTES", "0")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    let guard = Guard(child);
    let (api, pg) = loop {
        let line = lines.next().expect("exited before listening").unwrap();
        if line.starts_with("listening: OTLP gRPC on ") {
            let after = |what: &str| -> SocketAddr {
                let rest = line.split(what).nth(1).expect("an address");
                rest.split(',').next().unwrap().parse().unwrap()
            };
            break (after(", HTTP API on "), after(", PostgreSQL on "));
        }
    };
    // Keep reading so the server never blocks on a full pipe.
    let (tx, rx) = channel();
    std::thread::spawn(move || {
        for line in lines.map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });
    (guard, api, pg, rx)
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

/// Start-up up to the request for a password, answered with `password`.
fn log_in(pg: SocketAddr, password: &str) -> TcpStream {
    let mut s = TcpStream::connect(pg).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    let mut body = 196_608u32.to_be_bytes().to_vec();
    body.extend_from_slice(b"user\0any\0database\0nwdb\0\0");
    send(&mut s, None, &body);
    // AuthenticationCleartextPassword.
    assert_eq!(message(&mut s), (b'R', 3u32.to_be_bytes().to_vec()));
    send(&mut s, Some(b'p'), format!("{password}\0").as_bytes());
    s
}

#[test]
fn the_sql_port_of_the_binary_asks_for_the_token() {
    let dir = tempfile::tempdir().unwrap();
    let (_server, api, pg, lines) = start(dir.path());

    let mut refused = log_in(pg, "");
    let (kind, body) = message(&mut refused);
    assert_eq!(kind, b'E');
    assert!(
        String::from_utf8_lossy(&body).contains("C28P01\0"),
        "{}",
        String::from_utf8_lossy(&body)
    );

    // The line about refusals names the address of the client.
    let client = refused.local_addr().unwrap().to_string();
    loop {
        let line = lines
            .recv_timeout(Duration::from_secs(30))
            .expect("no line about the refusal");
        if line.contains("without a valid credential") {
            assert!(line.ends_with(&format!("from {client}")), "{line}");
            break;
        }
    }

    let mut s = log_in(pg, TOKEN);
    while message(&mut s).0 != b'Z' {}
    send(&mut s, Some(b'Q'), b"select 1\0");
    let mut rows = 0;
    loop {
        match message(&mut s).0 {
            b'D' => rows += 1,
            b'E' => panic!("an error for select 1"),
            b'Z' => break,
            _ => {}
        }
    }
    assert_eq!(rows, 1);

    let mut http = TcpStream::connect(api).unwrap();
    http.set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    write!(
        http,
        "GET /api/v1/stats HTTP/1.1\r\nHost: {api}\r\nAuthorization: Bearer {TOKEN}\r\n\
         Connection: close\r\n\r\n"
    )
    .unwrap();
    let mut answer = String::new();
    http.read_to_string(&mut answer).unwrap();
    assert!(answer.contains("\"auth_refused_sql\":1"), "{answer}");
}

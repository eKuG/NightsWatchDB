//! The password and TLS on the SQL port.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

use nwdb_access::{Access, Listener};
use nwdb_sql::wire::{WireConfig, serve};
use nwdb_sql::{Limits, Sql};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::{TcpSocket, TcpStream};
use tokio_rustls::client::TlsStream;

use super::alloc;
use super::checks::memory_turn;
use super::client::*;
use super::corpus_wire::recorded_statements;
use super::fixtures::*;
use crate::support::TestSource;

const USER: &[(&str, &str)] = &[("user", "tester"), ("database", "nwdb")];

/// Everything the server still sends on `s` until it closes; fails if it does not close in `limit`.
async fn rest(s: &mut (impl AsyncRead + Unpin), limit: Duration) -> Vec<u8> {
    let mut got = vec![];
    // A reset, or a TLS stream closed without its notice, is a close too.
    let _ = tokio::time::timeout(limit, s.read_to_end(&mut got))
        .await
        .expect("the connection stayed open");
    got
}

/// Like `rest`, but the close must be an orderly one: no reset, and with TLS its notice.
async fn closed_in_order(s: &mut (impl AsyncRead + Unpin)) {
    let mut got = vec![];
    tokio::time::timeout(Duration::from_secs(10), s.read_to_end(&mut got))
        .await
        .expect("the connection stayed open")
        .expect("the connection was not closed in order");
    assert!(got.is_empty(), "{got:?}");
}

/// `(severity, code)` of the error that is all the server sends before it closes.
async fn refusal(s: &mut (impl AsyncRead + Unpin)) -> (String, String) {
    let got = rest(s, Duration::from_secs(5)).await;
    assert_eq!(got.first(), Some(&b'E'), "{got:?}");
    let len = i32::from_be_bytes(got[1..5].try_into().unwrap()) as usize;
    assert_eq!(got.len(), len + 1, "more than the error: {got:?}");
    let (severity, code, _) = problem_of(&got[5..]);
    (severity, code)
}

fn fatal(code: &str) -> (String, String) {
    ("FATAL".into(), code.into())
}

/// The next message of `s`: its tag and body.
async fn message(s: &mut (impl AsyncRead + Unpin)) -> (u8, Vec<u8>) {
    let tag = s.read_u8().await.unwrap();
    let len = s.read_i32().await.unwrap() as usize;
    let mut body = vec![0; len - 4];
    s.read_exact(&mut body).await.unwrap();
    (tag, body)
}

/// Sends the start-up packet and reads the request for the password.
async fn asked(s: &mut (impl AsyncRead + AsyncWrite + Unpin)) {
    s.write_all(&startup_packet(USER)).await.unwrap();
    s.flush().await.unwrap();
    assert_eq!(message(s).await, (b'R', 3i32.to_be_bytes().to_vec()));
}

async fn raw_asked(addr: SocketAddr) -> TcpStream {
    let mut s = TcpStream::connect(addr).await.unwrap();
    asked(&mut s).await;
    s
}

async fn tls_raw(addr: SocketAddr, cert: &Path) -> TlsStream<TcpStream> {
    tls_stream(TcpStream::connect(addr).await.unwrap(), cert).await
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_token_with_the_read_right_gets_a_session() {
    limited(60, async {
        let dir = tempfile::tempdir().unwrap();
        let (access, _) = with_token(dir.path(), false);
        let srv = start_with(Limits::default(), |c| c.access = access.clone()).await;
        let wrong = "w".repeat(40);
        for (password, code) in [
            (None, "28P01"),
            (Some(wrong.as_str()), "28P01"),
            (Some(""), "28P01"),
            (Some(INGEST), "42501"),
        ] {
            let r = Client::open_with(srv.addr, USER, password, None)
                .await
                .err()
                .expect("a session");
            assert_eq!(r.code().as_deref(), Some(code), "{password:?}");
            assert_eq!(r.tags(), "E", "{password:?}");
            let text = match code {
                "42501" => "the credential does not have the read right",
                _ => {
                    "password authentication failed: the password is a token with the read right, \
                     the user name is not used"
                }
            };
            assert_eq!(r.error_message(), text, "{password:?}");
        }
        let user = [("user", "nobody"), ("database", "none")];
        let mut c = Client::open_with(srv.addr, &user, Some(READ), None)
            .await
            .unwrap_or_else(|r| panic!("{:?}", r.errors()));
        assert_eq!(c.col("select 1").await, ["1"]);
        assert_eq!(access.refused(Listener::Sql), 4);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_is_run_before_the_password() {
    limited(60, async {
        let dir = tempfile::tempdir().unwrap();
        let (access, _) = with_token(dir.path(), false);
        let srv = start_with(Limits::default(), |c| c.access = access).await;
        let mut s = raw_asked(srv.addr).await;
        s.write_all(&q("select * from traces")).await.unwrap();
        assert_eq!(refusal(&mut s).await, fatal("08P01"));
        // A password that is not the token, with a zero in the middle and bytes that are not UTF-8,
        // and a statement in the same write.
        let mut s = raw_asked(srv.addr).await;
        let bad = frame(b'p', b"\xff\xfe\0rest\0");
        s.write_all(&[bad, q("select * from traces")].concat())
            .await
            .unwrap();
        assert_eq!(refusal(&mut s).await, fatal("28P01"));
        assert_eq!(srv.source.calls.load(SeqCst), 0);
        assert_eq!(srv.source.requests.count(), 0);
        // The right token and a statement in one write are both read.
        let mut s = raw_asked(srv.addr).await;
        let both = [password_message(READ), q("select 1")].concat();
        s.write_all(&both).await.unwrap();
        let mut tags = String::new();
        let mut ready = 0;
        while ready < 2 {
            let (tag, _) = message(&mut s).await;
            ready += usize::from(tag == b'Z');
            tags.push(tag as char);
        }
        assert!(tags.ends_with("KZTDCZ"), "{tags}");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn no_session_slot_is_taken_before_the_password() {
    limited(60, async {
        let dir = tempfile::tempdir().unwrap();
        let (access, _) = with_token(dir.path(), false);
        let srv = start_with(Limits::default(), |c| {
            c.access = access;
            c.max_connections = 1;
        })
        .await;
        let _held = Client::open_with(srv.addr, USER, Some(READ), None)
            .await
            .unwrap_or_else(|r| panic!("{:?}", r.errors()));
        for (password, code) in [(None, "28P01"), (Some(READ), "53300")] {
            let r = Client::open_with(srv.addr, USER, password, None).await;
            assert_eq!(r.err().expect("a session").code().as_deref(), Some(code));
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_password_message_that_is_too_long_is_refused_before_its_body() {
    limited(60, async {
        let dir = tempfile::tempdir().unwrap();
        let (access, _) = with_token(dir.path(), false);
        let srv = start_with(Limits::default(), |c| c.access = access.clone()).await;
        for announced in [10_001i32, 4 << 20, i32::MAX, -1, 4] {
            let mut s = raw_asked(srv.addr).await;
            s.write_all(&[&b"p"[..], &announced.to_be_bytes()].concat())
                .await
                .unwrap();
            assert_eq!(refusal(&mut s).await, fatal("08P01"), "{announced}");
        }
        // The longest there may be is read whole and is not a token.
        let mut s = raw_asked(srv.addr).await;
        s.write_all(&password_message(&"x".repeat(10_000 - 5)))
            .await
            .unwrap();
        assert_eq!(refusal(&mut s).await, fatal("28P01"));
        // A smaller limit on messages is the limit here too.
        let srv = start_with(Limits::default(), |c| {
            c.access = access;
            c.max_message_bytes = 40;
        })
        .await;
        let mut s = TcpStream::connect(srv.addr).await.unwrap();
        s.write_all(&startup_packet(&[("user", "u")]))
            .await
            .unwrap();
        assert_eq!(message(&mut s).await.0, b'R');
        s.write_all(&password_message(READ)).await.unwrap();
        assert_eq!(refusal(&mut s).await, fatal("08P01"));
    })
    .await;
}

/// The most the process holds more than `base` once `sockets` are all read: the smallest of several
/// readings, because other tests of the binary allocate at the same time.
async fn grown_since(base: usize) -> usize {
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut least = usize::MAX;
    for _ in 0..20 {
        least = least.min(alloc::live().saturating_sub(base));
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    least
}

#[tokio::test(flavor = "multi_thread")]
async fn sockets_without_a_password_hold_little_memory() {
    limited(120, async {
        let _turn = memory_turn().await;
        let dir = tempfile::tempdir().unwrap();
        let (access, _) = with_token(dir.path(), false);
        let srv = start_with(Limits::default(), |c| {
            c.access = access;
            // The first socket is used again at the end, however slow the machine is.
            c.startup_timeout = Duration::from_secs(60);
        })
        .await;
        // The longest password there may be, all but its last byte: each is held.
        let longest = password_message(&"x".repeat(10_000 - 5));
        // A password of 4 MiB, of which 256 KiB are sent: refused at its length, so not held.
        let mut huge = [&b"p"[..], &(4i32 << 20).to_be_bytes()].concat();
        huge.resize(256 << 10, b'x');
        for (message, held) in [(&longest[..longest.len() - 1], true), (&huge[..], false)] {
            // The sockets of the pass before are gone.
            tokio::time::sleep(Duration::from_millis(500)).await;
            let base = alloc::live();
            let mut sockets = vec![];
            for _ in 0..144 {
                let mut s = raw_asked(srv.addr).await;
                // A refused socket may be closed while it is still being written to.
                let _ = s.write_all(message).await;
                sockets.push(s);
            }
            let grown = grown_since(base).await;
            eprintln!("144 sockets without a password: {grown} bytes");
            assert!(
                grown < 16 << 20,
                "144 sockets made the server hold {grown} bytes"
            );
            if held {
                sockets[0].write_all(b"\0").await.unwrap();
                assert_eq!(refusal(&mut sockets[0]).await, fatal("28P01"));
            }
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_taken_out_of_the_file_ends_its_sessions() {
    limited(90, async {
        let dir = tempfile::tempdir().unwrap();
        let (access, _) = with_token(dir.path(), false);
        let srv = start_with(Limits::default(), |c| c.access = access.clone()).await;
        let open = || async {
            Client::open_with(srv.addr, USER, Some(READ), None)
                .await
                .unwrap_or_else(|r| panic!("{:?}", r.errors()))
        };
        let (mut simple, mut execute_, mut parse_, mut suspended, mut two) = (
            open().await,
            open().await,
            open().await,
            open().await,
            open().await,
        );
        execute_
            .send_all(&[
                parse("s", "select 1", &[]),
                bind("p", "s", &[], &[], &[]),
                sync(),
            ])
            .await;
        execute_.until_ready().await;
        suspended
            .send_all(&[
                parse("", "select n from gen", &[]),
                bind("", "", &[], &[], &[]),
                execute("", 1),
                flush(),
            ])
            .await;
        suspended.read_until(b's').await;
        // The first statement is being planned while the token is taken out.
        srv.gate.held.store(true, SeqCst);
        two.send_raw(&q("select count(*) from gen; select 2")).await;
        eventually(Duration::from_secs(30), "planning waits", || {
            srv.gate.waited.load(SeqCst) > 0
        })
        .await;
        remove_read_token(dir.path(), &access).await;
        srv.gate.held.store(false, SeqCst);
        let r = two.until_ready_or_eof().await;
        assert_eq!(r.tags(), "TDCE", "{:?}", r.errors());
        assert_eq!(r.first_column(), ["3000"]);
        simple.send_raw(&q("select 1")).await;
        execute_.send_all(&[execute("p", 0), sync()]).await;
        parse_.send_all(&[parse("", "select 1", &[]), sync()]).await;
        suspended.send_all(&[execute("", 1), sync()]).await;
        for (name, c, tags) in [
            ("two", &mut two, None),
            ("simple", &mut simple, Some("E")),
            ("execute", &mut execute_, Some("E")),
            ("parse", &mut parse_, Some("E")),
            ("suspended", &mut suspended, Some("E")),
        ] {
            let last = match tags {
                Some(tags) => {
                    let r = c.until_ready_or_eof().await;
                    assert_eq!(r.tags(), tags, "{name}");
                    r
                }
                None => r.clone(),
            };
            let error = last.msgs.iter().find(|m| m.tag == b'E').unwrap();
            let (severity, code, text) = problem_of(&error.body);
            assert_eq!(
                (severity.as_str(), code.as_str()),
                ("FATAL", "28P01"),
                "{name}"
            );
            assert_eq!(text, "the credential of this session is no longer valid");
            assert!(c.closed_within(Duration::from_secs(5)).await, "{name}");
        }
        let again = Client::open_with(srv.addr, USER, Some(READ), None).await;
        assert!(again.is_err());
        assert_eq!(access.refused(Listener::Sql), 6);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn with_a_certificate_a_session_exists_only_inside_tls() {
    limited(60, async {
        let dir = tempfile::tempdir().unwrap();
        let (access, cert) = with_token(dir.path(), true);
        let cert = cert.unwrap();
        let srv = start_with(Limits::default(), |c| c.access = access).await;
        let mut c = Client::open_with(srv.addr, USER, Some(READ), Some(&cert))
            .await
            .unwrap_or_else(|r| panic!("{:?}", r.errors()));
        assert_eq!(c.col("select 1").await, ["1"]);
        // In clear: refused, and no password is asked for. A GSS request is still answered N.
        let mut s = TcpStream::connect(srv.addr).await.unwrap();
        s.write_all(&GSS_REQUEST).await.unwrap();
        assert_eq!(s.read_u8().await.unwrap(), b'N');
        s.write_all(&startup_packet(USER)).await.unwrap();
        assert_eq!(refusal(&mut s).await, fatal("28000"));
        // A cancel request in clear, and one inside TLS.
        for inside in [false, true] {
            c.send_raw(&q("select n from slow")).await;
            c.read_until(b'D').await;
            let mut body = 80877102i32.to_be_bytes().to_vec();
            body.extend(c.pid.to_be_bytes());
            body.extend(&c.key);
            let mut m = ((body.len() + 4) as i32).to_be_bytes().to_vec();
            m.extend(body);
            if inside {
                let mut s = tls_raw(srv.addr, &cert).await;
                s.write_all(&m).await.unwrap();
                s.flush().await.unwrap();
                closed_in_order(&mut s).await;
            } else {
                // Bytes behind the request stay unread: closing the socket alone would reset it.
                let mut s = TcpStream::connect(srv.addr).await.unwrap();
                s.write_all(&[m, b"more".to_vec()].concat()).await.unwrap();
                closed_in_order(&mut s).await;
            }
            assert_eq!(c.until_ready().await.code().as_deref(), Some("57014"));
        }
        assert_eq!(c.col("select 2").await, ["2"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn bytes_in_clear_behind_the_ssl_request_are_refused() {
    limited(60, async {
        let dir = tempfile::tempdir().unwrap();
        let (access, _) = with_token(dir.path(), true);
        let srv = start_with(Limits::default(), |c| c.access = access).await;
        // A start-up packet, and the start of a ClientHello, in one write with the request.
        for glued in [startup_packet(USER), HALF_HELLO.to_vec()] {
            let mut s = TcpStream::connect(srv.addr).await.unwrap();
            s.write_all(&[SSL_REQUEST.to_vec(), glued].concat())
                .await
                .unwrap();
            assert_eq!(refusal(&mut s).await, fatal("08P01"));
        }
        // A start-up packet in clear after the answer is taken for a handshake, which fails.
        let mut s = TcpStream::connect(srv.addr).await.unwrap();
        s.write_all(&SSL_REQUEST).await.unwrap();
        assert_eq!(s.read_u8().await.unwrap(), b'S');
        s.write_all(&startup_packet(USER)).await.unwrap();
        let got = rest(&mut s, Duration::from_secs(5)).await;
        assert!(
            !matches!(got.first(), Some(b'R' | b'E')),
            "the packet was read: {got:?}"
        );
        // TLS without a request (`sslnegotiation=direct`) is not supported.
        let mut s = TcpStream::connect(srv.addr).await.unwrap();
        s.write_all(&HALF_HELLO).await.unwrap();
        assert_eq!(refusal(&mut s).await, fatal("08P01"));
        assert_eq!(srv.source.calls.load(SeqCst), 0);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn inside_tls_no_second_encryption_is_taken() {
    limited(60, async {
        let dir = tempfile::tempdir().unwrap();
        let (access, cert) = with_token(dir.path(), true);
        let cert = cert.unwrap();
        let srv = start_with(Limits::default(), |c| c.access = access).await;
        for request in [SSL_REQUEST, GSS_REQUEST] {
            let mut s = tls_raw(srv.addr, &cert).await;
            s.write_all(&request).await.unwrap();
            s.flush().await.unwrap();
            assert_eq!(refusal(&mut s).await, fatal("08P01"));
        }
        // A start-up packet that comes in many small records.
        let mut s = tls_raw(srv.addr, &cert).await;
        for byte in startup_packet(USER) {
            s.write_all(&[byte]).await.unwrap();
            s.flush().await.unwrap();
        }
        assert_eq!(message(&mut s).await.0, b'R');
    })
    .await;
}

/// A reader that takes 4 KiB at a time gets every row. This does not show that the stream is
/// flushed: the test below does.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_result_crosses_tls_whole() {
    limited(180, async {
        let dir = tempfile::tempdir().unwrap();
        let (access, cert) = with_token(dir.path(), true);
        let srv = start_with(Limits::default(), |c| c.access = access).await;
        let mut s = tls_raw(srv.addr, cert.as_deref().unwrap()).await;
        asked(&mut s).await;
        s.write_all(&password_message(READ)).await.unwrap();
        s.flush().await.unwrap();
        while message(&mut s).await.0 != b'Z' {}
        s.write_all(&q("select n, s from big")).await.unwrap();
        s.flush().await.unwrap();
        let mut got: Vec<u8> = vec![];
        let (mut total, mut rows) = (0usize, 0usize);
        let mut chunk = vec![0u8; 4096];
        'answer: loop {
            let n = tokio::time::timeout(Duration::from_secs(30), s.read(&mut chunk))
                .await
                .unwrap_or_else(|_| panic!("the answer stopped after {rows} rows"))
                .unwrap();
            assert!(n > 0, "closed after {rows} rows");
            total += n;
            got.extend(&chunk[..n]);
            let mut at = 0;
            while got.len() - at >= 5 {
                let len = i32::from_be_bytes(got[at + 1..at + 5].try_into().unwrap()) as usize;
                if got.len() - at <= len {
                    break;
                }
                assert_ne!(got[at], b'E');
                rows += usize::from(got[at] == b'D');
                if got[at] == b'Z' {
                    break 'answer;
                }
                at += len + 1;
            }
            got.drain(..at);
            if total < 2 << 20 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
        assert_eq!(rows, 200 * 8192);
    })
    .await;
}

/// TLS takes a write as done when the bytes are encrypted, so an answer that ends while the socket
/// is full stays in memory unless the stream is flushed. Where the socket is full depends on the
/// machine, so answers of many sizes are asked for, and each is read only after the server has had
/// the time to write it. This is the one test that fails without the flush, and whether it does
/// depends on the size of the socket buffers.
#[tokio::test(flavor = "multi_thread")]
async fn the_end_of_an_answer_is_not_left_behind_a_full_socket() {
    limited(300, async {
        let dir = tempfile::tempdir().unwrap();
        let (access, cert) = with_token(dir.path(), true);
        let srv = start_with(Limits::default(), |c| c.access = access).await;
        let socket = TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(4096).unwrap();
        let mut s = tls_stream(socket.connect(srv.addr).await.unwrap(), &cert.unwrap()).await;
        asked(&mut s).await;
        s.write_all(&password_message(READ)).await.unwrap();
        s.flush().await.unwrap();
        while message(&mut s).await.0 != b'Z' {}
        let mut s = BufReader::new(s);
        for thousands in 1..=150 {
            let sql = format!("select n, s from big limit {}", thousands * 1000);
            s.write_all(&q(&sql)).await.unwrap();
            s.flush().await.unwrap();
            tokio::time::sleep(Duration::from_millis(30)).await;
            tokio::time::timeout(Duration::from_secs(10), async {
                while message(&mut s).await.0 != b'Z' {}
            })
            .await
            .unwrap_or_else(|_| panic!("the end of {sql:?} did not arrive"));
        }
    })
    .await;
}

/// Small answers arrive without waiting for more, and a client that leaves without closing TLS does
/// not leave its statement running.
#[tokio::test(flavor = "multi_thread")]
async fn small_answers_over_tls_arrive_and_a_client_that_vanishes_is_noticed() {
    limited(120, async {
        let dir = tempfile::tempdir().unwrap();
        let (access, cert) = with_token(dir.path(), true);
        let srv = start_with(Limits::default(), |c| c.access = access).await;
        let socket = TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(4096).unwrap();
        let mut s = tls_stream(socket.connect(srv.addr).await.unwrap(), &cert.unwrap()).await;
        asked(&mut s).await;
        s.write_all(&password_message(READ)).await.unwrap();
        s.flush().await.unwrap();
        while message(&mut s).await.0 != b'Z' {}
        for i in 0..200 {
            s.write_all(&q("select 1")).await.unwrap();
            s.flush().await.unwrap();
            tokio::time::timeout(Duration::from_secs(10), async {
                while message(&mut s).await.0 != b'Z' {}
            })
            .await
            .unwrap_or_else(|_| panic!("answer {i} did not arrive"));
        }
        // A client that goes away without closing TLS, in the middle of a result.
        s.write_all(&q("select n from slow")).await.unwrap();
        s.flush().await.unwrap();
        assert_eq!(message(&mut s).await.0, b'T');
        drop(s);
        eventually(Duration::from_secs(5), "the scan ended", || {
            srv.slow.ended.load(SeqCst)
        })
        .await;
    })
    .await;
}

/// The start of a ClientHello, which never goes on.
const HALF_HELLO: [u8; 7] = [0x16, 0x03, 0x01, 0x00, 0xc8, 0x01, 0x00];

async fn half_way(addr: SocketAddr) -> TcpStream {
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(&SSL_REQUEST).await.unwrap();
    assert_eq!(s.read_u8().await.unwrap(), b'S');
    s.write_all(&HALF_HELLO).await.unwrap();
    s
}

#[tokio::test(flavor = "multi_thread")]
async fn a_handshake_that_stops_half_way_ends_with_start_up_or_the_server() {
    limited(60, async {
        let dir = tempfile::tempdir().unwrap();
        let (access, _) = with_token(dir.path(), true);
        let srv = start_with(Limits::default(), |c| {
            c.access = access.clone();
            c.startup_timeout = Duration::from_secs(1);
        })
        .await;
        let t = Instant::now();
        let mut s = half_way(srv.addr).await;
        assert!(rest(&mut s, Duration::from_secs(20)).await.is_empty());
        assert!(t.elapsed() < Duration::from_secs(5), "{:?}", t.elapsed());
        let mut srv = start_with(Limits::default(), |c| c.access = access).await;
        let _s = half_way(srv.addr).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let took = srv.stop(Duration::from_secs(20)).await;
        assert!(took < Duration::from_secs(4), "{took:?}");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_recorded_statements_over_tls_with_a_password() {
    limited(180, async {
        let dir = tempfile::tempdir().unwrap();
        let (access, cert) = with_token(dir.path(), true);
        let srv = start_product_with(|c| c.access = access).await;
        let mut c = Client::open_with(srv.addr, USER, Some(READ), cert.as_deref())
            .await
            .unwrap_or_else(|r| panic!("{:?}", r.errors()));
        recorded_statements(&mut c).await;
    })
    .await;
}

/// Another token with the `read` right.
const OTHER: &str = "oooooooooooooooooooooooooooooooooooooooo";

/// Takes `READ` out of the credentials file and has it read again. `OTHER` may read from then on.
async fn remove_read_token(dir: &Path, access: &Arc<Access>) {
    std::fs::write(
        dir.join("tokens"),
        format!("other read {OTHER}\nwriter ingest {INGEST}\n"),
    )
    .unwrap();
    let access = access.clone();
    tokio::task::spawn_blocking(move || access.reload())
        .await
        .unwrap();
}

/// A server with one session slot that checks its sessions again every 200 ms.
async fn one_slot(access: Arc<Access>) -> Srv {
    start_with(Limits::default(), |c| {
        c.access = access;
        c.max_connections = 1;
        c.recheck = Duration::from_millis(200);
    })
    .await
}

/// Waits until a client with `OTHER` gets a session.
async fn slot_is_free(addr: SocketAddr) {
    // Far below the deadline of a statement (60 s), which would free the slot too.
    let end = Instant::now() + Duration::from_secs(30);
    loop {
        match Client::open_with(addr, USER, Some(OTHER), None).await {
            Ok(_) => return,
            Err(r) => assert_eq!(r.code().as_deref(), Some("53300")),
        }
        assert!(Instant::now() < end, "the session kept its slot");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The one slot belongs to a session: another client with `READ` is refused.
async fn slot_is_taken(addr: SocketAddr) {
    let r = Client::open_with(addr, USER, Some(READ), None).await;
    assert_eq!(r.err().expect("a session").code().as_deref(), Some("53300"));
}

/// A logged-in socket with a small receive buffer, so that a server soon waits for it to read.
async fn small_reader(addr: SocketAddr) -> TcpStream {
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    let mut s = socket.connect(addr).await.unwrap();
    asked(&mut s).await;
    s.write_all(&password_message(READ)).await.unwrap();
    while message(&mut s).await.0 != b'Z' {}
    s
}

#[tokio::test(flavor = "multi_thread")]
async fn a_removed_token_ends_a_session_that_sends_nothing() {
    limited(90, async {
        let dir = tempfile::tempdir().unwrap();
        let (access, _) = with_token(dir.path(), false);
        let srv = one_slot(access.clone()).await;
        let mut c = Client::open_with(srv.addr, USER, Some(READ), None)
            .await
            .unwrap_or_else(|r| panic!("{:?}", r.errors()));
        // A token that is still in the file is left alone, however often it is checked.
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(c.col("select 1").await, ["1"]);
        remove_read_token(dir.path(), &access).await;
        slot_is_free(srv.addr).await;
        let r = c.until_ready_or_eof().await;
        assert_eq!(r.tags(), "E");
        assert_eq!(r.code().as_deref(), Some("28P01"));
        assert!(c.closed_within(Duration::from_secs(5)).await);
        assert_eq!(access.refused(Listener::Sql), 1);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_removed_token_ends_a_session_that_does_not_read() {
    limited(180, async {
        let dir = tempfile::tempdir().unwrap();
        // The rows of a running statement, and the answers that are written between statements
        // (here a ReadyForQuery for each of two million Sync messages).
        for request in [q("select n, s from big"), sync().repeat(2 << 20)] {
            let (access, _) = with_token(dir.path(), false);
            let srv = one_slot(access.clone()).await;
            let (mut rd, mut wr) = small_reader(srv.addr).await.into_split();
            let writer = tokio::spawn(async move {
                let _ = wr.write_all(&request).await;
                wr
            });
            tokio::time::sleep(Duration::from_secs(1)).await;
            // A token that is still in the file is left alone: five checks later it has its slot.
            slot_is_taken(srv.addr).await;
            remove_read_token(dir.path(), &access).await;
            slot_is_free(srv.addr).await;
            // Nothing of it was read until now.
            let mut sink = vec![0; 1 << 16];
            tokio::time::timeout(Duration::from_secs(30), async {
                while rd.read(&mut sink).await.is_ok_and(|n| n > 0) {}
            })
            .await
            .expect("the connection stayed open");
            writer.abort();
        }
    })
    .await;
}

/// The address of a server with one session slot that checks its sessions again every second. Its
/// sockets have a send buffer of a few KiB instead of the megabytes the system gives them, so it soon
/// waits for a client that reads slowly, and goes on writing whenever a few KiB were read.
async fn one_slot_behind_a_small_buffer(access: Arc<Access>) -> SocketAddr {
    let socket = TcpSocket::new_v4().unwrap();
    // The sockets of the clients take it over from the listener.
    socket.set_send_buffer_size(4096).unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listener = socket.listen(64).unwrap();
    let addr = listener.local_addr().unwrap();
    let sql = Sql::new(TestSource::product(vec![]), Limits::default());
    let mut config = WireConfig::new(sql);
    config.access = access;
    config.max_connections = 1;
    config.recheck = Duration::from_secs(1);
    tokio::spawn(serve(listener, config, std::future::pending()));
    addr
}

/// A client sends `request`, again and again if `endless`, and reads 4 KiB every half a second, so
/// that something is written between any two checks. Its token leaves the file, and another client
/// must get the one slot although this one goes on. Returns how many bytes it got.
async fn reads_a_little(request: Vec<u8>, endless: bool) -> usize {
    let dir = tempfile::tempdir().unwrap();
    let (access, _) = with_token(dir.path(), false);
    let addr = one_slot_behind_a_small_buffer(access.clone()).await;
    let (mut rd, mut wr) = small_reader(addr).await.into_split();
    let writer = tokio::spawn(async move {
        while wr.write_all(&request).await.is_ok() && endless {}
        // Dropping it would tell the server that the client is done.
        wr
    });
    let reader = tokio::spawn(async move {
        let (mut piece, mut got) = ([0; 4096], 0);
        while rd.read_exact(&mut piece).await.is_ok() {
            got += piece.len();
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        got
    });
    // A token that is still in the file is left alone.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    slot_is_taken(addr).await;
    remove_read_token(dir.path(), &access).await;
    tokio::time::timeout(Duration::from_secs(10), slot_is_free(addr))
        .await
        .expect("the session kept its slot");
    // Neither ended before the server closed the connection.
    writer.await.unwrap();
    reader.await.unwrap()
}

/// The answers to Sync messages without end: the server waits often, in a new write each time and
/// never for as long as from one check to the next.
#[tokio::test(flavor = "multi_thread")]
async fn a_removed_token_ends_a_session_that_reads_a_little_of_many_answers() {
    limited(90, reads_a_little(sync().repeat(4096), true)).await;
}

/// One answer far larger than the buffers of both sockets (a RowDescription with a long name): the
/// server is in one write for half a minute, and has less left to write at every check.
#[tokio::test(flavor = "multi_thread")]
async fn a_removed_token_ends_a_session_that_reads_one_answer_slowly() {
    let long = 250_000;
    let text = format!("select 1 as {}", "x".repeat(long));
    let request = [parse("", &text, &[]), describe(b'S', "")].concat();
    let got = limited(90, reads_a_little(request, false)).await;
    assert!(got < long, "the answer was read to its end: {got} bytes");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_running_result_goes_on_to_its_end_for_a_client_that_reads() {
    limited(180, async {
        let dir = tempfile::tempdir().unwrap();
        let (access, _) = with_token(dir.path(), false);
        // The result must not meet the deadline of its statement (60 s) on a slow machine.
        let limits = Limits {
            deadline: Duration::from_secs(170),
            ..Limits::default()
        };
        let srv = start_with(limits, |c| {
            c.access = access.clone();
            c.recheck = Duration::from_secs(3);
        })
        .await;
        let mut s = BufReader::new(small_reader(srv.addr).await);
        s.write_all(&q("select n, s from big")).await.unwrap();
        assert_eq!(message(&mut s).await.0, b'T');
        // The file is read again while the client goes on reading: a client that stops for longer
        // than two checks does not count as one that reads. The small receive buffer and the
        // pauses keep the server waiting on the socket almost all the time, across several checks.
        let (path, removed) = (dir.path().to_owned(), access.clone());
        let removal = tokio::spawn(async move { remove_read_token(&path, &removed).await });
        let (mut rows, mut tag) = (0usize, 0);
        while tag != b'C' {
            tag = message(&mut s).await.0;
            assert_ne!(tag, b'E', "after {rows} rows");
            rows += usize::from(tag == b'D');
            if rows % 8_000 == 0 {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        removal.await.unwrap();
        assert_eq!(rows, 200 * 8192);
        assert_eq!(message(&mut s).await.0, b'Z');
        let (tag, body) = message(&mut s).await;
        assert_eq!((tag, problem_of(&body).1.as_str()), (b'E', "28P01"));
    })
    .await;
}

/// The messages behind a statement are read while it is planned, and their answers go out at once: from
/// the end of the statement to the last of them the session does not wait for its client.
#[tokio::test(flavor = "multi_thread")]
async fn a_removed_token_ends_a_session_that_has_read_its_next_messages_already() {
    limited(90, async {
        let dir = tempfile::tempdir().unwrap();
        let (access, _) = with_token(dir.path(), false);
        let srv = start_with(Limits::default(), |c| {
            c.access = access.clone();
            c.recheck = Duration::from_secs(1);
        })
        .await;
        let mut c = Client::open_with(srv.addr, USER, Some(READ), None)
            .await
            .unwrap_or_else(|r| panic!("{:?}", r.errors()));
        let request = [q("select 1"), sync().repeat(1000)].concat();
        for removed in [false, true] {
            srv.gate.held.store(true, SeqCst);
            c.send_raw(&request).await;
            eventually(Duration::from_secs(30), "planning waits", || {
                srv.gate.waited.swap(0, SeqCst) > 0
            })
            .await;
            if removed {
                remove_read_token(dir.path(), &access).await;
            }
            // Longer than from one check to the next: one is due when the statement goes on.
            tokio::time::sleep(Duration::from_millis(1500)).await;
            srv.gate.held.store(false, SeqCst);
            assert_eq!(c.until_ready().await.tags(), "TDCZ");
            if removed {
                // None of the messages behind the statement is answered.
                let r = c.until_ready_or_eof().await;
                assert_eq!(r.tags(), "E");
                assert_eq!(r.code().as_deref(), Some("28P01"));
            } else {
                // A token that is still in the file is left alone.
                for _ in 0..1000 {
                    assert_eq!(c.read().await.tag, b'Z');
                }
            }
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_can_log_in_whatever_the_time_between_two_checks() {
    limited(60, async {
        let dir = tempfile::tempdir().unwrap();
        let (access, _) = with_token(dir.path(), false);
        for recheck in [Duration::ZERO, Duration::MAX] {
            let srv = start_with(Limits::default(), |c| {
                c.access = access.clone();
                c.recheck = recheck;
            })
            .await;
            let mut c = Client::open_with(srv.addr, USER, Some(READ), None)
                .await
                .unwrap_or_else(|r| panic!("{:?}", r.errors()));
            assert_eq!(c.col("select 1").await, ["1"], "{recheck:?}");
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn without_credentials_an_idle_session_stays() {
    limited(60, async {
        let srv = start_with(Limits::default(), |c| c.recheck = Duration::from_millis(50)).await;
        let mut c = Client::connect(srv.addr).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(c.col("select 1").await, ["1"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_removed_token_is_refused_before_the_text_is_looked_at() {
    limited(60, async {
        let dir = tempfile::tempdir().unwrap();
        let (access, _) = with_token(dir.path(), false);
        let srv = start_with(Limits::default(), |c| {
            c.access = access.clone();
            // The timer must not end an idle session before its statement on a slow machine.
            c.recheck = Duration::from_secs(3600);
        })
        .await;
        // The longer text is over the limit, and the byte is not UTF-8: both are refused before
        // they are decoded.
        let long = "x".repeat(300_000);
        let requests = [
            q(";"),
            q(""),
            q("select 'abc"),
            q(&long),
            frame(b'Q', b"select '\xff'\0"),
            [parse("", "", &[]), sync()].concat(),
            [parse("", "select 'abc", &[]), sync()].concat(),
            [parse("", &long, &[]), sync()].concat(),
            [frame(b'P', b"\0select '\xff'\0\0\0"), sync()].concat(),
        ];
        let mut sessions = vec![];
        for request in requests {
            let c = Client::open_with(srv.addr, USER, Some(READ), None)
                .await
                .unwrap_or_else(|r| panic!("{:?}", r.errors()));
            sessions.push((c, request));
        }
        remove_read_token(dir.path(), &access).await;
        for (i, (c, request)) in sessions.iter_mut().enumerate() {
            c.send_raw(request).await;
            let r = c.until_ready_or_eof().await;
            assert_eq!(r.tags(), "E", "{i}");
            assert_eq!(r.code().as_deref(), Some("28P01"), "{i}");
            assert!(c.closed_within(Duration::from_secs(5)).await, "{i}");
        }
    })
    .await;
}

/// A server with room for 18 sockets without a session.
async fn eighteen(access: Arc<Access>) -> Srv {
    start_with(Limits::default(), |c| {
        c.access = access;
        c.max_connections = 1;
        c.startup_timeout = Duration::from_secs(60);
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn sockets_in_the_handshake_or_the_password_step_count_until_the_oldest_is_closed() {
    limited(60, async {
        let dir = tempfile::tempdir().unwrap();
        for tls in [true, false] {
            let (access, _) = with_token(dir.path(), tls);
            let srv = eighteen(access).await;
            let mut sockets = vec![];
            for _ in 0..18 {
                sockets.push(if tls {
                    half_way(srv.addr).await
                } else {
                    raw_asked(srv.addr).await
                });
            }
            let _new = TcpStream::connect(srv.addr).await.unwrap();
            // Before the handshake's own limit of 10 s ends it.
            rest(&mut sockets[0], Duration::from_secs(5)).await;
        }
    })
    .await;
}

/// A refused socket is held for a moment so that the client can read why. Until it is closed it
/// counts like any other socket without a session.
#[tokio::test(flavor = "multi_thread")]
async fn refused_sockets_count_until_they_are_closed() {
    limited(60, async {
        let dir = tempfile::tempdir().unwrap();
        let (access, _) = with_token(dir.path(), false);
        let srv = eighteen(access).await;
        // The new socket has to arrive while the refused one is still held (0.3 s): a machine that
        // stalls just then gets further tries.
        for _ in 0..5 {
            let mut oldest = raw_asked(srv.addr).await;
            let mut waiting = vec![];
            for _ in 0..16 {
                waiting.push(raw_asked(srv.addr).await);
            }
            let mut refused = raw_asked(srv.addr).await;
            refused.write_all(&password_message("wrong")).await.unwrap();
            assert_eq!(message(&mut refused).await.0, b'E');
            // The nineteenth only while the refused one counts.
            let _new = TcpStream::connect(srv.addr).await.unwrap();
            let closed = oldest.read_u8();
            if tokio::time::timeout(Duration::from_secs(2), closed)
                .await
                .is_ok()
            {
                return;
            }
        }
        panic!("the refused socket was not counted");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_server_stops_at_once_while_sockets_are_starting_up() {
    limited(60, async {
        let dir = tempfile::tempdir().unwrap();
        for step in ["password", "start-up packet"] {
            let (access, _) = with_token(dir.path(), false);
            let mut srv = start_with(Limits::default(), |c| {
                c.access = access;
                c.drain = Duration::from_secs(20);
                c.startup_timeout = Duration::from_secs(60);
            })
            .await;
            let _socket = if step == "password" {
                raw_asked(srv.addr).await
            } else {
                let mut s = TcpStream::connect(srv.addr).await.unwrap();
                s.write_all(&[0, 0]).await.unwrap();
                s
            };
            tokio::time::sleep(Duration::from_millis(200)).await;
            let took = srv.stop(Duration::from_secs(40)).await;
            assert!(took < Duration::from_secs(10), "{step}: {took:?}");
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_newer_protocol_is_declined_before_the_password_is_asked_for() {
    limited(60, async {
        let dir = tempfile::tempdir().unwrap();
        let (access, _) = with_token(dir.path(), false);
        let srv = start_with(Limits::default(), |c| c.access = access).await;
        let mut packet = startup_packet(&[("user", "tester"), ("_pq_.option", "on")]);
        packet[4..8].copy_from_slice(&0x0003_0002i32.to_be_bytes());
        // The version the server speaks, and the one option it does not know.
        let mut declined = [196608i32.to_be_bytes(), 1i32.to_be_bytes()].concat();
        declined.extend(b"_pq_.option\0");
        let declined = (b'v', declined);
        let mut s = TcpStream::connect(srv.addr).await.unwrap();
        s.write_all(&packet).await.unwrap();
        assert_eq!(message(&mut s).await, declined);
        assert_eq!(message(&mut s).await, (b'R', 3i32.to_be_bytes().to_vec()));
        s.write_all(&password_message(READ)).await.unwrap();
        assert_eq!(message(&mut s).await, (b'R', 0i32.to_be_bytes().to_vec()));
        while message(&mut s).await.0 != b'Z' {}
        // Without credentials it comes before the refusal of a server that is full.
        let full = start_with(Limits::default(), |c| c.max_connections = 1).await;
        let _held = Client::connect(full.addr).await;
        let mut s = TcpStream::connect(full.addr).await.unwrap();
        s.write_all(&packet).await.unwrap();
        assert_eq!(message(&mut s).await, declined);
        assert_eq!(refusal(&mut s).await, fatal("53300"));
        // Another major version is refused, and no password is asked for.
        packet[4..8].copy_from_slice(&0x0002_0000i32.to_be_bytes());
        let mut s = TcpStream::connect(srv.addr).await.unwrap();
        s.write_all(&packet).await.unwrap();
        assert_eq!(refusal(&mut s).await, fatal("0A000"));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn one_time_limit_covers_the_start_up_and_the_password() {
    limited(60, async {
        let dir = tempfile::tempdir().unwrap();
        let (access, _) = with_token(dir.path(), false);
        let srv = start_with(Limits::default(), |c| {
            c.access = access;
            c.startup_timeout = Duration::from_secs(12);
        })
        .await;
        let t = Instant::now();
        let mut s = TcpStream::connect(srv.addr).await.unwrap();
        tokio::time::sleep(Duration::from_secs(6)).await;
        asked(&mut s).await;
        assert!(rest(&mut s, Duration::from_secs(30)).await.is_empty());
        // A limit for each step would end it after 18 s at the earliest.
        assert!(t.elapsed() < Duration::from_secs(17), "{:?}", t.elapsed());
    })
    .await;
}

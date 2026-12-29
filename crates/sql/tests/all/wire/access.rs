//! The password and TLS on the SQL port.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

use nwdb_access::Listener;
use nwdb_sql::Limits;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::{TcpSocket, TcpStream};
use tokio_rustls::client::TlsStream;

use super::alloc;
use super::checks::memory_turn;
use super::client::*;
use super::corpus_wire::recorded_statements;
use super::fixtures::*;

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
        let srv = start_with(Limits::default(), |c| c.access = access).await;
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
        srv.gate.delay_ms.store(2000, SeqCst);
        two.send_raw(&q("select count(*) from gen; select 2")).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        std::fs::write(
            dir.path().join("tokens"),
            format!("writer ingest {INGEST}\n"),
        )
        .unwrap();
        let reload = access.clone();
        tokio::task::spawn_blocking(move || reload.reload())
            .await
            .unwrap();
        // The gate can only wait on the thread that plans: the run must not be delayed.
        srv.gate.delay_ms.store(0, SeqCst);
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
            if inside {
                let mut body = 80877102i32.to_be_bytes().to_vec();
                body.extend(c.pid.to_be_bytes());
                body.extend(&c.key);
                let mut m = ((body.len() + 4) as i32).to_be_bytes().to_vec();
                m.extend(body);
                let mut s = tls_raw(srv.addr, &cert).await;
                s.write_all(&m).await.unwrap();
                s.flush().await.unwrap();
                assert!(rest(&mut s, Duration::from_secs(5)).await.is_empty());
            } else {
                assert!(cancel(srv.addr, c.pid, &c.key).await.is_empty());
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

#[tokio::test(flavor = "multi_thread")]
async fn a_large_result_over_tls_arrives_whole_at_a_slow_reader() {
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
/// the time to write it.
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

#[tokio::test(flavor = "multi_thread")]
async fn small_answers_over_tls_arrive_at_once() {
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
            tokio::time::timeout(Duration::from_secs(1), async {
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
        assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
        let mut srv = start_with(Limits::default(), |c| c.access = access).await;
        let _s = half_way(srv.addr).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let took = srv.stop(Duration::from_secs(20)).await;
        assert!(took < Duration::from_secs(2), "{took:?}");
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

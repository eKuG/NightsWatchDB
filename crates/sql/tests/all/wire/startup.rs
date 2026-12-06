//! Start-up, message limits, connection cap, bytes that are not this protocol.

use std::time::{Duration, Instant};

use nwdb_sql::{Limits, SERVER_VERSION};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::alloc;
use super::client::*;
use super::fixtures::*;

#[tokio::test(flavor = "multi_thread")]
async fn ssl_and_gss_requests_get_a_single_n() {
    limited(30, async {
        let srv = start().await;
        let mut s = TcpStream::connect(srv.addr).await.unwrap();
        for request in [SSL_REQUEST, GSS_REQUEST] {
            s.write_all(&request).await.unwrap();
            let mut n = [0u8; 1];
            s.read_exact(&mut n).await.unwrap();
            assert_eq!(n[0], b'N');
            // The answer is one byte and nothing else.
            let mut more = [0u8; 8];
            let extra = tokio::time::timeout(Duration::from_millis(100), s.read(&mut more)).await;
            assert!(extra.is_err(), "more than one byte answered");
        }
        s.write_all(&startup_packet(&[("user", "x")]))
            .await
            .unwrap();
        let mut first = [0u8; 1];
        s.read_exact(&mut first).await.unwrap();
        assert_eq!(first[0], b'R', "AuthenticationOk follows");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn startup_reports_the_server_parameters() {
    limited(30, async {
        let srv = start().await;
        let c = Client::open(
            srv.addr,
            &[
                ("user", "u"),
                ("database", "d"),
                ("application_name", "my app"),
            ],
        )
        .await
        .unwrap();
        let expect = [
            ("server_version", SERVER_VERSION),
            ("client_encoding", "UTF8"),
            ("DateStyle", "ISO, MDY"),
            ("TimeZone", "UTC"),
            ("integer_datetimes", "on"),
            ("standard_conforming_strings", "on"),
            ("server_encoding", "UTF8"),
            ("application_name", "my app"),
        ];
        for (k, v) in expect {
            assert_eq!(c.param(k).as_deref(), Some(v), "{k}");
        }
        assert!(c.pid > 0 && c.key.len() == 4);
        // No application name sent: the parameter is there and empty.
        let c = Client::connect(srv.addr).await;
        assert_eq!(c.param("application_name").as_deref(), Some(""));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn any_user_and_database_is_accepted() {
    limited(30, async {
        let srv = start().await;
        for params in [
            vec![("user", ""), ("database", "no such database")],
            vec![("user", "root"), ("database", "postgres")],
            vec![("user", "\u{e9}\u{4e2d}")],
            vec![],
        ] {
            let mut c = Client::open(srv.addr, &params).await.unwrap();
            assert_eq!(c.col("select 1").await, ["1"]);
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_that_does_not_finish_start_up_is_dropped() {
    limited(30, async {
        let srv = start_with(Limits::default(), |c| {
            c.startup_timeout = Duration::from_millis(600)
        })
        .await;
        let mut partial = startup_packet(&[("user", "x")]);
        partial.truncate(6);
        for sent in [vec![], partial, SSL_REQUEST.to_vec()] {
            let mut s = TcpStream::connect(srv.addr).await.unwrap();
            s.write_all(&sent).await.unwrap();
            let t = Instant::now();
            let mut got = vec![];
            let end = tokio::time::timeout(Duration::from_secs(5), s.read_to_end(&mut got)).await;
            assert!(end.is_ok(), "the server kept a silent connection");
            assert!(
                t.elapsed() >= Duration::from_millis(400),
                "dropped before the time allowed: {:?}",
                t.elapsed()
            );
        }
        // A client that is quick enough is not affected.
        Client::connect(srv.addr).await;
    })
    .await;
}

fn oversized(tag: Option<u8>, declared: i32, body: usize) -> Vec<u8> {
    let mut v: Vec<u8> = tag.into_iter().collect();
    v.extend(declared.to_be_bytes());
    v.extend(vec![b'x'; body]);
    v
}

#[tokio::test(flavor = "multi_thread")]
async fn a_start_up_packet_of_a_gigabyte_is_refused_at_once() {
    limited(30, async {
        let srv = start().await;
        let mut s = TcpStream::connect(srv.addr).await.unwrap();
        // Only the length is sent: a server that waits for the body never answers.
        s.write_all(&(1i32 << 30).to_be_bytes()).await.unwrap();
        let mut got = vec![];
        let end = tokio::time::timeout(Duration::from_secs(5), s.read_to_end(&mut got)).await;
        assert!(end.is_ok(), "the connection was kept open");
        assert_eq!(got[0], b'E');
        let (sev, code, _) = problem_of(&got[5..]);
        assert_eq!((sev.as_str(), code.as_str()), ("FATAL", "08P01"));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_of_a_gigabyte_is_refused_at_once() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        c.send_raw(&oversized(Some(b'Q'), 1 << 30, 100)).await;
        let r = c.until_ready_or_eof().await;
        assert_eq!(r.code().as_deref(), Some("08P01"), "{:?}", r.tags());
        assert!(c.closed_within(Duration::from_secs(5)).await);
        // The server is fine.
        Client::connect(srv.addr).await;
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_declared_length_reserves_no_memory() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        // The probe does see allocations.
        alloc::reset();
        drop(Vec::<u8>::with_capacity(5 << 20));
        assert!(alloc::largest() >= 5 << 20);
        // A gigabyte announced, a few bytes sent: in a message and in a start-up packet.
        alloc::reset();
        c.send_raw(&oversized(Some(b'Q'), 1 << 30, 1000)).await;
        let r = c.until_ready_or_eof().await;
        assert_eq!(r.code().as_deref(), Some("08P01"));
        let mut s = TcpStream::connect(srv.addr).await.unwrap();
        s.write_all(&(1i32 << 30).to_be_bytes()).await.unwrap();
        let mut got = vec![];
        let _ = tokio::time::timeout(Duration::from_secs(5), s.read_to_end(&mut got)).await;
        let biggest = alloc::largest();
        assert!(
            biggest < 1 << 20,
            "the server allocated {biggest} bytes for a length a client announced"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_message_limit_is_the_configured_one() {
    limited(30, async {
        let srv = start_with(Limits::default(), |c| c.max_message_bytes = 2048).await;
        let mut c = Client::connect(srv.addr).await;
        let under = format!("select '{}' as v", "x".repeat(1500));
        assert_eq!(c.simple(&under).await.first_column()[0].len(), 1500);
        let over = format!("select '{}' as v", "x".repeat(3000));
        c.send_raw(&q(&over)).await;
        let r = c.until_ready_or_eof().await;
        assert_eq!(r.code().as_deref(), Some("08P01"));
        assert!(r.error_message().contains("2048"), "{}", r.error_message());
        assert!(c.closed_within(Duration::from_secs(5)).await);
        // A start-up packet over the limit too.
        let srv = start_with(Limits::default(), |c| c.max_message_bytes = 64).await;
        let long = "y".repeat(200);
        let params = [("user", "u"), ("database", "d"), ("options", long.as_str())];
        let refused = Client::open(srv.addr, &params).await;
        assert_eq!(refused.err().unwrap().code().as_deref(), Some("08P01"));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_sixty_fifth_connection_is_refused() {
    limited(60, async {
        let srv = start().await;
        let mut held = vec![];
        for _ in 0..64 {
            held.push(Client::connect(srv.addr).await);
        }
        let refused = Client::open(srv.addr, &[("user", "u")])
            .await
            .err()
            .expect("refused");
        assert_eq!(refused.code().as_deref(), Some("53300"));
        // Sessions in use are not disturbed, and a freed slot is reused.
        assert_eq!(held[0].col("select 1").await, ["1"]);
        let (pid, key) = (held[1].pid, held[1].key.clone());
        assert!(
            cancel(srv.addr, pid, &key).await.is_empty(),
            "a cancel needs no slot"
        );
        held.pop();
        let end = Instant::now() + Duration::from_secs(10);
        loop {
            match Client::open(srv.addr, &[("user", "u")]).await {
                Ok(mut c) => {
                    assert_eq!(c.col("select 2").await, ["2"]);
                    break;
                }
                Err(r) => {
                    assert_eq!(r.code().as_deref(), Some("53300"));
                    assert!(Instant::now() < end, "the freed slot was never reused");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn bytes_that_are_not_this_protocol_close_the_connection() {
    limited(60, async {
        let srv = start().await;
        let http = b"GET / HTTP/1.1\r\nHost: x\r\nUser-Agent: curl\r\n\r\n".to_vec();
        let noise: Vec<u8> = (0..300u32).map(|i| (i * 37 + 11) as u8).collect();
        // A plausible length, then garbage where the protocol version belongs.
        let mut bad_version = 40i32.to_be_bytes().to_vec();
        bad_version.extend(vec![0xAB; 36]);
        for bytes in [http.clone(), noise, bad_version] {
            let mut s = TcpStream::connect(srv.addr).await.unwrap();
            s.write_all(&bytes).await.unwrap();
            let mut got = vec![];
            let end = tokio::time::timeout(Duration::from_secs(5), s.read_to_end(&mut got)).await;
            assert!(end.is_ok(), "the connection stayed open");
            // At most one error message, never a flood.
            assert!(got.is_empty() || got[0] == b'E', "{got:?}");
            assert!(got.len() < 1000);
        }
        // The same after a proper start-up.
        for bytes in [http, vec![0xFF, 0, 0, 0, 8, 1, 2, 3, 4]] {
            let mut c = Client::connect(srv.addr).await;
            c.send_raw(&bytes).await;
            let r = c.until_ready_or_eof().await;
            assert_eq!(r.code().as_deref(), Some("08P01"));
            assert!(c.closed_within(Duration::from_secs(5)).await);
        }
        assert_eq!(Client::connect(srv.addr).await.col("select 1").await, ["1"]);
    })
    .await;
}

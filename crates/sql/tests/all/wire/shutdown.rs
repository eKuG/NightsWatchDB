//! Stopping the server.

use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

use nwdb_sql::{Limits, Sql};
use tokio::net::TcpStream;

use super::client::*;
use super::fixtures::*;

#[test]
fn the_defaults_are_the_documented_ones() {
    let sql = Sql::new(
        crate::support::TestSource::product(vec![]),
        Limits::default(),
    );
    let c = nwdb_sql::wire::WireConfig::new(sql);
    assert_eq!(c.max_connections, 64);
    assert_eq!(c.max_message_bytes, 4 << 20);
    assert_eq!(c.max_statement_bytes, 256 << 10);
    assert_eq!(c.max_stored_bytes, 64 << 20);
    assert_eq!(c.startup_timeout, Duration::from_secs(10));
    assert_eq!(c.drain, Duration::from_secs(5));
}

#[tokio::test(flavor = "multi_thread")]
async fn stopping_cancels_a_running_statement_and_returns() {
    limited(60, async {
        let mut srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        c.send_raw(&q("select count(*) from slow")).await;
        let mut streaming = Client::connect(srv.addr).await;
        streaming.send_raw(&q("select n from slow")).await;
        streaming.read_until(b'D').await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        let took = srv.stop(Duration::from_secs(20)).await;
        // Well inside the drain bound of five seconds.
        assert!(took < Duration::from_secs(3), "{took:?}");
        for client in [&mut c, &mut streaming] {
            let r = client.until_ready_or_eof().await;
            assert_eq!(r.code().as_deref(), Some("57P01"), "{:?}", r.tags());
            assert!(client.closed_within(Duration::from_secs(3)).await);
        }
        eventually(Duration::from_secs(5), "the scans ended", || {
            srv.slow.ended.load(SeqCst)
        })
        .await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stopping_closes_idle_connections_and_takes_no_new_ones() {
    limited(60, async {
        let mut srv = start().await;
        let mut clients = vec![];
        for _ in 0..3 {
            clients.push(Client::connect(srv.addr).await);
        }
        let addr = srv.addr;
        let took = srv.stop(Duration::from_secs(20)).await;
        assert!(took < Duration::from_secs(3), "{took:?}");
        for c in &mut clients {
            let r = c.until_ready_or_eof().await;
            assert_eq!(r.code().as_deref(), Some("57P01"), "{:?}", r.tags());
            assert!(c.closed_within(Duration::from_secs(3)).await);
        }
        let again = TcpStream::connect(addr).await;
        assert!(again.is_err(), "the listener is still open");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_stuck_where_only_the_bound_can_end_it_is_dropped_at_the_drain_bound() {
    limited(90, async {
        let mut srv = start_with(Limits::default(), |c| c.drain = Duration::from_millis(700)).await;
        // A flood of Syncs, each answered with a ReadyForQuery that is never read: the server ends up
        // blocked writing one, outside any statement.
        let mut stuck = Client::connect(srv.addr).await;
        let _ = tokio::time::timeout(
            Duration::from_secs(15),
            stuck.send_repeated(&sync(), 6_000_000),
        )
        .await;
        let took = srv.stop(Duration::from_secs(20)).await;
        assert!(took < Duration::from_millis(1800), "{took:?}");
        assert!(stuck.closed_within(Duration::from_secs(10)).await);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_that_cannot_be_written_to_is_dropped_at_the_drain_bound() {
    limited(60, async {
        let mut srv = start_with(Limits::default(), |c| c.drain = Duration::from_millis(700)).await;
        // This client asks for a huge result and never reads: the server is blocked writing to it.
        let mut stuck = Client::connect(srv.addr).await;
        stuck.send_raw(&q("select n, s from fast")).await;
        assert_eq!(stuck.read().await.tag, b'T');
        tokio::time::sleep(Duration::from_millis(800)).await;
        let took = srv.stop(Duration::from_secs(20)).await;
        assert!(took < Duration::from_millis(1800), "{took:?}");
        eventually(Duration::from_secs(5), "the scan ended", || {
            srv.fast.ended.load(SeqCst)
        })
        .await;
        assert!(stuck.closed_within(Duration::from_secs(10)).await);
    })
    .await;
}

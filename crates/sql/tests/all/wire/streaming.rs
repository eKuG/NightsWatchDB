//! Results stream with backpressure, and a statement ends when its client does.

use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

use nwdb_sql::Limits;

use super::client::*;
use super::fixtures::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_result_far_larger_than_memory_streams_to_a_reading_client() {
    limited(180, async {
        // The statement may hold 4 MiB in its operators; the result is about 55 MB on the wire.
        let limits = Limits {
            memory_bytes: 4 << 20,
            ..Limits::default()
        };
        let srv = start_with(limits, |_| {}).await;
        let mut c = Client::connect(srv.addr).await;
        c.send_raw(&q("select n, s from big")).await;
        let (rows, tag, err) = drain(&mut c).await;
        assert_eq!(err, None);
        assert_eq!(rows, 200 * 8192);
        assert_eq!(tag, format!("SELECT {}", 200 * 8192));
        // And the same through a portal fetched in pieces, as psql does with FETCH_COUNT.
        let mut total = 0;
        c.send_all(&[
            parse("", "select n from big", &[]),
            bind("", "", &[], &[], &[]),
        ])
        .await;
        loop {
            c.send_all(&[execute("", 100_000), flush()]).await;
            let r = c.read_until(b's').await;
            total += r.rows().len();
            if total >= 300_000 {
                break;
            }
        }
        assert_eq!(total, 300_000);
        c.send_all(&[close(b'P', ""), sync()]).await;
        c.until_ready().await;
        assert_eq!(c.col("select 1").await, ["1"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_rows_arrive_before_the_scan_is_done() {
    limited(60, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        c.send_raw(&q("select n from trickle")).await;
        let first = c.read_until(b'D').await;
        assert_eq!(first.tags(), "TD");
        assert!(
            !srv.trickle.finished.load(SeqCst),
            "the whole result was produced before the first row was sent"
        );
        assert!(srv.trickle.produced.load(SeqCst) < 20);
        let (rows, _, err) = drain(&mut c).await;
        assert_eq!((rows + 1, err), (2000, None));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_that_stops_reading_does_not_make_the_server_buffer() {
    limited(60, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        c.send_raw(&q("select n, s from fast")).await;
        assert_eq!(c.read().await.tag, b'T');
        // The client reads no more. The producer may fill the buffers on the way and then must stop.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let a = srv.fast.produced.load(SeqCst);
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let b = srv.fast.produced.load(SeqCst);
        assert!(b <= a + 1, "the producer kept going: {a} then {b} batches");
        assert!(
            a < 600,
            "{a} batches (of 8192 rows) were produced for a client that read none"
        );
        // Closing the connection ends the scan.
        drop(c);
        eventually(Duration::from_secs(10), "the scan ended", || {
            srv.fast.ended.load(SeqCst)
        })
        .await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stalled_client_runs_into_the_deadline_and_frees_the_slot() {
    limited(60, async {
        let limits = Limits {
            deadline: Duration::from_millis(1500),
            max_statements: 1,
            ..Limits::default()
        };
        let srv = start_with(limits, |_| {}).await;
        let mut stalled = Client::connect(srv.addr).await;
        stalled.send_raw(&q("select n, s from fast")).await;
        assert_eq!(stalled.read().await.tag, b'T');
        tokio::time::sleep(Duration::from_millis(3500)).await;
        // The only slot is free again.
        let mut other = Client::connect(srv.addr).await;
        let r = other.simple("select 1").await;
        assert!(r.errors().is_empty(), "{:?}", r.errors());
        assert!(srv.fast.ended.load(SeqCst), "the scan was not stopped");
        // The stalled client finds its connection closed, or told about the timeout.
        while let Some(m) = stalled.try_read().await {
            if m.tag == b'E' {
                let (_, code, msg) = problem_of(&m.body);
                assert_eq!(code, "57014");
                assert_eq!(msg, "canceling statement due to statement timeout");
            }
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_disconnect_in_the_middle_of_a_result_stops_the_statement() {
    limited(60, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        c.send_raw(&q("select n from slow")).await;
        for _ in 0..3 {
            c.read().await;
        }
        assert!(!srv.slow.stopped.load(SeqCst));
        drop(c);
        eventually(Duration::from_secs(5), "the table was told to stop", || {
            srv.slow.stopped.load(SeqCst)
        })
        .await;
        eventually(Duration::from_secs(5), "the scan ended", || {
            srv.slow.ended.load(SeqCst)
        })
        .await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_disconnect_before_any_row_stops_the_statement() {
    limited(60, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        // No row is ever produced: the server has nothing to write that would fail.
        c.send_raw(&q("select count(*) from slow")).await;
        eventually(Duration::from_secs(5), "the scan started", || {
            srv.slow.produced.load(SeqCst) > 0
        })
        .await;
        drop(c);
        eventually(Duration::from_secs(5), "the table was told to stop", || {
            srv.slow.stopped.load(SeqCst)
        })
        .await;
    })
    .await;
}

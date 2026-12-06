//! CancelRequest: every phase of a statement, wrong keys, the secret.

use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

use nwdb_sql::Limits;

use super::client::*;
use super::fixtures::*;

const USER_REQUEST: &str = "canceling statement due to user request";

#[tokio::test(flavor = "multi_thread")]
async fn cancel_while_rows_stream_in_either_protocol() {
    limited(60, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        for extended in [false, true] {
            if extended {
                c.send_all(&[
                    parse("", "select n from slow", &[]),
                    bind("", "", &[], &[], &[]),
                    execute("", 0),
                    sync(),
                ])
                .await;
                // 2, then RowDescription is not sent without a Describe: wait for rows.
                c.read_until(b'D').await;
            } else {
                c.send_raw(&q("select n from slow")).await;
                c.read_until(b'D').await;
            }
            let t = Instant::now();
            assert!(cancel(srv.addr, c.pid, &c.key).await.is_empty());
            let r = c.until_ready().await;
            assert_eq!(r.code().as_deref(), Some("57014"));
            assert_eq!(r.error_message(), USER_REQUEST);
            assert!(t.elapsed() < Duration::from_secs(3), "{:?}", t.elapsed());
            // The connection is usable.
            assert_eq!(c.col("select 11").await, ["11"]);
        }
        eventually(Duration::from_secs(5), "the scan ended", || {
            srv.slow.ended.load(SeqCst)
        })
        .await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_while_waiting_for_a_slot() {
    limited(60, async {
        let limits = Limits {
            max_statements: 1,
            deadline: Duration::from_secs(30),
            ..Limits::default()
        };
        let srv = start_with(limits, |_| {}).await;
        let mut holder = Client::connect(srv.addr).await;
        holder.send_raw(&q("select count(*) from slow")).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        let mut waiting = Client::connect(srv.addr).await;
        waiting.send_raw(&q("select 1")).await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        let t = Instant::now();
        cancel(srv.addr, waiting.pid, &waiting.key).await;
        let r = waiting.until_ready().await;
        // Not the slot timeout (a second after the statement started waiting).
        assert_eq!(r.code().as_deref(), Some("57014"), "{:?}", r.errors());
        assert_eq!(r.error_message(), USER_REQUEST);
        assert!(
            t.elapsed() < Duration::from_millis(600),
            "{:?}",
            t.elapsed()
        );
        // The holder was not the target and still runs.
        assert!(!srv.slow.stopped.load(SeqCst));
        cancel(srv.addr, holder.pid, &holder.key).await;
        assert_eq!(holder.until_ready().await.code().as_deref(), Some("57014"));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_while_planning() {
    limited(60, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        // Taking the snapshot for the statement is slow: the statement is still being planned when the
        // cancel arrives.
        srv.gate.delay_ms.store(600, SeqCst);
        let t = Instant::now();
        c.send_raw(&q("select * from traces")).await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        cancel(srv.addr, c.pid, &c.key).await;
        let r = c.until_ready().await;
        assert_eq!(r.code().as_deref(), Some("57014"), "{:?}", r.tags());
        assert_eq!(r.error_message(), USER_REQUEST);
        // It stopped between planning and running: nothing was read, and the second snapshot was
        // never waited for.
        assert!(
            t.elapsed() < Duration::from_millis(1100),
            "{:?}",
            t.elapsed()
        );
        assert_eq!(srv.source.requests.count(), 0);
        srv.gate.delay_ms.store(0, SeqCst);
        assert_eq!(c.col("select 1").await, ["1"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_key_or_pid_does_nothing() {
    limited(60, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        c.send_raw(&q("select n from slow")).await;
        c.read_until(b'D').await;
        let mut bad_key = c.key.clone();
        bad_key[3] ^= 1;
        let mut bad_key_first = c.key.clone();
        bad_key_first[0] ^= 0x80;
        assert!(cancel(srv.addr, c.pid, &bad_key).await.is_empty());
        assert!(cancel(srv.addr, c.pid, &bad_key_first).await.is_empty());
        assert!(cancel(srv.addr, c.pid ^ 0x55, &c.key).await.is_empty());
        assert!(cancel(srv.addr, 0, &[0, 0, 0, 0]).await.is_empty());
        assert!(cancel(srv.addr, c.pid, &c.key[..3]).await.is_empty());
        // Half a second later it is still streaming.
        tokio::time::sleep(Duration::from_millis(500)).await;
        // Not one of them stopped the statement: its scan is still open.
        assert!(!srv.slow.ended.load(SeqCst));
        for _ in 0..5 {
            assert_eq!(c.read().await.tag, b'D');
        }
        // The right key works.
        cancel(srv.addr, c.pid, &c.key).await;
        assert_eq!(c.until_ready().await.code().as_deref(), Some("57014"));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_that_arrives_when_idle_does_not_hurt_the_next_statement() {
    limited(60, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        assert_eq!(c.col("select 1").await, ["1"]);
        cancel(srv.addr, c.pid, &c.key).await;
        assert_eq!(c.col("select 2").await, ["2"]);
        let r = c.ext("select count(*) from gen", &[]).await;
        assert!(r.errors().is_empty(), "{:?}", r.errors());
        // A cancel for one connection leaves another alone.
        let mut other = Client::connect(srv.addr).await;
        other.send_raw(&q("select n from slow")).await;
        other.read_until(b'D').await;
        cancel(srv.addr, c.pid, &c.key).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(other.read().await.tag, b'D');
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn process_ids_and_keys_cannot_be_guessed_from_each_other() {
    limited(60, async {
        let srv = start().await;
        let mut clients = vec![];
        for _ in 0..24 {
            clients.push(Client::connect(srv.addr).await);
        }
        let mut pids: Vec<i32> = clients.iter().map(|c| c.pid).collect();
        let keys: Vec<Vec<u8>> = clients.iter().map(|c| c.key.clone()).collect();
        pids.sort();
        let consecutive = pids.windows(2).filter(|w| w[1] - w[0] == 1).count();
        assert!(consecutive < 3, "process ids run in sequence: {pids:?}");
        assert!(
            pids.windows(2).all(|w| w[0] != w[1]),
            "duplicate process id"
        );
        assert!(
            pids[23] - pids[0] > 1_000_000,
            "process ids are close together: {pids:?}"
        );
        assert!(pids.iter().all(|p| *p > 0));
        let mut distinct = keys.clone();
        distinct.sort();
        distinct.dedup();
        assert_eq!(distinct.len(), 24, "two sessions share a key");
        assert!(clients.iter().all(|c| c.key.len() == 4));
        // Nobody's key is derived from the process id or from the previous key.
        for c in &clients {
            assert_ne!(c.key, c.pid.to_be_bytes());
        }
    })
    .await;
}

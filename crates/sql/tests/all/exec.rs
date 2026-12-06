//! The execution adapter: bounded channel, one partition per scan, producers stop with the reader.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use futures::StreamExt;
use nwdb_sql::{Cancel, Limits, Table};

use crate::support::*;

fn gen_engine(gen_table: &Arc<GenTable>) -> (nwdb_sql::Sql, Arc<TestSource>) {
    let source = TestSource::new(
        vec![gen_table.clone() as Arc<dyn Table>],
        Default::default(),
    );
    (engine(source.clone(), Limits::default()), source)
}

async fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
    let t = Instant::now();
    while !cond() {
        assert!(
            t.elapsed() < Duration::from_secs(10),
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn producer_stops_promptly_after_the_stream_is_dropped() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        let gen_table = Arc::new(GenTable::new(
            "gen",
            1_000_000,
            100,
            Duration::from_millis(5),
        ));
        let (sql, _) = gen_engine(&gen_table);
        let prepared = sql.prepare("SELECT n FROM gen", &[]).await.unwrap();
        let mut stream = prepared.execute(&[], Cancel::new()).await.unwrap();
        stream.next().await.unwrap().unwrap();
        drop(stream);
        wait_until("the scan to end", || {
            gen_table.stats.ended.load(Ordering::SeqCst)
        })
        .await;
        let produced = gen_table.stats.produced.load(Ordering::SeqCst);
        // Nothing is produced after the drop, however long we wait.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(gen_table.stats.produced.load(Ordering::SeqCst), produced);
        assert!(!gen_table.stats.finished.load(Ordering::SeqCst));
        assert!(
            produced < 50,
            "produced {produced} batches for one that was read"
        );
    })
    .await
    .expect("test hung");
}

#[tokio::test(flavor = "multi_thread")]
async fn memory_in_flight_is_bounded_by_the_channel() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        // A producer with no delay and a reader that stops reading.
        let gen_table = Arc::new(GenTable::new("gen", 100_000, 100, Duration::ZERO));
        let (sql, _) = gen_engine(&gen_table);
        let prepared = sql.prepare("SELECT n FROM gen", &[]).await.unwrap();
        let mut stream = prepared.execute(&[], Cancel::new()).await.unwrap();
        stream.next().await.unwrap().unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        let produced = gen_table.stats.produced.load(Ordering::SeqCst);
        // One read, the channel (2), the batch the producer holds, and a few the operators hold.
        assert!(
            produced <= 12,
            "produced {produced} batches with nobody reading"
        );
        drop(stream);
    })
    .await
    .expect("test hung");
}

#[tokio::test(flavor = "multi_thread")]
async fn one_scan_with_one_partition_per_table_use() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        let gen_table = Arc::new(GenTable::new("gen", 10, 100, Duration::ZERO));
        let (sql, _) = gen_engine(&gen_table);
        assert_eq!(
            rows(&sql, "SELECT count(*), sum(n), max(n) FROM gen").await,
            vec![vec![
                Some("1000".into()),
                Some("499500".into()),
                Some("999".into())
            ]]
        );
        assert_eq!(gen_table.stats.produced.load(Ordering::SeqCst), 10);
        let plan = rows(&sql, "EXPLAIN SELECT n FROM gen WHERE n > 5").await;
        let text: String = plan
            .iter()
            .filter_map(|r| r[1].clone())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(text.contains("ScanExec"), "{text}");
        assert!(!text.contains("RepartitionExec"), "{text}");
    })
    .await
    .expect("test hung");
}

#[tokio::test(flavor = "multi_thread")]
async fn rows_stream_while_the_scan_is_still_running() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        let gen_table = Arc::new(GenTable::new("gen", 40, 100, Duration::from_millis(25)));
        let (sql, _) = gen_engine(&gen_table);
        let prepared = sql.prepare("SELECT n FROM gen", &[]).await.unwrap();
        let mut stream = prepared.execute(&[], Cancel::new()).await.unwrap();
        let first = stream.next().await.unwrap().unwrap();
        assert_eq!(first.num_rows(), 100);
        assert!(
            !gen_table.stats.finished.load(Ordering::SeqCst),
            "the first batch must arrive before the scan has ended"
        );
        let mut rest = 0;
        while let Some(b) = stream.next().await {
            rest += b.unwrap().num_rows();
        }
        assert_eq!(rest, 3900);
    })
    .await
    .expect("test hung");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_table_gets_the_scan_state_limit() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        let gen_table = Arc::new(GenTable::new("gen", 1, 10, Duration::ZERO));
        let source = TestSource::new(
            vec![gen_table.clone() as Arc<dyn Table>],
            Default::default(),
        );
        let limits = Limits {
            scan_state_bytes: 12345,
            ..Limits::default()
        };
        run(&engine(source, limits), "SELECT n FROM gen")
            .await
            .unwrap();
        assert_eq!(gen_table.stats.state_bytes.load(Ordering::SeqCst), 12345);
    })
    .await
    .expect("test hung");
}

async fn probe_ends_after_drop(mode: Probe) {
    let ended = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let table = Arc::new(ProbeTable {
        name: "probe",
        mode,
        ended: ended.clone(),
    });
    let source = TestSource::new(vec![table as Arc<dyn Table>], Default::default());
    let sql = engine(source, Limits::default());
    let prepared = sql.prepare("SELECT n FROM probe", &[]).await.unwrap();
    let stream = prepared.execute(&[], Cancel::new()).await.unwrap();
    // Let the scan reach its waiting or producing phase, then drop the reader.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let dropped = Instant::now();
    drop(stream);
    while !ended.load(Ordering::SeqCst) {
        assert!(
            dropped.elapsed() < Duration::from_secs(2),
            "the scan was not stopped after the stream was dropped"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_in_the_middle_of_a_read_hears_the_stop_flag() {
    tokio::time::timeout(
        Duration::from_secs(20),
        probe_ends_after_drop(Probe::WaitsForStop),
    )
    .await
    .expect("test hung");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_that_ignores_the_stop_flag_is_cut_off_at_its_next_batch() {
    tokio::time::timeout(
        Duration::from_secs(20),
        probe_ends_after_drop(Probe::IgnoresStop),
    )
    .await
    .expect("test hung");
}

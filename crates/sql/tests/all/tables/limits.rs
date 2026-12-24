//! Stopping a scan, the limits handed to it, and reading only the start of a large table.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use futures::StreamExt;
use nwdb_sql::{Cancel, EngineSource, ErrorClass, Limits, ScanRequest, Source, Table};

use super::world::*;
use super::{error_of, query, run, scalar, wait_for};

/// A database of `parts * rows` spans in `parts` parts, each trace of four spans in one part.
fn big(w: &World, parts: u64, rows: u64) {
    let e = w.engine.clone();
    for part in 0..parts {
        for chunk in 0..(rows / 4_000) {
            let spans: Vec<Sp> = (0..4_000u64)
                .map(|i| {
                    let n = part * rows + chunk * 4_000 + i;
                    Sp::new(
                        u128::from(n / 4) + 1,
                        n % 4 + 1,
                        10_000 * part as i64 + (n % 997) as i64,
                    )
                })
                .collect();
            ingest_spans(&e, &spans);
        }
        w.flush();
    }
}

#[test]
fn dropping_the_row_stream_stops_the_engine_scan() {
    let w = World::open();
    big(&w, 4, 32_000);
    let total = 128_000u64;
    run(30, async {
        let prepared = w.sql.prepare("SELECT * FROM spans", &[]).await.unwrap();
        let mut stream = prepared.execute(&[], Cancel::new()).await.unwrap();
        let first = stream.next().await.unwrap().unwrap();
        assert!(first.num_rows() > 0);
        assert!(w.stats.counts().running >= 1);
        drop(stream);
        wait_for("the engine scan to end", || w.stats.counts().running == 0).await;
        let rows = w.stats.counts().rows;
        assert!(rows < total / 2, "{rows} of {total} rows were read");
        // Nothing more is read after the stop.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(w.stats.counts().rows, rows);
    });
}

#[test]
fn a_cancelled_statement_ends_every_scan_of_a_join() {
    let w = World::open();
    big(&w, 2, 32_000);
    run(30, async {
        let prepared = w
            .sql
            .prepare(
                "SELECT count(*) FROM spans a JOIN spans b ON a.name = b.name",
                &[],
            )
            .await
            .unwrap();
        let cancel = Cancel::new();
        let mut stream = prepared.execute(&[], cancel.clone()).await.unwrap();
        let waiter = tokio::spawn(async move { stream.next().await });
        wait_for("both scans to start", || w.stats.counts().scans >= 2).await;
        cancel.cancel();
        let end = waiter.await.unwrap().unwrap();
        assert_eq!(end.unwrap_err().class(), ErrorClass::Cancelled);
        wait_for("the scans to end", || w.stats.counts().running == 0).await;
    });
}

fn tables(w: &World) -> (EngineSource, Vec<Arc<dyn Table>>) {
    let source = EngineSource::new(w.engine.clone());
    let t = source.statement().unwrap();
    (source, t)
}

fn table(tables: &[Arc<dyn Table>], name: &str) -> Arc<dyn Table> {
    tables.iter().find(|t| t.name() == name).unwrap().clone()
}

fn request(columns: Vec<usize>, stop: bool, state_bytes: usize) -> ScanRequest {
    ScanRequest {
        columns,
        time: None,
        equals: vec![],
        stop: Arc::new(AtomicBool::new(stop)),
        state_bytes,
    }
}

#[test]
fn a_stopped_scan_is_a_cancellation_and_state_over_the_limit_a_resource_limit() {
    let mut w = World::open();
    super::data::rich(&mut w);
    super::profiles::ingest_samples(&w);
    let (source, all) = tables(&w);
    for name in [
        "spans",
        "traces",
        "logs",
        "metric_series",
        "metric_points",
        "annotations",
        "profile_samples",
    ] {
        let t = table(&all, name);
        // The first column of the profile samples holds no state; their stacks do.
        let column = match name {
            "profile_samples" => t.schema().index_of("stack_id").unwrap(),
            _ => 0,
        };
        // Stopped before the first batch: the engine's one `Unavailable` is a cancellation.
        let started = t.scan(request(vec![column], true, 1 << 26));
        let err = match started {
            Err(e) => e,
            Ok(mut rows) => rows.next().expect("an item").expect_err("stopped"),
        };
        assert_eq!(err.class(), ErrorClass::Cancelled, "{name}: {err}");
        // A state limit of one byte.
        let started = t.scan(request(vec![column], false, 1));
        let err = match started {
            Err(e) => e,
            Ok(mut rows) => rows.find_map(Result::err).expect("an error"),
        };
        assert_eq!(err.class(), ErrorClass::ResourceLimit, "{name}: {err}");
        assert!(err.message().contains("state"), "{name}: {err}");
    }
    assert!(source.stats().counts().stopped >= 1);
    // The iterators are gone: no scan is counted as running.
    assert_eq!(source.stats().counts().running, 0);
}

#[test]
fn a_small_scan_state_limit_is_a_resource_limit_error_through_sql() {
    let mut w = World::open_with(Limits {
        scan_state_bytes: 1,
        ..Limits::default()
    });
    super::data::rich(&mut w);
    super::profiles::ingest_samples(&w);
    for text in [
        "SELECT * FROM spans",
        "SELECT * FROM traces",
        "SELECT * FROM logs",
        "SELECT * FROM metric_series",
        "SELECT * FROM metric_points",
        "SELECT * FROM annotations",
        "SELECT * FROM profile_samples",
        "SELECT * FROM spans WHERE trace_id = 'a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1'",
    ] {
        let err = error_of(&w, text);
        assert_eq!(err.class(), ErrorClass::ResourceLimit, "{text}: {err}");
    }
}

#[test]
fn limit_reads_only_the_start_of_a_large_table() {
    let w = World::open();
    big(&w, 4, 32_000);
    let total = 128_000u64;
    let before = w.stats.counts().rows;
    let rows = query(&w, "SELECT * FROM spans LIMIT 10");
    assert_eq!(rows.len(), 10);
    let read = w.stats.counts().rows - before;
    assert!(
        read < total / 8,
        "{read} of {total} rows were read for LIMIT 10"
    );
    let before = w.stats.counts().rows;
    assert_eq!(
        scalar(&w, "SELECT count(*) FROM spans").as_deref(),
        Some("128000")
    );
    assert!(w.stats.counts().rows - before >= total);
}

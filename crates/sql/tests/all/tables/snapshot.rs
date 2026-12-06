//! One snapshot per statement: every table of a statement sees the same state, whatever is ingested and
//! flushed meanwhile.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use super::world::*;
use super::{run, scalar_text};

/// Ingests one trace of three spans, a log record and a point at a time, and flushes now and then, until
/// told to stop.
fn load(w: &World, stop: Arc<AtomicBool>, traces: Arc<AtomicU64>) -> std::thread::JoinHandle<()> {
    let e = w.engine.clone();
    std::thread::spawn(move || {
        let mut n = 0u64;
        while !stop.load(Ordering::SeqCst) {
            n += 1;
            let trace = u128::from(n) + 1_000;
            let spans: Vec<Sp> = (1..=3u64)
                .map(|s| Sp::new(trace, s, 10_000 + n as i64 * 10 + s as i64))
                .collect();
            ingest_spans(&e, &spans);
            ingest_logs(&e, &[Lg::new(n as i64)]);
            ingest_points(&e, &[Pt::gauge("g", 1, n as i64, n as i64)]);
            traces.store(n, Ordering::SeqCst);
            if n.is_multiple_of(7) {
                e.flush().unwrap();
            }
        }
    })
}

#[test]
fn the_tables_of_a_statement_see_one_state_while_another_thread_ingests_and_flushes() {
    let w = World::open();
    let stop = Arc::new(AtomicBool::new(false));
    let traces = Arc::new(AtomicU64::new(0));
    let loader = load(&w, stop.clone(), traces.clone());
    let checks = [
        // Two reads of one table.
        "SELECT (SELECT count(*) FROM spans) - (SELECT count(*) FROM spans)",
        // Two tables: every trace has three spans and no copies.
        "SELECT (SELECT sum(span_count) FROM traces) - (SELECT count(*) FROM spans)",
        "SELECT (SELECT count(*) FROM spans) - 3 * (SELECT count(*) FROM traces)",
        // A table and a self-join of it.
        "SELECT (SELECT count(*) FROM logs) - (SELECT count(*) FROM logs a JOIN logs b ON a.time_ns = b.time_ns)",
        "SELECT (SELECT count(*) FROM metric_points) - (SELECT count(*) FROM metric_points a JOIN metric_points b USING (time_ns))",
        // Every span is in a trace of the same statement.
        "SELECT count(*) FROM spans s LEFT JOIN traces t ON s.trace_id = t.trace_id WHERE t.trace_id IS NULL",
    ];
    let seen = run(60, async {
        let started = Instant::now();
        let mut rounds = 0;
        while rounds < 25 || started.elapsed() < Duration::from_millis(1500) {
            for text in checks {
                let got = scalar_text(&w, text).await;
                assert_eq!(got, "0", "{text}");
            }
            rounds += 1;
            assert!(started.elapsed() < Duration::from_secs(45), "too slow");
        }
        traces.load(Ordering::SeqCst)
    });
    stop.store(true, Ordering::SeqCst);
    loader.join().unwrap();
    // The data did change while the statements ran.
    assert!(seen > 20, "only {seen} traces were ingested");
}

/// Rows a scan of every column of `table` returns.
fn rows_of(tables: &[Arc<dyn nwdb_sql::Table>], table: &str) -> usize {
    let t = tables.iter().find(|t| t.name() == table).unwrap();
    let columns: Vec<usize> = (0..t.schema().fields().len()).collect();
    t.scan(nwdb_sql::ScanRequest {
        columns,
        time: None,
        equals: vec![],
        stop: Arc::new(AtomicBool::new(false)),
        state_bytes: 1 << 26,
    })
    .unwrap()
    .map(|b| b.unwrap().num_rows())
    .sum()
}

#[test]
fn the_tables_of_a_statement_keep_the_state_of_the_statement_when_they_are_scanned_later() {
    use nwdb_sql::{EngineSource, Source};

    let w = World::open();
    ingest_spans(&w.engine, &[Sp::new(1, 1, 100), Sp::new(1, 2, 110)]);
    ingest_logs(&w.engine, &[Lg::new(5)]);
    let source = EngineSource::new(w.engine.clone());
    let before = source.statement().unwrap();
    // Data arrives after the statement began: the scans of that statement must not see it.
    ingest_spans(&w.engine, &[Sp::new(2, 1, 200)]);
    ingest_logs(&w.engine, &[Lg::new(6)]);
    assert_eq!(rows_of(&before, "spans"), 2);
    assert_eq!(rows_of(&before, "traces"), 1);
    assert_eq!(rows_of(&before, "logs"), 1);
    let after = source.statement().unwrap();
    assert_eq!(rows_of(&after, "spans"), 3);
    assert_eq!(rows_of(&after, "traces"), 2);
    assert_eq!(rows_of(&after, "logs"), 2);
}

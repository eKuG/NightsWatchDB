//! Only the columns a statement needs are read from the engine, and in the order it asks.

use super::data;
use super::world::*;
use super::{query, run_sql, scalar};

/// Spans and logs with large text in parts, so that their text is stored as pieces.
fn world() -> World {
    let w = World::open();
    let e = w.engine.clone();
    for round in 0..3i64 {
        let spans: Vec<Sp> = (1..=20u64)
            .map(|i| data::span(data::T1 + round as u8, i, 10_000 * (round + 1) + i as i64))
            .collect();
        ingest_spans(&e, &spans);
        let logs: Vec<Lg> = (0..20)
            .map(|i| {
                let mut l = data::log(10_000 * (round + 1) + i);
                l.body = Some(super::values::string(&format!(
                    "body {round} {i} {}",
                    "y".repeat(150)
                )));
                l
            })
            .collect();
        ingest_logs(&e, &logs);
        w.flush();
    }
    w
}

/// Piece blocks loaded by the readers of the parts while `f` ran.
fn pieces(w: &World, f: impl FnOnce()) -> u64 {
    let before = w.engine.snapshot().payload_blocks_loaded();
    f();
    w.engine.snapshot().payload_blocks_loaded() - before
}

#[test]
fn text_pieces_are_read_only_for_the_columns_made_of_them() {
    let cheap = [
        "SELECT count(*) FROM spans",
        "SELECT name FROM spans",
        "SELECT name, start_time, end_time, trace_id, resource, scope FROM spans",
        "SELECT count(*) FROM logs",
        "SELECT time, severity_text, resource, trace_id FROM logs",
    ];
    for text in cheap {
        let w = world();
        assert_eq!(
            pieces(&w, || {
                query(&w, text);
            }),
            0,
            "{text}"
        );
    }
    for text in [
        "SELECT attrs FROM spans",
        "SELECT events FROM spans",
        "SELECT links FROM spans",
        "SELECT name, attrs FROM spans",
        "SELECT body FROM logs",
        "SELECT attrs FROM logs",
        "SELECT count(*) FROM spans WHERE attr(attrs, 'ok') = 'true'",
    ] {
        // A reader keeps the blocks it has read: each statement gets a database of its own.
        let w = world();
        assert!(
            pieces(&w, || {
                query(&w, text);
            }) > 0,
            "{text}"
        );
    }
}

#[test]
fn the_engine_is_asked_for_the_needed_columns_once_each_in_the_requested_order() {
    let w = world();
    let asked = |text: &str, table: &str| {
        query(&w, text);
        w.stats.requested(table).expect("a scan happened")
    };
    assert_eq!(
        asked("SELECT count(*) FROM spans", "spans"),
        Vec::<String>::new()
    );
    assert_eq!(
        asked("SELECT count(*) FROM logs", "logs"),
        Vec::<String>::new()
    );
    // The engine is asked in the order of the table, whatever the order of the select list.
    assert_eq!(
        asked("SELECT name, trace_id, start_ns FROM spans", "spans"),
        ["trace_id", "start_ns", "name"]
    );
    // A timestamp twin needs its nanosecond column, which is asked for once.
    assert_eq!(
        asked("SELECT start_time, start_ns FROM spans", "spans"),
        ["start_ns"]
    );
    assert_eq!(asked("SELECT end_time FROM spans", "spans"), ["end_ns"]);
    assert_eq!(asked("SELECT time FROM logs", "logs"), ["time_ns"]);
    assert_eq!(
        asked("SELECT observed_time FROM logs", "logs"),
        ["observed_time_unix_nano"]
    );
    // A hex id needs its binary column.
    assert_eq!(
        asked("SELECT span_id, parent_span_id FROM spans", "spans"),
        ["span_id", "parent_span_id"]
    );
    assert_eq!(
        asked("SELECT series_id FROM metric_points", "metric_points"),
        ["series_id"]
    );
    assert_eq!(
        asked("SELECT span_count FROM traces", "traces"),
        ["span_count"]
    );
    assert_eq!(
        asked("SELECT comment FROM annotations", "annotations"),
        ["comment"]
    );
}

#[test]
fn the_requested_column_order_is_the_order_of_the_result() {
    let w = world();
    let batches = run_sql(
        &w,
        "SELECT name, trace_id, start_time, attrs FROM spans LIMIT 3",
    )
    .unwrap();
    let schema = batches[0].schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["name", "trace_id", "start_time", "attrs"]);
    let rows = query(
        &w,
        "SELECT start_ns, name FROM spans WHERE span_id = '0000000000000005' ORDER BY start_ns",
    );
    assert_eq!(rows.len(), 3);
    assert!(rows[0][0].as_deref() < rows[1][0].as_deref());
    assert_eq!(rows[0][1].as_deref(), Some("op-5"));
    assert_eq!(
        scalar(&w, "SELECT count(*) FROM spans").as_deref(),
        Some("60")
    );
}

#[test]
fn a_scan_returns_the_columns_in_the_order_it_was_asked() {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    use nwdb_sql::{EngineSource, ScanRequest, Source};

    let w = world();
    let source = EngineSource::new(w.engine.clone());
    let tables = source.statement().unwrap();
    let spans = tables.iter().find(|t| t.name() == "spans").unwrap();
    let schema = spans.schema();
    let at = |n: &str| schema.index_of(n).unwrap();
    // Names, a twin before its integer, an id and a JSON column.
    let columns = vec![
        at("name"),
        at("start_time"),
        at("start_ns"),
        at("trace_id"),
        at("attrs"),
    ];
    let rows = spans
        .scan(ScanRequest {
            columns: columns.clone(),
            time: None,
            equals: vec![],
            stop: Arc::new(AtomicBool::new(false)),
            state_bytes: 1 << 26,
        })
        .unwrap();
    let mut n = 0;
    for batch in rows {
        let batch = batch.unwrap();
        let schema = batch.schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            names,
            ["name", "start_time", "start_ns", "trace_id", "attrs"]
        );
        n += batch.num_rows();
    }
    assert_eq!(n, 60);
    assert_eq!(
        source.stats().requested("spans").unwrap(),
        ["name", "start_ns", "trace_id", "attrs"]
    );
}

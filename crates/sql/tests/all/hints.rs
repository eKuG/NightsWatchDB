//! What a scan is told about the filters of a statement, seen through the requests a table receives.

use nwdb_sql::{ErrorClass, ScanRequest, SqlError};

use crate::support::*;

/// Run `SELECT * FROM <table> WHERE <filter>` and return the request the table received.
async fn request(table: &str, filter: &str) -> ScanRequest {
    let (sql, source) = product_engine();
    let before = source.requests.count();
    run(&sql, &format!("SELECT * FROM {table} WHERE {filter}"))
        .await
        .unwrap_or_else(|e| panic!("{filter}: {e}"));
    assert_eq!(
        source.requests.count(),
        before + 1,
        "exactly one scan for: {filter}"
    );
    source.requests.last()
}

async fn time_of(filter: &str) -> Option<(i64, i64)> {
    request("logs", filter).await.time
}

#[tokio::test]
async fn inclusive_bounds_give_exact_ranges() {
    for (filter, want) in [
        ("time_ns >= 100", (100, i64::MAX)),
        ("time_ns <= 200", (i64::MIN, 200)),
        ("time_ns = 150", (150, 150)),
        ("time_ns BETWEEN 100 AND 200", (100, 200)),
        ("100 <= time_ns", (100, i64::MAX)),
        ("200 >= time_ns", (i64::MIN, 200)),
        ("time_ns >= 100 AND time_ns <= 200", (100, 200)),
        // Two constraints on the same instant intersect.
        ("time_ns >= 100 AND time_ns >= 150", (150, i64::MAX)),
        (
            "time_ns >= 100 AND time_ns <= 900 AND time_ns <= 500",
            (100, 500),
        ),
    ] {
        assert_eq!(time_of(filter).await, Some(want), "{filter}");
    }
}

/// A hint may be wider than the filter, never narrower: every value the filter accepts is inside.
#[tokio::test]
async fn strict_bounds_are_widened_and_never_narrowed() {
    for bound in [0i64, 1, 100, BASE] {
        for op in ["<", "<=", ">", ">=", "="] {
            let (lo, hi) = time_of(&format!("time_ns {op} {bound}"))
                .await
                .unwrap_or_else(|| panic!("no hint for {op} {bound}"));
            for v in bound - 3..=bound + 3 {
                let accepted = match op {
                    "<" => v < bound,
                    "<=" => v <= bound,
                    ">" => v > bound,
                    ">=" => v >= bound,
                    _ => v == bound,
                };
                assert!(
                    !accepted || (lo <= v && v <= hi),
                    "time_ns {op} {bound}: {v} is accepted but outside {lo}..={hi}"
                );
            }
        }
        let (lo, hi) = time_of(&format!("time_ns BETWEEN {bound} AND {}", bound + 5))
            .await
            .unwrap();
        assert!(lo <= bound && bound + 5 <= hi, "BETWEEN at {bound}");
    }
}

/// The optimizer may rewrite `NOT (a < 5)` to `a >= 5` before the scan sees it; whatever it hands over, the
/// hint must still hold every row the original filter accepts.
#[tokio::test]
async fn a_negated_comparison_never_narrows() {
    let (lo, hi) = time_of("NOT (time_ns < 5)")
        .await
        .unwrap_or((i64::MIN, i64::MAX));
    assert!(lo <= 5 && 5 <= hi && hi >= 1_000_000);
    let (lo, hi) = time_of("NOT (time_ns > 5)")
        .await
        .unwrap_or((i64::MIN, i64::MAX));
    assert!(lo <= 5 && 5 <= hi && lo <= -1_000_000);
}

#[tokio::test]
async fn timestamp_column_with_text_and_timestamp_constants() {
    let secs = |n: i64| BASE + n * 1_000_000_000;
    // The form Grafana sends.
    assert_eq!(
        time_of("time BETWEEN '2023-11-14T22:13:20Z' AND '2023-11-14T22:13:25Z'").await,
        Some((secs(0), secs(5)))
    );
    assert_eq!(
        time_of("time >= '2023-11-14T22:13:21.123456789Z'").await,
        Some((secs(1) + 123_456_789, i64::MAX))
    );
    assert_eq!(
        time_of("time <= TIMESTAMP '2023-11-14 22:13:22'").await,
        Some((i64::MIN, secs(2)))
    );
    // Integer and timestamp column of the same row give one range.
    let (lo, hi) = time_of("time >= '2023-11-14T22:13:21Z' AND time_ns < 1700000009000000000")
        .await
        .unwrap();
    assert_eq!(lo, secs(1));
    assert!((1_700_000_008_999_999_999..=1_700_000_009_000_000_000).contains(&hi));
}

#[tokio::test]
async fn spans_use_their_start_columns() {
    let r = request(
        "spans",
        "start_time BETWEEN '2023-11-14T22:13:20Z' AND '2023-11-14T22:13:21Z'",
    )
    .await;
    assert_eq!(r.time, Some((BASE, BASE + 1_000_000_000)));
    // end_ns is not a declared time column of spans.
    assert_eq!(request("spans", "end_ns > 5").await.time, None);
}

#[tokio::test]
async fn filters_that_are_not_understood_give_no_time_hint() {
    for filter in [
        "time_ns < 5 OR time_ns > 10",
        "NOT (time_ns IN (5, 6))",
        "NOT (time_ns >= 5 AND time_ns <= 9)",
        "time_ns < observed_time_ns",
        "observed_time_ns < 5",
        "time_ns <> 5",
        "time_ns IN (1, 2)",
        "abs(time_ns) < 5",
        "CAST(time_ns AS DOUBLE) < 5",
        "time_ns NOT BETWEEN 1 AND 2",
        "severity_number > 3",
        "time_ns < 5 OR service_name = 'x'",
    ] {
        assert_eq!(time_of(filter).await, None, "{filter}");
    }
}

#[tokio::test]
async fn key_equality_with_a_text_constant() {
    let r = request("logs", "trace_id = 'abc'").await;
    assert_eq!(r.equals, vec![(7, "abc".to_string())]);
    assert_eq!(r.time, None);
    assert_eq!(
        request("logs", "'abc' = trace_id").await.equals,
        vec![(7, "abc".into())]
    );
    let r = request("logs", "trace_id = 'abc' AND time_ns >= 10").await;
    assert_eq!(r.equals, vec![(7, "abc".into())]);
    assert_eq!(r.time, Some((10, i64::MAX)));
}

#[tokio::test]
async fn equality_that_is_not_a_hint() {
    for filter in [
        "service_name = 'svc'", // not a declared key of logs
        "trace_id <> 'abc'",
        "trace_id = 'a' OR trace_id = 'b'",
        "NOT (trace_id = 'a')",
        "trace_id = span_id",
        "trace_id LIKE 'a%'",
        "lower(trace_id) = 'a'",
        "trace_id IS NULL",
    ] {
        assert!(request("logs", filter).await.equals.is_empty(), "{filter}");
    }
}

#[tokio::test]
async fn hints_are_advisory_the_engine_filters_again() {
    let (sql, source) = product_engine();
    // The test table ignores every hint and returns all three rows.
    let got = column(
        &sql,
        &format!(
            "SELECT time_ns FROM logs WHERE time_ns > {} AND trace_id <> 'x' ORDER BY 1",
            BASE + 1_000_000_000
        ),
    )
    .await;
    assert_eq!(got, vec![(BASE + 2_000_000_000).to_string()]);
    let got = column(
        &sql,
        "SELECT span_id FROM logs WHERE trace_id = 'nothing like it'",
    )
    .await;
    assert!(got.is_empty());
    assert_eq!(source.requests.last().equals.len(), 1);
}

#[tokio::test]
async fn projection_is_pushed_and_an_empty_projection_counts_rows() {
    let (sql, source) = product_engine();
    run(&sql, "SELECT service_name, time_ns FROM logs")
        .await
        .unwrap();
    assert_eq!(source.requests.last().columns, vec![0, 9]);
    assert_eq!(
        scalar(&sql, "SELECT count(*) FROM logs").await.unwrap(),
        "3"
    );
    assert_eq!(source.requests.last().columns, Vec::<usize>::new());
}

#[tokio::test]
async fn a_table_returning_the_wrong_columns_is_an_internal_error() {
    let source = TestSource::new(
        vec![std::sync::Arc::new(BadTable {
            name: "bad",
            mode: Bad::WrongColumns,
        })],
        Default::default(),
    );
    let sql = engine(source, Default::default());
    let e = run(&sql, "SELECT n FROM bad").await.unwrap_err();
    assert_eq!(e.class(), ErrorClass::Internal);
    assert!(
        e.message().contains("other than the requested"),
        "{}",
        e.message()
    );
}

#[tokio::test]
async fn a_table_error_keeps_its_class() {
    let source = TestSource::new(
        vec![std::sync::Arc::new(BadTable {
            name: "bad",
            mode: Bad::Fails(SqlError::new(
                ErrorClass::ResourceLimit,
                "scan state over the limit",
            )),
        })],
        Default::default(),
    );
    let sql = engine(source, Default::default());
    let e = run(&sql, "SELECT n FROM bad").await.unwrap_err();
    assert_eq!(e.class(), ErrorClass::ResourceLimit);
    assert_eq!(e.message(), "scan state over the limit");
}

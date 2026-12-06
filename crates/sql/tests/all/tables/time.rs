//! Time filters on the nanosecond column and on its timestamp twin give the same rows, at the exact edges,
//! and the engine reads fewer rows than a full scan.

use std::collections::BTreeSet;

use arrow_schema::{DataType, TimeUnit};
use futures::StreamExt;
use nwdb_sql::Cancel;

use super::data::{self, Model};
use super::run;
use super::world::*;
use super::{query, scalar};

fn world() -> (World, Model) {
    let mut w = World::open();
    let m = data::rich(&mut w);
    (w, m)
}

/// A timestamp literal of `ns` nanoseconds after the epoch (below one second).
fn ts(ns: i64) -> String {
    format!("'1970-01-01T00:00:00.{ns:09}Z'")
}

fn column(rows: Vec<Vec<Option<String>>>) -> BTreeSet<String> {
    rows.into_iter().map(|r| r[0].clone().unwrap()).collect()
}

/// The `(ns predicate, twin predicate, model predicate)` forms of a range, `a` and `b` being start times
/// of stored spans.
type Form = (String, String, Box<dyn Fn(i64) -> bool>);

fn forms(a: i64, b: i64) -> Vec<Form> {
    vec![
        (
            format!("start_ns >= {a} AND start_ns < {b}"),
            format!("start_time >= {} AND start_time < {}", ts(a), ts(b)),
            Box::new(move |s| s >= a && s < b),
        ),
        (
            format!("start_ns > {a} AND start_ns <= {b}"),
            format!("start_time > {} AND start_time <= {}", ts(a), ts(b)),
            Box::new(move |s| s > a && s <= b),
        ),
        (
            format!("start_ns BETWEEN {a} AND {b}"),
            format!("start_time BETWEEN {} AND {}", ts(a), ts(b)),
            Box::new(move |s| s >= a && s <= b),
        ),
        (
            format!("start_ns = {a}"),
            format!("start_time = {}", ts(a)),
            Box::new(move |s| s == a),
        ),
        (
            format!("start_ns < {b}"),
            format!("start_time < {}", ts(b)),
            Box::new(move |s| s < b),
        ),
        (
            format!("start_ns >= {a}"),
            format!("start_time >= {}", ts(a)),
            Box::new(move |s| s >= a),
        ),
    ]
}

#[test]
fn the_nanosecond_column_and_its_twin_select_the_same_spans_at_the_edges() {
    let (w, m) = world();
    // A row exactly at each edge: T1 span 2 starts at 10_100, T1 span 4 at 10_300.
    let (a, b) = (10_100, 10_300);
    let starts: Vec<i64> = m.unique_spans().iter().map(|s| s.start).collect();
    assert!(starts.contains(&a) && starts.contains(&b));
    for (ns, twin, model) in forms(a, b) {
        let by_ns = column(query(&w, &format!("SELECT start_ns FROM spans WHERE {ns}")));
        let by_twin = column(query(
            &w,
            &format!("SELECT start_ns FROM spans WHERE {twin}"),
        ));
        let want_starts: BTreeSet<String> = m
            .unique_spans()
            .iter()
            .filter(|s| model(s.start))
            .map(|s| s.start.to_string())
            .collect();
        assert_eq!(by_ns, want_starts, "{ns}");
        assert_eq!(by_twin, want_starts, "{twin}");
        let n_ns = scalar(&w, &format!("SELECT count(*) FROM spans WHERE {ns}"));
        let n_twin = scalar(&w, &format!("SELECT count(*) FROM spans WHERE {twin}"));
        assert_eq!(n_ns, n_twin, "{ns}");
        assert_eq!(n_ns.unwrap(), want_starts.len().to_string(), "{ns}");
    }
}

#[test]
fn the_edges_hold_for_logs_metric_points_and_traces() {
    let (w, m) = world();
    // Logs at 1_000 and 2_000 (twice at 1_000: the same record in two places).
    let model_logs = |lo: i64, hi: i64| {
        m.logs
            .iter()
            .filter(|l| l.time >= lo && l.time <= hi)
            .count()
    };
    for (ns, twin) in [
        (
            "time_ns >= 1000 AND time_ns <= 2000",
            format!("time >= {} AND time <= {}", ts(1_000), ts(2_000)),
        ),
        (
            "time_ns BETWEEN 1000 AND 2000",
            format!("time BETWEEN {} AND {}", ts(1_000), ts(2_000)),
        ),
    ] {
        let a = scalar(&w, &format!("SELECT count(*) FROM logs WHERE {ns}"));
        let b = scalar(&w, &format!("SELECT count(*) FROM logs WHERE {twin}"));
        assert_eq!(a, b);
        assert_eq!(a.unwrap(), model_logs(1_000, 2_000).to_string());
    }
    // Points at 200 and 400 of the series 1.
    let model_points = |lo: i64, hi: i64| {
        m.unique_points()
            .iter()
            .filter(|p| p.time >= lo && p.time < hi)
            .count()
    };
    let a = scalar(
        &w,
        "SELECT count(*) FROM metric_points WHERE time_ns >= 200 AND time_ns < 400",
    );
    let b = scalar(
        &w,
        &format!(
            "SELECT count(*) FROM metric_points WHERE time >= {} AND time < {}",
            ts(200),
            ts(400)
        ),
    );
    assert_eq!(a, b);
    assert_eq!(a.unwrap(), model_points(200, 400).to_string());
    // Traces: T1 starts at 10_000 and T2 at 30_000.
    let a = scalar(
        &w,
        "SELECT count(*) FROM traces WHERE start_ns >= 10000 AND start_ns < 30000",
    );
    let b = scalar(
        &w,
        &format!(
            "SELECT count(*) FROM traces WHERE start_time >= {} AND start_time < {}",
            ts(10_000),
            ts(30_000)
        ),
    );
    assert_eq!(a, b);
    assert_eq!(a.as_deref(), Some("1"));
}

/// Rows the engine returned while `f` ran.
fn rows_read(w: &World, f: impl FnOnce()) -> u64 {
    let before = w.stats.counts().rows;
    f();
    w.stats.counts().rows - before
}

#[test]
fn a_time_filter_makes_the_engine_read_fewer_rows() {
    let (w, _m) = world();
    for (table, all, filtered, twin) in [
        (
            "spans",
            "SELECT count(*) FROM spans".to_string(),
            "SELECT count(*) FROM spans WHERE start_ns >= 50000".to_string(),
            format!(
                "SELECT count(*) FROM spans WHERE start_time >= {}",
                ts(50_000)
            ),
        ),
        (
            "logs",
            "SELECT count(*) FROM logs".to_string(),
            "SELECT count(*) FROM logs WHERE time_ns >= 5000".to_string(),
            format!("SELECT count(*) FROM logs WHERE time >= {}", ts(5_000)),
        ),
        (
            "metric_points",
            "SELECT count(*) FROM metric_points".to_string(),
            "SELECT count(*) FROM metric_points WHERE time_ns >= 300 AND time_ns <= 400"
                .to_string(),
            format!(
                "SELECT count(*) FROM metric_points WHERE time >= {} AND time <= {}",
                ts(300),
                ts(400)
            ),
        ),
        (
            "traces",
            "SELECT count(*) FROM traces".to_string(),
            "SELECT count(*) FROM traces WHERE start_ns >= 50000".to_string(),
            format!(
                "SELECT count(*) FROM traces WHERE start_time >= {}",
                ts(50_000)
            ),
        ),
    ] {
        let full = rows_read(&w, || {
            scalar(&w, &all);
        });
        let by_ns = rows_read(&w, || {
            scalar(&w, &filtered);
        });
        let by_twin = rows_read(&w, || {
            scalar(&w, &twin);
        });
        assert!(
            by_ns < full,
            "{table}: {by_ns} rows with the filter, {full} without"
        );
        assert!(
            by_twin < full,
            "{table}: {by_twin} rows with the twin filter, {full} without"
        );
    }
}

/// A time bound that arrives as a parameter, declared as a timestamp with time zone, prunes too.
#[test]
fn a_time_parameter_makes_the_engine_read_fewer_rows() {
    let (w, _m) = world();
    let hints = [Some(DataType::Timestamp(
        TimeUnit::Microsecond,
        Some("UTC".into()),
    ))];
    let read = |text: &str, params: &[Option<String>]| {
        rows_read(&w, || {
            run(60, async {
                let p = w.sql.prepare(text, &hints).await.unwrap();
                let mut rows = p.execute(params, Cancel::new()).await.unwrap();
                while let Some(b) = rows.next().await {
                    b.unwrap();
                }
            })
        })
    };
    let full = read("SELECT count(*) FROM spans", &[]);
    let by_param = read(
        "SELECT count(*) FROM spans WHERE start_time >= $1",
        &[Some("1970-01-01 00:00:00.000050+00".into())],
    );
    assert!(
        by_param < full,
        "{by_param} rows with the parameter, {full} without"
    );
}

#[test]
fn annotations_are_never_pruned_by_time() {
    let (w, m) = world();
    // The filter cannot be answered by the scan: every annotation is read, and the SQL filter decides.
    let all = rows_read(&w, || {
        scalar(&w, "SELECT count(*) FROM annotations");
    });
    let one = rows_read(&w, || {
        scalar(&w, "SELECT count(*) FROM annotations WHERE time_ns = 15");
    });
    assert_eq!(all, one);
    assert_eq!(
        scalar(&w, "SELECT count(*) FROM annotations WHERE time_ns = 15").as_deref(),
        Some("1")
    );
    assert_eq!(all, m.annotations.len() as u64);
}

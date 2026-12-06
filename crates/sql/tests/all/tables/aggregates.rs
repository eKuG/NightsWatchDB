//! Aggregates and joins agree with a brute-force computation over the model of what was stored.

use std::collections::BTreeMap;

use super::data::{self, Model};
use super::world::*;
use super::{common, query, scalar};

fn world() -> (World, Model) {
    let mut w = World::open();
    let m = data::rich(&mut w);
    (w, m)
}

fn num(v: Option<String>) -> i64 {
    v.expect("not NULL").parse().unwrap()
}

#[test]
fn counts_of_every_table_are_the_model_counts() {
    let (w, m) = world();
    let count = |t: &str| num(scalar(&w, &format!("SELECT count(*) FROM {t}")));
    assert_eq!(count("spans"), m.unique_spans().len() as i64);
    assert!(
        m.spans.len() > m.unique_spans().len(),
        "no span is stored twice"
    );
    assert_eq!(count("traces"), 4);
    assert_eq!(count("logs"), m.logs.len() as i64);
    assert_eq!(count("metric_series"), m.unique_series().len() as i64);
    assert_eq!(count("metric_points"), m.unique_points().len() as i64);
    assert!(
        m.points.len() > m.unique_points().len(),
        "no point is stored twice"
    );
    assert_eq!(count("annotations"), m.annotations.len() as i64);
}

#[test]
fn spans_per_service() {
    let (w, m) = world();
    let mut want: BTreeMap<Option<String>, i64> = BTreeMap::new();
    for s in m.unique_spans() {
        *want.entry(s.service.clone()).or_default() += 1;
    }
    let got: BTreeMap<Option<String>, i64> =
        query(&w, "SELECT service_name, count(*) FROM spans GROUP BY 1")
            .into_iter()
            .map(|r| (r[0].clone(), r[1].clone().unwrap().parse().unwrap()))
            .collect();
    assert_eq!(got, want);
    assert!(want.len() >= 3, "{want:?}");
}

#[test]
fn tokens_per_model_in_a_time_range() {
    let (w, m) = world();
    let (a, b) = (10_000, 50_100);
    let mut want: BTreeMap<Option<String>, Option<i64>> = BTreeMap::new();
    for s in m.unique_spans() {
        if s.start >= a && s.start < b {
            let e = want.entry(s.model.clone()).or_default();
            if let Some(i) = s.input {
                *e = Some(e.unwrap_or(0) + i);
            }
        }
    }
    let got: BTreeMap<Option<String>, Option<i64>> = query(
        &w,
        &format!(
            "SELECT request_model, sum(input_tokens) FROM spans \
             WHERE start_ns >= {a} AND start_ns < {b} GROUP BY 1"
        ),
    )
    .into_iter()
    .map(|r| (r[0].clone(), r[1].clone().map(|v| v.parse().unwrap())))
    .collect();
    assert_eq!(got, want);
    // The same counted over copies, as the summaries count them, is not the same number.
    let traces = num(scalar(&w, "SELECT sum(input_tokens) FROM traces"));
    let spans = num(scalar(&w, "SELECT sum(input_tokens) FROM spans"));
    assert!(traces > spans, "{traces} {spans}");
}

#[test]
fn points_joined_to_series_by_metric_name() {
    let (w, m) = world();
    let mut want: BTreeMap<String, (i64, i64)> = BTreeMap::new();
    for p in m.unique_points().into_iter().filter(|p| p.name == "m.cpu") {
        let e = want.entry(format!("{:02x}", p.series[0])).or_default();
        e.0 += 1;
        e.1 += p.int.unwrap_or(0);
    }
    let got: BTreeMap<String, (i64, i64)> = query(
        &w,
        "SELECT substr(s.series_id, 1, 2), count(*), sum(p.int_value) \
         FROM metric_points p JOIN metric_series s USING (series_id) \
         WHERE s.name = 'm.cpu' GROUP BY 1",
    )
    .into_iter()
    .map(|r| {
        (
            r[0].clone().unwrap(),
            (
                r[1].clone().unwrap().parse().unwrap(),
                r[2].clone().unwrap().parse().unwrap(),
            ),
        )
    })
    .collect();
    assert_eq!(got, want);
    assert!(want.len() >= 3);
}

#[test]
fn spans_joined_to_annotations_on_the_trace() {
    let (w, m) = world();
    let mut want: BTreeMap<String, i64> = BTreeMap::new();
    for (trace, _, name, _) in m.annotations.keys() {
        let spans = m
            .unique_spans()
            .iter()
            .filter(|s| s.trace == *trace)
            .count() as i64;
        *want.entry(name.clone()).or_default() += spans;
    }
    let got: BTreeMap<String, i64> = query(
        &w,
        "SELECT a.name, count(*) FROM spans s JOIN annotations a ON s.trace_id = a.trace_id \
         GROUP BY 1",
    )
    .into_iter()
    .map(|r| {
        (
            r[0].clone().unwrap(),
            r[1].clone().unwrap().parse().unwrap(),
        )
    })
    .collect();
    assert_eq!(got, want);
    assert!(!want.is_empty());
}

#[test]
fn the_metric_api_count_differs_from_sql_only_by_range_and_flag() {
    let (w, _m) = world();
    let snap = w.engine.snapshot();
    let answer = common::query_all(
        &snap,
        "m.cpu",
        (0, 1_000, 1_000),
        nwdb_engine::MetricFn::Count,
    )
    .unwrap();
    let api: f64 = answer.cells.iter().flatten().sum();
    // (from, to] and no flagged points: what the API counts.
    let sql = num(scalar(
        &w,
        "SELECT count(*) FROM metric_points p JOIN metric_series s USING (series_id) \
         WHERE s.name = 'm.cpu' AND p.time_ns > 0 AND p.time_ns <= 1000 AND p.flags % 2 = 0",
    ));
    assert_eq!(api as i64, sql);
    // Plain SQL counts the flagged point and the one outside the range as well.
    let plain = num(scalar(
        &w,
        "SELECT count(*) FROM metric_points p JOIN metric_series s USING (series_id) \
         WHERE s.name = 'm.cpu'",
    ));
    assert_eq!(plain, sql + 2);
}

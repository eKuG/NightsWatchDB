//! Renamed attribute keys and metric names through real tables: rows are ingested under an older name or a
//! newer name and read back by the other one.

use super::values::{self as v, string};
use super::world::*;
use super::{query, scalar};

/// The number of rows of a statement of the form `SELECT count(*) ...`.
fn count(w: &World, text: &str) -> String {
    scalar(w, text).unwrap()
}

/// Pairs of (older name, newer name) used on every signal.
const PAIRS: [(&str, &str); 3] = [
    ("http.method", "http.request.method"),
    ("db.statement", "db.query.text"),
    ("gen_ai.system", "gen_ai.provider.name"),
];

// Spans: the attributes and the resource hold the older name of one span and the newer name of the next.
#[test]
fn spans_attrs_and_resource_are_read_by_either_name() {
    let w = World::open();
    let mut spans = Vec::new();
    for (i, (old, new)) in PAIRS.iter().enumerate() {
        let mut a = Sp::new(1, 10 + i as u64, 100);
        a.attrs = v::attrs(&[(old, string("old"))]);
        a.resource = Some(v::resource(&[(old, string("old"))], 0));
        let mut b = Sp::new(2, 20 + i as u64, 100);
        b.attrs = v::attrs(&[(new, string("new"))]);
        b.resource = Some(v::resource(&[(new, string("new"))], 0));
        spans.extend([a, b]);
    }
    ingest_spans(&w.engine, &spans);
    w.flush();
    for (old, new) in PAIRS {
        for col in ["attrs", "resource"] {
            // Either name finds the row that holds the older name and the row that holds the newer one.
            for key in [old, new] {
                for value in ["old", "new"] {
                    assert_eq!(
                        count(
                            &w,
                            &format!(
                                "SELECT count(*) FROM spans WHERE attr({col}, '{key}') = '{value}'"
                            )
                        ),
                        "1",
                        "{col} {key} {value}"
                    );
                }
            }
            // The exact function finds only the row that holds that very key.
            assert_eq!(
                count(
                    &w,
                    &format!("SELECT count(*) FROM spans WHERE attr_exact({col}, '{old}') = 'old'")
                ),
                "1"
            );
            assert_eq!(
                count(
                    &w,
                    &format!("SELECT count(*) FROM spans WHERE attr_exact({col}, '{old}') = 'new'")
                ),
                "0"
            );
            assert_eq!(
                count(
                    &w,
                    &format!("SELECT count(*) FROM spans WHERE attr_exact({col}, '{new}') = 'new'")
                ),
                "1"
            );
        }
    }
}

// Logs: the attributes of one record hold the older name, those of the next the newer name.
#[test]
fn logs_attrs_are_read_by_either_name() {
    let w = World::open();
    let mut rows = Vec::new();
    for (i, (old, new)) in PAIRS.iter().enumerate() {
        let mut a = Lg::new(1000 + 2 * i as i64);
        a.attrs = v::attrs(&[(old, string("old"))]);
        let mut b = Lg::new(1001 + 2 * i as i64);
        b.attrs = v::attrs(&[(new, string("new"))]);
        rows.extend([a, b]);
    }
    ingest_logs(&w.engine, &rows);
    w.flush();
    for (old, new) in PAIRS {
        for key in [old, new] {
            assert_eq!(
                count(
                    &w,
                    &format!("SELECT count(*) FROM logs WHERE attr(attrs, '{key}') = 'old'")
                ),
                "1",
                "{key}"
            );
            assert_eq!(
                count(
                    &w,
                    &format!("SELECT count(*) FROM logs WHERE attr(attrs, '{key}') = 'new'")
                ),
                "1",
                "{key}"
            );
        }
    }
}

// Metric series: attributes found by either name; a row with both names gives the key asked.
#[test]
fn metric_series_attrs_are_read_by_either_name() {
    let w = World::open();
    let mut pts = Vec::new();
    for (i, (old, new)) in PAIRS.iter().enumerate() {
        let mut a = Pt::gauge("m.x", 10 + i as u8, 100, 1);
        a.attrs = v::attrs(&[(old, string("old"))]);
        let mut b = Pt::gauge("m.x", 20 + i as u8, 100, 1);
        b.attrs = v::attrs(&[(new, string("new"))]);
        // Both names, different values.
        let mut c = Pt::gauge("m.x", 30 + i as u8, 100, 1);
        c.attrs = v::attrs(&[(old, string("o2")), (new, string("n2"))]);
        pts.extend([a, b, c]);
    }
    ingest_points(&w.engine, &pts);
    w.flush();
    for (old, new) in PAIRS {
        for key in [old, new] {
            assert_eq!(
                count(
                    &w,
                    &format!(
                        "SELECT count(*) FROM metric_series WHERE attr(attrs, '{key}') = 'old'"
                    )
                ),
                "1"
            );
            assert_eq!(
                count(
                    &w,
                    &format!(
                        "SELECT count(*) FROM metric_series WHERE attr(attrs, '{key}') = 'new'"
                    )
                ),
                "1"
            );
        }
        assert_eq!(
            count(
                &w,
                &format!("SELECT count(*) FROM metric_series WHERE attr(attrs, '{old}') = 'o2'")
            ),
            "1"
        );
        assert_eq!(
            count(
                &w,
                &format!("SELECT count(*) FROM metric_series WHERE attr(attrs, '{new}') = 'n2'")
            ),
            "1"
        );
    }
}

// One stream is stored under an older metric name; a query by the current name finds it through
// `canonical_metric`, and a grouping over it puts both streams in one group.
#[test]
fn canonical_metric_groups_a_stream_stored_under_an_older_name() {
    let w = World::open();
    ingest_points(
        &w.engine,
        &[
            Pt::gauge("db.client.connections.usage", 1, 100, 5),
            Pt::gauge("db.client.connection.count", 2, 100, 6),
            Pt::gauge("other.metric", 3, 100, 7),
        ],
    );
    w.flush();
    assert_eq!(
        count(
            &w,
            "SELECT count(*) FROM metric_series WHERE canonical_metric(name) = 'db.client.connection.count'"
        ),
        "2"
    );
    assert_eq!(
        count(
            &w,
            "SELECT count(*) FROM metric_series WHERE name = 'db.client.connection.count'"
        ),
        "1"
    );
    let rows = query(
        &w,
        "SELECT canonical_metric(name) AS n, count(*) FROM metric_series GROUP BY canonical_metric(name) ORDER BY n",
    );
    assert_eq!(
        rows,
        vec![
            vec![Some("db.client.connection.count".into()), Some("2".into())],
            vec![Some("other.metric".into()), Some("1".into())],
        ]
    );
}

// `canonical_attr` over a stored key list groups an older and a newer name together.
#[test]
fn canonical_attr_groups_older_and_newer_names() {
    let w = World::open();
    let rows = query(
        &w,
        "SELECT canonical_attr(k), count(*) FROM (VALUES ('http.method'), ('http.request.method'), ('x')) AS t(k) GROUP BY 1 ORDER BY 1",
    );
    assert_eq!(
        rows,
        vec![
            vec![Some("http.request.method".into()), Some("2".into())],
            vec![Some("x".into()), Some("1".into())],
        ]
    );
}

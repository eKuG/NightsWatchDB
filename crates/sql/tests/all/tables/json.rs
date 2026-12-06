//! The JSON columns hold what the OTLP crate's renderer writes, `attr()` reads them, and the conversions
//! handle the edge cases of the stored values.

use super::data::{self, Model};
use super::reference::{J, rendered};
use super::world::*;
use super::{error_of, query, scalar};

fn world() -> (World, Model) {
    let mut w = World::open();
    let m = data::rich(&mut w);
    (w, m)
}

/// The text of the attributes of `data::rich_attrs`, written out: the shape the SQL user sees.
fn rich_json(status: i64) -> String {
    format!(
        "{{\"http.method\":\"GET\",\"http.status_code\":{status},\"ratio\":0.25,\"ok\":true,\
         \"raw\":\"AQID/w==\",\"tags\":[\"a\",1,false],\"nested\":{{\"deep\":\"x\",\"n\":-5}},\
         \"dup\":\"first\",\"dup\":\"last\",\"long\":\"{}\"}}",
        "z".repeat(100)
    )
}

#[test]
fn json_text_is_what_the_renderer_writes_for_the_stored_value() {
    let (w, m) = world();
    // The attributes of span 2 of trace 1 as stored, rendered by the renderer and by SQL.
    let stored = data::rich_attrs(2);
    assert_eq!(rendered(J::Attrs, &stored), rich_json(202));
    let got = scalar(
        &w,
        &format!(
            "SELECT attrs FROM spans WHERE trace_id = '{}' AND span_id = '{:016x}'",
            data::hex(data::id(data::T1)),
            2
        ),
    );
    assert_eq!(got, Some(rich_json(202)));
    // Every converted column of every table, for each of its values.
    let first = m.unique_spans();
    for s in &first {
        let id = format!(
            "trace_id = '{}' AND span_id = '{:016x}'",
            data::hex(s.trace),
            s.span
        );
        for (col, kind, bytes) in [
            ("attrs", J::Attrs, Some(s.attrs.clone())),
            ("events", J::Events, s.events.clone()),
            ("links", J::Links, s.links.clone()),
            ("resource", J::Resource, s.resource.clone()),
            ("scope", J::Scope, s.scope.clone()),
        ] {
            let got = scalar(&w, &format!("SELECT {col} FROM spans WHERE {id}"));
            assert_eq!(got, bytes.map(|b| rendered(kind, &b)), "{col} of {id}");
        }
    }
    for p in m.unique_points() {
        let got = scalar(
            &w,
            &format!(
                "SELECT exemplars FROM metric_points WHERE series_id = '{}' AND time_ns = {}",
                p.series
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<String>(),
                p.time
            ),
        );
        assert_eq!(got, p.exemplars.as_ref().map(|b| rendered(J::Exemplars, b)));
    }
    for sres in m.unique_series() {
        let id: String = sres.series.iter().map(|b| format!("{b:02x}")).collect();
        for (col, kind, bytes) in [
            ("attrs", J::Attrs, Some(sres.attrs.clone())),
            ("metadata", J::Attrs, sres.metadata.clone()),
            ("resource", J::Resource, sres.resource.clone()),
            ("scope", J::Scope, sres.scope.clone()),
        ] {
            let got = scalar(
                &w,
                &format!("SELECT {col} FROM metric_series WHERE series_id = '{id}'"),
            );
            assert_eq!(
                got,
                bytes.map(|b| rendered(kind, &b)),
                "{col} of series {id}"
            );
        }
    }
    // A log record with a nested body, one with no body, one with a plain string.
    let bodies: Vec<Option<String>> = query(&w, "SELECT body FROM logs ORDER BY time_ns, body")
        .into_iter()
        .map(|r| r[0].clone())
        .collect();
    assert!(bodies.contains(&Some("\"hello\"".into())));
    assert!(bodies.contains(&Some("{\"k\":\"v\",\"n\":3}".into())));
    assert!(bodies.contains(&None));
}

#[test]
fn attr_reads_what_the_tables_render() {
    let (w, _m) = world();
    let one = "FROM spans WHERE trace_id = 'a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1' AND span_id = '0000000000000002'";
    let attr = |key: &str| scalar(&w, &format!("SELECT attr(attrs, '{key}') {one}"));
    assert_eq!(attr("http.method").as_deref(), Some("GET"));
    assert_eq!(attr("http.status_code").as_deref(), Some("202"));
    assert_eq!(attr("ratio").as_deref(), Some("0.25"));
    assert_eq!(attr("ok").as_deref(), Some("true"));
    // Bytes are base64 text.
    assert_eq!(attr("raw").as_deref(), Some("AQID/w=="));
    // An array and a nested list come back as their JSON text.
    assert_eq!(attr("tags").as_deref(), Some("[\"a\",1,false]"));
    assert_eq!(attr("nested").as_deref(), Some("{\"deep\":\"x\",\"n\":-5}"));
    // A key that occurs twice: the last one.
    assert_eq!(attr("dup").as_deref(), Some("last"));
    assert_eq!(attr("missing"), None);
    // The same on the other JSON objects.
    assert_eq!(
        scalar(&w, &format!("SELECT attr(resource, 'host') {one}")).as_deref(),
        Some("a")
    );
    assert_eq!(
        scalar(&w, &format!("SELECT attr(scope, 's.k') {one}")).as_deref(),
        Some("true")
    );
    assert_eq!(
        scalar(
            &w,
            "SELECT attr(body, 'k') FROM logs WHERE attr(body, 'n') = '3'"
        )
        .as_deref(),
        Some("v")
    );
    // A filter on an attribute selects the same spans as the model.
    let n = scalar(
        &w,
        "SELECT count(*) FROM spans WHERE attr(attrs, 'http.method') = 'GET'",
    );
    assert_eq!(n, scalar(&w, "SELECT count(*) FROM spans"));
    // The attributes of a series.
    assert_eq!(
        scalar(&w, "SELECT attr(attrs, 'host') FROM metric_series WHERE series_id = '01010101010101010101010101010101'")
            .as_deref(),
        Some("h1")
    );
}

#[test]
fn ids_that_are_null_stay_null_and_the_others_are_lower_case_hex() {
    let (w, m) = world();
    let roots = m
        .unique_spans()
        .iter()
        .filter(|s| s.parent.is_none())
        .count();
    assert_eq!(
        scalar(
            &w,
            "SELECT count(*) FROM spans WHERE parent_span_id IS NULL"
        ),
        Some(roots.to_string())
    );
    let without = m.logs.iter().filter(|l| l.trace.is_none()).count();
    assert_eq!(
        scalar(&w, "SELECT count(*) FROM logs WHERE trace_id IS NULL"),
        Some(without.to_string())
    );
    assert_eq!(
        scalar(
            &w,
            "SELECT count(*) FROM logs WHERE span_id IS NULL AND trace_id IS NOT NULL"
        ),
        Some(
            m.logs
                .iter()
                .filter(|l| l.trace.is_some() && l.span.is_none())
                .count()
                .to_string()
        )
    );
    // An annotation on a whole trace has no span.
    assert_eq!(
        scalar(&w, "SELECT count(*) FROM annotations WHERE span_id IS NULL"),
        Some(
            m.annotations
                .keys()
                .filter(|k| k.1.is_none())
                .count()
                .to_string()
        )
    );
    // Every id is lower case hex of the right length.
    for (table, column, len) in [
        ("spans", "trace_id", 32),
        ("spans", "span_id", 16),
        ("traces", "trace_id", 32),
        ("metric_series", "series_id", 32),
        ("metric_points", "series_id", 32),
        ("annotations", "trace_id", 32),
    ] {
        let bad = scalar(
            &w,
            &format!("SELECT count(*) FROM {table} WHERE {column} !~ '^[0-9a-f]{{{len}}}$'"),
        );
        assert_eq!(bad.as_deref(), Some("0"), "{table}.{column}");
    }
}

#[test]
fn unset_and_out_of_range_times_are_null_in_the_twin_and_kept_in_the_integer() {
    let w = World::open();
    let e = w.engine.clone();
    let mut unset = data::span(data::T1, 1, 0);
    unset.end = 0;
    let mut huge = data::span(data::T1, 2, -5_000);
    huge.end = i64::MAX;
    let normal = data::span(data::T1, 3, 5_000);
    ingest_spans(&e, &[unset, huge, normal]);
    let mut l = data::log(0);
    l.sent = 0;
    l.observed = 0;
    ingest_logs(&e, &[l]);
    let mut p = data::point("m", 1, 10, 1);
    p.start = 0;
    ingest_points(&e, &[p]);
    let mut a = score(data::id(data::T1), None, "n", "s", 1.0);
    a.time_ns = 0;
    annotate(&e, vec![a]);
    w.flush();
    let rows = query(
        &w,
        "SELECT span_id, start_ns, start_time IS NULL, end_ns, end_time IS NULL FROM spans ORDER BY span_id",
    );
    let s = |x: &str| Some(x.to_string());
    assert_eq!(
        rows,
        vec![
            vec![s("0000000000000001"), s("0"), s("true"), s("0"), s("true")],
            vec![
                s("0000000000000002"),
                s("-5000"),
                s("true"),
                s(&i64::MAX.to_string()),
                s("false")
            ],
            vec![
                s("0000000000000003"),
                s("5000"),
                s("false"),
                s("5010"),
                s("false")
            ],
        ]
    );
    assert_eq!(
        query(
            &w,
            "SELECT time_ns, time IS NULL, observed_time_unix_nano, observed_time IS NULL FROM logs"
        ),
        vec![vec![s("0"), s("true"), s("0"), s("true")]]
    );
    assert_eq!(
        query(
            &w,
            "SELECT start_ns, start_time IS NULL, time IS NULL FROM metric_points"
        ),
        vec![vec![s("0"), s("true"), s("false")]]
    );
    assert_eq!(
        query(&w, "SELECT time_ns, time IS NULL FROM annotations"),
        vec![vec![s("0"), s("true")]]
    );
}

#[test]
fn an_unsigned_value_above_the_largest_bigint_is_an_error_naming_the_column() {
    let w = World::open();
    let e = w.engine.clone();
    let mut hist = data::point("h", 1, 10, 0);
    hist.kind = super::common::HISTOGRAM;
    hist.int = None;
    hist.count = Some(i64::MAX as u64);
    hist.bounds = Some(vec![]);
    hist.buckets = Some(vec![]);
    let mut big = hist.clone();
    big.time = 20;
    big.count = Some(i64::MAX as u64 + 1);
    let mut big_buckets = hist.clone();
    big_buckets.time = 30;
    big_buckets.buckets = Some(vec![1, u64::MAX]);
    ingest_points(&e, &[hist]);
    w.flush();
    // The largest value that fits is returned as it is, and so are empty lists.
    assert_eq!(
        query(&w, "SELECT count, bounds, bucket_counts FROM metric_points"),
        vec![vec![
            Some(i64::MAX.to_string()),
            Some("[]".into()),
            Some("[]".into())
        ]]
    );
    ingest_points(&e, &[big]);
    w.flush();
    let err = error_of(&w, "SELECT count FROM metric_points");
    assert!(err.message().contains("`count`"), "{err}");
    assert!(err.message().contains(&i64::MAX.to_string()), "{err}");
    // The columns not asked for are not looked at.
    assert_eq!(
        scalar(&w, "SELECT count(*) FROM metric_points").as_deref(),
        Some("2")
    );
    assert_eq!(
        scalar(&w, "SELECT sum(time_ns) FROM metric_points").as_deref(),
        Some("30")
    );
    // A list is checked as well.
    ingest_points(&e, &[big_buckets]);
    w.flush();
    let err = error_of(&w, "SELECT bucket_counts FROM metric_points");
    assert!(err.message().contains("`bucket_counts`"), "{err}");
}

#[test]
fn empty_lists_are_not_null_and_lists_stay_lists() {
    let w = World::open();
    let e = w.engine.clone();
    let mut a = data::point("h", 1, 10, 0);
    a.kind = super::common::HISTOGRAM;
    a.int = None;
    a.bounds = Some(vec![]);
    a.buckets = Some(vec![]);
    let mut b = a.clone();
    b.time = 20;
    b.bounds = Some(vec![0.5, 1.5]);
    b.buckets = Some(vec![1, 2, 3]);
    let mut c = a.clone();
    c.time = 30;
    c.bounds = None;
    c.buckets = None;
    ingest_points(&e, &[a, b, c]);
    w.flush();
    let rows = query(
        &w,
        "SELECT time_ns, bounds, bucket_counts, bounds IS NULL FROM metric_points ORDER BY time_ns",
    );
    let s = |x: &str| Some(x.to_string());
    assert_eq!(
        rows,
        vec![
            vec![s("10"), s("[]"), s("[]"), s("false")],
            vec![s("20"), s("[0.5, 1.5]"), s("[1, 2, 3]"), s("false")],
            vec![s("30"), None, None, s("true")],
        ]
    );
    // The elements are numbers: they can be used as such.
    assert_eq!(
        scalar(&w, "SELECT sum(bucket_counts[2]) FROM metric_points").as_deref(),
        Some("2")
    );
    assert_eq!(
        scalar(&w, "SELECT max(bounds[2]) FROM metric_points").as_deref(),
        Some("1.5")
    );
}

#[test]
fn a_resource_or_scope_is_rendered_once_per_distinct_value_of_a_batch() {
    let w = World::open();
    let e = w.engine.clone();
    // 60 spans in one batch, two resources and one scope.
    let spans: Vec<Sp> = (1..=60u64)
        .map(|i| data::span(data::T1, i, 10_000 + i as i64))
        .collect();
    ingest_spans(&e, &spans);
    let rendered_by = |w: &World, text: &str| {
        let before = w.stats.counts().json_values;
        let n = query(w, text).len();
        (w.stats.counts().json_values - before, n)
    };
    for flushed in [false, true] {
        if flushed {
            w.flush();
        }
        assert_eq!(
            rendered_by(&w, "SELECT resource FROM spans"),
            (2, 60),
            "flushed {flushed}"
        );
        assert_eq!(
            rendered_by(&w, "SELECT scope FROM spans"),
            (1, 60),
            "flushed {flushed}"
        );
        assert_eq!(
            rendered_by(&w, "SELECT resource, scope FROM spans"),
            (3, 60),
            "flushed {flushed}"
        );
        // A value that is not a dictionary is rendered for each row.
        assert_eq!(
            rendered_by(&w, "SELECT attrs FROM spans"),
            (60, 60),
            "flushed {flushed}"
        );
    }
}

#[test]
fn the_renderer_is_not_called_for_a_column_nobody_asked_for() {
    let (w, _m) = world();
    let before = w.stats.counts().json_values;
    query(&w, "SELECT name, start_time FROM spans");
    query(&w, "SELECT count(*) FROM logs");
    assert_eq!(w.stats.counts().json_values, before);
}

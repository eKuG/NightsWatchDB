//! The schemas SQL sees: names, order and types, and the README that lists them.

use arrow_schema::DataType;

use super::reference as r;
use super::world::*;
use super::{run, scalar};

const README: &str = include_str!("../../../README.md");

/// The type as the README names it (and as the catalog does).
fn doc_type(t: &DataType) -> String {
    match t {
        DataType::Utf8 => "text".into(),
        DataType::Boolean => "boolean".into(),
        DataType::Int16 => "smallint".into(),
        DataType::Int32 => "integer".into(),
        DataType::Int64 => "bigint".into(),
        DataType::Float64 => "double precision".into(),
        DataType::Timestamp(_, Some(zone)) if &**zone == "UTC" => "timestamptz".into(),
        DataType::List(f) => format!("{}[]", doc_type(f.data_type())),
        other => panic!("a type SQL must not show: {other}"),
    }
}

/// The rows of the README table under `#### <table>`: column and type.
fn documented(table: &str) -> Vec<(String, String)> {
    let heading = format!("#### {table}\n");
    let at = README
        .find(&heading)
        .unwrap_or_else(|| panic!("no section for {table}"));
    README[at + heading.len()..]
        .lines()
        .take_while(|l| !l.starts_with('#'))
        .filter_map(|l| {
            let cells: Vec<&str> = l.split('|').map(str::trim).collect();
            let name = cells.get(1)?.strip_prefix('`')?.strip_suffix('`')?;
            Some((name.to_string(), cells.get(2)?.to_string()))
        })
        .collect()
}

#[test]
fn every_table_has_the_documented_columns_in_order_with_plain_types() {
    let w = World::open();
    let expected = [
        ("spans", r::spans()),
        ("traces", r::traces()),
        ("logs", r::logs()),
        ("metric_series", r::series()),
        ("metric_points", r::points()),
        ("annotations", r::annotations()),
        ("profile_samples", r::profile_samples()),
    ];
    for (table, columns) in expected {
        let schema = run(30, async {
            w.sql
                .prepare(&format!("SELECT * FROM {table}"), &[])
                .await
                .unwrap()
                .schema()
        });
        let got: Vec<(String, String)> = schema
            .fields()
            .iter()
            .map(|f| (f.name().clone(), doc_type(f.data_type())))
            .collect();
        let names: Vec<&str> = got.iter().map(|c| c.0.as_str()).collect();
        assert_eq!(names, r::names(&columns), "{table}");
        assert_eq!(
            got,
            documented(table),
            "{table}: the README lists other columns or types"
        );
    }
}

#[test]
fn the_catalog_lists_the_seven_tables_in_order() {
    let w = World::open();
    let rows = super::query(
        &w,
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' ORDER BY table_name",
    );
    let names: Vec<String> = rows.into_iter().map(|r| r[0].clone().unwrap()).collect();
    assert_eq!(
        names,
        [
            "annotations",
            "logs",
            "metric_points",
            "metric_series",
            "profile_samples",
            "spans",
            "traces"
        ]
    );
    assert_eq!(
        scalar(&w, "SELECT count(*) FROM spans").as_deref(),
        Some("0")
    );
}

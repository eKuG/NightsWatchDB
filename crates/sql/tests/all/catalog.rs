//! The catalog clients see: generated from the source, PostgreSQL names and types, output naming, time zone.

use std::sync::Arc;

use arrow_schema::{DataType, TimeUnit};
use nwdb_sql::{ErrorClass, Limits, SERVER_VERSION, Table};

use crate::support::*;

const SIX: [&str; 6] = [
    "spans",
    "traces",
    "logs",
    "metric_series",
    "metric_points",
    "annotations",
];

fn sorted(mut v: Vec<String>) -> Vec<String> {
    v.sort();
    v
}

#[tokio::test]
async fn the_table_list_is_exactly_the_six_tables() {
    let (sql, _) = product_engine();
    let want = sorted(SIX.iter().map(|s| s.to_string()).collect());
    assert_eq!(
        column(
            &sql,
            "SELECT table_name FROM information_schema.tables ORDER BY 1"
        )
        .await,
        want
    );
    assert_eq!(
        column(
            &sql,
            "SELECT c.relname FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'public' AND c.relkind = 'r' ORDER BY 1"
        )
        .await,
        want
    );
    assert_eq!(
        column(
            &sql,
            "SELECT DISTINCT table_schema FROM information_schema.tables"
        )
        .await,
        vec!["public"]
    );
    assert_eq!(
        column(
            &sql,
            "SELECT DISTINCT table_type FROM information_schema.tables"
        )
        .await,
        vec!["BASE TABLE"]
    );
}

#[tokio::test]
async fn spans_columns_have_names_order_postgres_types_and_nullability() {
    let (sql, _) = product_engine();
    let got = rows(
        &sql,
        "SELECT column_name, data_type, is_nullable, ordinal_position FROM information_schema.columns \
         WHERE table_schema = 'public' AND table_name = 'spans' ORDER BY ordinal_position",
    )
    .await;
    let want = [
        ("trace_id", "text", "NO"),
        ("span_id", "text", "NO"),
        ("parent_span_id", "text", "YES"),
        ("name", "text", "NO"),
        ("kind", "integer", "NO"),
        ("start_ns", "bigint", "NO"),
        ("start_time", "timestamp with time zone", "NO"),
        ("end_ns", "bigint", "NO"),
        ("end_time", "timestamp with time zone", "NO"),
        ("status_code", "integer", "NO"),
        ("service_name", "text", "YES"),
        ("attrs", "text", "NO"),
        ("resource", "text", "YES"),
        ("scope", "text", "YES"),
        ("events", "text", "YES"),
        ("links", "text", "YES"),
    ];
    let want: Vec<Vec<Option<String>>> = want
        .iter()
        .enumerate()
        .map(|(i, (n, t, nl))| {
            vec![
                Some(n.to_string()),
                Some(t.to_string()),
                Some(nl.to_string()),
                Some((i + 1).to_string()),
            ]
        })
        .collect();
    assert_eq!(got, want);
    // pg_attribute and format_type say the same.
    let got = rows(
        &sql,
        "SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod), a.attnotnull, a.attnum \
         FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
         WHERE c.relname = 'spans' AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum",
    )
    .await;
    assert_eq!(got.len(), want.len());
    for (g, w) in got.iter().zip(&want) {
        assert_eq!(g[0], w[0]);
        assert_eq!(g[1], w[1], "type of {:?}", w[0]);
        assert_eq!(
            g[2].as_deref() == Some("true"),
            w[2].as_deref() == Some("NO"),
            "{:?}",
            w[0]
        );
        assert_eq!(g[3], w[3]);
    }
}

#[tokio::test]
async fn other_postgres_type_names() {
    let t = |name: &'static str, dt: DataType, nullable: bool| (name, dt, nullable);
    let columns = [
        t("a", DataType::Boolean, false),
        t("b", DataType::Int16, true),
        t("c", DataType::Float32, true),
        t("d", DataType::Float64, true),
        t("e", DataType::Binary, true),
        t(
            "f",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        t("g", DataType::Date32, true),
        t("h", DataType::LargeUtf8, true),
    ];
    let source = TestSource::new(
        vec![Arc::new(OneTable::new("types", &columns)) as Arc<dyn Table>],
        Default::default(),
    );
    let sql = engine(source, Limits::default());
    assert_eq!(
        column(
            &sql,
            "SELECT data_type FROM information_schema.columns ORDER BY ordinal_position"
        )
        .await,
        vec![
            "boolean",
            "smallint",
            "real",
            "double precision",
            "bytea",
            "timestamp with time zone",
            "date",
            "text"
        ]
    );
}

/// A table with no rows and a given schema.
struct OneTable {
    name: &'static str,
    schema: arrow_schema::SchemaRef,
}

impl OneTable {
    fn new(name: &'static str, columns: &[(&'static str, DataType, bool)]) -> Self {
        Self {
            name,
            schema: FixedTable::schema_of(columns),
        }
    }
}

impl Table for OneTable {
    fn name(&self) -> &str {
        self.name
    }
    fn schema(&self) -> arrow_schema::SchemaRef {
        self.schema.clone()
    }
    fn hints(&self) -> nwdb_sql::TableHints {
        Default::default()
    }
    fn scan(
        &self,
        request: nwdb_sql::ScanRequest,
    ) -> Result<nwdb_sql::ScanIter, nwdb_sql::SqlError> {
        let schema = Arc::new(self.schema.project(&request.columns).unwrap());
        Ok(Box::new(std::iter::once(Ok(
            arrow_array::RecordBatch::new_empty(schema),
        ))))
    }
}

#[tokio::test]
async fn the_catalog_is_generated_from_the_source_not_fixed() {
    let columns = [
        ("x", DataType::Int64, false),
        ("y", DataType::Utf8, true),
        ("z", DataType::Float64, true),
    ];
    let source = TestSource::new(
        vec![Arc::new(OneTable::new("alpha", &columns)) as Arc<dyn Table>],
        Default::default(),
    );
    let sql = engine(source, Limits::default());
    assert_eq!(
        column(&sql, "SELECT table_name FROM information_schema.tables").await,
        vec!["alpha"]
    );
    assert_eq!(
        column(&sql, "SELECT relname FROM pg_class WHERE relkind = 'r'").await,
        vec!["alpha"]
    );
    assert_eq!(
        rows(&sql, "SELECT column_name, data_type, is_nullable FROM information_schema.columns ORDER BY ordinal_position").await,
        vec![
            vec![Some("x".into()), Some("bigint".into()), Some("NO".into())],
            vec![Some("y".into()), Some("text".into()), Some("YES".into())],
            vec![Some("z".into()), Some("double precision".into()), Some("YES".into())],
        ]
    );
    assert_eq!(
        error_class(&sql, "SELECT * FROM spans").await,
        ErrorClass::UndefinedTable
    );
}

#[tokio::test]
async fn oids_come_from_positions() {
    let (sql, _) = product_engine();
    let got = rows(&sql, "SELECT relname, oid FROM pg_class ORDER BY oid").await;
    let want: Vec<_> = SIX
        .iter()
        .enumerate()
        .map(|(i, n)| vec![Some(n.to_string()), Some((16385 + i).to_string())])
        .collect();
    assert_eq!(got, want);
    // Stable: a second engine over the same tables gives the same numbers, and every column's attrelid
    // is its table's oid with attnum from one.
    let (again, _) = product_engine();
    assert_eq!(
        rows(&again, "SELECT relname, oid FROM pg_class ORDER BY oid").await,
        want
    );
    assert_eq!(
        rows(
            &sql,
            "SELECT attrelid, min(attnum), max(attnum), count(*) FROM pg_attribute WHERE attrelid = 16387 GROUP BY 1"
        )
        .await,
        vec![vec![Some("16387".into()), Some("1".into()), Some("11".into()), Some("11".into())]]
    );
    // The same tables in another order get other oids.
    let columns = [("x", DataType::Int64, false)];
    let reordered = TestSource::new(
        vec![
            Arc::new(OneTable::new("second", &columns)) as Arc<dyn Table>,
            Arc::new(OneTable::new("first", &columns)),
        ],
        Default::default(),
    );
    let sql = engine(reordered, Limits::default());
    assert_eq!(
        rows(&sql, "SELECT relname, oid FROM pg_class ORDER BY oid").await,
        vec![
            vec![Some("second".into()), Some("16385".into())],
            vec![Some("first".into()), Some("16386".into())],
        ]
    );
}

#[tokio::test]
async fn database_and_schema_names() {
    let (sql, _) = product_engine();
    assert_eq!(
        column(&sql, "SELECT datname FROM pg_database").await,
        vec!["nwdb"]
    );
    assert_eq!(
        scalar(&sql, "SELECT current_database()").await.unwrap(),
        "nwdb"
    );
    assert_eq!(
        scalar(&sql, "SELECT current_schema()").await.unwrap(),
        "public"
    );
    assert_eq!(
        column(&sql, "SELECT nspname FROM pg_namespace ORDER BY 1").await,
        vec!["information_schema", "pg_catalog", "public"]
    );
    assert_eq!(
        column(
            &sql,
            "SELECT DISTINCT table_catalog FROM information_schema.tables"
        )
        .await,
        vec!["nwdb"]
    );
    assert_eq!(
        column(
            &sql,
            "SELECT schema_name FROM information_schema.schemata ORDER BY 1"
        )
        .await,
        vec!["information_schema", "pg_catalog", "public"]
    );
}

#[tokio::test]
async fn output_is_named_like_postgresql() {
    let (sql, _) = product_engine();
    let n = |text: &'static str| {
        let sql = sql.clone();
        async move { names(&run(&sql, text).await.unwrap()) }
    };
    assert_eq!(n("SELECT 1").await, vec!["?column?"]);
    assert_eq!(n("SELECT 'a'").await, vec!["?column?"]);
    assert_eq!(n("SELECT 1, 2").await, vec!["?column?", "?column?"]);
    assert_eq!(n("SELECT count(*) FROM spans").await, vec!["count"]);
    assert_eq!(
        n("SELECT count(*), count(kind) FROM spans").await,
        vec!["count", "count"]
    );
    assert_eq!(
        n("SELECT lower(name), max(kind) FROM spans GROUP BY 1").await,
        vec!["lower", "max"]
    );
    assert_eq!(n("SELECT kind + 1 FROM spans").await, vec!["?column?"]);
    assert_eq!(n("SELECT 1 AS x, 2").await, vec!["x", "?column?"]);
    assert_eq!(n("SELECT count(*) AS n FROM spans").await, vec!["n"]);
    // Duplicate names are legal in PostgreSQL.
    assert_eq!(
        n("SELECT n.oid, n.* FROM pg_catalog.pg_namespace n").await[..2],
        ["oid".to_string(), "oid".to_string()]
    );
    // The statement's own aliases stay as written.
    assert_eq!(
        n("SELECT count(*) AS \"count\", 1 FROM spans").await,
        vec!["count", "?column?"]
    );
    assert_eq!(
        scalar(&sql, "SELECT count(*) FROM spans").await.unwrap(),
        "3"
    );
}

#[tokio::test]
async fn helper_columns_are_never_shown() {
    let (sql, _) = product_engine();
    // Grafana's table list orders by a subquery, which is carried as a helper column.
    let text = "SELECT CASE WHEN quote_ident(table_schema) IN (SELECT 'public') THEN quote_ident(table_name) END AS \"table\" \
                FROM information_schema.tables ORDER BY CASE WHEN quote_ident(table_schema) IN (SELECT 'public') THEN 0 ELSE 1 END, 1";
    let r = run(&sql, text).await.unwrap();
    assert_eq!(names(&r), vec!["table"]);
    assert_eq!(r[0].num_columns(), 1);
    let p = sql.prepare(text, &[]).await.unwrap();
    assert_eq!(p.schema().fields().len(), 1);
}

#[tokio::test]
async fn the_reported_server_version_is_one_constant() {
    let (sql, _) = product_engine();
    assert_eq!(SERVER_VERSION, "17.12");
    assert_eq!(
        scalar(&sql, "SHOW server_version").await.unwrap(),
        SERVER_VERSION
    );
    assert_eq!(
        scalar(&sql, "SELECT current_setting('server_version')")
            .await
            .unwrap(),
        SERVER_VERSION
    );
    let (major, minor) = SERVER_VERSION.split_once('.').unwrap();
    let num: i64 = major.parse::<i64>().unwrap() * 10_000 + minor.parse::<i64>().unwrap();
    assert_eq!(
        scalar(&sql, "SELECT current_setting('server_version_num')")
            .await
            .unwrap(),
        num.to_string()
    );
    // What Grafana asks.
    assert_eq!(
        scalar(
            &sql,
            "SELECT current_setting('server_version_num')::int/100 as version"
        )
        .await
        .unwrap(),
        (num / 100).to_string()
    );
    assert!(
        scalar(&sql, "SELECT version()")
            .await
            .unwrap()
            .contains(SERVER_VERSION)
    );
    assert_eq!(
        scalar(
            &sql,
            "SELECT setting FROM pg_settings WHERE name = 'server_version'"
        )
        .await
        .unwrap(),
        SERVER_VERSION
    );
}

#[tokio::test]
async fn the_session_time_zone_is_utc() {
    let (sql, _) = product_engine();
    assert_eq!(
        scalar(&sql, "SELECT current_setting('TimeZone')")
            .await
            .unwrap(),
        "UTC"
    );
    // A timestamp without an offset is read as UTC, whatever zone the machine has.
    assert_eq!(
        scalar(
            &sql,
            "SELECT extract(epoch from CAST('2023-11-14 22:13:20' AS TIMESTAMP WITH TIME ZONE))"
        )
        .await
        .unwrap(),
        "1700000000.0"
    );
    // The type of a timestamp with time zone is pinned to UTC.
    let r = run(
        &sql,
        "SELECT CAST('2023-11-14 22:13:20' AS TIMESTAMP WITH TIME ZONE) AS t, now() AS n",
    )
    .await
    .unwrap();
    for f in r[0].schema().fields() {
        assert!(
            matches!(f.data_type(), DataType::Timestamp(_, Some(tz)) if tz.as_ref() == "UTC" || tz.as_ref() == "+00:00"),
            "{f:?}"
        );
    }
    // A timestamp column prints with an explicit UTC offset.
    let t = scalar(&sql, "SELECT time FROM logs ORDER BY time LIMIT 1")
        .await
        .unwrap();
    assert!(t.ends_with("+00:00"), "{t}");
    assert_eq!(t, "2023-11-14 22:13:20.000000+00:00");
    let t = scalar(
        &sql,
        "SELECT CAST('2023-11-14 22:13:20' AS TIMESTAMP WITH TIME ZONE)",
    )
    .await
    .unwrap();
    assert!(t.ends_with("+00:00"), "{t}");
}

#[tokio::test]
async fn a_timestamp_column_that_is_not_utc_is_rejected() {
    for dt in [
        DataType::Timestamp(TimeUnit::Nanosecond, None),
        DataType::Timestamp(TimeUnit::Nanosecond, Some("+02:00".into())),
    ] {
        let source = TestSource::new(
            vec![Arc::new(OneTable::new("local", &[("t", dt, true)])) as Arc<dyn Table>],
            Default::default(),
        );
        let sql = engine(source, Limits::default());
        let e = run(&sql, "SELECT 1").await.unwrap_err();
        assert_eq!(e.class(), ErrorClass::Internal);
        assert!(e.message().contains("UTC"), "{e}");
    }
}

#[tokio::test]
async fn table_names_must_be_lower_case_and_unique() {
    let columns = [("x", DataType::Int64, false)];
    for tables in [
        vec![Arc::new(OneTable::new("Upper", &columns)) as Arc<dyn Table>],
        vec![
            Arc::new(OneTable::new("twice", &columns)) as Arc<dyn Table>,
            Arc::new(OneTable::new("twice", &columns)),
        ],
    ] {
        let sql = engine(
            TestSource::new(tables, Default::default()),
            Limits::default(),
        );
        assert_eq!(error_class(&sql, "SELECT 1").await, ErrorClass::Internal);
    }
}

/// Rows of the real `pg_type` of PostgreSQL 17.12 (`postgres:17-alpine`), in the columns clients read.
#[tokio::test]
async fn pg_type_rows_equal_the_ones_of_postgresql_17() {
    let (sql, _) = product_engine();
    let got: Vec<String> = rows(
        &sql,
        "SELECT oid, typname, typnamespace, typlen, typbyval, typtype, typcategory, typispreferred, \
         typisdefined, typdelim, typrelid, typelem, typarray, typinput, typoutput, typreceive, typsend, \
         typalign, typstorage, typnotnull, typbasetype, typtypmod, typndims, typcollation, typdefault \
         FROM pg_catalog.pg_type WHERE oid IN (20, 25, 1184, 1009, 1016, 1022) ORDER BY oid",
    )
    .await
    .into_iter()
    .map(|r| {
        r.into_iter()
            .map(|c| c.unwrap_or_else(|| "NULL".into()))
            .collect::<Vec<_>>()
            .join("|")
    })
    .collect();
    assert_eq!(
        got,
        vec![
            "20|int8|11|8|true|b|N|false|true|,|0|0|1016|int8in|int8out|int8recv|int8send|d|p|false|0|-1|0|0|NULL",
            "25|text|11|-1|false|b|S|true|true|,|0|0|1009|textin|textout|textrecv|textsend|i|x|false|0|-1|0|100|NULL",
            "1009|_text|11|-1|false|b|A|false|true|,|0|25|0|array_in|array_out|array_recv|array_send|i|x|false|0|-1|0|100|NULL",
            "1016|_int8|11|-1|false|b|A|false|true|,|0|20|0|array_in|array_out|array_recv|array_send|d|x|false|0|-1|0|0|NULL",
            "1022|_float8|11|-1|false|b|A|false|true|,|0|701|0|array_in|array_out|array_recv|array_send|d|x|false|0|-1|0|0|NULL",
            "1184|timestamptz|11|8|true|b|D|true|true|,|0|0|1185|timestamptz_in|timestamptz_out|timestamptz_recv|timestamptz_send|d|p|false|0|-1|0|0|NULL",
        ]
    );
}

#[tokio::test]
async fn columns_agree_with_their_pg_type_row() {
    let list = |t| DataType::List(Arc::new(arrow_schema::Field::new("item", t, true)));
    let columns = [
        ("models", list(DataType::Utf8), true),
        ("n", DataType::Int64, false),
        ("at", utc(), false),
        ("bounds", list(DataType::Float64), true),
        ("k", DataType::Int32, false),
    ];
    let sql = engine(
        TestSource::new(
            vec![Arc::new(OneTable::new("arr", &columns)) as Arc<dyn Table>],
            Default::default(),
        ),
        Limits::default(),
    );
    // Length, by-value, alignment, storage and array-ness of every column are those of its type row.
    assert_eq!(
        scalar(
            &sql,
            "SELECT count(*) FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_type t ON t.oid = a.atttypid \
             WHERE a.attnum > 0 AND a.attlen = t.typlen AND a.attbyval = t.typbyval \
             AND a.attalign = t.typalign AND a.attstorage = t.typstorage \
             AND (a.attndims = 1) = (t.typelem <> 0)"
        )
        .await,
        scalar(
            &sql,
            "SELECT count(*) FROM pg_catalog.pg_attribute WHERE attnum > 0"
        )
        .await
    );
    assert_eq!(
        rows(
            &sql,
            "SELECT a.attname, t.typname, format_type(a.atttypid, a.atttypmod), c.udt_name \
             FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class k ON k.oid = a.attrelid \
             JOIN pg_catalog.pg_type t ON t.oid = a.atttypid \
             JOIN information_schema.columns c ON c.table_name = k.relname AND c.column_name = a.attname \
             WHERE k.relname = 'arr' ORDER BY a.attnum"
        )
        .await,
        vec![
            vec![
                Some("models".into()),
                Some("_text".into()),
                Some("text[]".into()),
                Some("_text".into())
            ],
            vec![
                Some("n".into()),
                Some("int8".into()),
                Some("bigint".into()),
                Some("int8".into())
            ],
            vec![
                Some("at".into()),
                Some("timestamptz".into()),
                Some("timestamp with time zone".into()),
                Some("timestamptz".into())
            ],
            vec![
                Some("bounds".into()),
                Some("_float8".into()),
                Some("double precision[]".into()),
                Some("_float8".into())
            ],
            vec![
                Some("k".into()),
                Some("int4".into()),
                Some("integer".into()),
                Some("int4".into())
            ],
        ]
    );
}

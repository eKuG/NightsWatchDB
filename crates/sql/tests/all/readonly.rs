//! The session is read-only and cannot reach files: every statement that would change something or read
//! outside the tables is refused before it runs.

use nwdb_sql::{ErrorClass, StatementKind};

use crate::support::*;

/// Every statement the clients and the library could use to write or to reach the machine, with the
/// class it must be refused with.
fn refused(dir: &str) -> Vec<(String, ErrorClass)> {
    let ro = ErrorClass::ReadOnly;
    let ns = ErrorClass::FeatureNotSupported;
    let mut v: Vec<(String, ErrorClass)> = [
        ("CREATE TABLE x (a int)", ro),
        ("CREATE TABLE x AS SELECT * FROM spans", ro),
        ("CREATE VIEW v AS SELECT 1", ro),
        ("CREATE SCHEMA s", ro),
        ("CREATE INDEX i ON spans (kind)", ro),
        ("CREATE FUNCTION f() RETURNS int AS 'select 1'", ro),
        ("DROP TABLE spans", ro),
        ("ALTER TABLE spans ADD COLUMN c int", ro),
        ("INSERT INTO spans SELECT * FROM spans", ro),
        ("INSERT INTO spans VALUES (1)", ro),
        ("UPDATE spans SET name = 'x'", ro),
        ("DELETE FROM spans", ro),
        ("TRUNCATE spans", ro),
        // Engine options and statements of the library itself.
        ("SET datafusion.execution.batch_size = 1", ro),
        ("SET datafusion.runtime.memory_limit = '100G'", ro),
        (
            "SET datafusion.runtime.max_temp_directory_size = '100G'",
            ro,
        ),
        ("SET datafusion.execution.target_partitions = 1000", ro),
        ("SET datafusion.sql_parser.dialect = 'generic'", ro),
        ("SET DATAFUSION.runtime.memory_limit = '1G'", ro),
        ("SET LOCAL datafusion.execution.batch_size = 1", ro),
        ("RESET datafusion.execution.batch_size", ro),
        ("PREPARE p AS SELECT 1", ro),
        ("EXECUTE p", ro),
        // Wrapped in EXPLAIN, with and without ANALYZE (which runs the statement).
        ("EXPLAIN ANALYZE CREATE TABLE x AS SELECT * FROM spans", ro),
        ("EXPLAIN CREATE VIEW v AS SELECT * FROM spans", ro),
        ("EXPLAIN ANALYZE INSERT INTO spans SELECT * FROM spans", ro),
        ("EXPLAIN ANALYZE DELETE FROM spans", ro),
        ("EXPLAIN ANALYZE UPDATE spans SET name = 'x'", ro),
        // Several statements in one text, the forbidden one hidden behind a harmless one.
        ("SELECT 1; DROP TABLE spans", ns),
        ("SELECT 1; INSERT INTO spans SELECT * FROM spans", ns),
        ("SELECT 1; -- harmless\n CREATE TABLE x (a int)", ns),
        ("BEGIN; DELETE FROM spans; COMMIT", ns),
        // Files and URLs as table names, and table functions that read files.
        ("SELECT * FROM '/etc/passwd'", ns),
        ("SELECT * FROM 'file.csv'", ns),
        ("SELECT * FROM 'file:///etc/passwd'", ns),
        ("SELECT * FROM 'https://example.invalid/x.parquet'", ns),
        ("SELECT * FROM \"/etc/passwd\"", ns),
        ("SELECT * FROM parquet_metadata('/etc/passwd')", ns),
        ("SELECT * FROM read_csv('/etc/passwd')", ns),
        ("SELECT * FROM read_parquet('/tmp/x.parquet')", ns),
        ("SELECT * FROM metadata_cache()", ns),
        (
            "SELECT * FROM (SELECT 1) t JOIN read_json('x') j ON true",
            ns,
        ),
        (
            "SELECT * FROM spans WHERE trace_id IN (SELECT * FROM '/etc/passwd')",
            ns,
        ),
    ]
    .iter()
    .map(|(s, c)| (s.to_string(), *c))
    .collect();
    // Writing to a path of the test's own: nothing may appear there.
    v.push((format!("COPY (SELECT 1) TO '{dir}/out.csv'"), ro));
    v.push((
        format!("COPY spans TO '{dir}/spans.parquet' STORED AS PARQUET"),
        ro,
    ));
    v.push((
        format!("CREATE EXTERNAL TABLE e (a int) STORED AS CSV LOCATION '{dir}/'"),
        ro,
    ));
    v.push((
        "CREATE EXTERNAL TABLE e STORED AS CSV LOCATION '/etc/passwd'".to_string(),
        ro,
    ));
    v.push((
        format!("EXPLAIN ANALYZE COPY (SELECT 1) TO '{dir}/e.csv'"),
        ro,
    ));
    v
}

#[tokio::test]
async fn forbidden_statements_are_refused_before_anything_runs() {
    let dir = std::env::temp_dir().join(format!("nwdb-sql-ro-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let dir_text = dir.to_str().unwrap().to_string();
    let (sql, source) = product_engine();
    let mut wrong = vec![];
    for (text, want) in refused(&dir_text) {
        // At prepare ...
        match sql.prepare(&text, &[]).await {
            Ok(p) => wrong.push(format!("accepted by prepare ({:?}): {text}", p.kind())),
            Err(e) if e.class() != want => {
                wrong.push(format!("{text}: {:?} instead of {want:?} ({e})", e.class()))
            }
            Err(_) => {}
        }
        // ... and by a direct run, so no path skips the check.
        if let Ok(rows) = run(&sql, &text).await {
            wrong.push(format!("ran ({} batches): {text}", rows.len()));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert_eq!(
        source.requests.count(),
        0,
        "a refused statement scanned a table"
    );
    let left: Vec<_> = std::fs::read_dir(&dir).unwrap().collect();
    assert!(left.is_empty(), "a refused statement wrote {left:?}");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn client_settings_are_acknowledged_but_change_nothing() {
    let (sql, _) = product_engine();
    for text in [
        "SET application_name = 'CloudBeaver'",
        "SET extra_float_digits = 3",
        "RESET ALL",
        "DISCARD ALL",
    ] {
        let p = sql.prepare(text, &[]).await.unwrap();
        assert_eq!(p.kind(), StatementKind::Set, "{text}");
    }
    assert_eq!(scalar(&sql, "SHOW search_path").await.unwrap(), "public");
}

#[tokio::test]
async fn reading_works_next_to_the_refusals() {
    // What stays allowed: ordinary queries, generators, EXPLAIN of a query.
    let (sql, _) = product_engine();
    for text in [
        "SELECT 1",
        "SELECT * FROM generate_series(1, 3)",
        "SELECT * FROM range(1, 3)",
        "EXPLAIN SELECT * FROM spans",
        "EXPLAIN ANALYZE SELECT count(*) FROM spans",
        "WITH t AS (SELECT * FROM spans) SELECT count(*) FROM t",
        "SELECT * FROM pg_catalog.pg_class",
    ] {
        run(&sql, text)
            .await
            .unwrap_or_else(|e| panic!("{text}: {e}"));
    }
}

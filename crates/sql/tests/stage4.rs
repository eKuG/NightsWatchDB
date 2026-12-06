//! Stage 4: the shipped configuration is read-only and cannot reach files.

use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::util::pretty::pretty_format_batches;
use nwdb_sql::engine::{self, new_session};
use nwdb_sql::scan::GenTable;

fn ctx() -> datafusion::prelude::SessionContext {
    let ctx = new_session(None);
    ctx.register_table("t", Arc::new(GenTable::new(10, 5, Duration::ZERO)))
        .unwrap();
    ctx
}

const REFUSED: &[&str] = &[
    "CREATE TABLE x (a int)",
    "CREATE TABLE x AS SELECT 1",
    "CREATE VIEW v AS SELECT 1",
    "CREATE SCHEMA s",
    "CREATE EXTERNAL TABLE e STORED AS CSV LOCATION '/etc/passwd'",
    "CREATE EXTERNAL TABLE e (a int) STORED AS CSV LOCATION '/etc/'",
    "DROP TABLE t",
    "INSERT INTO t VALUES (1, 'a', 'b', 'c')",
    "UPDATE t SET a = 'x'",
    "DELETE FROM t",
    "COPY (SELECT 1) TO '/tmp/out.csv'",
    "COPY t TO '/tmp/out.csv' STORED AS CSV",
    "SET datafusion.execution.batch_size = 1",
    "SET datafusion.runtime.memory_limit = '100G'",
    "SET datafusion.runtime.max_temp_directory_size = '100G'",
    "SET datafusion.execution.target_partitions = 1000",
    "SET datafusion.sql_parser.dialect = 'generic'",
    "SET application_name = 'x'",
    "SELECT * FROM '/etc/passwd'",
    "SELECT * FROM 'file.csv'",
    "SELECT * FROM 'file:///etc/passwd'",
    "SELECT * FROM '/tmp/x.parquet'",
    "SELECT * FROM parquet_metadata('/etc/passwd')",
    "SELECT * FROM read_csv('/etc/passwd')",
    "SELECT * FROM metadata_cache()",
    "BEGIN",
    "RESET datafusion.execution.batch_size",
    "PREPARE p AS SELECT 1",
    "CREATE FUNCTION f() RETURNS int AS 'select 1'",
];

const ALLOWED: &[&str] = &[
    "SELECT 1",
    "SELECT * FROM generate_series(1, 3)",
    "SELECT * FROM range(1, 3)",
    "EXPLAIN SELECT a FROM t",
    "EXPLAIN ANALYZE SELECT a FROM t",
    "SHOW TABLES",
    "SHOW ALL",
    "DESCRIBE t",
    "SELECT * FROM information_schema.tables",
    "SELECT * FROM information_schema.columns WHERE table_name = 't'",
    "SELECT * FROM information_schema.df_settings WHERE name LIKE 'datafusion.runtime%'",
];

#[tokio::test(flavor = "multi_thread")]
async fn read_only_and_no_files() {
    let c = ctx();
    let mut leaked = vec![];
    for sql in REFUSED {
        // Parse, plan and the SQLOptions check, then execute if the plan was accepted.
        let r = engine::run(&c, sql).await;
        match r {
            Ok(b) => {
                eprintln!(
                    "REFUSED? {sql}\n   -> NOT REFUSED, rows={}",
                    b.iter().map(|b| b.num_rows()).sum::<usize>()
                );
                leaked.push(*sql);
            }
            Err(e) => {
                let msg = e.to_string().replace('\n', " | ");
                eprintln!("REFUSED  {sql}\n   -> {}", &msg[..msg.len().min(260)]);
            }
        }
    }
    // Table functions known to this session.
    let mut names: Vec<_> = c.state().table_functions().keys().cloned().collect();
    names.sort();
    eprintln!("TABLE FUNCTIONS: {names:?}");
    for sql in ALLOWED {
        match engine::run(&c, sql).await {
            Ok(b) => eprintln!(
                "ALLOWED  {sql}: ok rows={}",
                b.iter().map(|b| b.num_rows()).sum::<usize>()
            ),
            Err(e) => eprintln!(
                "ALLOWED? {sql}: ERROR {}",
                e.to_string().replace('\n', " | ")
            ),
        }
    }
    for sql in [
        "SELECT table_catalog, table_schema, table_name, table_type FROM information_schema.tables ORDER BY 1,2,3",
        "SELECT table_schema, table_name, column_name, ordinal_position, data_type FROM information_schema.columns WHERE table_name = 't'",
    ] {
        let b = engine::run(&c, sql).await.unwrap();
        eprintln!("{sql}\n{}", pretty_format_batches(&b).unwrap());
    }
    // Plain `SessionContext::sql` (no options) is NOT safe: show what it would do.
    let unsafe_try = c.sql("CREATE TABLE sneaky AS SELECT 1 AS x").await;
    eprintln!(
        "ctx.sql without options: CREATE TABLE -> {:?}",
        unsafe_try.map(|_| "accepted")
    );
    assert!(leaked.is_empty(), "not refused: {leaked:?}");
}

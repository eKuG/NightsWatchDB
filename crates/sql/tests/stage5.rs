//! Stage 5: every statement three real clients sent, through parse -> plan -> execute.

use std::time::Duration;

use nwdb_sql::engine::{self, Stage};
use nwdb_sql::pgcat;

#[derive(serde::Deserialize)]
struct Item {
    client: String,
    action: String,
    proto: String,
    params: Vec<String>,
    sql: String,
}

#[tokio::test(flavor = "multi_thread")]
async fn corpus() {
    let items: Vec<Item> = serde_json::from_str(include_str!("corpus.json")).unwrap();
    let mut ok = 0;
    for (i, it) in items.iter().enumerate() {
        let ctx = pgcat::new_session(Some(256 << 20));
        let params: Vec<Option<String>> = it.params.iter().cloned().map(Some).collect();
        let one_line: String = it.sql.split_whitespace().collect::<Vec<_>>().join(" ");
        let head: String = one_line.chars().take(80).collect();
        if std::env::var_os("NWDB_NO_REWRITE").is_none() {
            if let Some(c) = nwdb_sql::rewrite::control(&it.sql) {
                ok += 1;
                println!(
                    "CORPUS|{i}|{}|{}|{}|{}|ok (wire layer answers: {c:?})|",
                    it.client, it.action, it.proto, head
                );
                continue;
            }
        }
        let r = tokio::time::timeout(
            Duration::from_secs(20),
            engine::run_staged(&ctx, &it.sql, &params),
        )
        .await;
        let (res, err) = match r {
            Err(_) => ("timeout".to_string(), String::new()),
            Ok(Ok(b)) => {
                ok += 1;
                (
                    format!(
                        "ok ({} rows)",
                        b.iter().map(|b| b.num_rows()).sum::<usize>()
                    ),
                    String::new(),
                )
            }
            Ok(Err(e)) => (
                match e.stage {
                    Stage::Parse => "parse error",
                    Stage::Plan => "plan error",
                    Stage::Refused => "refused",
                    Stage::Exec => "execution error",
                }
                .to_string(),
                e.err.to_string().replace('\n', " / ").replace('|', "/"),
            ),
        };
        let err: String = err.chars().take(300).collect();
        println!(
            "CORPUS|{i}|{}|{}|{}|{}|{}|{}",
            it.client,
            it.action,
            it.proto,
            head.replace('|', "/"),
            res,
            err
        );
    }
    println!("CORPUS_OK {ok} of {}", items.len());
}

#[test]
fn rewrite_debug() {
    use datafusion::sql::parser::DFParser;
    use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
    let mut st = DFParser::parse_sql_with_dialect(
        "SELECT n.oid,n.*,d.description FROM pg_namespace n",
        &PostgreSqlDialect {},
    )
    .unwrap();
    println!("BEFORE {:?}", st[0]);
    nwdb_sql::rewrite::statement(&mut st[0]);
    println!("AFTER {:?}", st[0]);
}

#[tokio::test(flavor = "multi_thread")]
async fn adhoc() {
    let Ok(sql) = std::env::var("NWDB_SQL") else {
        return;
    };
    for q in sql.split("#####") {
        let ctx = pgcat::new_session(None);
        match engine::run_staged(&ctx, q, &[]).await {
            Ok(b) => println!(
                "ADHOC ok rows={} :: {}",
                b.iter().map(|b| b.num_rows()).sum::<usize>(),
                q.trim()
            ),
            Err(e) => println!(
                "ADHOC {:?} {} :: {}",
                e.stage,
                e.err.to_string().replace("\n", " / "),
                q.trim()
            ),
        }
    }
}

#[test]
fn dialect_parses() {
    use datafusion::sql::sqlparser::dialect::{GenericDialect, PostgreSqlDialect};
    use datafusion::sql::sqlparser::parser::Parser;
    for (what, sql) in [
        (
            "OPERATOR(pg_catalog.~)",
            "SELECT 1 FROM t WHERE c.relname OPERATOR(pg_catalog.~) '^(spans)$'",
        ),
        (
            "::regclass",
            "SELECT 'pg_class'::regclass, c.oid::pg_catalog.regclass",
        ),
        (
            "COLLATE",
            "SELECT 1 FROM t WHERE x ~ 'a' COLLATE pg_catalog.default",
        ),
        (
            "= ANY(array)",
            "SELECT 1 FROM t WHERE a = ANY(current_schemas(true)) AND 'd' = any(stxkind)",
        ),
        (
            "<> ALL('{..}'::text[])",
            "SELECT 1 FROM t WHERE word <> ALL ('{a,b}'::text[])",
        ),
        (
            "array subscript",
            "SELECT (current_schemas(false))[s.r], s[i], prattrs[s] FROM t",
        ),
        ("comment only", "-- ping"),
        ("E'' string", "SELECT E'\\n'"),
        (
            "ARRAY(subquery)",
            "SELECT array(select a from t order by 1)",
        ),
        ("positional ORDER BY", "SELECT a FROM t ORDER BY 1, 2"),
        ("SET", "SET application_name = 'x'"),
        (
            "function in FROM with alias list",
            "SELECT 1 FROM generate_series(1, 3) AS s(r)",
        ),
    ] {
        let pg = Parser::parse_sql(&PostgreSqlDialect {}, sql);
        let gen_ = Parser::parse_sql(&GenericDialect {}, sql);
        println!(
            "DIALECT {what}: postgresql={} generic={}",
            pg.as_ref()
                .map(|v| format!("ok ({} statements)", v.len()))
                .unwrap_or_else(|e| format!("ERROR {e}")),
            gen_.as_ref()
                .map(|v| format!("ok ({} statements)", v.len()))
                .unwrap_or_else(|e| format!("ERROR {e}"))
        );
    }
}

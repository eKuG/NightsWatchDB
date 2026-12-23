//! Properties of the SQL core stated from outside, one test each. Each test names the property in its
//! name and fails with what happened instead when it does not hold.
//!
//! Every test has a time limit of its own. A statement that could take the process down (a stack
//! overflow, an allocation the system cannot give) runs in a child process, `checks::child`, whose
//! address space is capped by the shell; the test fails if the child does not survive.

use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, SchemaRef};
use futures::StreamExt;
use nwdb_sql::{
    Cancel, ErrorClass, Limits, ScanIter, ScanRequest, Sql, SqlError, StatementKind, Table,
    TableHints,
};

use crate::support::{self, BASE, FixedTable, TestSource};
use crate::tables::world::*;

type Cells = Vec<Vec<Option<String>>>;

/// Runs `f` as a task on a runtime of its own and gives its output, or why there is none: it panicked,
/// or it was still running after `secs` seconds. The runtime is left behind, so a task stuck in a
/// computation cannot hold the test.
fn try_within<F>(secs: u64, f: F) -> Result<F::Output, String>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let out = rt.block_on(async move {
        match tokio::time::timeout(Duration::from_secs(secs), tokio::spawn(f)).await {
            Ok(Ok(v)) => Ok(v),
            Ok(Err(e)) if e.is_panic() => Err("the statement panicked".to_string()),
            Ok(Err(e)) => Err(format!("the task failed: {e}")),
            Err(_) => Err(format!("still running after {secs} s")),
        }
    });
    rt.shutdown_background();
    out
}

fn within<F>(secs: u64, f: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    try_within(secs, f).unwrap_or_else(|e| panic!("{e}"))
}

/// The rows of a statement as text, or its error.
async fn answer(sql: &Sql, text: &str) -> Result<Cells, SqlError> {
    support::run(sql, text).await.map(|b| support::cells(&b))
}

fn product(limits: Limits) -> Sql {
    Sql::new(TestSource::product(vec![]), limits)
}

fn one(sql: &Sql, text: &str) -> Result<Cells, SqlError> {
    let (sql, text) = (sql.clone(), text.to_string());
    within(60, async move { answer(&sql, &text).await })
}

// ---- statements that must never take the process down ----

const CHILD: &str = "NWDB_CHECKS_CHILD";

/// The statement a child process runs for `kind`.
fn child_statement(kind: &str) -> String {
    match kind {
        // A long chain of one operator: the parser loops, the tree is as deep as the chain is long.
        "deep_sum" => format!("SELECT 1{}", "+1".repeat(100_000)),
        // The same chain in a condition, where no output name is made from it.
        "deep_where" => format!(
            "SELECT count(*) FROM spans WHERE kind{} > 0",
            "+1".repeat(100_000)
        ),
        // 8 GB of text in one call of a function.
        "large_repeat" => "SELECT length(repeat('xx', 4000000000))".to_string(),
        // A recursive statement whose every step doubles the rows.
        "recursive_doubling" => "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT r.n + 1 FROM r \
             CROSS JOIN (VALUES (1), (2)) AS v(x) WHERE r.n < 40) SELECT count(*) FROM r"
            .to_string(),
        "large_lpad" => "SELECT length(lpad('x', 9223372036854775807))".to_string(),
        // One parameter, numbered high: the statement has one placeholder.
        "high_placeholder" => "SELECT $1000000000 AS p".to_string(),
        other => panic!("unknown child input {other}"),
    }
}

/// Runs `checks::child` for `kind` in a process of its own, its address space capped at 4 GiB, for at
/// most two minutes. Gives whether it ran the statement to an answer or an error and its output.
fn run_child(kind: &str) -> (bool, String) {
    let exe = std::env::current_exe().unwrap();
    let mut proc = std::process::Command::new("sh")
        .arg("-c")
        .arg("ulimit -v 4194304 && exec \"$0\" checks::child --exact --ignored --nocapture --test-threads=1")
        .arg(&exe)
        .env(CHILD, kind)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let started = Instant::now();
    while proc.try_wait().unwrap().is_none() {
        if started.elapsed() > Duration::from_secs(120) {
            let _ = proc.kill();
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let out = proc.wait_with_output().unwrap();
    let text = format!(
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let survived = out.status.success() && text.contains("survived:");
    (survived, format!("status {:?}\n{text}", out.status))
}

#[test]
#[ignore = "runs only in a child process started by the tests below: its input may crash the process"]
fn child() {
    let Ok(kind) = std::env::var(CHILD) else {
        return;
    };
    let text = child_statement(&kind);
    let sql = product(Limits::default());
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    // As a server runs a statement: in a task on a worker thread.
    let outcome = rt.block_on(async move {
        tokio::spawn(async move {
            answer(&sql, &text)
                .await
                .map(|rows| rows.len())
                .map_err(|e| e.class())
        })
        .await
    });
    match outcome {
        Ok(result) => println!("survived: {result:?}"),
        Err(e) => println!("panicked: {e}"),
    }
}

#[test]
fn a_long_operator_chain_is_an_answer_or_an_error_never_a_crash() {
    let (survived, out) = run_child("deep_sum");
    assert!(survived, "{out}");
}

#[test]
fn a_long_operator_chain_in_a_condition_is_an_answer_or_an_error_never_a_crash() {
    let (survived, out) = run_child("deep_where");
    assert!(survived, "{out}");
}

#[test]
fn a_huge_value_built_by_one_function_call_is_an_error_never_a_crash() {
    let (survived, out) = run_child("large_repeat");
    assert!(survived, "{out}");
}

#[test]
fn a_recursive_statement_that_doubles_its_rows_is_an_error_never_a_crash() {
    let (survived, out) = run_child("recursive_doubling");
    assert!(survived, "{out}");
}

#[test]
fn a_huge_padding_is_an_error_never_a_crash() {
    let (survived, out) = run_child("large_lpad");
    assert!(survived, "{out}");
}

#[test]
fn a_placeholder_with_a_high_number_is_an_error_never_a_crash() {
    let (survived, out) = run_child("high_placeholder");
    assert!(survived, "{out}");
}

// ---- panics ----

#[test]
fn text_that_contains_psql_markers_in_the_wrong_order_never_panics() {
    let sql = product(Limits::default());
    let text = "SELECT ') AS attcollation (SELECT c.collname FROM pg_catalog.pg_collation c' AS v";
    let got = try_within(30, async move { answer(&sql, text).await });
    match got {
        Ok(Ok(rows)) => assert_eq!(
            rows,
            vec![vec![Some(
                ") AS attcollation (SELECT c.collname FROM pg_catalog.pg_collation c".to_string()
            )]]
        ),
        other => panic!("{other:?}"),
    }
}

#[test]
fn catalog_functions_called_without_arguments_never_panic() {
    let mut panicked = vec![];
    for f in [
        "format_type",
        "current_setting",
        "quote_ident",
        "parse_ident",
        "array_lower",
        "array_upper",
        "current_schemas",
        "pg_get_expr",
    ] {
        let sql = product(Limits::default());
        let text = format!("SELECT {f}()");
        if let Err(e) = try_within(30, async move { answer(&sql, &text).await }) {
            panicked.push(format!("{f}: {e}"));
        }
    }
    assert!(panicked.is_empty(), "{panicked:#?}");
}

// ---- rewrites must not change an ordinary statement ----

#[test]
fn a_canned_psql_key_inside_a_literal_changes_nothing() {
    let sql = product(Limits::default());
    // The key of the `\d` collation replacement, inside a string literal.
    let literal = "(SELECT c.collname FROM pg_catalog.pg_collation c) AS attcollation";
    let got = one(&sql, &format!("SELECT 'a   b' AS v, '{literal}' AS w")).unwrap();
    assert_eq!(
        got,
        vec![vec![Some("a   b".into()), Some(literal.into())]],
        "the literals were rewritten"
    );
}

#[test]
fn a_canned_psql_key_inside_a_comment_loses_no_column() {
    let sql = product(Limits::default());
    // The key in a comment: the statement is put on one line, so the comment swallows the rest.
    let got = support::names(
        &within(60, {
            let sql = sql.clone();
            async move {
                support::run(
                    &sql,
                    "SELECT 1 AS a -- (SELECT c.collname FROM pg_catalog.pg_collation c) AS attcollation\n, 2 AS b",
                )
                .await
            }
        })
        .unwrap(),
    );
    assert_eq!(got, vec!["a", "b"], "a column was lost");
}

#[test]
fn an_order_by_output_name_that_contains_select_works() {
    let sql = product(Limits::default());
    let got = one(&sql, "SELECT name AS selected FROM spans ORDER BY selected");
    assert_eq!(
        got.map_err(|e| e.message().to_string()),
        Ok(vec![
            vec![Some("spans-name-0".into())],
            vec![Some("spans-name-1".into())],
            vec![Some("spans-name-2".into())],
        ])
    );
}

#[test]
fn a_scalar_subquery_with_order_by_and_limit_gives_its_first_row() {
    let sql = product(Limits::default());
    let got = one(
        &sql,
        "SELECT (SELECT name FROM spans ORDER BY name DESC LIMIT 1) AS v",
    );
    assert_eq!(
        got.map_err(|e| e.message().to_string()),
        Ok(vec![vec![Some("spans-name-2".into())]])
    );
}

#[test]
fn a_scalar_subquery_of_several_rows_is_an_error_not_their_minimum() {
    let sql = product(Limits::default());
    let got = one(&sql, "SELECT (SELECT name FROM spans) AS v");
    assert!(got.is_err(), "answered {got:?}");
}

/// The statement gives `want`, or it is refused as not supported: never another answer.
fn right_or_not_supported(got: Result<Cells, SqlError>, want: Cells) {
    match got {
        Ok(rows) => assert_eq!(rows, want),
        Err(e) => assert_eq!(e.class(), ErrorClass::FeatureNotSupported, "{e}"),
    }
}

#[test]
fn an_array_of_a_subquery_over_a_table_is_the_right_answer_or_not_supported() {
    let sql = product(Limits::default());
    for (text, want) in [
        (
            "SELECT ARRAY(SELECT name FROM spans ORDER BY name DESC) AS a",
            vec![vec![Some(
                "[spans-name-2, spans-name-1, spans-name-0]".to_string(),
            )]],
        ),
        (
            "SELECT cardinality(ARRAY(SELECT name FROM spans LIMIT 2)) AS n",
            vec![vec![Some("2".to_string())]],
        ),
    ] {
        right_or_not_supported(one(&sql, text), want);
    }
}

#[test]
fn a_correlated_count_with_an_outer_condition_is_the_right_answer_or_not_supported() {
    let sql = product(Limits::default());
    let got = one(
        &sql,
        "SELECT t.trace_id, (SELECT count(*) FROM spans s WHERE s.trace_id = t.trace_id AND t.span_count > 100) AS n \
         FROM traces t ORDER BY 1",
    );
    right_or_not_supported(
        got,
        vec![
            vec![Some("traces-trace_id-0".into()), Some("0".into())],
            vec![Some("traces-trace_id-1".into()), Some("0".into())],
        ],
    );
}

#[test]
fn a_scalar_subquery_over_a_derived_table_keeps_its_where() {
    let sql = product(Limits::default());
    // `kind` is 0, 1, 2 in the three spans.
    let got = one(
        &sql,
        "SELECT (SELECT count(*) FROM (SELECT * FROM spans) s WHERE s.kind = 1) AS n",
    )
    .map_err(|e| e.message().to_string());
    assert_eq!(got, Ok(vec![vec![Some("1".into())]]));
    // With an outer table of the same alias the condition must still be the inner one.
    let got = one(
        &sql,
        "SELECT s.kind, (SELECT count(*) FROM (SELECT * FROM spans) s WHERE s.kind = 1) AS n FROM spans s ORDER BY 1",
    )
    .map_err(|e| e.message().to_string());
    assert_eq!(
        got,
        Ok(vec![
            vec![Some("0".into()), Some("1".into())],
            vec![Some("1".into()), Some("1".into())],
            vec![Some("2".into()), Some("1".into())],
        ])
    );
}

#[test]
fn a_function_in_from_keeps_the_column_names_of_its_alias() {
    let sql = product(Limits::default());
    let got = one(
        &sql,
        "SELECT x FROM unnest(ARRAY[1, 2, 3]) AS u(x) ORDER BY x",
    )
    .map_err(|e| e.message().to_string());
    assert_eq!(
        got,
        Ok(vec![
            vec![Some("1".into())],
            vec![Some("2".into())],
            vec![Some("3".into())],
        ])
    );
}

#[test]
fn a_column_selected_twice_keeps_its_name_both_times() {
    let sql = product(Limits::default());
    let got = within(60, async move {
        support::run(&sql, "SELECT name, name FROM spans LIMIT 1").await
    })
    .unwrap();
    assert_eq!(support::names(&got), vec!["name", "name"]);
}

#[test]
fn regclass_of_a_table_is_its_oid() {
    let sql = product(Limits::default());
    let want = one(
        &sql,
        "SELECT oid FROM pg_catalog.pg_class WHERE relname = 'spans'",
    )
    .unwrap();
    assert_eq!(want, vec![vec![Some("16385".into())]]);
    let got = one(&sql, "SELECT 'spans'::regclass::oid AS o").map_err(|e| e.message().to_string());
    assert_eq!(got, Ok(want));
}

// ---- classification and the read-only rule ----

#[test]
fn engine_options_are_refused_however_the_name_is_quoted() {
    for text in [
        "SET \"datafusion.execution.batch_size\" = 1",
        "SET \"datafusion\".\"execution\".\"batch_size\" = 1",
        "RESET \"datafusion.execution.batch_size\"",
        "SET datafusion.execution.batch_size TO 1",
    ] {
        let sql = product(Limits::default());
        let t = text.to_string();
        let got = within(30, async move {
            sql.prepare(&t, &[])
                .await
                .map(|p| p.kind())
                .map_err(|e| e.class())
        });
        assert_eq!(got, Err(ErrorClass::ReadOnly), "{text}");
    }
}

#[test]
fn statements_the_readme_lists_as_unsupported_are_refused() {
    for text in ["DESCRIBE spans", "SHOW TABLES", "SHOW ALL"] {
        let sql = product(Limits::default());
        let got = one(&sql, text);
        assert!(got.is_err(), "{text} answered {got:?}");
    }
}

#[test]
fn control_statements_are_sorted_and_writes_are_refused() {
    let kinds = [
        ("BEGIN", Ok(StatementKind::Begin)),
        ("START TRANSACTION READ ONLY", Ok(StatementKind::Begin)),
        ("COMMIT", Ok(StatementKind::Commit)),
        ("ROLLBACK", Ok(StatementKind::Rollback)),
        ("SET search_path TO public", Ok(StatementKind::Set)),
        ("  -- nothing\n", Ok(StatementKind::Empty)),
        ("/* a */ SELECT 1", Ok(StatementKind::Query)),
        (
            "BEGIN; DELETE FROM spans",
            Err(ErrorClass::FeatureNotSupported),
        ),
        ("SELECT 1; SELECT 2", Err(ErrorClass::FeatureNotSupported)),
        ("dElEtE FROM spans", Err(ErrorClass::ReadOnly)),
        ("COPY spans TO '/tmp/x.csv'", Err(ErrorClass::ReadOnly)),
        (
            "EXPLAIN COPY (SELECT 1) TO '/tmp/x.csv'",
            Err(ErrorClass::ReadOnly),
        ),
        (
            "EXPLAIN ANALYZE INSERT INTO spans SELECT * FROM spans",
            Err(ErrorClass::ReadOnly),
        ),
        ("CREATE VIEW v AS SELECT 1", Err(ErrorClass::ReadOnly)),
        ("PREPARE p AS SELECT 1", Err(ErrorClass::ReadOnly)),
        (
            "SELECT * FROM '/etc/passwd'",
            Err(ErrorClass::FeatureNotSupported),
        ),
        (
            "SELECT * FROM \"/etc/passwd\"",
            Err(ErrorClass::FeatureNotSupported),
        ),
        (
            "SELECT * FROM read_csv('/etc/passwd')",
            Err(ErrorClass::FeatureNotSupported),
        ),
    ];
    for (text, want) in kinds {
        let sql = product(Limits::default());
        let t = text.to_string();
        let got = within(30, async move {
            match sql.prepare(&t, &[]).await {
                Err(e) => Err(e.class()),
                Ok(p) => Ok(p.kind()),
            }
        });
        assert_eq!(got, want, "{text}");
    }
}

// ---- error classes ----

#[test]
fn errors_in_evaluating_a_value_are_not_internal() {
    let mut internal = vec![];
    for text in [
        "SELECT 1 / 0",
        "SELECT 'abc'::int",
        "SELECT * FROM generate_series(1, 10, 0)",
        "SELECT repeat('x', 3000000000)",
    ] {
        let sql = product(Limits::default());
        if let Err(e) = one(&sql, text)
            && e.class() == ErrorClass::Internal
        {
            internal.push(format!("{text}: {}", e.message()));
        }
    }
    assert!(internal.is_empty(), "{internal:#?}");
}

// ---- limits ----

#[test]
fn values_built_in_one_function_call_count_against_the_memory_limit() {
    let mut passed = vec![];
    for text in [
        "SELECT length(repeat('x', 100000000))",
        "SELECT cardinality(generate_series(1, 10000000))",
        "SELECT length(lpad('x', 100000000))",
    ] {
        let sql = product(Limits {
            memory_bytes: 1 << 20,
            ..Limits::default()
        });
        match one(&sql, text) {
            Err(e) if e.class() == ErrorClass::ResourceLimit => {}
            other => passed.push(format!("{text}: {other:?}")),
        }
    }
    assert!(
        passed.is_empty(),
        "statements that built over 80 MB under a pool of 1 MiB: {passed:#?}"
    );
}

#[test]
fn aggregates_count_against_the_memory_limit() {
    let mut passed = vec![];
    for text in [
        "SELECT length(string_agg(repeat('x', 1000), '')) FROM generate_series(1, 100000)",
        "SELECT cardinality(array_agg(x)) FROM generate_series(1, 10000000) AS t(x)",
        "SELECT count(DISTINCT x * 7919 % 10000019) FROM generate_series(1, 10000000) AS t(x)",
        "SELECT count(*) FROM (SELECT x * 7919 % 10000019 AS k FROM generate_series(1, 10000000) AS t(x) GROUP BY 1) g",
        "SELECT max(r) FROM (SELECT row_number() OVER (ORDER BY x DESC) AS r FROM generate_series(1, 10000000) AS t(x)) s",
    ] {
        let sql = product(Limits {
            memory_bytes: 1 << 20,
            ..Limits::default()
        });
        match one(&sql, text) {
            Err(e) if e.class() == ErrorClass::ResourceLimit => {}
            other => passed.push(format!("{text}: {other:?}")),
        }
    }
    assert!(passed.is_empty(), "{passed:#?}");
}

/// How long a statement took to end after `execute` started, with its outcome.
fn timed(limits: Limits, text: &'static str) -> (Duration, Result<Cells, ErrorClass>) {
    let sql = product(limits);
    within(90, async move {
        let prepared = sql.prepare(text, &[]).await.map_err(|e| e.class());
        let started = Instant::now();
        let got = match prepared {
            Err(e) => Err(e),
            Ok(p) => match p.execute(&[], Cancel::new()).await {
                Err(e) => Err(e.class()),
                Ok(mut stream) => {
                    let mut out = vec![];
                    let mut err = None;
                    while let Some(b) = stream.next().await {
                        match b {
                            Ok(b) => out.push(b),
                            Err(e) => {
                                err = Some(e.class());
                                break;
                            }
                        }
                    }
                    match err {
                        Some(e) => Err(e),
                        None => Ok(support::cells(&out)),
                    }
                }
            },
        };
        (started.elapsed(), got)
    })
}

/// A statement of 15 calls of `levenshtein`, each within the cap on one call and about 0.2 s, each
/// different so that none is computed once for all: 3 s in a debug build, in calls that cannot be
/// interrupted. `constant` makes the arguments constants (computed while the statement is planned) or
/// values of a row (computed while the first batch is polled).
fn busy_statement(constant: bool) -> &'static str {
    let calls = (0..15).map(|k| {
        if constant {
            format!("levenshtein(repeat('a', {}), repeat('b', 3900))", 3900 + k)
        } else {
            format!("levenshtein(s, substr(t, 1, {}))", 3900 - k)
        }
    });
    let sum = calls.collect::<Vec<_>>().join(" + ");
    let text = if constant {
        format!("SELECT {sum}")
    } else {
        format!("SELECT {sum} FROM (VALUES (repeat('a', 3900), repeat('b', 3900))) AS v(s, t)")
    };
    Box::leak(text.into_boxed_str())
}

#[test]
fn the_deadline_ends_a_statement_busy_in_one_function_call() {
    let deadline = Duration::from_millis(200);
    let limits = Limits {
        deadline,
        ..Limits::default()
    };
    let mut late = vec![];
    for constant in [true, false] {
        let (took, got) = timed(limits.clone(), busy_statement(constant));
        if took >= deadline + Duration::from_secs(1) || got != Err(ErrorClass::Deadline) {
            late.push(format!(
                "constant={constant}: ended after {took:?} with {got:?}"
            ));
        }
    }
    assert!(late.is_empty(), "deadline {deadline:?}: {late:#?}");
}

#[test]
fn a_cancel_ends_a_statement_busy_in_one_function_call() {
    let sql = product(Limits::default());
    let (took, got) = within(90, async move {
        let p = sql.prepare(busy_statement(true), &[]).await.unwrap();
        let cancel = Cancel::new();
        let c = cancel.clone();
        // A thread of its own, as a cancel from another connection: the statement's worker may be busy.
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            c.cancel();
        });
        let started = Instant::now();
        let got = match p.execute(&[], cancel).await {
            Err(e) => Err(e.class()),
            Ok(mut s) => match s.next().await {
                Some(Err(e)) => Err(e.class()),
                other => Ok(other.is_some()),
            },
        };
        (started.elapsed(), got)
    });
    assert!(
        took < Duration::from_secs(1) && got == Err(ErrorClass::Cancelled),
        "cancelled after 100 ms, ended after {took:?} with {got:?}"
    );
}

#[test]
fn a_long_in_list_is_planned_within_the_deadline() {
    let deadline = Duration::from_secs(1);
    let list = (0..30_000)
        .map(|i| i.to_string())
        .collect::<Vec<_>>()
        .join(",");
    let text: &'static str = Box::leak(
        format!("SELECT count(*) FROM spans WHERE start_ns IN ({list})").into_boxed_str(),
    );
    let started = Instant::now();
    let (took, got) = timed(
        Limits {
            deadline,
            ..Limits::default()
        },
        text,
    );
    let prepare = started.elapsed() - took;
    assert!(
        took < deadline + Duration::from_secs(1),
        "30000 values: prepare took {prepare:?}, execute {took:?} with {got:?}, deadline {deadline:?}"
    );
}

#[test]
fn endless_statements_end_at_the_deadline() {
    let deadline = Duration::from_millis(300);
    let limits = Limits {
        deadline,
        ..Limits::default()
    };
    for text in [
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r) SELECT count(*) FROM r",
        "SELECT count(*) FROM generate_series(1, 9223372036854775807)",
        "SELECT count(*) FROM generate_series(1, 1000000) a, generate_series(1, 1000000) b",
    ] {
        let (took, got) = timed(limits.clone(), text);
        assert!(
            took < deadline + Duration::from_secs(2),
            "{text}: ended after {took:?} with {got:?}"
        );
        assert_eq!(got.map(|_| ()), Err(ErrorClass::Deadline), "{text}");
    }
}

/// A table `(n BIGINT)` whose every scan gives five one-row batches, one every 20 ms, and that records
/// how many of its scans were alive at once.
struct Counting {
    live: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
    /// The `state_bytes` each scan was asked for.
    budgets: Arc<std::sync::Mutex<Vec<usize>>>,
}

struct CountingIter {
    left: usize,
    live: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    schema: SchemaRef,
}

impl Iterator for CountingIter {
    type Item = Result<RecordBatch, SqlError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.left == 0 || self.stop.load(Ordering::SeqCst) {
            return None;
        }
        self.left -= 1;
        std::thread::sleep(Duration::from_millis(20));
        let columns = if self.schema.fields().is_empty() {
            vec![]
        } else {
            vec![Arc::new(Int64Array::from(vec![1])) as _]
        };
        Some(Ok(RecordBatch::try_new_with_options(
            self.schema.clone(),
            columns,
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(1)),
        )
        .unwrap()))
    }
}

impl Drop for CountingIter {
    fn drop(&mut self) {
        self.live.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Table for Counting {
    fn name(&self) -> &str {
        "c"
    }

    fn schema(&self) -> SchemaRef {
        FixedTable::schema_of(&[("n", DataType::Int64, false)])
    }

    fn hints(&self) -> TableHints {
        TableHints::default()
    }

    fn scan(&self, request: ScanRequest) -> Result<ScanIter, SqlError> {
        let now = self.live.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(now, Ordering::SeqCst);
        self.budgets.lock().unwrap().push(request.state_bytes);
        Ok(Box::new(CountingIter {
            left: 5,
            live: self.live.clone(),
            stop: request.stop,
            schema: Arc::new(self.schema().project(&request.columns).unwrap()),
        }))
    }
}

#[test]
fn one_statement_holds_a_bounded_number_of_scans_at_once() {
    let peak = Arc::new(AtomicUsize::new(0));
    let budgets = Arc::new(std::sync::Mutex::new(vec![]));
    let table = Arc::new(Counting {
        live: Arc::default(),
        peak: peak.clone(),
        budgets: budgets.clone(),
    });
    let source = TestSource::product(vec![table]);
    let limits = Limits::default();
    let sql = Sql::new(source, limits.clone());
    let count = |scans: usize| {
        let union = vec!["SELECT n FROM c"; scans].join(" UNION ALL ");
        format!("SELECT count(*) FROM ({union}) u")
    };
    // Eight scans are allowed, and share the scan state budget of the statement.
    let got = one(&sql, &count(8)).unwrap();
    assert_eq!(got, vec![vec![Some("40".into())]]);
    let peak = peak.load(Ordering::SeqCst);
    assert!(
        peak <= 8,
        "{peak} scans of one statement were alive at once"
    );
    let budgets = budgets.lock().unwrap().clone();
    assert_eq!(budgets.len(), 8);
    assert!(
        budgets.iter().sum::<usize>() <= limits.scan_state_bytes,
        "the scans were given {budgets:?} bytes of state for a budget of {}",
        limits.scan_state_bytes
    );
    // More are an ordinary error of the "too complex" kind, before anything is scanned.
    let err = one(&sql, &count(9)).unwrap_err();
    assert_eq!(err.class(), ErrorClass::TooComplex, "{err}");
}

// ---- hints never lose a row, over the real engine ----

const B: i64 = BASE;

/// Spans, logs and points at times around `BASE` and at the ends of the axis, spread over three parts and
/// the active buffer.
fn edge_world() -> World {
    let w = World::open();
    let times: Vec<i64> = vec![
        -5,
        1,
        B - 1_000,
        B - 1,
        B,
        B + 1,
        B + 999,
        B + 1_000,
        B + 1_000_000_000,
        i64::MAX - 100,
    ];
    for (group, chunk) in times.chunks(3).enumerate() {
        let mut spans = vec![];
        let mut logs = vec![];
        let mut points = vec![];
        for (i, &t) in chunk.iter().enumerate() {
            let n = group * 3 + i;
            spans.push(Sp::new(100 + n as u128, 1, t));
            spans.push(Sp::new(100 + n as u128, 2, t.saturating_add(7)));
            logs.push(Lg::new(t));
            points.push(Pt::gauge("g", n as u8 + 1, t, n as i64));
        }
        ingest_spans(&w.engine, &spans);
        ingest_logs(&w.engine, &logs);
        ingest_points(&w.engine, &points);
        if group < 3 {
            w.flush();
        }
    }
    w
}

fn set(rows: Cells) -> BTreeSet<Vec<Option<String>>> {
    rows.into_iter().collect()
}

/// Predicates on the time columns `ns` and `twin`.
fn time_predicates(ns: &str, twin: &str) -> Vec<String> {
    let b1 = B + 1;
    vec![
        format!("{ns} = {B}"),
        format!("{ns} < {B}"),
        format!("{ns} <= {B}"),
        format!("{ns} > {B}"),
        format!("{ns} >= {B}"),
        format!("{B} <= {ns}"),
        format!("{ns} BETWEEN {B} AND {b1}"),
        format!("{ns} BETWEEN {b1} AND {B}"),
        format!("{ns} NOT BETWEEN {B} AND {b1}"),
        format!("NOT ({ns} < {B})"),
        format!("{ns} < {B} OR {ns} > {}", B + 999),
        format!("{ns} IN ({B}, 1, -5)"),
        format!("{ns} = {B} AND {ns} = {b1}"),
        format!("{ns} > 1.5"),
        format!("{ns} >= 1700000000000000000.5"),
        format!("{ns} <= 1700000000000000000.5"),
        format!("{ns} < 9223372036854775808"),
        format!("{ns} > -9223372036854775809"),
        format!("{ns} >= 9223372036854775806"),
        format!("{ns} < 0"),
        format!("{ns} <= 0"),
        format!("{ns} > NULL"),
        format!("{ns} IS NULL"),
        format!("{ns} < '1700000000000000000'"),
        format!("{twin} = '2023-11-14 22:13:20+00'"),
        format!("{twin} > '2023-11-14T22:13:20Z'"),
        format!("{twin} >= '2023-11-15 03:43:20+05:30'"),
        format!("{twin} <= '2023-11-14 16:43:20-05:30'"),
        format!("{twin} < TIMESTAMP '2023-11-14 22:13:20.000000001'"),
        format!("{twin} <= '2023-11-14 22:13:20.000001'"),
        format!("{twin} < '2023-11-14 22:13:20.000001'"),
        format!("{twin} > to_timestamp_micros(1700000000000000)"),
        format!("{twin} >= to_timestamp_millis(1700000000000)"),
        format!("{twin} < to_timestamp_micros(1700000000000001)"),
        format!("{twin} > now() - INTERVAL '100 years'"),
        format!("{twin} >= DATE '2023-11-14'"),
        format!("{twin} < DATE '2023-11-15'"),
        format!("{twin} < '1970-01-01 00:00:00.000000002+00'"),
        format!("{twin} IS NULL"),
        format!("{twin} IS NOT NULL"),
        format!("{twin} AT TIME ZONE 'Asia/Kolkata' > '2023-11-15 03:43:20'"),
        format!("{twin} > '2023-11-14 22:13:20+00'::timestamptz - INTERVAL '1 microsecond'"),
        format!("{ns} >= {B} AND {twin} < '2023-11-14 22:13:20.000000002+00'"),
        format!("{ns} > {B} AND {twin} <= '2023-11-14 22:13:20+00'"),
        format!("{twin} BETWEEN '2023-11-14 22:13:20+00' AND '2023-11-14 22:13:20.000000999+00'"),
        format!("{twin} = '2023-11-14 22:13:20+00' OR {ns} = -5"),
    ]
}

#[test]
fn a_time_hint_never_changes_the_rows() {
    let w = edge_world();
    let tables = [
        (
            "spans",
            "trace_id, span_id, start_time",
            "start_ns",
            "start_time",
        ),
        ("traces", "trace_id", "start_ns", "start_time"),
        ("logs", "time_ns, time", "time_ns", "time"),
        ("metric_points", "series_id, time_ns", "time_ns", "time"),
    ];
    let mut differ = vec![];
    for (table, key, ns, twin) in tables {
        let everything = query_set(&w, &format!("SELECT {key} FROM {table}"));
        assert!(everything.len() >= 10, "{table}");
        for p in time_predicates(ns, twin) {
            let hinted = format!("SELECT {key} FROM {table} WHERE {p}");
            // A filter above a LIMIT cannot be pushed into the scan: the same rows with no hint.
            let plain =
                format!("SELECT {key} FROM (SELECT * FROM {table} LIMIT 100000000) s WHERE {p}");
            let (a, b) = (outcome(&w, &hinted), outcome(&w, &plain));
            if a != b {
                differ.push(format!("{hinted}\n  hinted {a:?}\n  plain {b:?}"));
            }
        }
    }
    assert!(differ.is_empty(), "{}", differ.join("\n"));
}

/// The rows of a statement as a set, or the class of its error.
fn outcome(w: &World, text: &str) -> Result<BTreeSet<Vec<Option<String>>>, ErrorClass> {
    let sql = w.sql.clone();
    let t = text.to_string();
    within(60, async move { answer(&sql, &t).await })
        .map(set)
        .map_err(|e| e.class())
}

fn query_set(w: &World, text: &str) -> BTreeSet<Vec<Option<String>>> {
    let sql = w.sql.clone();
    let t = text.to_string();
    set(within(60, async move { answer(&sql, &t).await }).unwrap_or_else(|e| panic!("{text}: {e}")))
}

#[test]
fn a_time_hint_from_a_parameter_never_changes_the_rows() {
    let w = edge_world();
    for (text, value) in [
        (
            "SELECT span_id, trace_id FROM spans WHERE start_ns >= $1",
            B.to_string(),
        ),
        (
            "SELECT span_id, trace_id FROM spans WHERE start_time > $1",
            "2023-11-14 22:13:20+00".to_string(),
        ),
        (
            "SELECT time_ns FROM logs WHERE time < $1",
            "2023-11-14 22:13:20.000000001+00".to_string(),
        ),
    ] {
        let sql = w.sql.clone();
        let v = value.clone();
        let hinted = within(60, async move {
            support::run_with(&sql, text, &[Some(v)])
                .await
                .map(|b| support::cells(&b))
        })
        .unwrap();
        let sql = w.sql.clone();
        let plain_text = text
            .replace(
                " FROM spans ",
                " FROM (SELECT * FROM spans LIMIT 100000000) s ",
            )
            .replace(
                " FROM logs ",
                " FROM (SELECT * FROM logs LIMIT 100000000) s ",
            );
        let plain = within(60, async move {
            support::run_with(&sql, &plain_text, &[Some(value)])
                .await
                .map(|b| support::cells(&b))
        })
        .unwrap();
        assert_eq!(set(hinted), set(plain), "{text}");
    }
}

/// A trace whose span 1 was sent twice with other content, across a flush, and a late span of it.
fn copies_world() -> World {
    let w = World::open();
    let mut first = Sp::new(7, 1, B);
    first.name = "first".into();
    ingest_spans(
        &w.engine,
        &[first.clone(), Sp::new(7, 2, B + 5), Sp::new(8, 1, B + 9)],
    );
    w.flush();
    let mut again = first.clone();
    again.name = "again".into();
    again.start = B + 3;
    ingest_spans(&w.engine, &[again]);
    w.flush();
    let mut late = Sp::new(7, 3, B - 50);
    late.name = "late".into();
    ingest_spans(&w.engine, &[late]);
    w
}

#[test]
fn the_trace_id_lookup_gives_the_rows_of_a_scan() {
    let w = copies_world();
    let id = format!("{:032x}", 7u128);
    let other = format!("{:032x}", 8u128);
    let cols = "trace_id, span_id, name, start_ns, start_time";
    for filter in [
        format!("trace_id = '{id}'"),
        format!("trace_id = '{id}' OR name = 'op-1'"),
        format!("trace_id IN ('{id}', '{other}')"),
        format!("trace_id = '{id}' AND trace_id = '{other}'"),
        format!("trace_id = upper('{id}')"),
        format!("trace_id = lower('{}')", id.to_uppercase()),
        format!("trace_id = '{id}' AND start_ns > {B}"),
        format!("trace_id = '{id}' AND name = 'first'"),
        format!("trace_id = '{id}' AND name = 'again'"),
        "trace_id IS NULL".to_string(),
        "trace_id = NULL".to_string(),
    ] {
        let hinted = query_set(&w, &format!("SELECT {cols} FROM spans WHERE {filter}"));
        let plain = query_set(
            &w,
            &format!("SELECT {cols} FROM (SELECT * FROM spans LIMIT 100000000) s WHERE {filter}"),
        );
        assert_eq!(hinted, plain, "{filter}");
    }
    // The same through a join with the summaries.
    let joined = query_set(
        &w,
        &format!(
            "SELECT s.span_id, s.name FROM spans s JOIN traces t ON s.trace_id = t.trace_id WHERE t.trace_id = '{id}'"
        ),
    );
    let plain = query_set(
        &w,
        &format!(
            "SELECT s.span_id, s.name FROM (SELECT * FROM spans LIMIT 100000000) s JOIN traces t ON s.trace_id = t.trace_id WHERE t.trace_id = '{id}'"
        ),
    );
    assert_eq!(joined, plain);
    assert_eq!(joined.len(), 3, "{joined:?}");
}

// ---- the catalog and the result columns are the README's ----

/// The columns of each table as the README lists them: name and type.
const README_COLUMNS: &[(&str, &str)] = &[
    (
        "spans",
        "trace_id text, span_id text, parent_span_id text, start_ns bigint, start_time timestamptz, \
         end_ns bigint, end_time timestamptz, name text, kind integer, status_code integer, \
         status_message text, trace_state text, flags bigint, service_name text, scope_name text, \
         scope_version text, resource_schema_url text, scope_schema_url text, operation text, \
         provider text, request_model text, response_model text, input_tokens bigint, \
         output_tokens bigint, conversation_id text, session_id text, user_id text, agent_name text, \
         tool_name text, error_type text, resource text, scope text, attrs text, events text, \
         links text, dropped_attributes_count bigint, dropped_events_count bigint, \
         dropped_links_count bigint, arrival bigint",
    ),
    (
        "traces",
        "trace_id text, start_ns bigint, start_time timestamptz, end_ns bigint, end_time timestamptz, \
         root_service text, root_name text, span_count bigint, error boolean, input_tokens bigint, \
         output_tokens bigint, models text[], session_id text, user_id text",
    ),
    (
        "logs",
        "trace_id text, span_id text, time_ns bigint, time timestamptz, time_unix_nano bigint, \
         observed_time_unix_nano bigint, observed_time timestamptz, severity_number integer, \
         severity_text text, body text, attrs text, dropped_attributes_count bigint, flags bigint, \
         event_name text, service_name text, scope_name text, scope_version text, \
         resource_schema_url text, scope_schema_url text, resource text, scope text, arrival bigint, \
         seq bigint",
    ),
    (
        "metric_series",
        "series_id text, name text, kind smallint, temporality smallint, monotonic boolean, unit text, \
         description text, metadata text, service_name text, scope_name text, scope_version text, \
         resource_schema_url text, scope_schema_url text, resource text, scope text, attrs text",
    ),
    (
        "metric_points",
        "series_id text, time_ns bigint, time timestamptz, start_ns bigint, start_time timestamptz, \
         flags bigint, int_value bigint, double_value double precision, count bigint, \
         sum double precision, min double precision, max double precision, \
         bounds double precision[], bucket_counts bigint[], scale integer, zero_count bigint, \
         zero_threshold double precision, positive_offset integer, negative_offset integer, \
         positive_counts bigint[], negative_counts bigint[], quantiles double precision[], \
         quantile_values double precision[], exemplars text",
    ),
    (
        "annotations",
        "trace_id text, span_id text, time_ns bigint, time timestamptz, name text, source text, \
         value double precision, label text, comment text, arrival bigint",
    ),
    (
        "profile_samples",
        "time timestamptz, time_ns bigint, value bigint, value_kind text, sample_type text, \
         sample_unit text, period_type text, period_unit text, period bigint, profile_id text, \
         profile_start timestamptz, duration_ns bigint, service_name text, resource text, scope text, \
         attrs text, profile_attrs text, trace_id text, span_id text, stack_id text, \
         timestamps bigint[], values bigint[], function text, functions text[], system_names text[], \
         files text[], lines bigint[], addresses text[], mapping_files text[], build_ids text[], \
         frame_types text[]",
    ),
];

#[test]
fn every_view_of_the_columns_agrees_with_the_readme() {
    let w = World::open();
    let mut differ = vec![];
    for (table, spec) in README_COLUMNS {
        let want: Vec<Vec<Option<String>>> = spec
            .split(", ")
            .map(|c| {
                let (name, ty) = c.split_once(' ').unwrap();
                let ty = ty.replace("timestamptz", "timestamp with time zone");
                vec![Some(name.to_string()), Some(ty)]
            })
            .collect();
        let schema = query_set_ordered(
            &w,
            &format!(
                "SELECT column_name, data_type FROM information_schema.columns \
                 WHERE table_name = '{table}' ORDER BY ordinal_position"
            ),
        );
        let attrs = query_set_ordered(
            &w,
            &format!(
                "SELECT a.attname, format_type(a.atttypid, a.atttypmod) FROM pg_catalog.pg_attribute a \
                 JOIN pg_catalog.pg_class c ON a.attrelid = c.oid \
                 WHERE c.relname = '{table}' AND a.attnum > 0 ORDER BY a.attnum"
            ),
        );
        let sql = w.sql.clone();
        let text = format!("SELECT * FROM {table} LIMIT 0");
        let shown: Vec<String> = within(60, async move {
            sql.prepare(&text, &[])
                .await
                .unwrap()
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect()
        });
        let want_names: Vec<String> = want.iter().map(|r| r[0].clone().unwrap()).collect();
        if schema != want {
            differ.push(format!("{table} information_schema: {schema:?}"));
        }
        if attrs != want {
            differ.push(format!("{table} pg_attribute: {attrs:?}"));
        }
        if shown != want_names {
            differ.push(format!("{table} result columns: {shown:?}"));
        }
    }
    assert!(differ.is_empty(), "{}", differ.join("\n"));
}

fn query_set_ordered(w: &World, text: &str) -> Cells {
    let sql = w.sql.clone();
    let t = text.to_string();
    within(60, async move { answer(&sql, &t).await }).unwrap_or_else(|e| panic!("{text}: {e}"))
}

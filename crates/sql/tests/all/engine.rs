//! The engine API: prepare, kinds, limits, deadline, cancel, concurrency.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use arrow_schema::DataType;
use futures::StreamExt;
use nwdb_sql::{Cancel, ErrorClass, Limits, STATEMENT_WAIT, StatementKind, Table};

use crate::support::*;

fn gen_engine(gen_table: &Arc<GenTable>, limits: Limits) -> nwdb_sql::Sql {
    let source = TestSource::new(
        vec![gen_table.clone() as Arc<dyn Table>],
        Default::default(),
    );
    engine(source, limits)
}

#[test]
fn default_limits() {
    let l = Limits::default();
    assert_eq!(l.memory_bytes, 256 << 20);
    assert_eq!(l.deadline, Duration::from_secs(60));
    assert_eq!(l.max_statements, 8);
    assert_eq!(l.scan_state_bytes, 64 << 20);
}

#[tokio::test]
async fn prepare_gives_schema_and_parameters_without_running() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
    let (sql, source) = product_engine();
    let p = sql
        .prepare(
            "SELECT service_name, kind, start_time FROM spans WHERE kind = $1 AND service_name = $2",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(p.kind(), StatementKind::Query);
    assert_eq!(p.parameter_types(), &[DataType::Int32, DataType::Utf8]);
    let schema = p.schema();
    let cols: Vec<_> = schema
        .fields()
        .iter()
        .map(|f| (f.name().as_str(), f.data_type().clone()))
        .collect();
    assert_eq!(
        cols,
        vec![
            ("service_name", DataType::Utf8),
            ("kind", DataType::Int32),
            ("start_time", utc()),
        ]
    );
    assert_eq!(source.requests.count(), 0, "prepare must not scan");
    })
    .await
    .expect("test hung");
}

#[tokio::test]
async fn parameter_hints_only_fill_what_the_planner_cannot_infer() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        let (sql, _) = product_engine();
        let p = sql
            .prepare(
                "SELECT $1 IS NULL, $2 IS NULL",
                &[Some(DataType::Int64), None],
            )
            .await
            .unwrap();
        assert_eq!(p.parameter_types(), &[DataType::Int64, DataType::Utf8]);
        // The planner knows `kind` is an int: a text hint does not override it.
        let p = sql
            .prepare(
                "SELECT 1 FROM spans WHERE kind = $1",
                &[Some(DataType::Utf8)],
            )
            .await
            .unwrap();
        assert_eq!(p.parameter_types(), &[DataType::Int32]);
    })
    .await
    .expect("test hung");
}

#[tokio::test]
async fn text_parameters_are_converted_to_the_planned_types() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        let (sql, _) = product_engine();
        let got = run_with(
            &sql,
            "SELECT span_id FROM spans WHERE kind = $1 AND service_name = $2 ORDER BY 1",
            &[Some("1".into()), Some("svc".into())],
        )
        .await
        .unwrap();
        assert_eq!(cells(&got), vec![vec![Some("spans-span_id-1".into())]]);
        // NULL parameter, wrong count, bad text.
        let got = run_with(&sql, "SELECT $1 IS NULL", &[None]).await.unwrap();
        assert_eq!(cells(&got), vec![vec![Some("true".into())]]);
        let e = run_with(&sql, "SELECT 1 FROM spans WHERE kind = $1", &[])
            .await
            .unwrap_err();
        assert_eq!(e.class(), ErrorClass::Syntax);
        let e = run_with(
            &sql,
            "SELECT 1 FROM spans WHERE kind = $1",
            &[Some("many".into())],
        )
        .await
        .unwrap_err();
        // A value that does not convert is an error of the data, as in PostgreSQL (22P02).
        assert_eq!(e.class(), ErrorClass::DataException);
    })
    .await
    .expect("test hung");
}

#[tokio::test]
async fn statement_kinds() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        let (sql, _) = product_engine();
        for (text, kind) in [
            ("SELECT 1", StatementKind::Query),
            ("SELECT 1;", StatementKind::Query),
            ("", StatementKind::Empty),
            ("-- ping", StatementKind::Empty),
            ("/* nothing */ ;", StatementKind::Empty),
            ("SET application_name = 'x'", StatementKind::Set),
            ("SET extra_float_digits = 3", StatementKind::Set),
            ("SET LOCAL search_path TO public", StatementKind::Set),
            ("RESET application_name", StatementKind::Set),
            ("DISCARD ALL", StatementKind::Set),
            ("BEGIN", StatementKind::Begin),
            ("START TRANSACTION", StatementKind::Begin),
            ("COMMIT", StatementKind::Commit),
            ("END", StatementKind::Commit),
            ("ROLLBACK", StatementKind::Rollback),
            ("SHOW server_version", StatementKind::Query),
        ] {
            let p = sql
                .prepare(text, &[])
                .await
                .unwrap_or_else(|e| panic!("{text}: {e}"));
            assert_eq!(p.kind(), kind, "{text}");
            if kind != StatementKind::Query {
                assert!(p.schema().fields().is_empty(), "{text}");
                // The caller answers these; running one is a mistake.
                let e = p
                    .execute(&[], Cancel::new())
                    .await
                    .err()
                    .expect("not executable");
                assert_eq!(e.class(), ErrorClass::Internal, "{text}");
            }
        }
    })
    .await
    .expect("test hung");
}

#[tokio::test]
async fn show_reads_the_fixed_settings() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        let (sql, _) = product_engine();
        assert_eq!(
            scalar(&sql, "SHOW server_version").await.unwrap(),
            nwdb_sql::SERVER_VERSION
        );
        assert_eq!(scalar(&sql, "SHOW search_path").await.unwrap(), "public");
        assert_eq!(scalar(&sql, "show timezone").await.unwrap(), "UTC");
        assert_eq!(
            names(&run(&sql, "SHOW server_version").await.unwrap()),
            vec!["server_version"]
        );
        assert_eq!(
            error_class(&sql, "SHOW ALL").await,
            ErrorClass::FeatureNotSupported
        );
    })
    .await
    .expect("test hung");
}

#[tokio::test]
async fn error_classes() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        let (sql, _) = product_engine();
        for (text, class) in [
            ("SELEC 1", ErrorClass::Syntax),
            ("SELECT (1", ErrorClass::Syntax),
            ("SELECT * FROM nosuch", ErrorClass::UndefinedTable),
            ("SELECT nosuch FROM spans", ErrorClass::UndefinedColumn),
            ("SELECT nosuch_fn(1)", ErrorClass::UndefinedFunction),
            (
                "SELECT * FROM spans s, spans t WHERE trace_id = 'x'",
                ErrorClass::Syntax,
            ),
            ("SELECT 'a' + 1", ErrorClass::Syntax),
        ] {
            assert_eq!(error_class(&sql, text).await, class, "{text}");
        }
    })
    .await
    .expect("test hung");
}

#[tokio::test]
async fn statement_is_called_once_per_execution_for_all_its_tables() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
    let (sql, source) = product_engine();
    // Not a join: a join that ends early drops the stream of a scan that has not started, so its request is a race.
    let p = sql.prepare("SELECT count(*) FROM spans UNION ALL SELECT count(*) FROM logs UNION ALL SELECT count(*) FROM traces", &[])
        .await
        .unwrap();
    let before = source.calls.load(Ordering::SeqCst);
    let mut s = p.execute(&[], Cancel::new()).await.unwrap();
    while let Some(b) = s.next().await {
        b.unwrap();
    }
    assert_eq!(source.calls.load(Ordering::SeqCst) - before, 1);
    assert_eq!(source.requests.count(), 3);
    })
    .await
    .expect("test hung");
}

#[tokio::test(flavor = "multi_thread")]
async fn deadline_stops_a_statement_while_rows_are_streaming() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        let gen_table = Arc::new(GenTable::endless("gen"));
        let limits = Limits {
            deadline: Duration::from_millis(400),
            ..Limits::default()
        };
        let sql = gen_engine(&gen_table, limits);
        let p = sql.prepare("SELECT n, s FROM gen", &[]).await.unwrap();
        let started = Instant::now();
        let mut stream = p.execute(&[], Cancel::new()).await.unwrap();
        let mut batches = 0;
        let err = loop {
            match stream.next().await.expect("an error, not the end") {
                Ok(_) => batches += 1,
                Err(e) => break e,
            }
        };
        assert_eq!(err.class(), ErrorClass::Deadline);
        assert!(
            batches >= 3,
            "rows must have been flowing: {batches} batches"
        );
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "{:?}",
            started.elapsed()
        );
        assert!(
            stream.next().await.is_none(),
            "the stream ends after the error"
        );
        // The scan is told and stops without finishing.
        let t = Instant::now();
        while !gen_table.stats.ended.load(Ordering::SeqCst) {
            assert!(t.elapsed() < Duration::from_secs(5));
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(!gen_table.stats.finished.load(Ordering::SeqCst));
    })
    .await
    .expect("test hung");
}

#[tokio::test(flavor = "multi_thread")]
async fn deadline_stops_a_statement_that_has_no_rows_yet() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        // An aggregate returns nothing until the scan ends, which it never does.
        let gen_table = Arc::new(GenTable::endless("gen"));
        let limits = Limits {
            deadline: Duration::from_millis(300),
            ..Limits::default()
        };
        let sql = gen_engine(&gen_table, limits);
        let started = Instant::now();
        let e = run(&sql, "SELECT count(*) FROM gen").await.unwrap_err();
        assert_eq!(e.class(), ErrorClass::Deadline);
        assert!(started.elapsed() < Duration::from_secs(3));
    })
    .await
    .expect("test hung");
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_stops_a_statement_while_rows_are_streaming() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        let gen_table = Arc::new(GenTable::endless("gen"));
        let sql = gen_engine(&gen_table, Limits::default());
        let p = sql.prepare("SELECT n FROM gen", &[]).await.unwrap();
        let cancel = Cancel::new();
        let mut stream = p.execute(&[], cancel.clone()).await.unwrap();
        stream.next().await.unwrap().unwrap();
        let c = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            c.cancel();
        });
        let started = Instant::now();
        let err = loop {
            if let Err(e) = stream.next().await.unwrap() {
                break e;
            }
        };
        assert_eq!(err.class(), ErrorClass::Cancelled);
        assert!(started.elapsed() < Duration::from_secs(2));
        // A statement cancelled before it starts is cancelled at its first poll.
        let already = Cancel::new();
        already.cancel();
        let mut stream = p.execute(&[], already).await.unwrap();
        assert_eq!(
            stream.next().await.unwrap().unwrap_err().class(),
            ErrorClass::Cancelled
        );
    })
    .await
    .expect("test hung");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_statement_over_the_cap_waits_then_fails_and_a_freed_slot_works() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        let gen_table = Arc::new(GenTable::endless("gen"));
        let limits = Limits {
            max_statements: 1,
            ..Limits::default()
        };
        let sql = gen_engine(&gen_table, limits);
        let p = sql.prepare("SELECT n FROM gen", &[]).await.unwrap();
        let mut first = p.execute(&[], Cancel::new()).await.unwrap();
        first.next().await.unwrap().unwrap();
        let t = Instant::now();
        let e = p
            .execute(&[], Cancel::new())
            .await
            .err()
            .expect("over the cap");
        assert_eq!(e.class(), ErrorClass::ResourceLimit);
        assert!(
            t.elapsed() >= STATEMENT_WAIT - Duration::from_millis(50)
                && t.elapsed() < STATEMENT_WAIT * 4,
            "waited {:?}",
            t.elapsed()
        );
        // Dropping the first statement frees its slot.
        drop(first);
        let mut again = p.execute(&[], Cancel::new()).await.unwrap();
        again.next().await.unwrap().unwrap();
    })
    .await
    .expect("test hung");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slot_freed_while_waiting_is_taken() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        let gen_table = Arc::new(GenTable::endless("gen"));
        let limits = Limits {
            max_statements: 1,
            ..Limits::default()
        };
        let sql = gen_engine(&gen_table, limits);
        let p = Arc::new(sql.prepare("SELECT n FROM gen", &[]).await.unwrap());
        let first = p.execute(&[], Cancel::new()).await.unwrap();
        let p2 = p.clone();
        let waiter = tokio::spawn(async move { p2.execute(&[], Cancel::new()).await.map(|_| ()) });
        tokio::time::sleep(Duration::from_millis(200)).await;
        drop(first);
        waiter
            .await
            .unwrap()
            .expect("the waiting statement gets the slot");
    })
    .await
    .expect("test hung");
}

/// Set, to the temporary directory of the process, in the process that runs the statements of the
/// test below.
const OWN_TMPDIR: &str = "NWDB_TEST_OWN_TMPDIR";

#[tokio::test(flavor = "multi_thread")]
async fn memory_over_the_limit_is_an_error_and_never_spills() {
    // The temporary directory is shared with every test that runs at the same time, so the statements
    // run in a process of their own, whose temporary directory nothing else writes to.
    let Some(own) = std::env::var_os(OWN_TMPDIR) else {
        let own = tempfile::tempdir().unwrap();
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "engine::memory_over_the_limit_is_an_error_and_never_spills",
            ])
            .env("TMPDIR", own.path())
            .env(OWN_TMPDIR, own.path())
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success() && text.contains("1 passed"),
            "{text}{}",
            String::from_utf8_lossy(&out.stderr)
        );
        return;
    };
    assert_eq!(std::env::temp_dir(), std::path::Path::new(&own));
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        // 400k distinct strings: far more than 2 MiB of operator state.
        let gen_table = Arc::new(GenTable::new("gen", 50, 8192, Duration::ZERO));
        let limits = Limits {
            memory_bytes: 2 << 20,
            ..Limits::default()
        };
        let sql = gen_engine(&gen_table, limits);
        // Creating an entry moves this time even if the entry is removed again. The pause is longer
        // than the step of the file system's clock.
        let written = || std::fs::metadata(&own).unwrap().modified().unwrap();
        let before = written();
        tokio::time::sleep(Duration::from_millis(50)).await;
        for (text, what) in [
            ("SELECT s, count(*) FROM gen GROUP BY s", "an aggregate"),
            ("SELECT s FROM gen ORDER BY s DESC", "a sort"),
            ("SELECT count(DISTINCT s) FROM gen", "an aggregate"),
        ] {
            let e = run(&sql, text).await.unwrap_err();
            assert_eq!(e.class(), ErrorClass::ResourceLimit, "{text}: {e}");
            assert!(
                e.message().starts_with(&format!(
                    "the statement needed more memory for {what} than its memory limit"
                )) && e
                    .message()
                    .ends_with(" allows: add a LIMIT or a WHERE, or select fewer columns"),
                "{text}: {e}"
            );
            assert!(!e.message().contains('\n'), "{text}: {e}");
        }
        assert_eq!(
            written(),
            before,
            "a temporary file or directory was created"
        );
        // The same statement with room works.
        let gen_table = Arc::new(GenTable::new("gen", 50, 8192, Duration::ZERO));
        let sql = gen_engine(&gen_table, Limits::default());
        assert_eq!(
            scalar(
                &sql,
                "SELECT count(*) FROM (SELECT s, count(*) FROM gen GROUP BY s) t"
            )
            .await
            .unwrap(),
            "409600"
        );
    })
    .await
    .expect("test hung");
}

#[tokio::test]
async fn errors_of_the_parser_are_sentences_and_copy_is_refused() {
    let (sql, _) = product_engine();
    let e = run(&sql, "selec * form spans").await.unwrap_err();
    assert_eq!(e.class(), ErrorClass::Syntax);
    assert_eq!(
        e.message(),
        "syntax error: expected an SQL statement, found: selec at line 1, column 1"
    );
    let e = run(&sql, "SELECT 'abc").await.unwrap_err();
    assert_eq!(e.class(), ErrorClass::Syntax);
    assert!(e.message().starts_with("syntax error: "), "{e}");
    for text in [
        "copy spans to stdout",
        "COPY (select 1) TO STDOUT",
        "copy spans from stdin;",
        "  /* c */ COPY spans TO 'x.csv'",
    ] {
        let e = run(&sql, text).await.unwrap_err();
        assert_eq!(e.class(), ErrorClass::ReadOnly, "{text}");
        assert!(e.message().starts_with("COPY is refused"), "{text}: {e}");
    }
    // A column or a string that is called copy is no COPY statement.
    assert_eq!(scalar(&sql, "SELECT 'copy'").await.unwrap(), "copy");
}

#[tokio::test]
async fn every_statement_gets_a_fresh_session() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        let (sql, _) = product_engine();
        // The planner state of one statement is not visible in the next: a failed read-only attempt
        // leaves nothing behind, and parameters do not leak.
        assert!(
            run(&sql, "CREATE TABLE sneaky AS SELECT 1 AS x")
                .await
                .is_err()
        );
        assert_eq!(
            error_class(&sql, "SELECT * FROM sneaky").await,
            ErrorClass::UndefinedTable
        );
    })
    .await
    .expect("test hung");
}

#[tokio::test]
async fn one_engine_runs_statements_from_many_tasks() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        let (sql, _) = product_engine();
        let mut tasks = vec![];
        for i in 0..16 {
            let sql = sql.clone();
            tasks.push(tokio::spawn(async move {
                scalar(&sql, &format!("SELECT count(*) + {i} FROM spans"))
                    .await
                    .unwrap()
            }));
        }
        for (i, t) in tasks.into_iter().enumerate() {
            assert_eq!(t.await.unwrap(), (3 + i).to_string());
        }
    })
    .await
    .expect("test hung");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_finished_statement_frees_its_slot_before_its_stream_is_dropped() {
    let gen_table = Arc::new(GenTable::new("gen", 2, 10, Duration::ZERO));
    let limits = Limits {
        max_statements: 1,
        ..Limits::default()
    };
    let sql = gen_engine(&gen_table, limits);
    let p = sql.prepare("SELECT n FROM gen", &[]).await.unwrap();
    let mut first = p.execute(&[], Cancel::new()).await.unwrap();
    while first.next().await.is_some() {}
    // `first` is still alive, but it has ended: the slot is free at once.
    let t = Instant::now();
    let mut second = p.execute(&[], Cancel::new()).await.unwrap();
    assert!(t.elapsed() < STATEMENT_WAIT / 2, "waited {:?}", t.elapsed());
    while second.next().await.is_some() {}
    drop(first);
}

/// A table whose scan panics.
struct PanicTable;

impl Table for PanicTable {
    fn name(&self) -> &str {
        "boom"
    }
    fn schema(&self) -> arrow_schema::SchemaRef {
        FixedTable::schema_of(&[("n", DataType::Int64, false)])
    }
    fn hints(&self) -> nwdb_sql::TableHints {
        Default::default()
    }
    fn scan(
        &self,
        _request: nwdb_sql::ScanRequest,
    ) -> Result<nwdb_sql::ScanIter, nwdb_sql::SqlError> {
        panic!("the scan went wrong")
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panic_in_a_statement_is_an_internal_error_and_the_engine_goes_on() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let source = TestSource::new(
            vec![Arc::new(PanicTable) as Arc<dyn Table>],
            Default::default(),
        );
        let limits = Limits {
            max_statements: 1,
            ..Limits::default()
        };
        let sql = engine(source, limits);
        // Run on a task of its own: a panic that spread would end the task.
        let first = {
            let sql = sql.clone();
            tokio::spawn(async move { run(&sql, "SELECT n FROM boom").await })
        };
        let err = first.await.expect("the statement panicked").unwrap_err();
        assert_eq!(err.class(), ErrorClass::Internal, "{err}");
        // The only slot is free again and the same engine answers.
        let t = Instant::now();
        assert_eq!(scalar(&sql, "SELECT 1 + 1").await.as_deref(), Some("2"));
        assert!(t.elapsed() < STATEMENT_WAIT / 2, "waited {:?}", t.elapsed());
        assert_eq!(
            error_class(&sql, "SELECT n FROM boom").await,
            ErrorClass::Internal
        );
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn regclass_of_an_unknown_name_is_an_undefined_table() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (sql, _) = product_engine();
        assert_eq!(
            error_class(&sql, "SELECT 'nosuch'::regclass::oid").await,
            ErrorClass::UndefinedTable
        );
    })
    .await
    .unwrap();
}

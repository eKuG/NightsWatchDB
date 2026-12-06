//! The simple query protocol: statement splitting, control statements, transaction status, errors.

use std::time::{Duration, Instant};

use nwdb_sql::Limits;

use super::client::*;
use super::fixtures::*;

#[tokio::test(flavor = "multi_thread")]
async fn several_statements_run_in_order() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        let r = c.simple("select 1 as a; select 'two' as b, 2 as c").await;
        let sets = r.sets();
        assert_eq!(sets.len(), 2, "{}", r.tags());
        assert_eq!(sets[0].fields[0].name, "a");
        assert_eq!(text(&sets[0].rows[0][0]).as_deref(), Some("1"));
        assert_eq!(sets[0].tag, "SELECT 1");
        assert_eq!(sets[1].fields.len(), 2);
        assert_eq!(text(&sets[1].rows[0][0]).as_deref(), Some("two"));
        // One ReadyForQuery for the whole text.
        assert_eq!(r.tags().matches('Z').count(), 1);
        assert_eq!(r.tags(), "TDCTDCZ");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_semicolon_in_a_literal_a_name_or_a_comment_does_not_split() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        let r = c.simple("select 'a;b' as x").await;
        assert_eq!(r.first_column(), ["a;b"]);
        let r = c.simple("select 'it''s;ok' as x; select 2").await;
        assert_eq!(r.sets().len(), 2);
        assert_eq!(r.sets()[0].rows[0][0], Some(b"it's;ok".to_vec()));
        let r = c.simple("select 1 as \"x;y\"; select 2").await;
        assert_eq!(r.sets().len(), 2);
        assert_eq!(r.sets()[0].fields[0].name, "x;y");
        // The text of a comment is not run, and a comment does not hide the next `;`.
        let r = c
            .simple("select 1 -- ; select 99\n; /* ; select 98 ; */ select 2 as two /* ; */")
            .await;
        assert!(r.errors().is_empty(), "{:?}", r.errors());
        assert_eq!(
            r.sets()
                .iter()
                .map(|s| text(&s.rows[0][0]).unwrap())
                .collect::<Vec<_>>(),
            ["1", "2"]
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_error_stops_the_rest_of_the_text() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        let r = c
            .simple("select 1; select * from nosuchtable; select 3")
            .await;
        assert_eq!(r.sets().len(), 1, "the first statement answered");
        assert_eq!(r.code().as_deref(), Some("42P01"));
        assert_eq!(r.tags(), "TDCEZ", "nothing after the error");
        // Same for a statement that fails to parse.
        let r = c.simple("select 1; selec 2; select 3").await;
        assert_eq!(r.code().as_deref(), Some("42601"));
        assert_eq!(r.sets().len(), 1);
        // And the connection is fine afterwards.
        assert_eq!(c.col("select 7").await, ["7"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn empty_and_comment_only_text_is_an_empty_query() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        for text in ["", ";", " ; ; ", "-- only a comment", "/* c */", "-- c\n;"] {
            let r = c.simple(text).await;
            assert_eq!(r.tags(), "IZ", "{text:?}");
        }
        // Empty statements between real ones are skipped without an answer of their own.
        let r = c.simple("select 1;;select 2;").await;
        assert_eq!(r.tags(), "TDCTDCZ");
        let r = c.simple("select 1; -- trailing\n").await;
        assert_eq!(r.tags(), "TDCZ");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn control_statements_give_their_command_tags() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        let cases = [
            ("set application_name = 'x'", "SET"),
            ("set time zone 'UTC'", "SET"),
            ("reset application_name", "RESET"),
            ("discard all", "DISCARD ALL"),
            ("begin", "BEGIN"),
            ("commit", "COMMIT"),
            ("start transaction", "START TRANSACTION"),
            ("end", "COMMIT"),
            ("begin", "BEGIN"),
            ("rollback", "ROLLBACK"),
            ("begin", "BEGIN"),
            ("abort", "ROLLBACK"),
        ];
        for (sql, tag) in cases {
            let r = c.simple(sql).await;
            assert_eq!(r.command_tags(), [tag], "{sql}");
            assert!(r.errors().is_empty(), "{sql}: {:?}", r.errors());
        }
        // The engine's own options are refused, not acknowledged.
        let r = c.simple("set datafusion.execution.batch_size = 1").await;
        assert_eq!(r.code().as_deref(), Some("25006"));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_transaction_status_byte_follows_postgresql() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        assert_eq!(c.simple("select 1").await.status(), b'I');
        assert_eq!(c.simple("begin").await.status(), b'T');
        assert_eq!(c.simple("select 1").await.status(), b'T');
        assert_eq!(c.simple("set application_name = 'a'").await.status(), b'T');
        // An error inside a block fails the block; everything but its end is refused.
        let r = c.simple("select * from nosuchtable").await;
        assert_eq!((r.code().as_deref(), r.status()), (Some("42P01"), b'E'));
        let r = c.simple("select 1").await;
        assert_eq!((r.code().as_deref(), r.status()), (Some("25P02"), b'E'));
        assert_eq!(c.simple("rollback").await.status(), b'I');
        assert_eq!(c.col("select 5").await, ["5"]);
        // COMMIT of a failed block rolls it back and says so.
        c.simple("begin").await;
        c.simple("select nosuchcolumn from spans").await;
        let r = c.simple("commit").await;
        assert_eq!(
            (r.command_tags(), r.status()),
            (vec!["ROLLBACK".to_string()], b'I')
        );
        // The status is the one at the end of the text.
        assert_eq!(c.simple("begin; select 1").await.status(), b'T');
        assert_eq!(c.simple("commit; select 1").await.status(), b'I');
        // BEGIN inside a block, COMMIT outside one: PostgreSQL warns and carries on.
        c.simple("begin").await;
        let r = c.simple("begin").await;
        assert_eq!((r.notices()[0].0.as_str(), r.status()), ("25001", b'T'));
        c.simple("commit").await;
        let r = c.simple("commit").await;
        assert_eq!((r.notices()[0].0.as_str(), r.status()), ("25P01", b'I'));
        // Nothing else changes: the database stays read-only inside a block.
        c.simple("begin").await;
        let r = c.simple("insert into spans values (1)").await;
        assert_eq!(r.code().as_deref(), Some("25006"));
        c.simple("rollback").await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn errors_carry_the_sqlstate_of_their_class() {
    limited(60, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        let cases = [
            ("selec 1", "42601"),
            ("select 1 +", "42601"),
            ("select * from nosuchtable", "42P01"),
            ("select nosuchcolumn from spans", "42703"),
            ("select nosuchfunction(1)", "42883"),
            ("show all", "0A000"),
            ("insert into spans values (1)", "25006"),
            ("create table t (a int)", "25006"),
            ("drop table spans", "25006"),
            ("copy spans to '/tmp/out'", "25006"),
            ("select * from badcols", "XX000"),
            ("select * from badpath", "XX000"),
        ];
        for (sql, code) in cases {
            let r = c.simple(sql).await;
            assert_eq!(r.code().as_deref(), Some(code), "{sql}: {:?}", r.errors());
            assert_eq!(r.tags().chars().last(), Some('Z'));
        }
        // The connection survived every one of them.
        assert_eq!(c.col("select 1").await, ["1"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn error_messages_name_no_host_path() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        let r = c.simple("select * from badpath").await;
        let m = r.error_message();
        assert!(m.contains("permission denied"), "{m}");
        assert!(
            !m.contains("/var") && !m.contains("part-0001"),
            "a host path reached the client: {m}"
        );
        for sql in [
            "select * from '/etc/passwd'",
            "select * from read_parquet('/data/x.parquet')",
            "copy spans to '/tmp/out.csv'",
        ] {
            let m = c.simple(sql).await.error_message();
            assert!(
                !m.contains("/etc") && !m.contains("/data") && !m.contains("/tmp"),
                "{sql}: {m}"
            );
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn limit_errors_have_their_own_codes() {
    limited(60, async {
        let limits = Limits {
            memory_bytes: 1 << 20,
            deadline: Duration::from_secs(3),
            max_statements: 1,
            ..Limits::default()
        };
        let srv = start_with(limits, |_| {}).await;
        let mut c = Client::connect(srv.addr).await;
        // Memory.
        let r = c.simple("select n, count(*) from big group by n").await;
        assert_eq!(r.code().as_deref(), Some("53200"), "{:?}", r.errors());
        // Too many statements at once: the second waits a second for the slot, then fails.
        let mut a = Client::connect(srv.addr).await;
        a.send_raw(&q("select count(*) from slow")).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        let r = c.simple("select 1").await;
        assert_eq!(r.code().as_deref(), Some("53400"), "{:?}", r.errors());
        // The deadline, with the message PostgreSQL gives for a statement timeout.
        let t = Instant::now();
        let r = a.until_ready().await;
        assert_eq!(r.code().as_deref(), Some("57014"));
        assert_eq!(
            r.error_message(),
            "canceling statement due to statement timeout"
        );
        assert!(t.elapsed() < Duration::from_secs(5));
        eventually(Duration::from_secs(5), "the scan ended", || {
            srv.slow.ended.load(std::sync::atomic::Ordering::SeqCst)
        })
        .await;
    })
    .await;
}

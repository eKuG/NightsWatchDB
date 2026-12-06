//! The extended query protocol.

use super::client::*;
use super::fixtures::*;

const SYNC: u8 = b'S';

#[tokio::test(flavor = "multi_thread")]
async fn describe_before_execution_runs_nothing() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        c.send_all(&[
            parse(
                "s1",
                "SELECT service_name, kind, start_time FROM spans WHERE kind = $1 AND service_name = $2",
                &[],
            ),
            describe(SYNC, "s1"),
            sync(),
        ])
        .await;
        let r = c.until_ready().await;
        assert_eq!(r.tags(), "1tTZ");
        assert_eq!(r.parameter_oids(), [23, 25]);
        let f = r.fields();
        assert_eq!(
            f.iter().map(|f| f.name.as_str()).collect::<Vec<_>>(),
            ["service_name", "kind", "start_time"]
        );
        assert_eq!(f.iter().map(|f| f.oid).collect::<Vec<_>>(), [25, 23, 1184]);
        assert_eq!(srv.source.requests.count(), 0, "nothing was scanned");
        // Describe of a portal, before Execute, gives the same columns in the formats of Bind.
        c.send_all(&[
            bind("p", "s1", &[], &[Some(b"1"), Some(b"svc")], &[0, 1, 1]),
            describe(b'P', "p"),
            sync(),
        ])
        .await;
        let r = c.until_ready().await;
        assert_eq!(r.tags(), "2TZ");
        assert_eq!(
            r.fields().iter().map(|f| f.format).collect::<Vec<_>>(),
            [0, 1, 1]
        );
        assert_eq!(srv.source.requests.count(), 0);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn control_statements_describe_as_no_data() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        c.send_all(&[
            parse("", "set application_name = 'x'", &[]),
            describe(b'S', ""),
            bind("", "", &[], &[], &[]),
            describe(b'P', ""),
            execute("", 0),
            sync(),
        ])
        .await;
        let r = c.until_ready().await;
        assert_eq!(r.tags(), "1tn2nCZ");
        assert_eq!(r.command_tags(), ["SET"]);
        // An empty statement.
        c.send_all(&[
            parse("", " ; ", &[]),
            bind("", "", &[], &[], &[]),
            execute("", 0),
            sync(),
        ])
        .await;
        assert_eq!(c.until_ready().await.tags(), "12IZ");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn named_and_unnamed_statements_with_parameters() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        // Parameter types given: they are what Describe reports.
        c.send_all(&[
            parse("named", "select $1 as a, $2 as b", &[20, 25]),
            describe(b'S', "named"),
            bind("", "named", &[], &[Some(b"42"), Some(b"text")], &[]),
            execute("", 0),
            bind("again", "named", &[], &[Some(b"-1"), None], &[]),
            execute("again", 0),
            sync(),
        ])
        .await;
        let r = c.until_ready().await;
        assert_eq!(r.parameter_oids(), [20, 25]);
        let sets = r.sets();
        assert_eq!(text(&sets[0].rows[0][0]).as_deref(), Some("42"));
        assert_eq!(text(&sets[0].rows[0][1]).as_deref(), Some("text"));
        assert_eq!(text(&sets[1].rows[0][0]).as_deref(), Some("-1"));
        assert_eq!(sets[1].rows[0][1], None, "a NULL parameter");
        // No types given and nothing to infer them from: text.
        c.send_all(&[parse("", "select $1 as a", &[]), describe(b'S', ""), sync()])
            .await;
        assert_eq!(c.until_ready().await.parameter_oids(), [25]);
        // The planner infers from the comparison.
        let r = c
            .ext("select count(*) from spans where kind = $1", &["1"])
            .await;
        assert_eq!(r.rows().len(), 1);
        // Closing a statement makes it unknown; closing something unknown is not an error.
        c.send_all(&[
            close(b'S', "named"),
            close(b'S', "named"),
            close(b'P', "nosuch"),
            sync(),
        ])
        .await;
        assert_eq!(c.until_ready().await.tags(), "333Z");
        c.send_all(&[bind("", "named", &[], &[Some(b"1"), None], &[]), sync()])
            .await;
        let r = c.until_ready().await;
        assert_eq!(r.code().as_deref(), Some("26000"));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_portal_is_fetched_in_pieces() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        let mut msgs = vec![
            parse("", "select n from gen", &[]),
            bind("", "", &[], &[], &[]),
        ];
        for _ in 0..5 {
            msgs.push(execute("", 700));
        }
        msgs.push(execute("", 700));
        msgs.push(sync());
        c.send_all(&msgs).await;
        let r = c.until_ready().await;
        let sets = r.sets();
        let tags: Vec<_> = sets.iter().map(|s| s.tag.as_str()).collect();
        assert_eq!(
            tags,
            [
                "suspended",
                "suspended",
                "suspended",
                "suspended",
                "SELECT 200",
                "SELECT 0"
            ]
        );
        let sizes: Vec<_> = sets.iter().map(|s| s.rows.len()).collect();
        assert_eq!(sizes, [700, 700, 700, 700, 200, 0]);
        // Each piece continues where the last one stopped.
        let n: Vec<i64> = r
            .rows()
            .iter()
            .map(|row| row[0].as_ref().unwrap().parse().unwrap())
            .collect();
        assert_eq!(n, (0..3000).collect::<Vec<i64>>());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_suspended_portal_lives_across_sync_and_other_statements() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        c.send_all(&[
            parse("q", "select n from gen", &[]),
            bind("p", "q", &[], &[], &[]),
            execute("p", 1000),
            sync(),
        ])
        .await;
        let r = c.until_ready().await;
        assert_eq!(r.sets()[0].tag, "suspended");
        // A different statement in between does not disturb it.
        assert_eq!(c.col("select 1").await, ["1"]);
        c.send_all(&[execute("p", 1500), sync()]).await;
        let r = c.until_ready().await;
        assert_eq!(r.rows().len(), 1500);
        assert_eq!(text(&r.sets()[0].rows[0][0]).as_deref(), Some("1000"));
        c.send_all(&[execute("p", 0), sync()]).await;
        let r = c.until_ready().await;
        assert_eq!(r.rows().len(), 500);
        assert_eq!(r.command_tags(), ["SELECT 500"]);
        // The slot of the statement was given back when it finished.
        assert_eq!(c.col("select 2").await, ["2"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_limit_equal_to_the_rows_still_ends_with_an_empty_continuation() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        c.send_all(&[
            parse("", "select trace_id from traces", &[]),
            bind("", "", &[], &[], &[]),
            execute("", 2),
            execute("", 2),
            sync(),
        ])
        .await;
        let r = c.until_ready().await;
        let sets = r.sets();
        assert_eq!(sets[0].rows.len(), 2);
        assert_eq!(sets[0].tag, "suspended");
        assert_eq!((sets[1].rows.len(), sets[1].tag.as_str()), (0, "SELECT 0"));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn only_one_portal_stays_suspended() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        c.send_all(&[
            parse("q", "select n from gen", &[]),
            bind("p1", "q", &[], &[], &[]),
            bind("p2", "q", &[], &[], &[]),
            execute("p1", 10),
            execute("p2", 10),
            sync(),
        ])
        .await;
        let r = c.until_ready().await;
        assert_eq!(r.code().as_deref(), Some("53400"));
        // The first one is untouched by the refusal.
        c.send_all(&[execute("p1", 5), sync()]).await;
        let r = c.until_ready().await;
        assert_eq!(text(&r.sets()[0].rows[0][0]).as_deref(), Some("10"));
        // Closing the suspended portal makes room.
        c.send_all(&[close(b'P', "p1"), execute("p2", 10), sync()])
            .await;
        let r = c.until_ready().await;
        assert!(r.errors().is_empty(), "{:?}", r.errors());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn after_an_error_everything_is_skipped_until_sync() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        c.send_all(&[
            parse("bad", "selec 1", &[]),
            parse("good", "select 1", &[]),
            bind("p", "good", &[], &[], &[]),
            execute("p", 0),
            describe(b'S', "good"),
            sync(),
        ])
        .await;
        let r = c.until_ready().await;
        assert_eq!(r.tags(), "EZ", "nothing between the error and Sync");
        assert_eq!(r.code().as_deref(), Some("42601"));
        // The statement after the error was skipped, not run.
        c.send_all(&[bind("p", "good", &[], &[], &[]), sync()])
            .await;
        assert_eq!(c.until_ready().await.code().as_deref(), Some("26000"));
        // A later Sync is answered once, and normal service resumes.
        assert_eq!(c.col("select 3").await, ["3"]);
        // Inside a transaction block the error leaves it failed.
        c.simple("begin").await;
        c.send_all(&[parse("", "select * from nosuch", &[]), sync()])
            .await;
        let r = c.until_ready().await;
        assert_eq!((r.code().as_deref(), r.status()), (Some("42P01"), b'E'));
        assert_eq!(c.simple("rollback").await.status(), b'I');
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn flush_delivers_without_sync() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        c.send_all(&[parse("", "select 1", &[]), flush()]).await;
        assert_eq!(c.read().await.tag, b'1');
        c.send_all(&[bind("", "", &[], &[], &[]), execute("", 0), flush()])
            .await;
        let r = c.read_until(b'C').await;
        assert_eq!(r.tags(), "2DC");
        c.send_raw(&sync()).await;
        assert_eq!(c.read().await.tag, b'Z');
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn statements_and_portals_are_bounded() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        let mut msgs: Vec<Vec<u8>> = (0..257)
            .map(|i| parse(&format!("s{i}"), "select 1", &[]))
            .collect();
        msgs.push(sync());
        c.send_all(&msgs).await;
        let r = c.until_ready().await;
        assert_eq!(r.tags().matches('1').count(), 256);
        assert_eq!(r.code().as_deref(), Some("53400"));
        // The unnamed statement does not count, and closing one makes room.
        c.send_all(&[
            parse("", "select 1", &[]),
            close(b'S', "s0"),
            parse("s257", "select 1", &[]),
            sync(),
        ])
        .await;
        assert!(c.until_ready().await.errors().is_empty());
        let mut msgs: Vec<Vec<u8>> = (0..129)
            .map(|i| bind(&format!("p{i}"), "s1", &[], &[], &[]))
            .collect();
        msgs.push(sync());
        c.send_all(&msgs).await;
        let r = c.until_ready().await;
        assert_eq!(r.tags().matches('2').count(), 128);
        assert_eq!(r.code().as_deref(), Some("53400"));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn bad_messages_get_the_right_errors() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        let cases: Vec<(&str, Vec<Vec<u8>>, &str)> = vec![
            (
                "duplicate statement",
                vec![parse("d", "select 1", &[]), parse("d", "select 2", &[])],
                "42P05",
            ),
            (
                "duplicate portal",
                vec![
                    bind("dp", "d", &[], &[], &[]),
                    bind("dp", "d", &[], &[], &[]),
                ],
                "42P03",
            ),
            (
                "unknown statement on Describe",
                vec![describe(b'S', "nosuch")],
                "26000",
            ),
            (
                "unknown portal on Describe",
                vec![describe(b'P', "nosuch")],
                "34000",
            ),
            (
                "unknown portal on Execute",
                vec![execute("nosuch", 0)],
                "34000",
            ),
            (
                "too few parameters",
                vec![
                    parse("two", "select $1, $2", &[25, 25]),
                    bind("", "two", &[], &[Some(b"a")], &[]),
                ],
                "08P01",
            ),
            (
                "parameter format count",
                vec![bind("", "two", &[0, 0, 0], &[Some(b"a"), Some(b"b")], &[])],
                "08P01",
            ),
            (
                "result format count",
                vec![bind("", "d", &[], &[], &[0, 0, 0])],
                "08P01",
            ),
            (
                "unknown format code",
                vec![bind("", "d", &[], &[], &[7])],
                "08P01",
            ),
            (
                "several statements in one Parse",
                vec![parse("", "select 1; select 2", &[])],
                "42601",
            ),
            (
                "more type oids than parameters",
                vec![parse("", "select 1", &[25])],
                "08P01",
            ),
        ];
        for (label, mut msgs, code) in cases {
            msgs.push(sync());
            c.send_all(&msgs).await;
            let r = c.until_ready().await;
            assert_eq!(r.code().as_deref(), Some(code), "{label}: {:?}", r.errors());
        }
        assert_eq!(c.col("select 1").await, ["1"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn result_format_codes_per_column_or_for_all() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        let run = |formats: Vec<i16>| {
            vec![
                parse("", "select 7::bigint as a, 'x' as b", &[]),
                bind("", "", &[], &[], &formats),
                execute("", 0),
                sync(),
            ]
        };
        c.send_all(&run(vec![1])).await;
        let r = c.until_ready().await;
        let row = row_of(&r.msgs.iter().find(|m| m.tag == b'D').unwrap().body);
        assert_eq!(row[0], Some(7i64.to_be_bytes().to_vec()));
        assert_eq!(row[1], Some(b"x".to_vec()));
        c.send_all(&run(vec![0, 1])).await;
        let r = c.until_ready().await;
        let row = row_of(&r.msgs.iter().find(|m| m.tag == b'D').unwrap().body);
        assert_eq!(row[0], Some(b"7".to_vec()));
        assert_eq!(row[1], Some(b"x".to_vec()));
        c.send_all(&run(vec![1, 0])).await;
        let r = c.until_ready().await;
        let row = row_of(&r.msgs.iter().find(|m| m.tag == b'D').unwrap().body);
        assert_eq!(row[0], Some(7i64.to_be_bytes().to_vec()));
    })
    .await;
}

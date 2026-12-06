//! Statements of every shape that recurses somewhere between the parser and the result, as large as the
//! statement limit allows: each must end in an answer or an error, with the server process alive, through
//! the simple and the extended protocol and through `Sql::prepare` and `execute`. The ignored test at the
//! end measures how large each shape can grow before it is refused, overflows a stack or gets slow; the
//! README gives what it found.

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use nwdb_sql::{ErrorClass, Limits, Sql};

use crate::checks2::{Raw, code_of, message_of};
use crate::support::{TestSource, run};
use crate::wire::checks::ChildServer;
use crate::wire::client::*;
use crate::wire::fixtures::limited;

/// A statement text of a given size.
pub(crate) type Make = fn(usize) -> String;

/// The default `max_statement_bytes`.
pub(crate) const STATEMENT_CAP: usize = 256 << 10;

fn joined(n: usize, f: impl Fn(usize) -> String, sep: &str) -> String {
    (0..n).map(f).collect::<Vec<_>>().join(sep)
}

const ONE: &str = "(select 1 as x) t";

fn plus(n: usize) -> String {
    format!("select {} as v from {ONE}", joined(n, |_| "x".into(), "+"))
}
fn concat(n: usize) -> String {
    format!(
        "select {} as v from (select 'a' as s) t",
        joined(n, |_| "s".into(), "||")
    )
}
fn ands(n: usize) -> String {
    format!(
        "select count(*) as v from {ONE} where {}",
        joined(n, |i| format!("x<>{i}"), " and ")
    )
}
fn ors(n: usize) -> String {
    format!(
        "select count(*) as v from {ONE} where {}",
        joined(n, |i| format!("x={i}"), " or ")
    )
}
fn functions(n: usize) -> String {
    format!(
        "select {}x{} as v from {ONE}",
        "abs(".repeat(n),
        ")".repeat(n)
    )
}
fn join_on(n: usize) -> String {
    let rest = joined(
        n.saturating_sub(1),
        |i| format!(" join (select 1 as x) t{} on t{}.x=t0.x", i + 1, i + 1),
        "",
    );
    format!("select count(*) as v from (select 1 as x) t0{rest}")
}
fn comma_join(n: usize) -> String {
    let all = joined(n, |i| format!("(select 1 as x) t{i}"), ",");
    format!("select count(*) as v from {all}")
}
fn parenthesised_join(n: usize) -> String {
    let all = joined(n, |i| format!("(select 1 as x) t{i}"), " cross join ");
    format!("select count(*) as v from ({all})")
}
fn nested_joins(n: usize) -> String {
    let mut s = "(select 1 as x) t0".to_string();
    for i in 1..=n {
        s = format!("({s} cross join (select 1 as x) u{i})");
    }
    format!("select count(*) as v from {s}")
}
fn catalog_join(n: usize) -> String {
    let rest = joined(
        n.saturating_sub(1),
        |i| format!(" join pg_class c{} on c{}.oid=c0.oid", i + 1, i + 1),
        "",
    );
    format!("select count(*) as v from pg_class c0{rest}")
}
fn cte_chain(n: usize) -> String {
    let mut s = String::from("with t0 as (select 1 as x)");
    for i in 1..=n {
        let p = i - 1;
        s += &format!(", t{i} as (select t{p}.x from t{p} cross join (select 1 as y) s)");
    }
    s + &format!(" select count(*) as v from t{n}")
}
fn cte_doubling(n: usize) -> String {
    let mut s = String::from("with t0 as (select 1 as x)");
    for i in 1..=n {
        let p = i - 1;
        s += &format!(", t{i} as (select 1 as x from t{p} a cross join t{p} b)");
    }
    s + &format!(" select count(*) as v from t{n}")
}
fn nested_derived(n: usize) -> String {
    format!(
        "select x as v from {}(select 1 as x) t{}",
        "(select x from ".repeat(n),
        ") t".repeat(n)
    )
}
fn nested_twelves(levels: usize) -> String {
    let mut s = "(select 1 as x) d0".to_string();
    for k in 1..=levels {
        let others: String = (1..12)
            .map(|i| format!(", (select 1 as x) a{k}x{i}"))
            .collect();
        s = format!("(select 1 as x from {s}{others}) d{k}");
    }
    format!("select count(*) as v from {s}")
}
fn nested_scalar(n: usize) -> String {
    format!("select {}1{} as v", "(select ".repeat(n), ")".repeat(n))
}
fn nested_in(n: usize) -> String {
    format!(
        "select 1 as v where {}1 in (select 1){}",
        "1 in (select 1 where ".repeat(n),
        ")".repeat(n)
    )
}
fn nested_exists(n: usize) -> String {
    format!(
        "select 1 as v where {}true{}",
        "exists (select 1 where ".repeat(n),
        ")".repeat(n)
    )
}
fn nested_having(n: usize) -> String {
    format!(
        "select count(*) as v having count(*) = {}1{}",
        "(select count(*) having count(*) = ".repeat(n),
        ")".repeat(n)
    )
}
fn nested_order(n: usize) -> String {
    format!(
        "select x as v from {ONE} order by {}x{}",
        "(select ".repeat(n),
        ")".repeat(n)
    )
}
fn scalar_list(n: usize) -> String {
    format!(
        "select {} from {ONE}",
        joined(n, |i| format!("(select 1) as c{i}"), ",")
    )
}
fn in_subqueries(n: usize) -> String {
    format!(
        "select count(*) as v from {ONE} where {}",
        joined(n, |_| "x in (select 1)".into(), " and ")
    )
}
fn exists_list(n: usize) -> String {
    format!(
        "select count(*) as v from {ONE} where {}",
        joined(n, |_| "exists (select 1 where x=1)".into(), " and ")
    )
}
fn union_all(n: usize) -> String {
    joined(n + 1, |i| format!("select {i} as v"), " union all ")
}
fn union(n: usize) -> String {
    joined(n + 1, |i| format!("select {i} as v"), " union ")
}
fn intersect(n: usize) -> String {
    joined(n + 1, |i| format!("select {} as v", i % 2), " intersect ")
}
fn except(n: usize) -> String {
    joined(n + 1, |i| format!("select {i} as v"), " except ")
}
fn case(n: usize) -> String {
    format!(
        "select case {} else 'o' end as v from {ONE}",
        joined(n, |i| format!("when x={i} then 'k{i}'"), " ")
    )
}
fn nested_case(n: usize) -> String {
    format!(
        "select {}1{} as v",
        "case when true then ".repeat(n),
        " else 0 end".repeat(n)
    )
}
fn values(n: usize) -> String {
    format!(
        "select count(*) as v from (values {}) t(x)",
        joined(n, |i| format!("({i})"), ",")
    )
}
fn in_list(n: usize) -> String {
    format!(
        "select count(*) as v from {ONE} where x in ({})",
        joined(n, |i| i.to_string(), ",")
    )
}
fn arguments(n: usize) -> String {
    format!(
        "select concat({}) as v from (select 'a' as s) t",
        joined(n, |_| "s".into(), ",")
    )
}

fn explains(n: usize) -> String {
    format!("{}select 1 as v", "explain ".repeat(n))
}

/// Every shape, with the size each starts from when it is measured.
pub(crate) const SHAPES: &[(&str, Make, usize)] = &[
    ("chain of +", plus, 256),
    ("chain of ||", concat, 256),
    ("chain of AND in WHERE", ands, 256),
    ("chain of OR in WHERE", ors, 256),
    ("nested function calls", functions, 32),
    ("JOIN ... ON chain", join_on, 16),
    ("comma join", comma_join, 16),
    ("parenthesised join", parenthesised_join, 16),
    ("nested parenthesised joins", nested_joins, 8),
    ("JOIN ... ON of catalog tables", catalog_join, 16),
    ("chain of CTEs", cte_chain, 16),
    ("doubling CTEs", cte_doubling, 4),
    ("nested derived tables", nested_derived, 16),
    ("nested derived tables of 12", nested_twelves, 2),
    ("nested sub-selects in the select list", nested_scalar, 8),
    ("nested IN sub-selects", nested_in, 8),
    ("nested EXISTS", nested_exists, 8),
    ("nested sub-selects in HAVING", nested_having, 8),
    ("nested sub-selects in ORDER BY", nested_order, 8),
    ("scalar sub-selects side by side", scalar_list, 16),
    ("IN sub-selects side by side", in_subqueries, 16),
    ("EXISTS side by side", exists_list, 16),
    ("UNION ALL chain", union_all, 64),
    ("UNION chain", union, 64),
    ("INTERSECT chain", intersect, 32),
    ("EXCEPT chain", except, 32),
    ("CASE branches", case, 256),
    ("nested CASE", nested_case, 8),
    ("VALUES rows", values, 1024),
    ("IN list", in_list, 1024),
    ("function arguments", arguments, 256),
    ("nested EXPLAIN", explains, 16),
];

/// The largest size of a shape whose text fits the statement limit.
pub(crate) fn largest_text(make: Make, from: usize) -> usize {
    let mut n = from.max(1);
    while make(n * 2).len() <= STATEMENT_CAP {
        n *= 2;
    }
    let mut step = n / 2;
    while step > 0 {
        if make(n + step).len() <= STATEMENT_CAP {
            n += step;
        }
        step /= 2;
    }
    n
}

// ---- the two bounds ----

fn wildcards(n: usize) -> String {
    format!("select {} from {ONE}", joined(n, |_| "*".into(), ", "))
}

/// How `text` is refused: the class and the message, or `None` if it is prepared.
async fn refusal(sql: &Sql, text: &str) -> Option<(ErrorClass, String)> {
    sql.prepare(text, &[])
        .await
        .err()
        .map(|e| (e.class(), e.message().to_string()))
}

#[tokio::test(flavor = "multi_thread")]
async fn statements_are_measured_with_sub_selects_and_cte_references_expanded_before_planning() {
    limited(120, async {
        let sql = Sql::new(TestSource::product(vec![]), Limits::default());
        for text in [
            cte_doubling(4),
            in_subqueries(32),
            nested_scalar(8),
            plus(500),
            ands(500),
            ors(500),
            concat(500),
        ] {
            let r = refusal(&sql, &text).await;
            assert!(r.is_none(), "{text:.100}: {r:?}");
        }
        // Each is refused by the measure of the statement, not later by the budget of its plan.
        for text in [
            cte_doubling(40),
            in_subqueries(100),
            nested_scalar(16),
            nested_in(16),
            wildcards(100),
        ] {
            let r = refusal(&sql, &text).await;
            assert!(
                matches!(&r, Some((ErrorClass::TooComplex, m)) if !m.contains("its plan")),
                "{text:.100}: {r:?}"
            );
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plan_over_the_budget_is_refused_before_it_is_optimized() {
    limited(120, async {
        let sql = Sql::new(TestSource::product(vec![]), Limits::default());
        let list = |n| joined(n, |_| "1".into(), ",");
        let one = format!(
            "select count(*) as v from {ONE} where x in ({})",
            list(65_536)
        );
        assert_eq!(refusal(&sql, &one).await, None);
        // Two lists of 40,000: light for the measure of the statement, 80,000 nodes in the plan.
        let two = format!(
            "select count(*) as v from {ONE} where x in ({l}) or x in ({l})",
            l = list(40_000)
        );
        let r = refusal(&sql, &two).await;
        assert!(
            matches!(&r, Some((ErrorClass::TooComplex, m)) if m.contains("its plan")),
            "{r:?}"
        );
    })
    .await;
}

// ---- every shape at the statement limit ----

/// How long one statement may take to be answered in these tests: far more than the slowest statement
/// the limits accept (see the README), for a slow shared machine.
const ANSWER_LIMIT: Duration = Duration::from_secs(60);

/// Each shape at the largest size whose text fits the statement limit.
fn at_the_limit() -> Vec<(&'static str, String)> {
    SHAPES
        .iter()
        .map(|(what, make, from)| (*what, make(largest_text(*make, *from))))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn every_shape_at_the_statement_limit_is_answered_through_both_protocols() {
    limited(1_200, async {
        let mut server = ChildServer::start();
        let mut bad = vec![];
        let mut seen = vec![];
        for (what, text) in at_the_limit() {
            assert!(text.len() <= STATEMENT_CAP, "{what}");
            for extended in [false, true] {
                let mut c = Raw::open(server.addr).await;
                let t = Instant::now();
                let msgs = if extended {
                    c.send(&[parse("", &text, &[]), sync()].concat()).await;
                    match c.reply(ANSWER_LIMIT).await {
                        Some(m) if code_of(&m).is_some() => Some(m),
                        Some(_) => {
                            c.send(&[bind("", "", &[], &[], &[]), execute("", 0), sync()].concat())
                                .await;
                            c.reply(ANSWER_LIMIT).await
                        }
                        None => None,
                    }
                } else {
                    c.send(&q(&text)).await;
                    c.reply(ANSWER_LIMIT).await
                };
                tokio::time::sleep(Duration::from_millis(100)).await;
                let how = if extended { "extended" } else { "simple" };
                if let Some(status) = server.ended() {
                    bad.push(format!("{what} ({} bytes, {how}): {status}", text.len()));
                    server = ChildServer::start();
                    continue;
                }
                match msgs {
                    Some(m) if m.last().is_some_and(|m| m.tag == b'Z') => seen.push(format!(
                        "{what} ({} bytes, {how}): {:?} in {:?}",
                        text.len(),
                        code_of(&m),
                        t.elapsed()
                    )),
                    _ => bad.push(format!(
                        "{what} ({} bytes, {how}): no answer within {ANSWER_LIMIT:?}",
                        text.len()
                    )),
                }
            }
        }
        eprintln!("{seen:#?}");
        let mut c = Raw::open(server.addr).await;
        c.send(&q("select 1 as v")).await;
        let last = c.reply(ANSWER_LIMIT).await.unwrap_or_default();
        assert!(
            bad.is_empty() && code_of(&last).is_none(),
            "statements of every shape at the statement limit must each be answered, an error or rows, \
             with the server process alive: {bad:#?}"
        );
    })
    .await;
}

const ENGINE_CHILD: &str = "NWDB_SHAPES_ENGINE_CHILD";

#[tokio::test(flavor = "multi_thread")]
#[ignore = "the process of the test of the engine that may end one; that test starts it itself"]
async fn engine_in_a_child_process() {
    let Some(from) = std::env::var_os(ENGINE_CHILD) else {
        return;
    };
    let from: usize = from.to_string_lossy().parse().unwrap_or(0);
    let sql = Sql::new(TestSource::product(vec![]), Limits::default());
    for (i, (what, text)) in at_the_limit().into_iter().enumerate().skip(from) {
        println!("begin {i}");
        let t = Instant::now();
        let outcome = match run(&sql, &text).await {
            Ok(b) => format!("{} rows", b.iter().map(|b| b.num_rows()).sum::<usize>()),
            Err(e) => format!("{:?}", e.class()),
        };
        println!("end {i} {what}: {outcome} in {:?}", t.elapsed());
    }
    println!("all done");
}

#[tokio::test(flavor = "multi_thread")]
async fn every_shape_at_the_statement_limit_is_answered_through_prepare_and_execute() {
    limited(1_200, async {
        let shapes = at_the_limit().len();
        let (mut from, mut ended) = (0, vec![]);
        while from < shapes {
            let mut child = Command::new(std::env::current_exe().expect("the test binary"))
                .args([
                    "--exact",
                    "shapes::engine_in_a_child_process",
                    "--ignored",
                    "--nocapture",
                    "--test-threads=1",
                ])
                .env(ENGINE_CHILD, from.to_string())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()
                .expect("start the child process");
            let out = child.stdout.take().expect("its output");
            let lines = tokio::task::spawn_blocking(move || {
                BufReader::new(out)
                    .lines()
                    .map_while(Result::ok)
                    .collect::<Vec<_>>()
            })
            .await
            .expect("the output");
            let status = child.wait().expect("the child ends");
            eprintln!("{lines:#?}");
            if lines.iter().any(|l| l.ends_with("all done")) {
                break;
            }
            // The shape that was running when the process ended.
            let last = lines
                .iter()
                .rev()
                .find_map(|l| l.split_once("begin ").and_then(|(_, i)| i.parse::<usize>().ok()))
                .unwrap_or(from);
            ended.push(format!("{}: {status}", at_the_limit()[last].0));
            from = last + 1;
        }
        assert!(
            ended.is_empty(),
            "statements at the statement limit, prepared and run directly, ended the process: {ended:#?}"
        );
    })
    .await;
}

// ---- the measurement ----

/// What one statement did on a server in a child process: Parse (the planning threads), then Bind and
/// Execute (a driver).
struct Outcome {
    parse: Option<Duration>,
    run: Option<Duration>,
    code: Option<String>,
    ended: Option<String>,
}

const STAGE_LIMIT: Duration = Duration::from_secs(20);

async fn attempt(server: &mut ChildServer, text: &str) -> Outcome {
    let mut c = Raw::open(server.addr).await;
    let t = Instant::now();
    c.send(&[parse("", text, &[]), sync()].concat()).await;
    let parsed = c.reply(STAGE_LIMIT).await;
    let parse_took = t.elapsed();
    let mut out = Outcome {
        parse: parsed.as_ref().map(|_| parse_took),
        run: None,
        code: parsed.as_deref().and_then(code_of),
        ended: None,
    };
    if let Some(status) = server.ended() {
        out.ended = Some(format!("in Parse: {status}"));
        return out;
    }
    if parsed.is_none() || out.code.is_some() {
        return out;
    }
    let t = Instant::now();
    c.send(&[bind("", "", &[], &[], &[]), execute("", 0), sync()].concat())
        .await;
    let ran = c.reply(STAGE_LIMIT).await;
    out.run = ran.as_ref().map(|_| t.elapsed());
    out.code = ran.as_deref().and_then(code_of);
    tokio::time::sleep(Duration::from_millis(100)).await;
    if let Some(status) = server.ended() {
        out.ended = Some(format!("in Execute: {status}"));
    } else if let Some(m) = &ran
        && out.code.is_some()
    {
        eprintln!(
            "    {}",
            message_of(m).chars().take(160).collect::<String>()
        );
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement, minutes long; run it by name with --ignored"]
async fn how_large_each_shape_grows() {
    let mut server = ChildServer::start();
    let mut table = vec![];
    for (what, make, from) in SHAPES {
        let cap = largest_text(*make, *from);
        let mut n = (*from).min(cap);
        let mut seen = vec![];
        loop {
            let o = attempt(&mut server, &make(n)).await;
            let line = format!(
                "n={n} ({} bytes): parse {:?} run {:?} code {:?} ended {:?}",
                make(n).len(),
                o.parse,
                o.run,
                o.code,
                o.ended
            );
            eprintln!("{what} {line}");
            seen.push(line);
            let stop = o.ended.is_some() || o.parse.is_none() || o.code.is_some();
            if stop || (o.code.is_none() && o.run.is_none()) {
                server = ChildServer::start();
            }
            if stop || o.run.is_none() || n >= cap {
                break;
            }
            n = (n * 2).min(cap);
        }
        table.push(format!("{what} (text cap at n={cap}): {seen:#?}"));
    }
    eprintln!("{}", table.join("\n"));
}

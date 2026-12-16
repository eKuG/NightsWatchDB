//! More properties of the statement limits and the wire front end, stated from outside, one test each:
//! its name states the property and its message says what was seen when it does not hold. Statements
//! that may end the process or hold the planning threads run against a server in a child process; every
//! test has a time limit of its own.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use nwdb_sql::{ErrorClass, Limits, Sql};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::support::TestSource;
use crate::wire::alloc;
// The memory tests of this module take their turn with those of the wire checks.
use crate::wire::checks::{ChildServer, memory_turn};
use crate::wire::client::*;
use crate::wire::fixtures::*;

/// A statement text of a given size.
type Make = fn(usize) -> String;

/// The default `max_statement_bytes`.
const STATEMENT_CAP: usize = 256 << 10;

/// A session on a raw socket, whose replies are read under a time limit chosen by the test.
pub(crate) struct Raw {
    s: TcpStream,
    got: Vec<u8>,
}

impl Raw {
    pub(crate) async fn open(addr: SocketAddr) -> Raw {
        let mut s = TcpStream::connect(addr).await.expect("connect");
        s.write_all(&startup_packet(&[("user", "u")]))
            .await
            .expect("start-up packet");
        let mut raw = Raw { s, got: vec![] };
        let msgs = raw
            .reply(Duration::from_secs(30))
            .await
            .expect("start-up answered");
        assert_eq!(msgs.last().map(|m| m.tag), Some(b'Z'), "start-up refused");
        raw
    }

    pub(crate) async fn send(&mut self, bytes: &[u8]) {
        self.s.write_all(bytes).await.expect("send");
    }

    /// The messages up to ReadyForQuery or the end of the stream; `None` if `limit` passes first.
    pub(crate) async fn reply(&mut self, limit: Duration) -> Option<Vec<Msg>> {
        let end = tokio::time::Instant::now() + limit;
        let mut msgs = vec![];
        let mut chunk = vec![0u8; 64 * 1024];
        loop {
            while self.got.len() >= 5 {
                let len = i32::from_be_bytes([self.got[1], self.got[2], self.got[3], self.got[4]])
                    as usize;
                if self.got.len() < 1 + len {
                    break;
                }
                let tag = self.got[0];
                let body = self.got[5..1 + len].to_vec();
                self.got.drain(..1 + len);
                msgs.push(Msg { tag, body });
                if tag == b'Z' {
                    return Some(msgs);
                }
            }
            match tokio::time::timeout_at(end, self.s.read(&mut chunk)).await {
                Err(_) => return None,
                Ok(Ok(0)) | Ok(Err(_)) => return Some(msgs),
                Ok(Ok(n)) => self.got.extend_from_slice(&chunk[..n]),
            }
        }
    }
}

pub(crate) fn code_of(msgs: &[Msg]) -> Option<String> {
    msgs.iter()
        .find(|m| m.tag == b'E')
        .map(|m| problem_of(&m.body).1)
}

pub(crate) fn message_of(msgs: &[Msg]) -> String {
    msgs.iter()
        .find(|m| m.tag == b'E')
        .map(|m| problem_of(&m.body).2)
        .unwrap_or_default()
}

pub(crate) fn tags(msgs: &[Msg]) -> String {
    msgs.iter().map(|m| m.tag as char).collect()
}

// ---- statements that must not end the server process ----

/// One parenthesised join of `n` one-row tables: the FROM clause names one table.
fn parenthesised_join(n: usize) -> String {
    let tables: Vec<String> = (0..n).map(|i| format!("(select 1 as x) t{i}")).collect();
    let all = tables.join(" cross join ");
    format!("select count(*) from ({all})")
}

/// `n` scalar subqueries side by side in a select list.
fn scalar_subqueries(n: usize) -> String {
    let items: Vec<String> = (0..n).map(|i| format!("(select 1) as c{i}")).collect();
    let all = items.join(", ");
    format!("select {all}")
}

/// A chain of `n` CTEs, each joining the one before it to a one-row table.
fn cte_chain(n: usize) -> String {
    let mut s = String::from("with t0 as (select 1 as x)");
    for i in 1..=n {
        let p = i - 1;
        s += &format!(", t{i} as (select t{p}.x from t{p} cross join (select 1 as y) s)");
    }
    s + &format!(" select count(*) from t{n}")
}

/// Derived tables nested `levels` deep, each in a FROM clause of 12 tables.
fn nested_twelves(levels: usize) -> String {
    let mut s = "(select 1 as x) d0".to_string();
    for k in 1..=levels {
        let others: String = (1..12)
            .map(|i| format!(", (select 1 as x) a{k}x{i}"))
            .collect();
        s = format!("(select 1 as x from {s}{others}) d{k}");
    }
    format!("select count(*) from {s}")
}

/// Runs each `(what, text)` as a Query on a server in a child process, and gives those that ended the
/// process (it is started again after each).
async fn ends_the_server(texts: Vec<(String, String)>) -> Vec<String> {
    let mut server = ChildServer::start();
    let mut ended = vec![];
    for (what, sql) in texts {
        assert!(sql.len() <= STATEMENT_CAP, "{what}: {} bytes", sql.len());
        let mut c = Raw::open(server.addr).await;
        let t = Instant::now();
        c.send(&q(&sql)).await;
        let msgs = c.reply(Duration::from_secs(120)).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        if let Some(status) = server.ended() {
            ended.push(format!("{what} ({} bytes): {status}", sql.len()));
            server = ChildServer::start();
            continue;
        }
        let answer = match &msgs {
            None => "no answer within 120 s".to_string(),
            Some(m) => format!("{} {:?} {}", tags(m), code_of(m), message_of(m)),
        };
        eprintln!(
            "{what} ({} bytes): {answer} in {:?}",
            sql.len(),
            t.elapsed()
        );
    }
    ended
}

fn sizes(what: &str, ns: &[usize], make: Make) -> Vec<(String, String)> {
    ns.iter()
        .map(|&n| (format!("{what} of {n}"), make(n)))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parenthesised_join_of_many_tables_does_not_end_the_server_process() {
    limited(600, async {
        let texts = sizes(
            "a parenthesised cross join",
            &[50, 75, 100, 150, 400],
            parenthesised_join,
        );
        let ended = ends_the_server(texts).await;
        assert!(
            ended.is_empty(),
            "a parenthesised join far below the statement limit must be refused or answered with the \
             server process alive; these ended it, every session with it: {ended:#?}"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn many_scalar_subqueries_in_one_select_list_do_not_end_the_server_process() {
    limited(600, async {
        let texts = sizes(
            "scalar subqueries",
            &[50, 150, 400, 1_000],
            scalar_subqueries,
        );
        let ended = ends_the_server(texts).await;
        assert!(
            ended.is_empty(),
            "every scalar subquery of a select list becomes a join of the plan; a statement of many \
             must be refused or answered with the server process alive; these ended it: {ended:#?}"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chain_of_ctes_does_not_end_the_server_process() {
    limited(600, async {
        let texts = sizes("a chain of CTEs", &[50, 75, 100, 150, 400], cte_chain);
        let ended = ends_the_server(texts).await;
        assert!(
            ended.is_empty(),
            "each CTE of the chain joins the one before it, two tables per FROM clause; a long chain \
             must be refused or answered with the server process alive; these ended it: {ended:#?}"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn derived_tables_of_twelve_tables_nested_do_not_end_the_server_process() {
    limited(600, async {
        let texts = sizes(
            "levels of 12-table FROM clauses",
            &[5, 8, 10, 15],
            nested_twelves,
        );
        let ended = ends_the_server(texts).await;
        assert!(
            ended.is_empty(),
            "every FROM clause names 12 tables and the join chain is 11 times the nesting; such a \
             statement must be refused or answered with the server process alive; these ended it: \
             {ended:#?}"
        );
    })
    .await;
}

fn intersects(n: usize) -> String {
    joined(n + 1, |i| format!("select {} as v", i % 2), " intersect ")
}

fn excepts(n: usize) -> String {
    joined(n + 1, |i| format!("select {i} as v"), " except ")
}

#[tokio::test(flavor = "multi_thread")]
async fn chains_of_intersect_and_except_within_the_bound_do_not_end_the_server_process() {
    limited(600, async {
        let mut texts = sizes("INTERSECT", &[10, 25, 50], intersects);
        texts.extend(sizes("EXCEPT", &[10, 25, 50], excepts));
        let ended = ends_the_server(texts).await;
        assert!(
            ended.is_empty(),
            "a chain of set operations within the bound ended the whole server process: {ended:#?}"
        );
    })
    .await;
}

// ---- the planning threads ----

#[tokio::test(flavor = "multi_thread")]
async fn texts_of_semicolons_do_not_hold_the_planning_threads() {
    limited(300, async {
        let server = ChildServer::start();
        let addr = server.addr;
        // What one such text costs alone.
        for n in [8_192, 32_768] {
            let mut c = Raw::open(addr).await;
            let t = Instant::now();
            c.send(&q(&";".repeat(n))).await;
            let msgs = c.reply(Duration::from_secs(120)).await;
            eprintln!(
                "{n} semicolons: {:?} in {:?}",
                msgs.as_deref().map(tags),
                t.elapsed()
            );
        }
        // Four clients each send one text of semicolons under the statement limit and leave half a
        // second later.
        let mut left = vec![];
        for _ in 0..4 {
            let mut c = Raw::open(addr).await;
            c.send(&q(&";".repeat(262_000))).await;
            left.push(c);
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        drop(left);
        tokio::time::sleep(Duration::from_secs(2)).await;
        let mut c = Raw::open(addr).await;
        let t = Instant::now();
        c.send(&q("select 1 as v")).await;
        let msgs = c
            .reply(Duration::from_secs(30))
            .await
            .expect("an answer within 30 s");
        assert!(
            code_of(&msgs).is_none(),
            "four clients that each sent a Query of 262,000 semicolons (an empty statement list) and \
             disconnected left the planning threads busy: another client's `select 1` got {:?} `{}` \
             after {:?}",
            code_of(&msgs),
            message_of(&msgs),
            t.elapsed()
        );
    })
    .await;
}

/// `n` CTEs, each a cross join of the one before it with itself: the plan has 2^n leaves.
fn doubling(n: usize) -> String {
    let mut s = String::from("with t0 as (select 1 as x)");
    for i in 1..=n {
        let p = i - 1;
        s += &format!(", t{i} as (select 1 as x from t{p} a cross join t{p} b)");
    }
    s + &format!(" select count(*) from t{n}")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_statement_does_not_keep_a_planning_thread() {
    limited(120, async {
        let server = ChildServer::start();
        let addr = server.addr;
        let text = doubling(40);
        let mut c = Client::connect(addr).await;
        let mut codes = vec![];
        for _ in 0..4 {
            c.send_raw(&q(&text)).await;
            tokio::time::sleep(Duration::from_millis(500)).await;
            cancel(addr, c.pid, &c.key).await;
            codes.push(c.until_ready().await.code());
        }
        let mut d = Raw::open(addr).await;
        let t = Instant::now();
        d.send(&q("select 1 as v")).await;
        let msgs = d
            .reply(Duration::from_secs(30))
            .await
            .expect("an answer within 30 s");
        assert!(
            code_of(&msgs).is_none(),
            "one session sent a statement of {} bytes and cancelled it, four times (it got {codes:?}); \
             then another client's `select 1` got {:?} `{}` after {:?}: a cancelled statement still \
             holds a planning thread",
            text.len(),
            code_of(&msgs),
            message_of(&msgs),
            t.elapsed()
        );
    })
    .await;
}

/// Parse, then Bind and Execute of the unnamed statement: how long each half took.
async fn parse_then_run(c: &mut Raw, text: &str) -> (Duration, Duration, Option<String>) {
    let t = Instant::now();
    c.send(&[parse("", text, &[]), sync()].concat()).await;
    let parsed = c.reply(Duration::from_secs(120)).await.unwrap_or_default();
    let p = t.elapsed();
    let t = Instant::now();
    c.send(&[bind("", "", &[], &[], &[]), execute("", 0), sync()].concat())
        .await;
    let ran = c.reply(Duration::from_secs(120)).await.unwrap_or_default();
    (p, t.elapsed(), code_of(&parsed).or(code_of(&ran)))
}

#[tokio::test(flavor = "multi_thread")]
async fn statements_being_optimized_do_not_stall_a_small_one_on_other_connections() {
    limited(300, async {
        let server = ChildServer::start();
        let addr = server.addr;
        // About the heaviest chain the limits accept: planned on a planning thread, then optimized and
        // run on a driver.
        let text = format!(
            "select {} as v from (select 1 as x) t",
            joined(450, |_| "x".to_string(), "+")
        );
        let mut c = Raw::open(addr).await;
        let (parse_alone, run_alone, code) = parse_then_run(&mut c, &text).await;
        eprintln!("alone: parse {parse_alone:?}, bind and execute {run_alone:?}, {code:?}");
        assert_eq!(code, None, "the statement runs");
        // Three sessions (one planning thread stays free) hold the statement parsed, then run it at
        // the same time.
        let mut heavy = vec![];
        for _ in 0..3 {
            let mut c = Raw::open(addr).await;
            c.send(&[parse("", &text, &[]), sync()].concat()).await;
            c.reply(Duration::from_secs(120)).await;
            heavy.push(c);
        }
        let mut small = Raw::open(addr).await;
        for c in &mut heavy {
            c.send(&[bind("", "", &[], &[], &[]), execute("", 0), sync()].concat())
                .await;
        }
        let started = Instant::now();
        let mut worst = Duration::ZERO;
        while started.elapsed() < run_alone {
            let t = Instant::now();
            small.send(&q("select 1 as v")).await;
            let msgs = small
                .reply(Duration::from_secs(120))
                .await
                .unwrap_or_default();
            assert!(code_of(&msgs).is_none(), "{:?}", message_of(&msgs));
            worst = worst.max(t.elapsed());
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        eprintln!("select 1 while three ran: worst {worst:?}");
        assert!(
            worst < Duration::from_secs(1),
            "`select 1` took up to {worst:?} while three other sessions ran a statement of {} bytes \
             that they had already parsed (Bind and Execute alone take {run_alone:?}, Parse \
             {parse_alone:?}): optimizing or physically planning it holds the server's runtime threads",
            text.len()
        );
        drop(heavy);
    })
    .await;
}

// ---- what stored statements and portals hold ----

#[tokio::test(flavor = "multi_thread")]
async fn names_of_stored_statements_and_portals_are_charged_to_the_budget() {
    limited(120, async {
        let _turn = memory_turn().await;
        let budget = 1 << 20;
        let srv = start_with(Limits::default(), move |c| c.max_stored_bytes = budget).await;
        let before = alloc::live();
        let mut c = Client::connect(srv.addr).await;
        let k = 8;
        let mut msgs = vec![parse("", "select 1 as v", &[])];
        for i in 0..k {
            let text = if i % 2 == 0 { "select 1 as v" } else { "" };
            msgs.push(parse(&format!("{i}{}", "s".repeat(1 << 20)), text, &[]));
            msgs.push(bind(&format!("{i}{}", "p".repeat(1 << 20)), "", &[], &[], &[]));
        }
        msgs.push(sync());
        c.send_all(&msgs).await;
        drop(msgs);
        let r = c.until_ready().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        let held = alloc::live().saturating_sub(before);
        let refused = r.code();
        eprintln!("held {held} bytes, budget {budget}, {:?}", r.errors());
        assert!(
            refused.is_some() || held <= 2 * budget,
            "{k} statements and {k} portals with names of 1 MiB were all accepted under a budget of \
             {budget} bytes, and the connection holds {held} bytes: names must be bounded or charged"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn one_connection_cannot_take_the_whole_stored_budget_from_the_others() {
    limited(180, async {
        let _turn = memory_turn().await;
        let srv = start().await;
        let mut a = Client::connect(srv.addr).await;
        // Statements whose charge is mostly per parameter, then small ones, until nothing fits.
        let (mut stored, mut sent, mut k) = (0usize, 0usize, 65_535usize);
        loop {
            let text = if k > 0 {
                format!("select ${k} as v")
            } else {
                "select 1 as v".to_string()
            };
            sent += text.len();
            a.send_all(&[parse(&format!("s{stored}"), &text, &[]), sync()])
                .await;
            match a.until_ready().await.code() {
                None => stored += 1,
                Some(code) => {
                    assert_eq!(code, "53200");
                    if k == 0 {
                        break;
                    }
                    k /= 2;
                }
            }
        }
        let mut b = Client::connect(srv.addr).await;
        let r = b.ext("select 1 as v", &[]).await;
        assert!(
            r.errors().is_empty(),
            "one connection stored {stored} statements ({sent} bytes of text in all, sent as Parse \
             messages) and now every other connection's Parse fails: {:?}",
            r.errors()
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn one_array_parameter_costs_no_more_than_the_readme_gives_one_planning_thread() {
    limited(120, async {
        let _turn = memory_turn().await;
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        // A text[] parameter `{a,a,...}` of `n` elements.
        let array = |n: usize| {
            let mut v = String::with_capacity(2 * n + 2);
            v.push('{');
            for i in 0..n {
                if i > 0 {
                    v.push(',');
                }
                v.push('a');
            }
            v.push('}');
            v
        };
        let send = |v: &str| {
            [
                parse("", "select cardinality($1) as n", &[1009]),
                bind("", "", &[0], &[Some(v.as_bytes())], &[0]),
                execute("", 0),
                sync(),
            ]
            .concat()
        };
        // About 4 MiB: under the message limit, over the limit of one value.
        c.send_raw(&send(&array((2 << 20) - 1024))).await;
        let r = c.until_ready().await;
        assert_eq!(r.code().as_deref(), Some("54000"), "{:?}", r.errors());
        // The largest value there is.
        let v = array(STATEMENT_CAP / 2 - 1);
        let base = alloc::live();
        alloc::reset_peak();
        c.send_raw(&send(&v)).await;
        let r = c.until_ready().await;
        let peak = alloc::peak().saturating_sub(base);
        let readme = 260 * (256 << 10);
        eprintln!(
            "array parameter of {} bytes: peak {peak} bytes, {:?} {:?}",
            v.len(),
            r.first_column(),
            r.errors()
        );
        assert_eq!(r.first_column(), [(STATEMENT_CAP / 2 - 1).to_string()]);
        assert!(
            peak <= readme,
            "one Bind and Execute of a text[] parameter of {} bytes made the process hold {peak} \
             bytes more at its peak ({} times the parameter); the README's worst case gives a planning \
             thread 260 times max_statement_bytes ({readme} bytes)",
            v.len(),
            peak / v.len()
        );
    })
    .await;
}

// ---- ordinary statements and the limits ----

fn engine() -> Sql {
    Sql::new(TestSource::product(vec![]), Limits::default())
}

fn joined(n: usize, f: impl Fn(usize) -> String, sep: &str) -> String {
    (0..n).map(f).collect::<Vec<_>>().join(sep)
}

fn ands(n: usize) -> String {
    let all = joined(n, |i| format!("kind <> {i}"), " and ");
    format!("select count(*) from spans where {all}")
}

fn ors(n: usize) -> String {
    let all = joined(n, |i| format!("service_name = 's{i}'"), " or ");
    format!("select count(*) from spans where {all}")
}

fn plus(n: usize) -> String {
    let all = joined(n, |_| "kind".to_string(), " + ");
    format!("select {all} as v from spans")
}

fn pipes(n: usize) -> String {
    let all = joined(n, |_| "name".to_string(), " || ");
    format!("select {all} as v from spans")
}

fn unions(n: usize) -> String {
    joined(n, |i| format!("select {i} as v"), " union all ")
}

fn cases(n: usize) -> String {
    let all = joined(n, |i| format!("when kind = {i} then 'k{i}'"), " ");
    format!("select case {all} else 'other' end as v from spans")
}

fn concat_call(n: usize) -> String {
    let all = joined(n, |_| "name".to_string(), ", ");
    format!("select concat({all}) as v from spans")
}

fn in_list(n: usize) -> String {
    let all = joined(n, |i| i.to_string(), ", ");
    format!("select count(*) from spans where kind in ({all})")
}

fn join_chain(n: usize) -> String {
    let rest = joined(
        n - 1,
        |i| {
            format!(
                " join spans t{} on t{}.trace_id = t0.trace_id",
                i + 1,
                i + 1
            )
        },
        "",
    );
    format!("select count(*) from spans t0{rest}")
}

const DASHBOARD: &str = "select s.service_name, count(*) as spans, \
     (select count(*) from logs l where l.service_name = s.service_name) as logs, \
     (select max(t.span_count) from traces t where t.root_service = s.service_name) as biggest, \
     sum(case when s.status_code = 2 then 1 else 0 end) as errors \
     from spans s \
     where s.start_ns > 0 and s.service_name in (select service_name from spans where kind = 2) \
     group by s.service_name order by spans desc limit 20";

/// Whether the engine refuses `text` as too complex; any other outcome is printed.
async fn refused(sql: &Sql, text: &str) -> bool {
    match sql.prepare(text, &[]).await {
        Err(e) if e.class() == ErrorClass::TooComplex => true,
        Err(e) => {
            eprintln!(
                "{:?}: {}",
                e.class(),
                e.message().lines().next().unwrap_or("")
            );
            false
        }
        Ok(_) => false,
    }
}

/// The largest `n` up to `max` that is not refused as too complex (0 if even 1 is).
async fn largest(sql: &Sql, max: usize, make: Make) -> usize {
    let mut n = 0;
    while n < max && !refused(sql, &make(n + 1)).await {
        n += 1;
    }
    n
}

#[tokio::test(flavor = "multi_thread")]
async fn ordinary_statements_of_sixty_terms_are_not_refused_as_too_complex() {
    limited(300, async {
        let sql = engine();
        let shapes: [(&str, Make); 9] = [
            ("comparisons joined by AND in WHERE", ands),
            ("equalities joined by OR in WHERE", ors),
            ("columns added with +", plus),
            ("columns concatenated with ||", pipes),
            ("selects joined by UNION ALL", unions),
            ("branches of one CASE", cases),
            ("arguments of concat()", concat_call),
            ("literals of an IN list", in_list),
            ("tables joined with JOIN ... ON", join_chain),
        ];
        let mut report = vec![];
        let mut failed = vec![];
        for (what, make) in shapes {
            let n = largest(&sql, 120, make).await;
            report.push(format!("{what}: largest accepted {n}"));
            if n < 60 && !what.starts_with("tables") {
                failed.push(format!("{what}: refused from {}", n + 1));
            }
        }
        if refused(&sql, &in_list(5_000)).await {
            failed.push("an IN list of 5,000 literals".to_string());
        }
        if refused(&sql, DASHBOARD).await {
            failed.push("a dashboard statement with three sub-selects".to_string());
        }
        eprintln!("{report:#?}");
        assert!(
            failed.is_empty(),
            "statements a client builds from a list of 60 terms are refused with TooComplex \
             (54001): {failed:#?}\n{report:#?}"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_union_of_one_hundred_selects_is_accepted_as_the_readme_states() {
    limited(120, async {
        let sql = engine();
        // `UNION, INTERSECT and EXCEPT appear at most 100 times`: 100 selects have 99 of them.
        let text = unions(100);
        let r = sql.prepare(&text, &[]).await;
        assert!(
            r.is_ok(),
            "the README allows 100 UNIONs; a UNION ALL of 100 selects (99 UNIONs) is refused: {:?}",
            r.err().map(|e| e.message().to_string())
        );
    })
    .await;
}

// ---- timestamps ----

/// Unnamed Parse with `oids`, Bind of one value in `format`, Execute, Sync.
async fn one_value(c: &mut Client, sql: &str, oids: &[u32], format: i16, v: &[u8]) -> Reply {
    c.send_all(&[
        parse("", sql, oids),
        bind("", "", &[format], &[Some(v)], &[0]),
        execute("", 0),
        sync(),
    ])
    .await;
    c.until_ready().await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_timestamp_parameter_compared_with_a_time_column_takes_the_range_the_wire_carries() {
    limited(60, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        // Microseconds since 2000-01-01, and the same instant as text.
        let cases: [(i64, &str); 3] = [
            (-63_082_281_600_000_000, "0001-01-01 00:00:00+00"),
            (9_467_107_200_000_000, "2300-01-01 00:00:00+00"),
            (252_455_615_999_999_999, "9999-12-31 23:59:59.999999+00"),
        ];
        let mut bad = vec![];
        for (micros, text) in cases {
            for (format, v) in [
                (1, micros.to_be_bytes().to_vec()),
                (0, text.as_bytes().to_vec()),
            ] {
                let sql = "select count(*) as n from spans where start_time < $1";
                let r = one_value(&mut c, sql, &[1184], format, &v).await;
                if !r.errors().is_empty() {
                    bad.push(format!("{text} (format {format}): {:?}", r.errors()));
                }
            }
        }
        assert!(
            bad.is_empty(),
            "a parameter declared timestamptz carries 0001-01-01 to 9999-12-31 (README), but compared \
             with a timestamp column it fails: {bad:#?}"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn timestamp_parameters_at_both_ends_of_the_range_come_back_unchanged() {
    limited(60, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        let cases: [(i64, &str); 2] = [
            (-63_082_281_600_000_000, "0001-01-01 00:00:00.000000+00"),
            (252_455_615_999_999_999, "9999-12-31 23:59:59.999999+00"),
        ];
        for (micros, want) in cases {
            for (format, v) in [
                (1, micros.to_be_bytes().to_vec()),
                (0, want.as_bytes().to_vec()),
            ] {
                let r = one_value(&mut c, "select $1 as v", &[1184], format, &v).await;
                assert!(
                    r.errors().is_empty() && r.first_column() == [want],
                    "{want} (format {format}): {:?} {:?}",
                    r.first_column(),
                    r.errors()
                );
            }
        }
    })
    .await;
}

/// The statements whose time text is outside the nanosecond range, with the parameters they take.
const OUT_OF_RANGE: [(&str, &[&str]); 3] = [
    ("select '9999-12-31'::timestamptz", &[]),
    (
        "select count(*) from spans where start_time < '9999-12-31'::timestamptz",
        &[],
    ),
    (
        "select count(*) from spans where start_time < $1::timestamptz",
        &["9999-12-31"],
    ),
];

#[tokio::test(flavor = "multi_thread")]
async fn a_time_text_outside_the_nanosecond_range_is_22008_in_a_plain_sentence() {
    limited(60, async {
        let sql = engine();
        for (text, params) in OUT_OF_RANGE {
            let params: Vec<Option<String>> = params.iter().map(|p| Some(p.to_string())).collect();
            let e = crate::support::run_with(&sql, text, &params)
                .await
                .expect_err(text);
            let m = e.message();
            assert_eq!(e.class(), ErrorClass::DatetimeOverflow, "{text}: {m}");
            assert!(
                m.contains("1677") && m.contains("2262") && !m.contains("Optimizer rule"),
                "{text}: {m}"
            );
            // The session is usable afterwards.
            let ok = crate::support::scalar(&sql, "select 1").await;
            assert_eq!(ok.as_deref(), Some("1"), "{text}");
        }
        let edge = crate::support::scalar(&sql, "select '2262-04-11'::timestamptz").await;
        assert!(edge.is_some(), "the last day of the range is refused");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_constant_that_fails_to_fold_shows_its_cause_and_not_the_optimizer_rule() {
    limited(60, async {
        let sql = engine();
        for text in ["select 'infinity'::timestamptz", "select 'abc'::int"] {
            let e = crate::support::run(&sql, text).await.expect_err(text);
            assert!(!e.message().contains("Optimizer rule"), "{text}: {e}");
            assert!(
                e.message().contains("Cast error") || e.message().contains("Parser error"),
                "{text}: {e}"
            );
        }
        let e = crate::support::run(&sql, "select 'abc'::int")
            .await
            .unwrap_err();
        assert_eq!(e.class(), ErrorClass::DataException, "{e}");
        assert!(e.message().contains("'abc'"), "{e}");
        let ok = crate::support::scalar(&sql, "select 1").await;
        assert_eq!(ok.as_deref(), Some("1"));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_time_text_outside_the_nanosecond_range_is_22008_on_the_wire() {
    limited(60, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        let r = c.simple("select '9999-12-31'::timestamptz").await;
        let errs = r.errors();
        assert_eq!(errs.len(), 1, "{errs:?}");
        assert_eq!(errs[0].0, "22008", "{errs:?}");
        assert!(!errs[0].1.contains("Optimizer rule"), "{errs:?}");
        let r = c.simple("select 1").await;
        assert!(
            r.errors().is_empty(),
            "the session is unusable: {:?}",
            r.errors()
        );
    })
    .await;
}

// ---- sockets that have not started up ----

#[tokio::test(flavor = "multi_thread")]
async fn a_client_in_the_middle_of_its_start_up_is_not_closed_by_newer_sockets() {
    limited(60, async {
        let srv = start().await;
        // A client that asks for TLS first (as psql does), is told no, and sends its start-up packet
        // a moment later.
        let mut honest = TcpStream::connect(srv.addr).await.expect("connect");
        honest.write_all(&SSL_REQUEST).await.expect("ssl request");
        let mut n = [0u8; 1];
        honest.read_exact(&mut n).await.expect("the answer N");
        // Meanwhile another peer opens sockets and sends nothing (sessions stay free: 64).
        let mut flood = vec![];
        for _ in 0..200 {
            flood.push(TcpStream::connect(srv.addr).await.expect("connect"));
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        let _ = honest.write_all(&startup_packet(&[("user", "u")])).await;
        let mut got = vec![];
        let mut chunk = [0u8; 4096];
        let end = tokio::time::Instant::now() + Duration::from_secs(5);
        while !got.contains(&b'Z') {
            match tokio::time::timeout_at(end, honest.read(&mut chunk)).await {
                Ok(Ok(k)) if k > 0 => got.extend_from_slice(&chunk[..k]),
                _ => break,
            }
        }
        assert!(
            got.first() == Some(&b'R'),
            "a client that sent its start-up packet 200 ms after connecting, within the start-up \
             timeout and with every session free, was closed because 200 newer sockets arrived \
             (got {} bytes); the README says a flood of silent sockets cannot turn a client that \
             starts up away",
            got.len()
        );
        drop(flood);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn parse_ident_keeps_a_quoted_dot_inside_its_part() {
    limited(60, async {
        let sql = engine();
        let r =
            crate::support::run(&sql, "select cardinality(parse_ident('a.\"b.c\"')) as n").await;
        let n = r.map(|b| crate::support::cells(&b)).map_err(|e| e.class());
        assert_eq!(
            n,
            Ok(vec![vec![Some("2".to_string())]]),
            "parse_ident('a.\"b.c\"') is {{a,b.c}} in PostgreSQL: two parts"
        );
    })
    .await;
}

// ---- properties that hold ----

#[tokio::test(flavor = "multi_thread")]
async fn messages_sent_while_a_statement_runs_are_answered_once_and_in_order() {
    limited(60, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        let want = (vec!["2000".to_string()], vec!["2".to_string()]);
        let first = q("select count(*) as n from trickle");
        let second = q("select 2 as v");
        // Whole, and cut in two while the first statement runs.
        c.send_all(&[first.clone(), second.clone()]).await;
        let (a, b) = (c.until_ready().await, c.until_ready().await);
        assert_eq!((a.first_column(), b.first_column()), want);
        let (head, tail) = second.split_at(7);
        c.send_all(&[first, head.to_vec()]).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        c.send_raw(tail).await;
        let (a, b) = (c.until_ready().await, c.until_ready().await);
        assert_eq!((a.first_column(), b.first_column()), want);
        assert_eq!(c.col("select 3 as v").await, ["3"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn catalog_functions_take_odd_arguments_without_an_internal_error() {
    limited(120, async {
        let sql = engine();
        let calls = [
            "format_type(NULL, NULL)",
            "format_type(-1, 99999999999)",
            "format_type('x', 'y')",
            "pg_get_expr(NULL, NULL)",
            "pg_get_expr('', 0, true)",
            "current_setting(NULL)",
            "current_setting('')",
            "current_setting('nope', true)",
            "quote_ident(NULL)",
            "quote_ident('')",
            "quote_ident(repeat('\"', 1000))",
            "quote_ident(1)",
            "parse_ident(NULL)",
            "parse_ident('')",
            "parse_ident('a.\"b.c\"', false)",
            "array_lower(NULL, 1)",
            "array_upper(make_array(1, 2), 1)",
            "array_upper('x', -1)",
            "current_schemas(NULL)",
            "current_schemas('x')",
            "pg_get_userbyid(-1)",
            "pg_encoding_to_char(NULL)",
            "pg_table_is_visible(NULL)",
            "col_description(NULL, NULL)",
            "obj_description(1, 'pg_class')",
            "pg_relation_size(NULL)",
            "pg_relation_size(1, 'main')",
            "pg_get_constraintdef(1, true)",
            "regclass_oid(NULL)",
            "regclass_oid('')",
            "attr(NULL, NULL)",
            "attr('{', 'a')",
            "attr('[1]', 'a')",
            "attr('{\"a\":1}', NULL)",
            "attr_exact(NULL, NULL)",
            "attr_exact('{', 'a')",
            "canonical_attr(NULL)",
            "canonical_metric(NULL)",
            "attr(repeat('[', 100000), 'a')",
        ];
        let mut bad = vec![];
        for call in calls {
            let text = format!("select {call} as v");
            match crate::support::run(&sql, &text).await {
                Err(e) if e.class() == ErrorClass::Internal => {
                    bad.push(format!("{call}: {}", e.message()))
                }
                Err(e) => eprintln!("{call}: {:?}", e.class()),
                Ok(b) => eprintln!("{call}: {:?}", crate::support::cells(&b)),
            }
        }
        assert!(bad.is_empty(), "{bad:#?}");
    })
    .await;
}

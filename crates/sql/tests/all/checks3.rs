//! What a peer can send that must not end the server process or hold it for ever, stated from outside,
//! one property per test: its name states the property and its message says what was seen when it does
//! not hold. Inputs that may end the process run against a server in a child process, and where memory
//! is the question the child runs under an address-space limit, so that a statement that needs more
//! than the machine has ends that child and not the machine. Every test has a time limit.

use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use futures::StreamExt;
use nwdb_sql::{Cancel, ErrorClass, Limits, Sql};

use crate::checks2::{Raw, code_of, message_of, tags};
use crate::support::TestSource;
use crate::wire::checks::CHILD;
use crate::wire::client::*;
use crate::wire::fixtures::*;

/// The address space of a child server whose memory is the question: 4 GiB, about the whole of the
/// README's worst case at the defaults.
const LIMIT_KIB: u64 = 4 << 20;

/// A server in a child process, optionally under an address-space limit (`ulimit -v`, in KiB).
struct Child3 {
    child: Child,
    addr: SocketAddr,
}

impl Child3 {
    fn start(limit_kib: Option<u64>) -> Self {
        let exe = std::env::current_exe().expect("the test binary");
        let args = [
            "--exact",
            "wire::checks::server_in_a_child_process",
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ];
        let mut cmd = match limit_kib {
            None => Command::new(&exe),
            Some(kib) => {
                let mut c = Command::new("sh");
                c.arg("-c")
                    .arg(format!("ulimit -v {kib} && exec \"$0\" \"$@\""))
                    .arg(&exe);
                c
            }
        };
        let mut child = cmd
            .args(args)
            .env(CHILD, "1")
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("start the child process");
        let out = child.stdout.take().expect("its output");
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(out).lines() {
                let Ok(line) = line else { break };
                if let Some((_, a)) = line.split_once("listening on ") {
                    let _ = tx.send(a.trim().to_string());
                }
            }
        });
        let addr = rx
            .recv_timeout(Duration::from_secs(60))
            .expect("the child server did not start")
            .parse()
            .expect("an address");
        Self { child, addr }
    }

    fn ended(&mut self) -> Option<ExitStatus> {
        self.child.try_wait().ok().flatten()
    }
}

impl Drop for Child3 {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// What became of each input.
struct Outcome {
    /// The inputs that ended the process, with how and when.
    ended: Vec<String>,
    /// The answers to the others: tags, SQLSTATE and message.
    answers: Vec<String>,
}

/// Sends each `(what, bytes)` on a fresh session of a child server, closes the session once the reply
/// is in (so what it holds is dropped too), and sorts the inputs by whether they ended the process (it
/// is started again after each that did).
async fn outcome(limit_kib: Option<u64>, inputs: Vec<(String, Vec<u8>)>) -> Outcome {
    let mut server = Child3::start(limit_kib);
    let mut out = Outcome {
        ended: vec![],
        answers: vec![],
    };
    for (what, bytes) in inputs {
        let mut c = Raw::open(server.addr).await;
        let t = Instant::now();
        c.send(&bytes).await;
        let msgs = c.reply(Duration::from_secs(90)).await;
        drop(c);
        tokio::time::sleep(Duration::from_millis(500)).await;
        if let Some(status) = server.ended() {
            out.ended
                .push(format!("{what}: {status} after {:?}", t.elapsed()));
            server = Child3::start(limit_kib);
            continue;
        }
        let answer = match &msgs {
            None => format!("{what}: no answer within 90 s"),
            Some(m) => {
                let t = tags(m);
                let t = if t.len() > 12 { &t[..12] } else { &t };
                format!("{what}: {t} {:?} {}", code_of(m), message_of(m))
            }
        };
        eprintln!("{answer} in {:?}", t.elapsed());
        out.answers.push(answer);
    }
    out
}

/// An array type of `base` nested `n` levels: `int[][]...[]`. Each `[]` is two tokens, so the token
/// bound lets a text nest it up to about 10,000 levels.
fn nested_type(base: &str, n: usize) -> String {
    format!("{base}{}", "[]".repeat(n))
}

fn query(what: String, sql: String) -> (String, Vec<u8>) {
    (format!("{what} ({} bytes)", sql.len()), q(&sql))
}

/// `n` one-row columns `c1` to `cn`.
fn columns(n: usize) -> String {
    (1..=n)
        .map(|i| format!("1 as c{i}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn names(from: usize, to: usize) -> String {
    (from..=to)
        .map(|i| format!("c{i}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn cube(n: usize) -> String {
    format!(
        "select count(*) from (select {}) t group by cube({})",
        columns(n),
        names(1, n)
    )
}

// ---- nested array types ----

#[tokio::test(flavor = "multi_thread")]
async fn a_result_of_an_array_type_nested_two_thousand_levels_does_not_end_the_server_process() {
    limited(300, async {
        let inputs = vec![
            query(
                "a NULL cast to int nested 2,000 levels".into(),
                format!("select null::{}", nested_type("int", 2_000)),
            ),
            query(
                "a text cast to text nested 3,000 levels".into(),
                format!("select 'x'::{}", nested_type("text", 3_000)),
            ),
        ];
        let seen = outcome(None, inputs).await;
        assert!(
            seen.ended.is_empty(),
            "a statement of 4 to 6 KB whose one result column has an array type nested a few \
             thousand levels must be answered or refused with the server process alive; the \
             nesting is not measured as a level (the parser builds it in a loop), and the \
             connection's task, on a runtime thread of 2 MiB of stack, recurses once per level to \
             format the column; these ended the process, every session with it: {:#?}",
            seen.ended
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cast_to_an_array_type_nested_five_thousand_levels_does_not_end_the_server_process() {
    limited(300, async {
        let deep = nested_type("int", 5_000);
        let inputs = vec![
            query(
                "IS NULL of a NULL cast to int nested 5,000 levels".into(),
                format!("select (null::{deep}) is null"),
            ),
            query(
                "EXPLAIN of the same".into(),
                format!("explain select (null::{deep}) is null"),
            ),
            (
                "a bound parameter '{}' cast to int nested 5,000 levels".into(),
                [
                    parse("", &format!("select $1::{deep} is null"), &[]),
                    bind("", "", &[], &[Some(b"{}")], &[]),
                    execute("", 0),
                    sync(),
                ]
                .concat(),
            ),
        ];
        let seen = outcome(None, inputs).await;
        assert!(
            seen.ended.is_empty(),
            "a statement of 10 KB with a cast to an array type nested 5,000 levels, whose result \
             is one boolean, must be answered or refused with the server process alive; neither \
             the levels of the tree nor the plan's budget count the levels of a type, and the \
             statement's driver (64 MiB of stack) recurses over them; these ended the process: \
             {:#?}",
            seen.ended
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn array_types_nested_within_what_the_stacks_take_are_answered() {
    limited(300, async {
        let deep = nested_type("int", 9_000);
        let inputs = vec![
            query(
                "a NULL cast to int nested 1,000 levels".into(),
                format!("select null::{}", nested_type("int", 1_000)),
            ),
            query(
                "IS NULL of a NULL cast to int nested 3,000 levels".into(),
                format!("select (null::{}) is null", nested_type("int", 3_000)),
            ),
            (
                "Parse and Describe of a parameter cast to int nested 9,000 levels, then a \
                 disconnect"
                    .into(),
                [
                    parse("s", &format!("select $1::{deep}"), &[]),
                    describe(b'S', "s"),
                    sync(),
                ]
                .concat(),
            ),
        ];
        let seen = outcome(None, inputs).await;
        assert!(seen.ended.is_empty(), "{:#?}", seen.ended);
        assert_eq!(seen.answers.len(), 3, "{:#?}", seen.answers);
    })
    .await;
}

/// A list literal nested `n` levels: `[[[1]]]`. The parser counts each level against its own limit.
fn nested_list(n: usize) -> String {
    format!("{}1{}", "[".repeat(n), "]".repeat(n))
}

/// A list nested `5 * k` levels without a cast or a run of `[]`: `k` CTEs, each nesting the one before
/// five levels.
fn nested_by_ctes(k: usize) -> String {
    let mut s = String::from("with c0 as (select 1 as v)");
    for i in 1..=k {
        s.push_str(&format!(
            ", c{i} as (select [[[[[v]]]]] as v from c{})",
            i - 1
        ));
    }
    format!("{s} select v from c{k}")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_type_nests_at_most_thirty_two_levels() {
    limited(120, async {
        let (sql, _) = crate::support::product_engine();
        for ok in [
            format!("select null::{}", nested_type("int", 32)),
            format!("select {}", nested_list(32)),
            "select array['a', 'b']::text[]".into(),
            "select null::text[]".into(),
            "select array[array[1, 2], array[3, 4]]::int[][]".into(),
        ] {
            let r = crate::support::run(&sql, &ok).await;
            assert!(r.is_ok(), "{ok}: {:?}", r.err().map(|e| e.to_string()));
        }
        let p = sql
            .prepare(
                &format!("select $1::{} is null", nested_type("int", 32)),
                &[],
            )
            .await;
        assert!(p.is_ok(), "{:?}", p.err().map(|e| e.to_string()));
        for refused in [
            format!("select null::{}", nested_type("int", 33)),
            format!("select (null::{}) is null", nested_type("text", 33)),
            format!("select null::array<{}>", nested_type("int", 32)),
            format!("select {}", nested_list(40)),
            nested_by_ctes(7),
            format!("select {}", nested_list(512)),
        ] {
            let what: String = refused.chars().take(60).collect();
            match crate::support::run(&sql, &refused).await {
                Ok(_) => panic!("{what}...: answered"),
                Err(e) => assert_eq!(
                    e.class(),
                    nwdb_sql::ErrorClass::TooComplex,
                    "{what}...: {}",
                    e.message()
                ),
            }
        }
        let p = sql
            .prepare(&format!("select $1::{}", nested_type("int", 33)), &[])
            .await;
        assert!(
            p.as_ref()
                .is_err_and(|e| e.class() == nwdb_sql::ErrorClass::TooComplex),
            "{:?}",
            p.err().map(|e| e.to_string())
        );
    })
    .await;
}

/// Sends `sql` and then `select 1` on one session; the SQLSTATE of the first and whether the second was
/// answered.
async fn refused_then_usable(c: &mut Raw, bytes: &[u8]) -> (Option<String>, String) {
    c.send(bytes).await;
    let first = c.reply(Duration::from_secs(60)).await.unwrap_or_default();
    c.send(&q("select 1")).await;
    let second = c.reply(Duration::from_secs(60)).await.unwrap_or_default();
    (code_of(&first), tags(&first) + "/" + &tags(&second))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_type_over_the_bound_is_refused_with_the_session_usable_and_one_at_it_is_sent() {
    limited(300, async {
        let mut server = Child3::start(None);
        let mut c = Raw::open(server.addr).await;
        let deep = nested_type("int", 33);
        for (what, bytes) in [
            ("a cast 33 levels", q(&format!("select null::{deep}"))),
            (
                "a literal 40 levels",
                q(&format!("select {}", nested_list(40))),
            ),
            (
                "a literal 512 levels",
                q(&format!("select {}", nested_list(512))),
            ),
            ("CTEs nesting 35 levels", q(&nested_by_ctes(7))),
            (
                "Parse of a parameter cast 33 levels",
                [
                    parse("", &format!("select $1::{deep} is null"), &[]),
                    sync(),
                ]
                .concat(),
            ),
        ] {
            let (code, seen) = refused_then_usable(&mut c, &bytes).await;
            assert_eq!(code.as_deref(), Some("54001"), "{what}: {seen}");
            assert!(
                seen.ends_with("/TDCZ"),
                "{what}: the session after it: {seen}"
            );
        }
        for (what, sql) in [
            (
                "a NULL of 32 levels",
                format!("select null::{}", nested_type("int", 32)),
            ),
            (
                "a value of 32 levels",
                format!("select {}", nested_list(32)),
            ),
        ] {
            c.send(&q(&sql)).await;
            let m = c.reply(Duration::from_secs(60)).await.unwrap_or_default();
            assert_eq!(tags(&m), "TDCZ", "{what}: {:?}", message_of(&m));
        }
        assert!(server.ended().is_none(), "the process ended");
    })
    .await;
}

// ---- CUBE ----

#[tokio::test(flavor = "multi_thread")]
async fn a_cube_of_thirty_columns_does_not_end_the_server_process() {
    limited(300, async {
        let seen = outcome(
            Some(LIMIT_KIB),
            vec![query("GROUP BY CUBE of 30 columns".into(), cube(30))],
        )
        .await;
        assert!(
            seen.ended.is_empty(),
            "a statement of 476 bytes with GROUP BY CUBE(c1, ..., c30) must be refused or \
             answered with the server process alive; the physical planner lists every one of the \
             2^30 grouping sets as a vector (about 60 GiB), outside the memory pool, and no bound \
             counts them; under {} GiB of address space this ended the process: {:#?}",
            LIMIT_KIB >> 20,
            seen.ended
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_column_beside_a_cube_of_thirty_columns_does_not_end_the_server_process() {
    limited(300, async {
        let sql = format!(
            "select count(*) from (select {}) t group by c31, cube({})",
            columns(31),
            names(1, 30)
        );
        let seen = outcome(
            Some(LIMIT_KIB),
            vec![query("GROUP BY c31, CUBE of 30 columns".into(), sql)],
        )
        .await;
        assert!(
            seen.ended.is_empty(),
            "a statement of 491 bytes with GROUP BY c31, CUBE(c1, ..., c30) must be refused or \
             answered with the server process alive; planning it on a planning thread lists the \
             2^30 subsets of the cube (a vector of 24 GiB) before the library checks their \
             number against its own limit of 4,096; under {} GiB of address space this ended \
             the process: {:#?}",
            LIMIT_KIB >> 20,
            seen.ended
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cube_of_twenty_columns_is_refused_before_it_is_planned() {
    limited(300, async {
        let seen = outcome(
            Some(LIMIT_KIB),
            vec![query("GROUP BY CUBE of 20 columns".into(), cube(20))],
        )
        .await;
        assert!(seen.ended.is_empty(), "{:#?}", seen.ended);
        assert!(
            seen.answers.iter().any(|a| a.contains("54001")),
            "{:#?}",
            seen.answers
        );
    })
    .await;
}

/// `GROUP BY` of `items` over a table of the one-row columns `c1` to `c13`, read in a CTE.
fn grouped(items: &str) -> String {
    format!(
        "with t as (select {}) select count(*) from t group by {items}",
        columns(13)
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_by_makes_at_most_four_thousand_ninety_six_grouping_sets() {
    limited(120, async {
        let (sql, _) = crate::support::product_engine();
        let sets = |n: usize| {
            (1..=n)
                .map(|i| format!("(c{})", 1 + i % 13))
                .collect::<Vec<_>>()
                .join(", ")
        };
        for ok in [
            grouped("rollup(c1, c2)"),
            grouped("cube(c1, c2, c3)"),
            grouped(&format!("cube({})", names(1, 12))),
            grouped(&format!("c13, cube({})", names(1, 12))),
            grouped(&format!("grouping sets ({})", sets(4_096))),
            grouped("grouping sets ((c1, c2), (c1), ())"),
            "select service_name, count(*) from spans group by rollup(service_name, name)".into(),
        ] {
            let r = crate::support::run(&sql, &ok).await;
            assert!(
                r.is_ok(),
                "{}: {:?}",
                &ok[ok.len() - 60..],
                r.err().map(|e| e.to_string())
            );
        }
        for refused in [
            grouped(&format!("cube({})", names(1, 13))),
            grouped(&format!("rollup(c13), cube({})", names(1, 12))),
            grouped(&format!("cube({}), cube({})", names(1, 6), names(7, 13))),
            grouped(&format!("c1, cube({}), rollup(c1)", names(1, 12))),
            grouped(&format!("grouping sets ({})", sets(4_097))),
            grouped(&format!("cube({}{})", names(1, 13), ", c1".repeat(60))),
            format!("select * from ({}) s", cube(13)),
            format!("with x as ({}) select * from x", cube(13)),
            format!(
                "select (select count(*) from (select {}) t group by cube({})) as n",
                columns(13),
                names(1, 13)
            ),
        ] {
            match crate::support::run(&sql, &refused).await {
                Ok(_) => panic!("answered: {}", &refused[refused.len() - 60..]),
                Err(e) => assert_eq!(
                    e.class(),
                    nwdb_sql::ErrorClass::TooComplex,
                    "{}",
                    e.message()
                ),
            }
        }
        // Not accepted by the parser of this dialect: refused, not planned.
        assert!(
            crate::support::run(&sql, &grouped("c1 with rollup"))
                .await
                .is_err()
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_cube_leaves_the_session_usable() {
    limited(120, async {
        let mut server = Child3::start(Some(LIMIT_KIB));
        let mut c = Raw::open(server.addr).await;
        for sql in [
            cube(30),
            format!(
                "select count(*) from (select {}) t group by c31, cube({})",
                columns(31),
                names(1, 30)
            ),
        ] {
            let (code, seen) = refused_then_usable(&mut c, &q(&sql)).await;
            assert_eq!(code.as_deref(), Some("54001"), "{seen}");
            assert!(seen.ends_with("/TDCZ"), "{seen}");
        }
        assert!(server.ended().is_none(), "the process ended");
    })
    .await;
}

// ---- plans deeper than their text ----

/// `n` window functions, each ordered by its own expression: the planner stacks one window node (and
/// the physical planner a sort and a window operator) for each, from a flat select list.
fn windows(n: usize) -> String {
    let items: Vec<String> = (0..n)
        .map(|i| format!("row_number() over (order by c1 + {i}) as w{i}"))
        .collect();
    format!("select {} from (select 1 as c1) t", items.join(", "))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stack_of_window_functions_at_the_weight_bound_does_not_end_the_server_process() {
    limited(300, async {
        let inputs = vec![
            query("480 window functions".into(), windows(480)),
            query(
                "EXPLAIN VERBOSE of 480 window functions".into(),
                format!("explain verbose {}", windows(480)),
            ),
        ];
        let seen = outcome(None, inputs).await;
        assert!(seen.ended.is_empty(), "{:#?}", seen.ended);
        assert_eq!(seen.answers.len(), 2, "{:#?}", seen.answers);
    })
    .await;
}

// ---- values grown by concatenation ----

/// The address space of a child that stands for a machine of 8 GB.
const MACHINE_KIB: u64 = 7 << 20;

/// The peak resident memory of a process, in MB, from `/proc`.
fn peak_mb(pid: u32) -> u64 {
    std::fs::read_to_string(format!("/proc/{pid}/status"))
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmHWM:"))
                .and_then(|l| l.split_whitespace().nth(1)?.parse::<u64>().ok())
        })
        .map_or(0, |kb| kb >> 10)
}

/// A text of 16 MB doubled up: `16 MB * 16 * k`.
fn grown(k: usize) -> String {
    let sixteen = vec!["v"; 16].join(" || ");
    let k = vec!["v"; k].join(" || ");
    format!(
        "with a as (select repeat('x', 16000000) as v), b as (select {sixteen} as v from a), \
         c as (select {k} as v from b) select length(v) from c"
    )
}

/// `||` is capped like the functions that build values, so the text stops growing at the cap on a value
/// (16 MiB): the statement is refused there, and the session goes on.
#[tokio::test(flavor = "multi_thread")]
async fn one_text_grown_by_concatenation_is_refused_at_the_value_cap() {
    limited(300, async {
        let server = Child3::start(None);
        let mut c = Raw::open(server.addr).await;
        let t = Instant::now();
        let (code, seen) = refused_then_usable(&mut c, &q(&grown(7))).await;
        let peak = peak_mb(server.child.id());
        eprintln!(
            "a text grown by ||: {code:?} {seen} in {:?}, peak of the process {peak} MB",
            t.elapsed()
        );
        assert_eq!(code.as_deref(), Some("53200"), "{seen}");
        assert!(seen.ends_with("/TDCZ"), "{seen}");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn concatenation_over_the_value_cap_is_refused_for_texts_bytes_and_lists() {
    limited(120, async {
        let (sql, _) = crate::support::product_engine();
        let over = [
            "select repeat('x', 10000000) || repeat('y', 10000000)",
            "select 'a' || repeat('x', 10000000) || 'b' || repeat('y', 10000000)",
            "with t as (select decode(repeat('ab', 8000000), 'hex') as b) select b || b || b from t",
            "select range(1500000) || range(1500000)",
            "select make_array(repeat('x', 10000000)) || repeat('y', 10000000)",
            "select repeat('y', 10000000) || make_array(repeat('x', 10000000))",
            "select (select repeat('x', 10000000)) || (select repeat('y', 10000000))",
            "with t as (select repeat('x', 10000000) as v) select length(v || v) from t",
        ];
        let mut wrong = vec![];
        for text in over {
            match crate::support::run(&sql, text).await {
                Err(e)
                    if e.class() == nwdb_sql::ErrorClass::ResourceLimit
                        && e.message().contains("concatenation would take a value of") => {}
                r => wrong.push(format!("{text}: {:?}", r.map(|_| ()))),
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
        // Just under the cap of 16 MiB: two halves of 8,000,000 bytes.
        let at = crate::support::rows(
            &sql,
            "select length(repeat('x', 8000000) || repeat('y', 8000000))",
        )
        .await;
        assert_eq!(at, vec![vec![Some("16000000".into())]]);
        let at = crate::support::rows(&sql, "select cardinality(range(1000000) || range(1000000))")
            .await;
        assert_eq!(at, vec![vec![Some("2000000".into())]]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn concatenation_within_the_cap_keeps_its_meaning() {
    limited(120, async {
        let (sql, _) = crate::support::product_engine();
        let got = crate::support::rows(
            &sql,
            "select 'x' || null is null, null || 'x' is null, 1 || 'a', 'a' || 2.5, 'ab' || 'cd', \
             array_to_string([1] || [2], ','), array_to_string([1, 2] || 3, ','), \
             array_to_string(0 || [1], ','), concat('a', null, 'b'), \
             encode(decode('ab', 'hex') || decode('cd', 'hex'), 'hex')",
        )
        .await;
        let want: Vec<Option<String>> = [
            "true", "true", "1a", "a2.5", "abcd", "1,2", "1,2,3", "0,1", "ab", "abcd",
        ]
        .iter()
        .map(|s| Some(s.to_string()))
        .collect();
        assert_eq!(got, vec![want]);
        // Over a table: each row once, NULL where the column is NULL.
        let got = crate::support::rows(
            &sql,
            "select count(*), count(name), \
             sum(case when 'a' || name || 'b' = concat('a', name, 'b') then 1 else 0 end), \
             sum(case when ('a' || name || 'b') is null then 1 else 0 end) from spans",
        )
        .await;
        let n: Vec<i64> = got[0]
            .iter()
            .map(|c| c.as_deref().unwrap_or("0").parse().unwrap())
            .collect();
        assert!(n[0] > 0 && n[2] == n[1] && n[3] == n[0] - n[1], "{got:?}");
        // The column keeps the name PostgreSQL gives an operator.
        let batches = crate::support::run(&sql, "select 'a' || name from spans limit 1")
            .await
            .expect("answered");
        assert_eq!(batches[0].schema().field(0).name(), "?column?");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn four_sessions_growing_texts_by_concatenation_do_not_end_the_server_process() {
    limited(300, async {
        let mut server = Child3::start(Some(MACHINE_KIB));
        let text = grown(7);
        let mut sessions = vec![];
        for _ in 0..4 {
            let mut c = Raw::open(server.addr).await;
            c.send(&q(&text)).await;
            sessions.push(c);
        }
        let t = Instant::now();
        let replies = futures::future::join_all(
            sessions
                .iter_mut()
                .map(|c| c.reply(Duration::from_secs(120))),
        )
        .await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        let ended = server.ended();
        let answers: Vec<String> = replies
            .iter()
            .map(|r| match r {
                None => "no answer".into(),
                Some(m) => format!("{} {:?}", tags(m), code_of(m)),
            })
            .collect();
        assert!(
            ended.is_none(),
            "four sessions, each running one statement of {} bytes at the default limits, must be \
             answered or refused with the server process alive; each statement grows a text by \
             `||` to 1,792 MB (under the library's 2 GiB limit), which with the copies made on the \
             way peaks at about 3.5 GB for the process (one_text_grown_by_concatenation_to_its_\
             largest_is_answered_alone), outside the memory pool, so four need about 14 GB; under \
             {} GiB of address space the process ended ({ended:?}) after {:?}; answers {answers:?}",
            text.len(),
            MACHINE_KIB >> 20,
            t.elapsed()
        );
    })
    .await;
}

// ---- drivers that never end by themselves ----

/// Runs `text` on an engine with one slot and a deadline of 3 s to its end and drops it; a second
/// statement must get the slot back in bounded time after that (tried once a second, up to 90 s after
/// the stream ended). Returns the class of the error that ended the stream, if one did.
async fn slot_comes_back(text: &str) -> Result<Option<ErrorClass>, String> {
    let sql = Sql::new(
        TestSource::product(vec![]),
        Limits {
            deadline: Duration::from_secs(3),
            max_statements: 1,
            ..Limits::default()
        },
    );
    let t = Instant::now();
    let p = sql.prepare(text, &[]).await.map_err(|e| e.to_string())?;
    let mut class = None;
    match p.execute(&[], Cancel::new()).await {
        Err(e) => {
            eprintln!("{text}: {:?} {}", e.class(), e.message());
            class = Some(e.class());
        }
        Ok(mut rows) => {
            while let Some(r) = rows.next().await {
                if let Err(e) = r {
                    eprintln!("{text}: {:?} after {:?}", e.class(), t.elapsed());
                    class = Some(e.class());
                    break;
                }
            }
        }
    }
    let ended = Instant::now();
    loop {
        let again = sql
            .prepare("select 1", &[])
            .await
            .map_err(|e| e.to_string())?;
        match again.execute(&[], Cancel::new()).await {
            Ok(_) => {
                eprintln!(
                    "{text}: slot back {:?} after the stream ended",
                    ended.elapsed()
                );
                return Ok(class);
            }
            Err(e)
                if e.class() == ErrorClass::ResourceLimit
                    && e.message().starts_with("too many statements") =>
            {
                if ended.elapsed() >= Duration::from_secs(90) {
                    return Err(format!(
                        "{text}: the slot was still held 90 s after the stream ended: {}",
                        e.message()
                    ));
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Err(e) => return Err(format!("{text}: select 1 failed: {}", e.message())),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn statements_that_never_end_by_themselves_give_their_slot_back_after_the_deadline() {
    limited(1000, async {
        let texts = [
            "with recursive t(n) as (select 1 union all select n + 1 from t) select count(*) from t",
            "with recursive t(n) as (select 1 union all select n from t) select count(*) from t",
            "select count(*) from generate_series(1, 9223372036854775806)",
            "select count(*) from (select unnest(range(2000000)) x) a, (select unnest(range(2000000)) y) b",
            "select max(v) from (select row_number() over (order by generate_series) v from generate_series(1, 9223372036854775806)) t",
        ];
        let mut held = vec![];
        for t in texts {
            if let Err(e) = slot_comes_back(t).await {
                held.push(e);
            }
        }
        assert!(held.is_empty(), "{held:#?}");
    })
    .await;
}

/// How long after the stream of `text` ends (deadline 3 s, one slot) a second statement waits for the
/// slot, tried every 4 s up to `max`; `None` if it never got it.
async fn slot_held_for(text: &str, max: Duration) -> Option<Duration> {
    let sql = Sql::new(
        TestSource::product(vec![]),
        Limits {
            deadline: Duration::from_secs(3),
            max_statements: 1,
            ..Limits::default()
        },
    );
    let p = sql.prepare(text, &[]).await.expect("planned");
    if let Ok(mut rows) = p.execute(&[], Cancel::new()).await {
        while let Some(r) = rows.next().await {
            if let Err(e) = r {
                eprintln!("{text}: {:?}", e.class());
                break;
            }
        }
    }
    let ended = Instant::now();
    let again = sql.prepare("select 1", &[]).await.expect("planned");
    while ended.elapsed() < max {
        if again.execute(&[], Cancel::new()).await.is_ok() {
            return Some(ended.elapsed());
        }
        tokio::time::sleep(Duration::from_secs(4)).await;
    }
    None
}

#[tokio::test(flavor = "multi_thread")]
async fn a_counted_cross_join_gives_its_slot_back_after_the_deadline() {
    limited(300, async {
        let text = "select count(*) from generate_series(1, 100000000) a \
                    cross join generate_series(1, 100000000) b";
        let held = slot_held_for(text, Duration::from_secs(120)).await;
        assert!(
            held.is_some(),
            "a statement of 100 bytes with a deadline of 3 s must give its slot back soon after \
             the deadline; `count(*)` of a cross join reads no column, so the join's build side \
             (10^8 rows of no column) costs nothing in the memory pool, and the join then emits \
             one batch for each row of it without ever returning Pending: the aggregate above \
             takes them all in one poll, so the driver never looks at its stop signal again (the \
             whole statement is about 10^12 batches); 120 s after the deadline the only slot was \
             still held"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn operators_that_loop_over_their_input_give_their_slot_back_after_the_deadline() {
    limited(600, async {
        let cross = "generate_series(1, 100000000) a cross join generate_series(1, 100000000) b";
        let texts = [
            format!("select count(*) from (select 1 from {cross} limit 1000000000000) t"),
            format!("select max(r) from (select row_number() over () as r from {cross}) t"),
            "select count(*), max(x) from (select generate_series as x from generate_series(1, 100000000)) a \
             cross join generate_series(1, 100000000) b"
                .to_string(),
            "with recursive t(n) as (select 1 union all select t.n + 1 from t cross join \
             generate_series(1, 100000000) g) select count(*) from t"
                .to_string(),
        ];
        let mut held = vec![];
        for t in &texts {
            let h = slot_held_for(t, Duration::from_secs(60)).await;
            eprintln!("{t}: slot back {h:?} after the stream ended");
            if h.is_none_or(|h| h > Duration::from_secs(10)) {
                held.push(format!("{t}: {h:?}"));
            }
        }
        assert!(held.is_empty(), "{held:#?}");
    })
    .await;
}

/// A join whose condition never holds, with `build` rows on its build side and 10^8 on its probe side.
fn never_matching(build: usize) -> String {
    format!(
        "select count(*) from (select generate_series as x from generate_series(1, {build})) a join \
         (select generate_series as y from generate_series(1, 100000000)) b on x + y < 0"
    )
}

/// Such a join compares every row of its build side with one batch of its probe side inside one poll, so
/// it gives its slot back when that batch is done, not at the deadline (README, Known gaps). How long that
/// takes depends on the machine, so it is measured by hand, not bounded.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement: run it by name with --ignored --nocapture"]
async fn measure_how_long_a_join_that_never_matches_keeps_its_slot() {
    limited(300, async {
        let text = never_matching(200_000);
        let h = slot_held_for(&text, Duration::from_secs(120)).await;
        eprintln!("{text}: slot back {h:?} after the stream ended");
        assert!(
            h.is_some(),
            "the slot was still held 120 s after the deadline"
        );
    })
    .await;
}

/// With a small build side the same join is answered at its deadline, the caller is not held, and the
/// slot comes back soon after.
#[tokio::test(flavor = "multi_thread")]
async fn a_join_that_never_matches_is_answered_at_its_deadline_and_gives_its_slot_back() {
    limited(300, async {
        let class = slot_comes_back(&never_matching(2_000)).await;
        assert_eq!(class, Ok(Some(ErrorClass::Deadline)));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement: run it by name with --ignored --nocapture"]
async fn how_long_a_join_that_never_matches_holds_its_slot() {
    for build in [200_000, 2_000_000] {
        let h = slot_held_for(&never_matching(build), Duration::from_secs(900)).await;
        eprintln!(
            "a join that never matches, {build} rows on its build side: slot back {h:?} after the stream ended"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_cross_join_gives_its_slot_back_with_its_answer_unchanged_otherwise() {
    limited(120, async {
        let sql = Sql::new(
            TestSource::product(vec![]),
            Limits {
                max_statements: 1,
                ..Limits::default()
            },
        );
        let p = sql
            .prepare(
                "select count(*) from generate_series(1, 100000000) a \
                 cross join generate_series(1, 100000000) b",
                &[],
            )
            .await
            .expect("planned");
        let cancel = Cancel::new();
        let mut rows = p.execute(&[], cancel.clone()).await.expect("started");
        // Past the build side (under 3 s), into the probe, which never returns Pending.
        tokio::time::sleep(Duration::from_secs(6)).await;
        cancel.cancel();
        let e = rows.next().await;
        assert!(
            matches!(&e, Some(Err(e)) if e.class() == nwdb_sql::ErrorClass::Cancelled),
            "{e:?}"
        );
        drop(rows);
        let t = Instant::now();
        let again = sql.prepare("select 1", &[]).await.expect("planned");
        let mut got = None;
        while t.elapsed() < Duration::from_secs(10) {
            if let Ok(r) = again.execute(&[], Cancel::new()).await {
                got = Some(r);
                break;
            }
        }
        assert!(got.is_some(), "the slot was not given back 10 s after the cancel");
        // What the wrappers must not change: rows, order, and the plan shown.
        let (sql, _) = crate::support::product_engine();
        let rows = crate::support::rows(
            &sql,
            "select x, y from (select generate_series as x from generate_series(1, 3)) a cross join \
             (select generate_series as y from generate_series(1, 2)) b order by 1 desc, 2",
        )
        .await;
        assert_eq!(rows.len(), 6);
        assert_eq!(rows[0], vec![Some("3".into()), Some("1".into())]);
        let plan = crate::support::rows(&sql, "explain select count(*) from generate_series(1, 10)")
            .await;
        let text = format!("{plan:?}");
        assert!(!text.contains("Halting"), "{text}");
        let analyzed =
            crate::support::rows(&sql, "explain analyze select count(*) from generate_series(1, 10)")
                .await;
        let text = format!("{analyzed:?}");
        assert!(
            text.contains("AggregateExec") && text.contains("output_rows") && !text.contains("Halting"),
            "{text}"
        );
    })
    .await;
}

// ---- measurements ----

/// Runs `text` once and says how long `prepare` and the run took, and what came of it.
async fn timed(sql: &Sql, what: &str, text: &str) {
    let t = Instant::now();
    let p = sql.prepare(text, &[]).await;
    let planned = t.elapsed();
    let r = match p {
        Err(e) => Err(e),
        Ok(p) => match p.execute(&[], Cancel::new()).await {
            Err(e) => Err(e),
            Ok(mut rows) => {
                let mut n = Ok(0);
                while let Some(b) = rows.next().await {
                    match b {
                        Ok(b) => n = n.map(|k| k + b.num_rows()),
                        Err(e) => {
                            n = Err(e);
                            break;
                        }
                    }
                }
                n
            }
        },
    };
    let seen = match r {
        Ok(n) => format!("{n} rows"),
        Err(e) => format!("{:?} {}", e.class(), e.message()),
    };
    eprintln!(
        "{what}: prepare {planned:?}, prepare and run {:?}: {seen}",
        t.elapsed()
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement: run it by name with --ignored --nocapture"]
async fn what_the_bounds_cost() {
    let (sql, _) = crate::support::product_engine();
    for _ in 0..3 {
        timed(
            &sql,
            "scan and aggregate of 30,000,000 rows",
            "select count(*), sum(generate_series), max(generate_series) from generate_series(1, 30000000)",
        )
        .await;
    }
    timed(&sql, "CUBE of 12 columns, one row", &cube(12)).await;
    let wide: Vec<String> = (1..=12)
        .map(|i| format!("generate_series % {} as c{i}", i + 1))
        .collect();
    for rows in [10_000, 100_000] {
        timed(
            &sql,
            &format!("CUBE of 12 columns, {rows} rows"),
            &format!(
                "select count(*) from (select {} from generate_series(1, {rows})) t group by cube({})",
                wide.join(", "),
                names(1, 12)
            ),
        )
        .await;
    }
    timed(
        &sql,
        "4,096 grouping sets listed",
        &grouped(&format!(
            "grouping sets ({})",
            (1..=4_096)
                .map(|i| format!("(c{})", 1 + i % 13))
                .collect::<Vec<_>>()
                .join(", ")
        )),
    )
    .await;
    timed(&sql, "480 window functions", &windows(480)).await;
    timed(
        &sql,
        "EXPLAIN VERBOSE of 480 window functions",
        &format!("explain verbose {}", windows(480)),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement: run it by name with --ignored --nocapture"]
async fn what_the_stop_wrapper_costs() {
    let (sql, _) = crate::support::product_engine();
    for _ in 0..5 {
        timed(
            &sql,
            "scan and aggregate of 30,000,000 rows",
            "select count(*), sum(generate_series), max(generate_series) from generate_series(1, 30000000)",
        )
        .await;
    }
}

/// Sends `text` on a fresh session and reads the reply without keeping the rows, for up to `limit`, then
/// closes the session: the bytes and rows received, the SQLSTATE of an error, and whether it ended.
async fn drained(addr: SocketAddr, text: &str, limit: Duration) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let t = Instant::now();
    let mut s = tokio::net::TcpStream::connect(addr).await.expect("connect");
    s.write_all(&startup_packet(&[("user", "u")]))
        .await
        .expect("start-up");
    s.write_all(&q(text)).await.expect("send");
    let end = tokio::time::Instant::now() + limit;
    let mut buf = vec![0u8; 1 << 16];
    let (mut bytes, mut rows, mut code, mut ready) = (0u64, 0u64, None, 0);
    let (mut head, mut body, mut left, mut tag) = (vec![], vec![], 0usize, 0u8);
    while ready < 2 {
        let n = match tokio::time::timeout_at(end, s.read(&mut buf)).await {
            Ok(Ok(n)) if n > 0 => n,
            _ => break,
        };
        bytes += n as u64;
        let mut i = 0;
        while i < n {
            if left > 0 {
                let k = left.min(n - i);
                if tag != b'D' {
                    body.extend_from_slice(&buf[i..i + k]);
                }
                (left, i) = (left - k, i + k);
            } else {
                head.push(buf[i]);
                i += 1;
                if head.len() < 5 {
                    continue;
                }
                tag = head[0];
                left = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize - 4;
                head.clear();
                body.clear();
                rows += u64::from(tag == b'D');
            }
            if left == 0 && head.is_empty() && tag != 0 {
                match tag {
                    b'E' => code = Some(problem_of(&body).1),
                    b'Z' => ready += 1,
                    _ => {}
                }
                tag = 0;
            }
        }
    }
    format!(
        "{} MB and {rows} rows in {:?}, error {code:?}, {}",
        bytes >> 20,
        t.elapsed(),
        if ready == 2 { "ended" } else { "still running" }
    )
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement: run it by name with --ignored --nocapture"]
async fn what_values_built_outside_the_pool_cost() {
    let big = "x".repeat(200 << 10);
    let texts = [
        (
            "repeat of 16 MB over 8,192 rows",
            "select repeat('x', 16000000) from generate_series(1, 8192)".to_string(),
        ),
        (
            "the same through a cross join",
            "select v from (select repeat('x', 16000000) as v) a cross join generate_series(1, 8192)"
                .to_string(),
        ),
        (
            "a 200 KiB literal over 100,000 rows",
            format!("select '{big}' from generate_series(1, 100000)"),
        ),
        (
            "the same in 1,000 columns",
            format!(
                "select {} from (select '{big}' as v from generate_series(1, 100000)) t",
                (1..=1000)
                    .map(|i| format!("v as c{i}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        ),
    ];
    for (what, text) in &texts {
        let mut server = Child3::start(Some(MACHINE_KIB));
        let seen = drained(server.addr, text, Duration::from_secs(30)).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        eprintln!(
            "alone, {what}: {seen}; peak {} MB; process ended: {:?}",
            peak_mb(server.child.id()),
            server.ended()
        );
        let mut server = Child3::start(Some(MACHINE_KIB));
        let addr = server.addr;
        let all =
            futures::future::join_all((0..8).map(|_| drained(addr, text, Duration::from_secs(30))))
                .await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        eprintln!(
            "eight at once, {what}: {all:?}; peak {} MB; process ended: {:?}",
            peak_mb(server.child.id()),
            server.ended()
        );
    }
}

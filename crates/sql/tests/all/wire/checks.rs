//! Properties of the wire front end that a peer without credentials can test from outside: what it can
//! make the server hold, keep busy or say, and what survives it. Each test states one property in its
//! name and in its failure message.

use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::OnceLock;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

use nwdb_sql::Limits;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::runtime::Runtime;

use super::alloc;
use super::client::*;
use super::fixtures::*;
use crate::checks2::Raw;

// ---- helpers ----

/// The tests that measure the memory of the whole process run one at a time.
pub(crate) async fn memory_turn() -> tokio::sync::MutexGuard<'static, ()> {
    static TURN: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    TURN.get_or_init(|| tokio::sync::Mutex::new(()))
        .lock()
        .await
}

/// `n` times `1`, comma separated.
fn ones(n: usize) -> String {
    let mut s = String::with_capacity(2 * n);
    for i in 0..n {
        if i > 0 {
            s.push(',');
        }
        s.push('1');
    }
    s
}

/// A runtime of its own for a server, so that what blocks its threads cannot block the test's client.
struct ServerRuntime(Option<Runtime>);

impl ServerRuntime {
    fn new(workers: usize) -> Self {
        Self(Some(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(workers)
                .enable_all()
                .build()
                .expect("runtime"),
        ))
    }

    async fn start(&self) -> Srv {
        let rt = self.0.as_ref().expect("runtime");
        rt.spawn(start()).await.expect("server started")
    }
}

impl Drop for ServerRuntime {
    fn drop(&mut self) {
        // Dropping a runtime inside another one is not allowed; this does not wait.
        if let Some(rt) = self.0.take() {
            rt.shutdown_background();
        }
    }
}

pub(crate) const CHILD: &str = "NWDB_WIRE_CHECKS_CHILD";

/// A server in a process of its own, for inputs that might end the process.
pub(crate) struct ChildServer {
    child: Child,
    pub(crate) addr: SocketAddr,
}

impl ChildServer {
    pub(crate) fn start() -> Self {
        let mut child = Command::new(std::env::current_exe().expect("the test binary"))
            .args([
                "--exact",
                "wire::checks::server_in_a_child_process",
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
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
                // The test harness prints the test's name first, on the same line.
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

    /// How the process ended, if it has.
    pub(crate) fn ended(&mut self) -> Option<ExitStatus> {
        self.child.try_wait().ok().flatten()
    }
}

impl Drop for ChildServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// How long a child server lives when nothing ends it: as long as the longest limit of a test that
/// starts one (1,200 s, in `shapes`). It starts after its test does, so the limit of the test always
/// comes first, and a slow run never loses its server to this clock.
const CHILD_LIFE: Duration = Duration::from_secs(1_200);

#[tokio::test(flavor = "multi_thread")]
#[ignore = "the server process of the tests that may end one; they start it themselves"]
async fn server_in_a_child_process() {
    if std::env::var_os(CHILD).is_none() {
        return;
    }
    let srv = start().await;
    println!("listening on {}", srv.addr);
    tokio::time::sleep(CHILD_LIFE).await;
}

/// Start up on a raw socket and return the tags of what came back, up to ReadyForQuery or the end.
async fn start_up_raw(addr: SocketAddr) -> String {
    let mut s = TcpStream::connect(addr).await.expect("connect");
    let _ = s.write_all(&startup_packet(&[("user", "u")])).await;
    let mut got = vec![];
    let mut chunk = [0u8; 4096];
    let end = Instant::now() + Duration::from_secs(5);
    loop {
        let tags = tags_of(&got);
        if tags.contains('Z') {
            return tags;
        }
        match tokio::time::timeout_at(end.into(), s.read(&mut chunk)).await {
            Ok(Ok(n)) if n > 0 => got.extend_from_slice(&chunk[..n]),
            _ => return tags,
        }
    }
}

/// The tags of the complete backend messages in `b`.
fn tags_of(mut b: &[u8]) -> String {
    let mut tags = String::new();
    while b.len() >= 5 {
        let len = i32::from_be_bytes([b[1], b[2], b[3], b[4]]) as usize;
        if b.len() < 1 + len {
            break;
        }
        tags.push(b[0] as char);
        b = &b[1 + len..];
    }
    tags
}

// ---- the process survives ----

fn chain(term: &str, op: &str, n: usize) -> String {
    let mut s = String::from("select ");
    for i in 0..n {
        if i > 0 {
            s.push_str(op);
        }
        s.push_str(term);
    }
    s.push_str(" as v");
    s
}

/// How long one long or deep statement may take to be answered. The slowest of them, a chain of 450
/// `||` that runs, takes about 11 s in a debug build on a developer machine, and a slow shared machine
/// needs several times that. The property is that the server lives and answers, not how fast.
const ANSWER_LIMIT: Duration = Duration::from_secs(90);

/// Sends one statement on a fresh session of the child server and gives the reply. Each step prints a
/// line with its time as it completes, so that the output of a failed run shows how long the steps
/// before it took; a step without a reply fails with its name and the state of the server process.
async fn step(server: &mut ChildServer, what: &str, sql: &str, extended: bool) -> Reply {
    let protocol = if extended { "extended" } else { "simple" };
    let what = format!("{what} ({} bytes, {protocol} protocol)", sql.len());
    let bytes = if extended {
        [parse("", sql, &[]), sync()].concat()
    } else {
        q(sql)
    };
    let t = Instant::now();
    let mut c = Raw::open(server.addr).await;
    // The limit covers the sending too: a server that does not read can hold it.
    let msgs = tokio::time::timeout(ANSWER_LIMIT, async {
        c.send(&bytes).await;
        c.reply(ANSWER_LIMIT).await
    })
    .await
    .ok()
    .flatten();
    let Some(msgs) = msgs else {
        let waited = t.elapsed();
        // A process that is ending gets a moment to be gone.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let state = match server.ended() {
            None => "still lives".to_string(),
            Some(status) => format!("has ended: {status}"),
        };
        panic!("{what}: no reply after {waited:?}; the server process {state}");
    };
    let r = Reply { msgs };
    eprintln!(
        "{what}: {} {:?} in {:?}",
        r.tags(),
        r.errors().first(),
        t.elapsed()
    );
    r
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_chain_of_operators_does_not_end_the_server_process() {
    limited(300, async {
        let mut ended = vec![];
        for (term, op) in [("1", "+"), ("'a'", "||"), ("true", " and ")] {
            let mut server = ChildServer::start();
            for n in [100, 300, 1_000, 3_000, 10_000, 100_000] {
                let sql = chain(term, op, n);
                let what = format!("{n} terms `{term}{op}{term}...`");
                step(&mut server, &what, &sql, false).await;
                tokio::time::sleep(Duration::from_millis(300)).await;
                if let Some(status) = server.ended() {
                    ended.push(format!("{what} ({} bytes): {status}", sql.len()));
                    break;
                }
            }
            if server.ended().is_none() {
                let r = step(&mut server, "the last statement", "select 1", false).await;
                assert_eq!(r.first_column(), ["1"], "{:?}", r.errors());
            }
        }
        assert!(
            ended.is_empty(),
            "one statement far below the message limit ended the whole server process, every \
             session with it; a client must get an error instead: {ended:#?}"
        );
    })
    .await;
}

// ---- memory ----

/// What parsing and planning a statement of dense one-character tokens costs at its peak, in bytes of
/// memory per byte of text, with a margin over what was measured (about 260). The README states it.
const PARSE_PEAK_PER_BYTE: usize = 400;

#[tokio::test(flavor = "multi_thread")]
async fn one_message_costs_a_bounded_multiple_of_its_size() {
    limited(300, async {
        let _turn = memory_turn().await;
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        let cap = nwdb_sql::wire::WireConfig::new(nwdb_sql::Sql::new(
            crate::support::TestSource::product(vec![]),
            Limits::default(),
        ))
        .max_statement_bytes;
        // Over the statement limit: refused before the text is looked at, so it costs about what it
        // takes to read it.
        let over = format!("select v from nosuchtable where v in ({})", ones(512 * 1024));
        let msg = q(&over);
        // The peak is the whole process's, and tests that do not take the memory turn allocate at the
        // same time and only add to it: the smallest of a few attempts is the cost of the message.
        let mut peak = usize::MAX;
        for _ in 0..4 {
            let base = alloc::live();
            alloc::reset_peak();
            c.send_raw(&msg).await;
            let r = c.until_ready().await;
            peak = peak.min(alloc::peak().saturating_sub(base));
            assert_eq!(r.code().as_deref(), Some("54000"), "{:?}", r.errors());
            if peak <= 3 * msg.len() {
                break;
            }
        }
        eprintln!("refused message of {} bytes: peak {peak} bytes", msg.len());
        assert!(
            peak <= 3 * msg.len(),
            "a Query of {} bytes over the statement limit made the process hold {peak} bytes more at \
             its peak, more than 3 times its size",
            msg.len()
        );
        // Just under the limit, text of the densest kind (a token per byte): what it costs is reading
        // and parsing it, a bounded multiple of its size.
        let n = (cap - 60) / 2;
        let under = format!("select v from nosuchtable where v in ({})", ones(n));
        assert!(under.len() <= cap);
        let msg = q(&under);
        let base = alloc::live();
        alloc::reset_peak();
        let t = Instant::now();
        c.send_raw(&msg).await;
        let r = c.until_ready().await;
        let took = t.elapsed();
        let peak = alloc::peak().saturating_sub(base);
        assert_eq!(r.code().as_deref(), Some("42P01"), "{:?}", r.errors());
        let times = peak as f64 / under.len() as f64;
        eprintln!(
            "one statement of {} bytes: peak {peak} bytes ({times:.0}x), {took:?}",
            under.len()
        );
        assert!(
            peak <= PARSE_PEAK_PER_BYTE * under.len(),
            "one Query of {} bytes made the process hold {peak} bytes more at its peak ({times:.0} \
             times its size) while it was read and parsed; the README gives {PARSE_PEAK_PER_BYTE}",
            under.len()
        );
        assert_eq!(c.col("select 1").await, ["1"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn prepared_statements_hold_a_bounded_multiple_of_their_text() {
    limited(300, async {
        let _turn = memory_turn().await;
        let srv = start().await;
        let sql = format!("select 1 as v where 1 in ({})", ones(64 * 1024));
        // A connection keeps at most 1 MiB of statement text, so seven statements per connection;
        // several connections give the text enough weight.
        let k = 7;
        let conns = 4;
        let mut cs = Vec::new();
        for _ in 0..conns {
            cs.push(Client::connect(srv.addr).await);
        }
        // The count of live bytes is the whole process's, and the other tests of this binary
        // allocate and free while this one runs: what they free between the two readings is
        // added to what the statements seem to hold, and what they allocate is taken off it. That
        // disturbance does not grow with the statements (it has been as much as 14 MB), so the
        // text is made large (about 3.7 MB, which puts the bound near 59 MB), and the middle of
        // three rounds is judged. Quiet, the statements hold about one times their text.
        let mut rounds = Vec::new();
        for _ in 0..3 {
            for c in cs.iter_mut() {
                let mut msgs: Vec<Vec<u8>> =
                    (0..k).map(|i| parse(&format!("s{i}"), &sql, &[])).collect();
                msgs.push(sync());
                c.send_all(&msgs).await;
                let r = c.until_ready().await;
                assert!(r.errors().is_empty(), "{:?}", r.errors());
                assert_eq!(r.tags(), format!("{}Z", "1".repeat(k)));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            let with = alloc::live();
            for c in cs.iter_mut() {
                let mut msgs: Vec<Vec<u8>> =
                    (0..k).map(|i| close(b'S', &format!("s{i}"))).collect();
                msgs.push(sync());
                c.send_all(&msgs).await;
                c.until_ready().await;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            rounds.push(with.saturating_sub(alloc::live()));
        }
        let text = conns * k * sql.len();
        eprintln!(
            "rounds, in times the text of {text} bytes: {:?}",
            rounds.iter().map(|r| format!("{:.1}", *r as f64 / text as f64)).collect::<Vec<_>>()
        );
        rounds.sort_unstable();
        let held = rounds[1];
        let times = held as f64 / text as f64;
        eprintln!(
            "{} statements of {} bytes hold {held} bytes ({times:.0}x)",
            conns * k,
            sql.len()
        );
        assert!(
            held <= 16 * text,
            "{} prepared statements of {} bytes of text each held {held} bytes until they were \
             closed ({times:.0} times their text); a connection may keep 256 named statements, each \
             up to the statement limit",
            conns * k,
            sql.len()
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_read_buffer_stays_within_the_message_limit() {
    limited(120, async {
        let _turn = memory_turn().await;
        let limit = 9 << 20;
        let srv = start_with(Limits::default(), |c| c.max_message_bytes = limit).await;
        let mut c = Client::connect(srv.addr).await;
        c.send_all(&[parse("", "select 1", &[]), sync()]).await;
        c.until_ready().await;
        // A Bind of 8.5 MiB for a statement without parameters: refused as soon as it is read.
        let big = vec![b'x'; 17 << 19];
        let bytes = [bind("", "", &[], &[Some(big.as_slice())], &[]), sync()].concat();
        drop(big);
        // Other tests of the binary allocate at the same time and only add to what is measured: the
        // smallest of a few attempts is the cost of the message itself. On a loaded machine four
        // attempts were all disturbed once (a peak of 10.6 MiB against a bound of 10 MiB), so
        // there are sixteen; the loop stops at the first quiet one.
        let (mut peak, mut kept) = (usize::MAX, usize::MAX);
        for _ in 0..16 {
            let base = alloc::live();
            alloc::reset_peak();
            c.send_raw(&bytes).await;
            let r = c.until_ready().await;
            assert_eq!(r.code().as_deref(), Some("08P01"), "{:?}", r.errors());
            peak = peak.min(alloc::peak().saturating_sub(base));
            tokio::time::sleep(Duration::from_millis(200)).await;
            kept = kept.min(alloc::live().saturating_sub(base));
            if peak <= limit + (1 << 20) && kept <= 1 << 20 {
                break;
            }
        }
        eprintln!("read buffer: peak {peak}, kept {kept}, limit {limit}");
        assert!(
            peak <= limit + (1 << 20),
            "reading one message of 8.5 MiB took {peak} bytes at the peak, more than the message \
             limit of {limit} bytes that bounds `the message being read`"
        );
        assert!(
            kept <= 1 << 20,
            "after the message was answered the connection still holds {kept} bytes"
        );
    })
    .await;
}

// ---- slots, deadlines and disconnects ----

#[tokio::test(flavor = "multi_thread")]
async fn a_suspended_portal_frees_its_slot_at_its_deadline_while_the_client_does_not_read() {
    limited(60, async {
        let limits = Limits {
            max_statements: 1,
            deadline: Duration::from_secs(3),
            ..Limits::default()
        };
        let srv = start_with(limits, |_| {}).await;
        let mut a = Client::connect(srv.addr).await;
        a.send_all(&[
            parse("", "select n from slow", &[]),
            bind("", "", &[], &[], &[]),
            execute("", 1),
            sync(),
        ])
        .await;
        let r = a.until_ready().await;
        assert!(r.tags().contains('s'), "{}", r.tags());
        // The client keeps sending and stops reading. Each pair is answered with an error about as
        // long as the request, so the server's writes block once the socket buffers are full.
        let pair = [describe(b'S', &"z".repeat(9000)), sync()].concat();
        let flood = tokio::spawn(async move {
            loop {
                a.send_raw(&pair).await;
            }
        });
        tokio::time::sleep(Duration::from_secs(6)).await;
        let mut b = Client::connect(srv.addr).await;
        let r = b.simple("select 1").await;
        flood.abort();
        assert!(
            r.errors().is_empty(),
            "the statement of a suspended portal is 3 s past its 3 s deadline, yet it still holds the \
             only statement slot because its connection is blocked writing: {:?}",
            r.errors()
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn terminate_and_close_while_a_statement_runs_stops_it() {
    limited(60, async {
        let limits = Limits {
            deadline: Duration::from_secs(40),
            ..Limits::default()
        };
        let srv = start_with(limits, |_| {}).await;
        let mut c = Client::connect(srv.addr).await;
        c.send_raw(&q("select count(*) from slow")).await;
        eventually(Duration::from_secs(5), "the scan started", || {
            srv.slow.produced.load(SeqCst) > 0
        })
        .await;
        // What a driver does when it gives up on a statement: Terminate, then close.
        c.send_raw(&frame(b'X', &[])).await;
        drop(c);
        let t = Instant::now();
        while !srv.slow.stopped.load(SeqCst) && t.elapsed() < Duration::from_secs(5) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            srv.slow.stopped.load(SeqCst),
            "a client sent Terminate and closed its connection while its statement ran; 5 s later \
             the statement still runs and holds its slot (until its deadline of 40 s)"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn silent_sockets_do_not_lock_out_a_client_while_sessions_are_free() {
    limited(60, async {
        let srv = start_with(Limits::default(), |c| c.max_connections = 2).await;
        // Sockets that send nothing: no session is in use.
        let mut silent = vec![];
        for _ in 0..40 {
            silent.push(TcpStream::connect(srv.addr).await.expect("connect"));
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        let tags = start_up_raw(srv.addr).await;
        assert!(
            tags.contains('Z'),
            "no session is in use, but while 40 sockets that sent nothing are open a client that \
             starts up is closed at once (it got `{tags}`, not even error 53300); the sockets need \
             no credentials and are renewed every startup_timeout"
        );
        drop(silent);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_while_the_client_reads_slowly_ends_the_statement_and_keeps_the_session() {
    limited(60, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        c.send_raw(&q("select n, s from fast")).await;
        c.read_until(b'D').await;
        // A client slower than the result: for a moment it reads nothing, so the server waits on
        // its writes. Then the user cancels.
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(cancel(srv.addr, c.pid, &c.key).await.is_empty());
        let r = c.until_ready_or_eof().await;
        let rows = r.msgs.iter().filter(|m| m.tag == b'D').count();
        let tail: String = r.tags().chars().filter(|t| *t != 'D').collect();
        let closed = c.closed_within(Duration::from_secs(2)).await;
        assert!(
            r.code().as_deref() == Some("57014") && tail.ends_with('Z'),
            "a cancel while the server waited on a slow reader must end the statement with 57014 \
             and keep the session; after {rows} more rows the server sent `{tail}` and {}",
            if closed {
                "closed the connection"
            } else {
                "kept the connection"
            }
        );
        assert_eq!(c.col("select 1").await, ["1"]);
    })
    .await;
}

// ---- counts that the protocol carries in 16 bits ----

/// The number of field descriptions in the body of a RowDescription after its count.
fn described_fields(mut b: &[u8]) -> usize {
    let mut n = 0;
    while let Some(end) = b.iter().position(|c| *c == 0) {
        if b.len() < end + 1 + 18 {
            break;
        }
        b = &b[end + 1 + 18..];
        n += 1;
    }
    n
}

#[tokio::test(flavor = "multi_thread")]
async fn a_result_wider_than_the_column_count_field_is_refused() {
    limited(300, async {
        let _turn = memory_turn().await;
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        let cols: Vec<String> = (0..32_768).map(|i| format!("1 c{i}")).collect();
        let sql = format!("select {}", cols.join(","));
        c.send_all(&[parse("", &sql, &[]), describe(b'S', ""), sync()])
            .await;
        let r = c.until_ready().await;
        if let Some(t) = r.msgs.iter().find(|m| m.tag == b'T') {
            let count = i16::from_be_bytes([t.body[0], t.body[1]]);
            let fields = described_fields(&t.body[2..]);
            assert_eq!(
                i64::from(count),
                fields as i64,
                "a RowDescription says it has {count} columns and describes {fields}: a result with \
                 more columns than the 16-bit count can say must be an error (PostgreSQL allows 1664)"
            );
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_statement_with_more_parameters_than_the_count_field_is_refused() {
    limited(120, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        c.send_all(&[
            parse("", "select $70000 as v", &[]),
            describe(b'S', ""),
            sync(),
        ])
        .await;
        let r = c.until_ready().await;
        if let Some(t) = r.msgs.iter().find(|m| m.tag == b't') {
            let count = u16::from_be_bytes([t.body[0], t.body[1]]);
            let oids = (t.body.len() - 2) / 4;
            assert_eq!(
                usize::from(count),
                oids,
                "a ParameterDescription says {count} parameters and lists {oids}: a statement with \
                 more parameters than a Bind can carry (65535) must be refused at Parse"
            );
        }
    })
    .await;
}

// ---- types ----

/// Unnamed Parse with `oids`, Bind with the given formats and values, Execute, Sync.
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
async fn timestamp_parameters_cover_the_range_the_wire_carries() {
    limited(60, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        // Microseconds since 2000-01-01, and the text PostgreSQL gives back.
        let cases: [(i64, &str); 3] = [
            (-31_556_908_800_000_000, "1000-01-01 00:00:00.000000+00"),
            (9_467_107_200_000_000, "2300-01-01 00:00:00.000000+00"),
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
                    "a timestamptz parameter of {want} (format {format}) is inside the range the wire \
                     carries (0001 to 9999) and must come back unchanged: {:?} {:?}",
                    r.first_column(),
                    r.errors()
                );
            }
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn float_parameters_take_nan_and_the_infinities() {
    limited(60, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        for (f, want) in [
            (f64::NAN, "NaN"),
            (f64::INFINITY, "Infinity"),
            (f64::NEG_INFINITY, "-Infinity"),
            (-0.0, "-0"),
            (1.5, "1.5"),
        ] {
            for (format, v) in [
                (1, f.to_be_bytes().to_vec()),
                (0, want.as_bytes().to_vec()),
            ] {
                let r = one_value(&mut c, "select $1 as v", &[701], format, &v).await;
                assert!(
                    r.errors().is_empty() && r.first_column() == [want],
                    "a float8 parameter {want} (format {format}) must come back unchanged: {:?} {:?}",
                    r.first_column(),
                    r.errors()
                );
            }
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn query_text_that_is_not_utf8_is_refused() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        let mut body = b"select 'a".to_vec();
        body.extend([0xff, 0xfe]);
        body.extend(b"' as v\0");
        c.send_raw(&frame(b'Q', &body)).await;
        let r = c.until_ready().await;
        assert_eq!(
            r.code().as_deref(),
            Some("22021"),
            "a Query whose text is not UTF-8 must be refused (as a text parameter is), not run with \
             the bytes replaced: got {:?} {:?}",
            r.first_column(),
            r.errors()
        );
    })
    .await;
}

// ---- fairness ----

#[tokio::test(flavor = "multi_thread")]
async fn a_fast_stream_does_not_starve_a_small_statement() {
    limited(120, async {
        let rt = ServerRuntime::new(1);
        let srv = rt.start().await;
        let mut a = Client::connect(srv.addr).await;
        a.send_raw(&q("select n, s from fast")).await;
        let reader = tokio::spawn(async move {
            loop {
                a.read().await;
            }
        });
        tokio::time::sleep(Duration::from_millis(500)).await;
        // A statement that is starved waits for as long as the stream runs, so every attempt is slow.
        // A loaded machine only slows some attempts (one took 1.08 s in a run beside 300 other tests), so
        // the least of a few fresh attempts is judged; the loop stops at the first quiet one. An attempt
        // gives up after five seconds, which is slow enough to count as starved.
        let mut took = Duration::MAX;
        for _ in 0..8 {
            let t = Instant::now();
            let attempt = async {
                let mut b = Client::connect(srv.addr).await;
                b.col("select 1").await
            };
            if let Ok(col) = tokio::time::timeout(Duration::from_secs(5), attempt).await {
                assert_eq!(col, ["1"]);
            }
            took = took.min(t.elapsed());
            eprintln!("small statement under a fast stream: {:?}", t.elapsed());
            if took < Duration::from_secs(1) {
                break;
            }
        }
        reader.abort();
        assert!(
            took < Duration::from_secs(1),
            "on a server with one thread, the quickest of eight attempts took {took:?} while another \
             connection read an endless fast result"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn heavy_statements_on_other_connections_do_not_stall_a_small_one() {
    limited(300, async {
        let _turn = memory_turn().await;
        let rt = ServerRuntime::new(2);
        let srv = rt.start().await;
        let addr = srv.addr;
        // About the heaviest statement the limits accept: a chain of 450 operators, parsed and planned on
        // a planning thread, then planned again, optimized and run on a driver.
        let terms: Vec<&str> = vec!["x"; 450];
        let sql = format!("select {} as v from (select 1 as x) t", terms.join("+"));
        let mut one = Client::connect(addr).await;
        let t = Instant::now();
        assert_eq!(one.col(&sql).await, ["450"]);
        let alone = t.elapsed();
        let mut small = Client::connect(addr).await;
        let t = Instant::now();
        assert_eq!(small.col("select 1").await, ["1"]);
        let quiet = t.elapsed();
        // As many heavy clients as there are planning threads, each sending its statement again and
        // again, on a server whose runtime has two threads.
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut heavy = vec![];
        for _ in 0..4 {
            let mut c = Client::connect(addr).await;
            let (m, stop) = (q(&sql), stop.clone());
            heavy.push(tokio::spawn(async move {
                let mut errors = vec![];
                while !stop.load(SeqCst) {
                    c.send_raw(&m).await;
                    errors.extend(c.until_ready().await.code());
                }
                errors
            }));
        }
        tokio::time::sleep(alone / 2).await;
        let mut busy = Duration::ZERO;
        for _ in 0..5 {
            let t = Instant::now();
            assert_eq!(small.col("select 1").await, ["1"]);
            busy = busy.max(t.elapsed());
            tokio::time::sleep(alone / 4).await;
        }
        stop.store(true, SeqCst);
        for h in heavy {
            let errors = h.await.expect("heavy client");
            assert!(errors.is_empty(), "{errors:?}");
        }
        eprintln!("one heavy alone {alone:?}; select 1 quiet {quiet:?}, busy {busy:?}");
        assert!(
            busy < Duration::from_secs(1).max(quiet * 10),
            "`select 1` took up to {busy:?} while four other connections ran statements of {} bytes \
             again and again (it takes {quiet:?} on a quiet server; one of those statements alone takes \
             {alone:?}): planning, optimizing or running occupies the server's runtime threads",
            sql.len()
        );
    })
    .await;
}

// ---- the protocol state machine: properties that hold ----

#[tokio::test(flavor = "multi_thread")]
async fn messages_that_do_not_belong_in_a_session_end_it_cleanly() {
    limited(60, async {
        let srv = start().await;
        for bytes in [
            frame(b'y', b"x"),
            frame(b'd', b"copy data"),
            frame(b'p', b"secret\0"),
        ] {
            let mut c = Client::connect(srv.addr).await;
            c.send_raw(&bytes).await;
            let r = c.until_ready_or_eof().await;
            assert_eq!(r.code().as_deref(), Some("08P01"), "{:?}", r.errors());
            assert!(c.closed_within(Duration::from_secs(5)).await);
        }
        assert_eq!(Client::connect(srv.addr).await.col("select 1").await, ["1"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn closing_or_rebinding_a_suspended_portal_frees_its_slot_at_once() {
    limited(60, async {
        let limits = Limits {
            max_statements: 1,
            ..Limits::default()
        };
        let srv = start_with(limits, |_| {}).await;
        let mut c = Client::connect(srv.addr).await;
        let suspend = [
            parse("", "select n from slow", &[]),
            bind("", "", &[], &[], &[]),
            execute("", 1),
            sync(),
        ];
        for free in [
            vec![close(b'P', ""), sync()],
            vec![
                parse("", "select 1", &[]),
                bind("", "", &[], &[], &[]),
                sync(),
            ],
        ] {
            c.send_all(&suspend).await;
            assert!(c.until_ready().await.tags().contains('s'));
            c.send_all(&free).await;
            assert!(c.until_ready().await.errors().is_empty());
            let t = Instant::now();
            assert_eq!(c.col("select 2").await, ["2"]);
            assert!(
                t.elapsed() < Duration::from_millis(900),
                "{:?}",
                t.elapsed()
            );
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_between_executes_of_a_portal_does_not_cancel_the_next_one() {
    limited(60, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        c.send_all(&[
            parse("", "select n from trickle", &[]),
            bind("p", "", &[], &[], &[]),
            execute("p", 10),
            sync(),
        ])
        .await;
        assert!(c.until_ready().await.tags().contains('s'));
        assert!(cancel(srv.addr, c.pid, &c.key).await.is_empty());
        tokio::time::sleep(Duration::from_millis(200)).await;
        c.send_all(&[execute("p", 10), sync()]).await;
        let r = c.until_ready().await;
        assert!(r.errors().is_empty(), "{:?}", r.errors());
        assert_eq!(r.rows().len(), 10);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_flood_of_wrong_cancel_requests_disturbs_nothing() {
    limited(60, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        c.send_raw(&q("select count(*) from trickle")).await;
        let mut flood = vec![];
        for i in 0..300i32 {
            let (pid, key) = if i % 2 == 0 {
                (c.pid, (i ^ 0x5a5a).to_be_bytes().to_vec())
            } else {
                (i.wrapping_mul(7919), c.key.clone())
            };
            flood.push(tokio::spawn(cancel(srv.addr, pid, key.leak())));
        }
        for f in flood {
            assert!(f.await.expect("cancel").is_empty());
        }
        let r = c.until_ready().await;
        assert!(r.errors().is_empty(), "{:?}", r.errors());
        assert_eq!(r.first_column(), ["2000"]);
        assert_eq!(Client::connect(srv.addr).await.col("select 1").await, ["1"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ssl_requests_without_end_do_not_outlast_the_startup_timeout() {
    limited(30, async {
        let srv = start_with(Limits::default(), |c| {
            c.startup_timeout = Duration::from_millis(800)
        })
        .await;
        let mut s = TcpStream::connect(srv.addr).await.expect("connect");
        let t = Instant::now();
        let mut answers = 0;
        let mut one = [0u8; 1];
        while t.elapsed() < Duration::from_secs(5) {
            if s.write_all(&SSL_REQUEST).await.is_err() {
                break;
            }
            match tokio::time::timeout(Duration::from_secs(2), s.read(&mut one)).await {
                Ok(Ok(1)) => answers += 1,
                _ => break,
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(answers > 3, "{answers}");
        assert!(
            t.elapsed() < Duration::from_secs(2),
            "a socket that only sends SSLRequests stayed for {:?}",
            t.elapsed()
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_disconnect_with_a_suspended_portal_frees_its_slot() {
    limited(30, async {
        let limits = Limits {
            max_statements: 1,
            ..Limits::default()
        };
        let srv = start_with(limits, |_| {}).await;
        let mut a = Client::connect(srv.addr).await;
        a.send_all(&[
            parse("", "select n from slow", &[]),
            bind("", "", &[], &[], &[]),
            execute("", 1),
            sync(),
        ])
        .await;
        assert!(a.until_ready().await.tags().contains('s'));
        drop(a);
        tokio::time::sleep(Duration::from_millis(300)).await;
        let mut b = Client::connect(srv.addr).await;
        let t = Instant::now();
        assert_eq!(b.col("select 1").await, ["1"]);
        assert!(
            t.elapsed() < Duration::from_millis(900),
            "{:?}",
            t.elapsed()
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stopping_ends_every_kind_of_connection_within_the_drain() {
    limited(60, async {
        let mut srv = start_with(Limits::default(), |c| c.drain = Duration::from_secs(2)).await;
        let mut idle = Client::connect(srv.addr).await;
        let mut suspended = Client::connect(srv.addr).await;
        suspended
            .send_all(&[
                parse("", "select n from slow", &[]),
                bind("", "", &[], &[], &[]),
                execute("", 1),
                sync(),
            ])
            .await;
        assert!(suspended.until_ready().await.tags().contains('s'));
        let mut running = Client::connect(srv.addr).await;
        running.send_raw(&q("select count(*) from slow")).await;
        let silent = TcpStream::connect(srv.addr).await.expect("connect");
        let mut half = TcpStream::connect(srv.addr).await.expect("connect");
        half.write_all(&startup_packet(&[("user", "u")])[..6])
            .await
            .expect("write");
        tokio::time::sleep(Duration::from_millis(300)).await;
        let took = srv.stop(Duration::from_secs(10)).await;
        assert!(took < Duration::from_secs(3), "{took:?}");
        for c in [&mut idle, &mut suspended, &mut running] {
            let r = c.until_ready_or_eof().await;
            assert!(
                ["57P01", "57014"].contains(&r.code().as_deref().unwrap_or("")),
                "{:?}",
                r.errors()
            );
        }
        drop((silent, half));
    })
    .await;
}

// ---- statements that are too long, too deep or too stored ----

/// `n` times `term` joined by `op`, after `head`.
fn repeated(head: &str, term: &str, op: &str, n: usize) -> String {
    format!("{head}{}", vec![term; n].join(op))
}

/// The statements of one shape: `(name, text of n levels)`.
fn deep_shapes(n: usize) -> Vec<(&'static str, String)> {
    vec![
        ("plus", repeated("select ", "1", "+", n)),
        ("concat", repeated("select ", "'a'", "||", n)),
        ("and", repeated("select ", "true", " and ", n)),
        ("or", repeated("select ", "false", " or ", n)),
        (
            "and in where",
            repeated("select 1 where ", "true", " and ", n),
        ),
        (
            "parentheses",
            format!("select {}1{}", "(".repeat(n), ")".repeat(n)),
        ),
        (
            "sub-selects",
            format!("select {}1{}", "(select ".repeat(n), ")".repeat(n)),
        ),
        (
            "derived tables",
            format!(
                "select 1 from {}(select 1) t{}",
                "(select 1 from ".repeat(n),
                ") t".repeat(n)
            ),
        ),
        (
            "function calls",
            format!("select {}1{}", "abs(".repeat(n), ")".repeat(n)),
        ),
        (
            "case",
            format!(
                "select {}1{}",
                "case when true then ".repeat(n),
                " else 0 end".repeat(n)
            ),
        ),
        ("minus", format!("select {}1", "- ".repeat(n))),
        ("not", format!("select {}true", "not ".repeat(n))),
        ("casts", format!("select 1{}", "::int".repeat(n))),
        ("tables", repeated("select 1 from ", "(select 1) t", ",", n)),
        ("union", repeated("select 1 ", "union all select 1", " ", n)),
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn statements_nested_too_deeply_are_errors_and_the_server_process_lives() {
    limited(600, async {
        let mut server = ChildServer::start();
        let cap = 256 << 10;
        for n in [600, 1_000, 5_000, 20_000, 100_000] {
            for (name, sql) in deep_shapes(n) {
                if sql.len() > cap - 100 {
                    continue;
                }
                for extended in [false, true] {
                    let what = format!("{n} levels of {name}");
                    let r = step(&mut server, &what, &sql, extended).await;
                    assert!(
                        server.ended().is_none(),
                        "{n} levels of {name} ({} bytes, extended {extended}) ended the server process",
                        sql.len()
                    );
                    // Shapes the parser limits itself (nesting) may be reported by it as a syntax error
                    // (it backtracks over the limit in some places); the rest are refused as too complex.
                    let own = ["parentheses", "sub-selects", "derived tables", "function calls", "case", "minus", "not"];
                    let ok = match r.code().as_deref() {
                        Some("54001") => true,
                        Some("42601") => own.contains(&name),
                        _ => false,
                    };
                    assert!(
                        ok,
                        "{n} levels of {name} ({} bytes, extended {extended}) must be refused as too \
                         complex: {:?}",
                        sql.len(),
                        r.errors()
                    );
                }
            }
        }
        // The longest chains the statement limit allows.
        for (name, term, op) in [("plus", "1", "+"), ("concat", "'a'", "||"), ("and", "true", " and ")] {
            let n = (cap - 100) / (term.len() + op.len());
            let sql = repeated("select ", term, op, n);
            let r = step(&mut server, &format!("{n} terms of {name}"), &sql, false).await;
            assert!(server.ended().is_none(), "{name}: {n} terms ended the process");
            assert_eq!(r.code().as_deref(), Some("54001"), "{name} {n}: {:?}", r.errors());
        }
        // Chains and nesting the engine can run still run.
        for (what, sql) in [
            ("450 terms of plus that run", repeated("select ", "1", "+", 450)),
            ("450 terms of concat that run", repeated("select ", "'a'", "||", 450)),
            ("450 terms of and that run", repeated("select 1 where ", "true", " and ", 450)),
            ("20 parentheses that run", format!("select {}1{}", "(".repeat(20), ")".repeat(20))),
            ("10 sub-selects that run", format!("select {}1{}", "(select ".repeat(10), ")".repeat(10))),
        ] {
            let r = step(&mut server, what, &sql, false).await;
            assert!(r.errors().is_empty() && r.tags().ends_with('Z'), "{sql}: {} {:?}", r.tags(), r.errors());
            assert_eq!(r.first_column().len(), 1, "{sql}");
        }
        let r = step(&mut server, "the last statement", "select 1", false).await;
        assert_eq!(r.first_column(), ["1"], "{:?}", r.errors());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_huge_parameter_number_is_an_error_and_the_server_process_lives() {
    limited(120, async {
        let mut server = ChildServer::start();
        let addr = server.addr;
        for n in ["65536", "70000", "1000000000", "2147483647", "4294967295"] {
            let sql = format!("select ${n} as v");
            let mut c = Client::connect(addr).await;
            c.send_all(&[parse("", &sql, &[]), describe(b'S', ""), sync()])
                .await;
            let r = c.until_ready_or_eof().await;
            assert!(
                server.ended().is_none(),
                "parameter ${n} ended the server process"
            );
            assert!(
                matches!(r.code().as_deref(), Some("54001" | "42601")),
                "parameter ${n}: {:?}",
                r.errors()
            );
            let mut c = Client::connect(addr).await;
            let r = c.simple(&sql).await;
            assert!(
                server.ended().is_none(),
                "parameter ${n} (simple) ended the server process"
            );
            assert!(r.code().is_some(), "parameter ${n} (simple)");
        }
        assert_eq!(Client::connect(addr).await.col("select 1").await, ["1"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_statement_text_over_the_limit_is_refused_and_the_session_goes_on() {
    limited(60, async {
        let srv = start_with(Limits::default(), |c| c.max_statement_bytes = 1000).await;
        let mut c = Client::connect(srv.addr).await;
        let long = format!("select '{}' as v", "x".repeat(2000));
        let ok = format!("select '{}' as v", "x".repeat(900));
        // Simple protocol: an error and ReadyForQuery.
        let r = c.simple(&long).await;
        assert_eq!(r.code().as_deref(), Some("54000"), "{:?}", r.errors());
        assert_eq!(c.simple(&ok).await.first_column()[0].len(), 900);
        // Extended protocol: an error, then the messages up to Sync are skipped.
        c.send_all(&[parse("s", &long, &[]), bind("", "s", &[], &[], &[]), sync()])
            .await;
        let r = c.until_ready().await;
        assert_eq!(r.code().as_deref(), Some("54000"), "{:?}", r.errors());
        assert_eq!(r.errors().len(), 1, "{:?}", r.errors());
        assert_eq!(c.col("select 1").await, ["1"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stored_statements_and_portals_are_charged_to_a_share_of_each_connection() {
    limited(120, async {
        // Two connections, a share of 1 MiB each.
        let srv = start_with(Limits::default(), |c| {
            c.max_stored_bytes = 2 << 20;
            c.max_connections = 2;
        })
        .await;
        let sql = format!("select 1 as v where 1 in ({})", ones(20_000));
        let mut a = Client::connect(srv.addr).await;
        let mut stored = 0;
        let mut refused = None;
        for i in 0..60 {
            a.send_all(&[parse(&format!("s{i}"), &sql, &[]), sync()])
                .await;
            let r = a.until_ready().await;
            match r.code() {
                None => stored += 1,
                Some(code) => {
                    refused = Some((code, r.error_message()));
                    break;
                }
            }
        }
        let (code, message) = refused.expect("the share was never reached");
        eprintln!(
            "{stored} statements of {} bytes stored; then {code}: {message}",
            sql.len()
        );
        assert_eq!(code, "53200", "{message}");
        assert!((5..=25).contains(&stored), "{stored}");
        // The other connection has its own share, which the first cannot take.
        let mut b = Client::connect(srv.addr).await;
        for i in 0..stored {
            b.send_all(&[parse(&format!("t{i}"), &sql, &[]), sync()])
                .await;
            let r = b.until_ready().await;
            assert!(r.errors().is_empty(), "statement {i}: {:?}", r.errors());
        }
        b.send_all(&[parse("t", &sql, &[]), sync()]).await;
        assert_eq!(b.until_ready().await.code().as_deref(), Some("53200"));
        // Closing frees it.
        a.send_all(&[close(b'S', "s0"), close(b'S', "s1"), sync()])
            .await;
        assert!(a.until_ready().await.errors().is_empty());
        a.send_all(&[parse("t", &sql, &[]), sync()]).await;
        let r = a.until_ready().await;
        assert!(r.errors().is_empty(), "{:?}", r.errors());
        // Replacing the unnamed statement frees the old one: this never runs out.
        for _ in 0..80 {
            a.send_all(&[parse("", &sql, &[]), sync()]).await;
            // The named ones hold most of the share: a failure here is fine, a leak is not.
            a.until_ready().await;
        }
        // Ending the connection frees everything it held: a new one has the whole share.
        drop(a);
        tokio::time::sleep(Duration::from_millis(500)).await;
        let mut c = Client::connect(srv.addr).await;
        for i in 0..stored {
            c.send_all(&[parse(&format!("s{i}"), &sql, &[]), sync()])
                .await;
            let r = c.until_ready().await;
            assert!(
                r.errors().is_empty(),
                "statement {i} of {stored} after the others left: {:?}",
                r.errors()
            );
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn bound_portals_are_charged_for_their_parameter_values() {
    limited(60, async {
        let srv = start_with(Limits::default(), |c| {
            c.max_stored_bytes = 1 << 20;
            c.max_connections = 1;
        })
        .await;
        let mut c = Client::connect(srv.addr).await;
        c.send_all(&[parse("s", "select $1::text as v", &[]), sync()])
            .await;
        assert!(c.until_ready().await.errors().is_empty());
        let value = vec![b'x'; 200_000];
        let mut refused = false;
        for i in 0..6 {
            c.send_all(&[
                bind(&format!("p{i}"), "s", &[], &[Some(value.as_slice())], &[]),
                sync(),
            ])
            .await;
            let r = c.until_ready().await;
            if r.code().as_deref() == Some("53200") {
                refused = true;
                break;
            }
            assert!(r.errors().is_empty(), "{:?}", r.errors());
        }
        assert!(refused, "six portals of 200000 bytes fit a share of 1 MiB");
        c.send_all(&[close(b'P', "p0"), sync()]).await;
        c.until_ready().await;
        c.send_all(&[bind("q", "s", &[], &[Some(value.as_slice())], &[]), sync()])
            .await;
        assert!(c.until_ready().await.errors().is_empty());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn parse_text_that_is_not_utf8_is_refused_and_skipped_up_to_sync() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        let mut body = b"s\0select 'a".to_vec();
        body.extend([0xff, 0xfe]);
        body.extend(b"' as v\0\0\0");
        c.send_all(&[frame(b'P', &body), sync()]).await;
        let r = c.until_ready().await;
        assert_eq!(r.code().as_deref(), Some("22021"), "{:?}", r.errors());
        assert_eq!(c.col("select 1").await, ["1"]);
    })
    .await;
}

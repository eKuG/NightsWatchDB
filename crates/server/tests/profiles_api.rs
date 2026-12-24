//! `GET /api/v1/profiles/types` and `GET /api/v1/profiles/flamegraph` against
//! a real server, with profiles sent through the gRPC door: the answers from
//! the buffer and from parts, the parameters and their status codes, the two
//! permits, the deadline, a client that leaves and a shutdown.

use common::{Resp, now_ns, opts};
use nwdb_server::{ProfileStage, Server, ServerOptions};
use opentelemetry_proto::tonic::collector::profiles::v1development::ExportProfilesServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value as V};
use opentelemetry_proto::tonic::profiles::v1development::{
    Function, Line, Link, Location, Profile, ProfilesDictionary, ResourceProfiles, Sample,
    ScopeProfiles, Stack, ValueType,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use profiles_common::send_request;
use prost::Message;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::Write;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

mod common;
mod profiles_common;

const SECOND: u64 = 1_000_000_000;
const TRACE: [u8; 16] = [0xab; 16];
const SPAN_A: [u8; 8] = [0x01; 8];
const SPAN_B: [u8; 8] = [0x02; 8];

// ---- what is sent ----

/// One sample: its functions from the root to the leaf, its value and the span
/// of [`TRACE`] it was taken in.
#[derive(Clone)]
struct S(&'static [&'static str], i64, Option<[u8; 8]>);

#[derive(Clone)]
struct P {
    service: &'static str,
    kind: (&'static str, &'static str),
    period: (&'static str, &'static str, i64),
    /// The end of the collection, which is the time of the samples.
    time: u64,
    samples: Vec<S>,
}

fn cpu(service: &'static str, time: u64, samples: Vec<S>) -> P {
    P {
        service,
        kind: ("cpu", "nanoseconds"),
        period: ("cpu", "nanoseconds", 10),
        time,
        samples,
    }
}

/// An export request of one profile.
fn request(p: &P) -> Vec<u8> {
    let mut d = ProfilesDictionary {
        string_table: vec![String::new()],
        function_table: vec![Function::default()],
        location_table: vec![Location::default()],
        stack_table: vec![Stack::default()],
        link_table: vec![Link::default()],
        ..Default::default()
    };
    let string = |d: &mut ProfilesDictionary, s: &str| {
        d.string_table.push(s.to_owned());
        d.string_table.len() as i32 - 1
    };
    let value_type = |t: i32, u: i32| ValueType {
        type_strindex: t,
        unit_strindex: u,
    };
    let sample_type = value_type(string(&mut d, p.kind.0), string(&mut d, p.kind.1));
    let period_type = value_type(string(&mut d, p.period.0), string(&mut d, p.period.1));
    let samples = p
        .samples
        .iter()
        .map(|S(stack, value, span)| {
            let mut leaf_first = Vec::new();
            for name in stack.iter().rev() {
                let name_strindex = string(&mut d, name);
                d.function_table.push(Function {
                    name_strindex,
                    ..Default::default()
                });
                d.location_table.push(Location {
                    lines: vec![Line {
                        function_index: d.function_table.len() as i32 - 1,
                        ..Default::default()
                    }],
                    ..Default::default()
                });
                leaf_first.push(d.location_table.len() as i32 - 1);
            }
            d.stack_table.push(Stack {
                location_indices: leaf_first,
            });
            let link_index = span.map_or(0, |span| {
                d.link_table.push(Link {
                    trace_id: TRACE.to_vec(),
                    span_id: span.to_vec(),
                });
                d.link_table.len() as i32 - 1
            });
            Sample {
                stack_index: d.stack_table.len() as i32 - 1,
                link_index,
                values: vec![*value],
                ..Default::default()
            }
        })
        .collect();
    ExportProfilesServiceRequest {
        resource_profiles: vec![ResourceProfiles {
            resource: Some(Resource {
                attributes: vec![KeyValue {
                    key: "service.name".into(),
                    value: Some(AnyValue {
                        value: Some(V::StringValue(p.service.into())),
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            scope_profiles: vec![ScopeProfiles {
                profiles: vec![Profile {
                    sample_type: Some(sample_type),
                    period_type: Some(period_type),
                    period: p.period.2,
                    time_unix_nano: p.time - SECOND,
                    duration_nano: SECOND,
                    samples,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
        dictionary: Some(d),
    }
    .encode_to_vec()
}

async fn send(server: &Server, profiles: &[P]) {
    for p in profiles {
        send_request(server, request(p)).await;
    }
}

// ---- the server ----

fn quiet(dir: &Path) -> ServerOptions {
    let mut o = opts(dir);
    // Nothing flushes unless a test says so.
    o.engine.flush_interval = Duration::from_secs(3600);
    o
}

async fn flush(server: &Server) {
    let engine = server.engine().clone();
    tokio::task::spawn_blocking(move || engine.flush().unwrap())
        .await
        .unwrap();
}

async fn raw(api: SocketAddr, target: &str) -> Resp {
    common::http(api, "GET", target, "Content-Length: 0\r\n").await
}

async fn get(api: SocketAddr, target: &str) -> Value {
    let r = raw(api, target).await;
    assert_eq!(
        r.status,
        200,
        "{target}: {}",
        String::from_utf8_lossy(&r.body)
    );
    r.json()
}

async fn refused(api: SocketAddr, target: &str) -> String {
    let r = raw(api, target).await;
    assert_eq!(
        r.status,
        400,
        "{target}: {}",
        String::from_utf8_lossy(&r.body)
    );
    r.error()
}

const TYPES: &str = "/api/v1/profiles/types";
const FLAME: &str = "/api/v1/profiles/flamegraph";

fn hex(id: &[u8]) -> String {
    id.iter().map(|b| format!("{b:02x}")).collect()
}

/// The reply's nodes as `path -> (total, self)`, after a check of their shape:
/// the root first with parent -1, every other node after its parent.
fn paths(reply: &Value) -> BTreeMap<String, (i64, i64)> {
    let names = reply["names"].as_array().unwrap();
    let mut at: Vec<String> = Vec::new();
    let mut out = BTreeMap::new();
    for (i, node) in reply["nodes"].as_array().unwrap().iter().enumerate() {
        let n: Vec<i64> = node
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_i64().unwrap())
            .collect();
        let [parent, name, total, own] = n[..] else {
            panic!("a node is four numbers: {node}");
        };
        let name = names[name as usize].as_str().unwrap();
        let path = if i == 0 {
            assert_eq!((parent, name), (-1, "all"));
            name.to_owned()
        } else {
            assert!((0..i as i64).contains(&parent), "{node}");
            format!("{};{name}", at[parent as usize])
        };
        at.push(path.clone());
        assert!(out.insert(path, (total, own)).is_none());
    }
    out
}

/// The same from what was sent.
fn expected<'a>(samples: impl Iterator<Item = &'a S>) -> BTreeMap<String, (i64, i64)> {
    let mut out: BTreeMap<String, (i64, i64)> = BTreeMap::new();
    for S(stack, value, _) in samples.filter(|s| s.1 >= 0) {
        let mut path = "all".to_owned();
        out.entry(path.clone()).or_default().0 += value;
        for name in *stack {
            path = format!("{path};{name}");
            out.entry(path.clone()).or_default().0 += value;
        }
        out.entry(path).or_default().1 += value;
    }
    out
}

// ---- answers ----

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn types_and_the_flame_graph_match_what_was_sent() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(quiet(dir.path())).await.unwrap();
    let api = server.api_addr();
    let t = now_ns() - 100 * SECOND;
    let first = cpu(
        "a",
        t,
        vec![
            S(&["main", "work"], 70, Some(SPAN_A)),
            S(&["main", "idle"], 20, Some(SPAN_B)),
            S(&["main"], 5, None),
            S(&["main", "work"], -3, Some(SPAN_A)),
        ],
    );
    let mut second = cpu("b", t + 10 * SECOND, vec![S(&["main", "work"], 1000, None)]);
    second.period.2 = 20;
    send(&server, &[first.clone(), second.clone()]).await;

    let (from, to) = (t - 1, t + 10 * SECOND);
    let range = format!("from={from}&to={to}");
    let all = || first.samples.iter().chain(&second.samples);
    for place in ["buffer", "part"] {
        if place == "part" {
            flush(&server).await;
            assert_eq!(server.engine().stats().profile_parts, 1);
        }
        let types = get(api, &format!("{TYPES}?{range}")).await;
        let entry = |p: &P| {
            json!({
                "service": p.service, "type": "cpu", "unit": "nanoseconds",
                "period_type": "cpu", "period_unit": "nanoseconds", "period": p.period.2,
                "rows": p.samples.len(), "first_ns": p.time, "last_ns": p.time,
                "largest_duration_ns": SECOND, "additive": true,
                "sum": p.samples.iter().map(|s| s.1).sum::<i64>(),
            })
        };
        assert_eq!(
            types,
            json!({ "from": from, "to": to, "types": [entry(&first), entry(&second)] }),
            "{place}"
        );

        let g = get(api, &format!("{FLAME}?{range}&type=cpu")).await;
        assert_eq!(paths(&g), expected(all()), "{place}");
        let mut rest = g.as_object().unwrap().clone();
        rest.remove("names");
        rest.remove("nodes");
        assert_eq!(
            Value::Object(rest),
            json!({
                "total": 1095, "unit": "nanoseconds", "period_type": "cpu",
                "period_unit": "nanoseconds", "period": null, "rows": 5, "observations": 5,
                "profile_times": 2, "aggregation": "sum", "largest_duration_ns": SECOND,
                "from": from, "to": to, "negative_rows": 1, "negative_total": -3,
            }),
            "{place}"
        );

        // One period, and only the service asked for.
        let g = get(api, &format!("{FLAME}?{range}&type=cpu&service=a")).await;
        assert_eq!(
            (g["period"].as_i64(), g["total"].as_i64()),
            (Some(10), Some(95))
        );
        assert_eq!(paths(&g), expected(first.samples.iter()), "{place}");

        // A span: its samples, and the trace's total beside them.
        let span = format!("trace_id={}&span_id={}", hex(&TRACE), hex(&SPAN_A));
        let g = get(api, &format!("{FLAME}?{range}&type=cpu&{span}")).await;
        assert_eq!(
            paths(&g),
            expected(first.samples.iter().filter(|s| s.2 == Some(SPAN_A))),
            "{place}"
        );
        assert_eq!(g["trace_total"], 90, "{place}");
        let trace = format!("trace_id={}", hex(&TRACE));
        let g = get(api, &format!("{FLAME}?{range}&type=cpu&{trace}")).await;
        assert_eq!(g["total"], 90, "{place}");
        assert!(g.get("trace_total").is_none(), "{g}");
        let types = get(api, &format!("{TYPES}?{range}&{span}")).await;
        assert_eq!(types["types"][0]["sum"], 67, "{place}: {types}");

        // The range is open at `from` and closed at `to`.
        let g = get(api, &format!("{FLAME}?from={t}&to={to}&type=cpu")).await;
        assert_eq!(g["total"], 1000, "{place}");
        let types = get(api, &format!("{TYPES}?from={t}&to={to}&service=a")).await;
        assert_eq!(types["types"], json!([]), "{place}");

        // The root and its largest child stay; the rest is `other`.
        let g = get(api, &format!("{FLAME}?{range}&type=cpu&max_nodes=2")).await;
        assert_eq!(
            paths(&g),
            BTreeMap::from([
                ("all".to_owned(), (1095, 0)),
                ("all;main".to_owned(), (1095, 5)),
                ("all;main;other".to_owned(), (1090, 1090)),
            ]),
            "{place}"
        );
    }

    // Nothing selected.
    let g = get(api, &format!("{FLAME}?{range}&type=none")).await;
    assert_eq!(g["nodes"], json!([[-1, 0, 0, 0]]));
    for field in ["unit", "period_type", "period_unit", "period"] {
        assert_eq!(g[field], Value::Null, "{field}");
    }
    server.shutdown().await.unwrap();
}

// ---- refusals ----

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bad_parameter_is_a_400_that_says_which() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(quiet(dir.path())).await.unwrap();
    let api = server.api_addr();
    let trace = hex(&TRACE);
    let both = [
        ("from=x".to_owned(), "`from` must be an integer"),
        ("to=1.5".to_owned(), "`to` must be an integer"),
        ("from=5&to=5".to_owned(), "`from` must be before `to`"),
        (
            format!("trace_id={trace}"),
            "`trace_id` needs `from` and `to`",
        ),
        (
            format!("trace_id={trace}&from=1"),
            "`trace_id` needs `from` and `to`",
        ),
        (
            format!("trace_id={trace}&to=9"),
            "`trace_id` needs `from` and `to`",
        ),
        (
            format!("span_id={}", hex(&SPAN_A)),
            "`span_id` needs `trace_id`",
        ),
        ("trace_id=zz&from=1&to=9".to_owned(), "trace id"),
        (
            format!("trace_id={trace}&span_id=12&from=1&to=9"),
            "span id",
        ),
        ("nope=1".to_owned(), "unknown parameter `nope`"),
    ];
    for (query, want) in &both {
        for target in [
            format!("{TYPES}?{query}"),
            format!("{FLAME}?type=cpu&{query}"),
        ] {
            let got = refused(api, &target).await;
            assert!(got.contains(want), "{target}: {got}");
        }
    }
    let flame = [
        ("", "`type` is required"),
        ("type=cpu&period=x", "`period` must be an integer"),
        ("type=cpu&agg=avg", "`agg` must be sum"),
        ("type=cpu&max_nodes=0", "`max_nodes` must be 1 to 65536"),
        ("type=cpu&max_nodes=65537", "`max_nodes` must be 1 to 65536"),
        ("type=cpu&max_nodes=x", "`max_nodes` must be 1 to 65536"),
    ];
    for (query, want) in flame {
        assert_eq!(refused(api, &format!("{FLAME}?{query}")).await, want);
    }
    assert_eq!(
        refused(api, &format!("{TYPES}?type=cpu")).await,
        "unknown parameter `type`"
    );
    // At the maximum, and with the last hour as the range.
    get(api, &format!("{FLAME}?type=cpu&max_nodes=65536&agg=sum")).await;
    get(api, TYPES).await;
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_selection_without_one_answer_is_a_400_that_says_what_to_do() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(quiet(dir.path())).await.unwrap();
    let api = server.api_addr();
    let t = now_ns() - 100 * SECOND;
    let one = |kind, period, time, values: &[i64]| P {
        service: "a",
        kind,
        period,
        time,
        samples: values.iter().map(|&v| S(&["main"], v, None)).collect(),
    };
    let space = ("space", "bytes", 512);
    let events = ("events", "count");
    send(
        &server,
        &[
            one(("wall", "nanoseconds"), ("wall", "nanoseconds", 1), t, &[1]),
            one(("wall", "samples"), ("wall", "nanoseconds", 1), t, &[1]),
            one(events, ("cycles", "count", 100), t, &[1]),
            one(events, ("cycles", "count", 200), t, &[1]),
            one(("inuse_space", "bytes"), space, t, &[7]),
            one(("inuse_space", "bytes"), space, t + SECOND, &[9]),
            one(
                ("off_cpu", "nanoseconds"),
                ("off_cpu", "nanoseconds", 1),
                t,
                &[i64::MAX, i64::MAX],
            ),
        ],
    )
    .await;
    let range = format!("from={}&to={}", t - 1, t + SECOND);
    let target = |q: &str| format!("{FLAME}?{range}&{q}");

    for flushed in [false, true] {
        if flushed {
            flush(&server).await;
        }
        assert_eq!(
            refused(api, &target("type=wall")).await,
            "the values cannot be added together; choose one of \
             (unit=nanoseconds, period_type=wall, period_unit=nanoseconds, period=1) \
             (unit=samples, period_type=wall, period_unit=nanoseconds, period=1)"
        );
        get(api, &target("type=wall&unit=samples")).await;
        let got = refused(api, &target("type=events")).await;
        assert!(got.contains("period=100) (unit=count"), "{got}");
        get(api, &target("type=events&period=200")).await;

        assert_eq!(
            refused(api, &target("type=inuse_space")).await,
            "inuse_space in bytes is a snapshot: adding the snapshots of several times counts \
             the same thing again; narrow the range to one time or ask for agg=sum"
        );
        let g = get(api, &target("type=inuse_space&agg=sum")).await;
        assert_eq!(
            (&g["total"], &g["aggregation"]),
            (&json!(16), &json!("sum"))
        );
        let g = get(
            api,
            &format!("{FLAME}?from={}&to={t}&type=inuse_space", t - 1),
        )
        .await;
        assert_eq!(
            (&g["total"], &g["aggregation"]),
            (&json!(7), &json!("snapshot"))
        );

        assert_eq!(
            refused(api, &target("type=off_cpu")).await,
            "a total does not fit 64 bits; narrow the range"
        );
    }
    server.shutdown().await.unwrap();
}

// ---- the permits and the stops ----

/// What the walks of a server did. Each one waits in the hook until it is
/// released or told to stop.
#[derive(Default)]
struct Walks {
    entered: AtomicUsize,
    stopped: AtomicUsize,
    ended: AtomicUsize,
    release: AtomicBool,
}

impl Walks {
    fn install(o: &mut ServerOptions, linger: Duration) -> Arc<Self> {
        let walks = Arc::new(Self::default());
        let w = walks.clone();
        o.profile_hook = Some(Arc::new(move |stage, stop: &AtomicBool| {
            if stage != ProfileStage::Start {
                return;
            }
            w.entered.fetch_add(1, Ordering::SeqCst);
            let t0 = Instant::now();
            while !w.release.load(Ordering::SeqCst)
                && !stop.load(Ordering::SeqCst)
                && t0.elapsed() < Duration::from_secs(20)
            {
                std::thread::sleep(Duration::from_millis(5));
            }
            if stop.load(Ordering::SeqCst) {
                w.stopped.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(linger);
            }
            w.ended.fetch_add(1, Ordering::SeqCst);
        }));
        walks
    }
}

async fn wait_for(n: &AtomicUsize, want: usize) {
    for _ in 0..1000 {
        if n.load(Ordering::SeqCst) == want {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("{} of {want}", n.load(Ordering::SeqCst));
}

/// A request on a socket of its own, whose reply nobody has read yet.
fn ask(api: SocketAddr, target: &str) -> std::net::TcpStream {
    let mut s = std::net::TcpStream::connect(api).unwrap();
    write!(s, "GET {target} HTTP/1.1\r\nHost: localhost\r\n\r\n").unwrap();
    s
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_third_query_is_refused_while_two_run() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = quiet(dir.path());
    let walks = Walks::install(&mut o, Duration::ZERO);
    let server = Server::start(o).await.unwrap();
    let api = server.api_addr();
    let flame = format!("{FLAME}?type=cpu");

    let _first = ask(api, &flame);
    let _second = ask(api, TYPES);
    wait_for(&walks.entered, 2).await;
    // A third would hang in the hook if it got a permit: it is given up on
    // after a few seconds.
    let release = walks.clone();
    let watchdog = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(5)).await;
        release.release.store(true, Ordering::SeqCst);
    });
    for target in [TYPES, &flame] {
        let r = raw(api, target).await;
        assert_eq!(r.status, 503, "{target}");
        assert_eq!(
            r.error(),
            "two profile queries are running; try again in a moment"
        );
        assert!(r.headers.contains("retry-after: 1"), "{}", r.headers);
    }
    // A bad request takes no permit and is told what is wrong.
    refused(api, FLAME).await;
    watchdog.abort();

    walks.release.store(true, Ordering::SeqCst);
    wait_for(&walks.ended, 2).await;
    for _ in 0..200 {
        if raw(api, &flame).await.status == 200 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    get(api, &flame).await;
    get(api, TYPES).await;
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_query_past_its_deadline_has_no_answer_at_all() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = quiet(dir.path());
    o.profile_deadline = Duration::from_millis(500);
    let slow = Arc::new(AtomicBool::new(false));
    let s = slow.clone();
    o.profile_hook = Some(Arc::new(move |stage, _: &AtomicBool| {
        if stage == ProfileStage::Start && s.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(700));
        }
    }));
    let server = Server::start(o).await.unwrap();
    let api = server.api_addr();
    let t = now_ns() - 100 * SECOND;
    send(&server, &[cpu("a", t, vec![S(&["main"], 1, None)])]).await;
    let flame = format!("{FLAME}?type=cpu");
    assert_eq!(get(api, &flame).await["total"], 1);

    slow.store(true, Ordering::SeqCst);
    for target in [TYPES, &flame] {
        let r = raw(api, target).await;
        assert_eq!(r.status, 503, "{target}");
        assert_eq!(
            r.json(),
            json!({ "error": "the query ran past 0.5 s; narrow the range" })
        );
    }
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_leaves_stops_its_walk() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = quiet(dir.path());
    let walks = Walks::install(&mut o, Duration::ZERO);
    let server = Server::start(o).await.unwrap();
    let client = ask(server.api_addr(), TYPES);
    wait_for(&walks.entered, 1).await;
    drop(client);
    wait_for(&walks.stopped, 1).await;
    server.shutdown().await.unwrap();
}

/// A shutdown with `drain` for the requests in progress, while a walk holds a
/// permit; returns how long it took.
async fn shutdown_under_a_walk(drain: Duration) -> Duration {
    let dir = tempfile::tempdir().unwrap();
    let mut o = quiet(dir.path());
    o.drain_timeout = drain;
    let walks = Walks::install(&mut o, Duration::from_secs(1));
    let server = Server::start(o).await.unwrap();
    let _client = ask(server.api_addr(), TYPES);
    wait_for(&walks.entered, 1).await;
    let t0 = Instant::now();
    server.shutdown().await.unwrap();
    let took = t0.elapsed();
    assert_eq!(walks.stopped.load(Ordering::SeqCst), 1);
    assert_eq!(
        walks.ended.load(Ordering::SeqCst),
        1,
        "the server was shut down under a walk"
    );
    took
}

/// The drain is long, so the request is not dropped: only the shutdown itself
/// can stop the walk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_stops_a_walk_at_once() {
    let took = shutdown_under_a_walk(Duration::from_secs(30)).await;
    assert!(took < Duration::from_secs(8), "{took:?}");
}

/// The drain is short, so the connection is dropped under the walk: the server
/// still waits for the walk to end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_waits_for_a_walk_whose_client_it_dropped() {
    shutdown_under_a_walk(Duration::from_millis(100)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_walk_that_panics_gives_its_permit_back() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = quiet(dir.path());
    let walks = Arc::new(AtomicUsize::new(0));
    let w = walks.clone();
    o.profile_hook = Some(Arc::new(move |stage, _: &AtomicBool| {
        if stage == ProfileStage::Start && w.fetch_add(1, Ordering::SeqCst) < 2 {
            panic!("a walk that fails");
        }
    }));
    let server = Server::start(o).await.unwrap();
    let api = server.api_addr();
    for _ in 0..2 {
        let r = raw(api, TYPES).await;
        assert_eq!((r.status, r.error().as_str()), (500, "the query failed"));
    }
    get(api, TYPES).await;
    get(api, TYPES).await;
    server.shutdown().await.unwrap();
}

/// What a walk of a flame graph did, and where it is made to take too long.
struct Slow {
    at: ProfileStage,
    on: AtomicBool,
    chunks: AtomicUsize,
    walked: AtomicUsize,
    /// While set, a walk waits for a second one before it starts.
    meet: AtomicBool,
    met: AtomicUsize,
}

/// A server with eight samples in a part, so that a walk has eight chunks.
async fn slow_server(mut o: ServerOptions, at: ProfileStage, wait: bool) -> (Server, Arc<Slow>) {
    let slow = Arc::new(Slow {
        at,
        on: AtomicBool::new(false),
        chunks: AtomicUsize::new(0),
        walked: AtomicUsize::new(0),
        meet: AtomicBool::new(false),
        met: AtomicUsize::new(0),
    });
    let s = slow.clone();
    let deadline = o.profile_deadline;
    o.profile_hook = Some(Arc::new(move |stage, stop: &AtomicBool| {
        match stage {
            ProfileStage::Chunk => s.chunks.fetch_add(1, Ordering::SeqCst),
            ProfileStage::Walked => s.walked.fetch_add(1, Ordering::SeqCst),
            ProfileStage::Start => 0,
        };
        if stage == ProfileStage::Start && s.meet.load(Ordering::SeqCst) {
            s.met.fetch_add(1, Ordering::SeqCst);
            let t0 = Instant::now();
            while s.met.load(Ordering::SeqCst) < 2 && t0.elapsed() < Duration::from_secs(5) {
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        if stage != s.at || !s.on.load(Ordering::SeqCst) {
            return;
        }
        if wait {
            let t0 = Instant::now();
            while !stop.load(Ordering::SeqCst) && t0.elapsed() < Duration::from_secs(20) {
                std::thread::sleep(Duration::from_millis(5));
            }
        } else {
            std::thread::sleep(deadline + Duration::from_millis(100));
        }
    }));
    let server = Server::start(o).await.unwrap();
    let t = now_ns() - 100 * SECOND;
    let samples = vec![S(&["main"], 1, None); 8];
    send(&server, &[cpu("a", t, samples)]).await;
    flush(&server).await;
    (server, slow)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_that_passes_inside_a_walk_or_after_it_leaves_no_reply() {
    for at in [ProfileStage::Chunk, ProfileStage::Walked] {
        let dir = tempfile::tempdir().unwrap();
        let mut o = quiet(dir.path());
        o.profile_deadline = Duration::from_millis(500);
        let (server, slow) = slow_server(o, at, false).await;
        let api = server.api_addr();
        let flame = format!("{FLAME}?type=cpu");
        assert_eq!(get(api, &flame).await["total"], 8);
        assert_eq!(slow.chunks.load(Ordering::SeqCst), 8);

        slow.on.store(true, Ordering::SeqCst);
        slow.chunks.store(0, Ordering::SeqCst);
        let r = raw(api, &flame).await;
        assert_eq!(
            r.status,
            503,
            "{at:?}: {}",
            String::from_utf8_lossy(&r.body)
        );
        assert_eq!(
            r.json(),
            json!({ "error": "the query ran past 0.5 s; narrow the range" })
        );
        if at == ProfileStage::Chunk {
            // The walk ended at the chunk it was in.
            assert_eq!(slow.chunks.load(Ordering::SeqCst), 1);
        }
        slow.on.store(false, Ordering::SeqCst);
        two_permits_are_free(api, &slow).await;
        server.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_leaves_inside_a_walk_stops_it() {
    let dir = tempfile::tempdir().unwrap();
    let (server, slow) = slow_server(quiet(dir.path()), ProfileStage::Chunk, true).await;
    let api = server.api_addr();
    slow.on.store(true, Ordering::SeqCst);
    let client = ask(api, &format!("{FLAME}?type=cpu"));
    wait_for(&slow.chunks, 1).await;
    drop(client);
    tokio::time::sleep(Duration::from_millis(500)).await;
    // The walk read no second chunk and gave nothing to write.
    assert_eq!(slow.chunks.load(Ordering::SeqCst), 1);
    assert_eq!(slow.walked.load(Ordering::SeqCst), 0);
    slow.on.store(false, Ordering::SeqCst);
    two_permits_are_free(api, &slow).await;
    server.shutdown().await.unwrap();
}

/// Two queries that hold their permits at the same time are served.
async fn two_permits_are_free(api: SocketAddr, slow: &Slow) {
    slow.met.store(0, Ordering::SeqCst);
    slow.meet.store(true, Ordering::SeqCst);
    let flame = format!("{FLAME}?type=cpu");
    let (a, b) = tokio::join!(raw(api, &flame), raw(api, &flame));
    slow.meet.store(false, Ordering::SeqCst);
    assert_eq!((a.status, b.status), (200, 200));
}

//! `/api/v1/graph` and `/api/v1/entities` at their limits: a client that goes
//! away, a shutdown with a query in flight, parameters at their edges, the
//! breadth-first walk on cycles, answers stable between runs and restarts,
//! names that need escaping, and the counters in each outcome.

use common::{Resp, ingest, now_ns};
use nwdb_server::{Server, ServerOptions};
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value as V};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
use prost::Message;
use serde_json::Value;
use std::collections::BTreeSet;
use std::io::Write;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

mod common;

const MINUTE: u64 = 60_000_000_000;
const SERVER: i32 = 2;
const CLIENT: i32 = 3;

fn opts(dir: &Path) -> ServerOptions {
    let mut o = common::opts(dir);
    o.engine.flush_interval = Duration::from_secs(3600);
    o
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

async fn stats(api: SocketAddr) -> Value {
    get(api, "/api/v1/stats").await
}

async fn wait_for_queries(api: SocketAddr, n: u64) {
    for _ in 0..400 {
        if stats(api).await["graph_queries"] == n {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("{n} graph queries did not start");
}

fn kv(key: &str, v: &str) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: Some(AnyValue {
            value: Some(V::StringValue(v.into())),
        }),
        ..Default::default()
    }
}

fn span(trace: u8, id: u64, parent: u64, kind: i32, start: u64) -> Span {
    Span {
        trace_id: vec![trace; 16],
        span_id: id.to_be_bytes().to_vec(),
        parent_span_id: if parent == 0 {
            Vec::new()
        } else {
            parent.to_be_bytes().to_vec()
        },
        name: format!("span {id}"),
        kind,
        start_time_unix_nano: start,
        end_time_unix_nano: start + 1_000_000,
        ..Default::default()
    }
}

fn request(service: &str, spans: Vec<Span>) -> Vec<u8> {
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![kv("service.name", service)],
                ..Default::default()
            }),
            scope_spans: vec![ScopeSpans {
                scope: None,
                spans,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
    .encode_to_vec()
}

async fn send(server: &Server, payload: Vec<u8>) {
    ingest(server.otlp_grpc_addr(), payload, false).await;
}

/// `caller` calls `callee` in trace `t`: a client span and the server span
/// under it.
async fn call(server: &Server, t: u8, caller: &str, callee: &str, start: u64) {
    send(server, request(caller, vec![span(t, 1, 0, CLIENT, start)])).await;
    send(
        server,
        request(callee, vec![span(t, 2, 1, SERVER, start + 10)]),
    )
    .await;
}

/// A request that asks and then goes away while its query holds the gate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn client_gone_stops_the_walk_and_frees_the_gate() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.graph_deadline = Duration::from_millis(300);
    let pause = o.graph_pause.clone();
    let server = Server::start(o).await.unwrap();
    let api = server.api_addr();
    call(&server, 1, "a", "b", now_ns() - 10 * MINUTE).await;

    pause.store(true, Ordering::SeqCst);
    let mut s = std::net::TcpStream::connect(api).unwrap();
    s.write_all(b"GET /api/v1/graph HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    wait_for_queries(api, 1).await;
    s.shutdown(std::net::Shutdown::Both).unwrap();
    drop(s);
    // Five deadlines.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let after = stats(api).await;
    let next = raw(api, "/api/v1/entities").await;
    let busy = next.error().contains("another");

    pause.store(false, Ordering::SeqCst);
    for _ in 0..200 {
        if raw(api, "/api/v1/entities").await.status == 200 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    eprintln!(
        "after the client left: {after}; the next query: {} {}",
        next.status,
        next.error()
    );
    server.shutdown().await.unwrap();
    assert!(
        !busy,
        "five deadlines after its client left, the walk still holds the gate"
    );
    // The client left before the deadline: that is counted, not the deadline.
    assert_eq!(after["graph_stopped_client_gone"], 1, "{after}");
    assert_eq!(after["graph_stopped_by_deadline"], 0, "{after}");
}

/// A shutdown while a query holds the gate: the query ends within its
/// deadline, and nothing of the server is left running.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_with_a_walk_in_flight_leaves_no_walk_behind() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.graph_deadline = Duration::from_millis(500);
    o.drain_timeout = Duration::from_millis(200);
    let pause = o.graph_pause.clone();
    let server = Server::start(o).await.unwrap();
    let api = server.api_addr();
    call(&server, 1, "a", "b", now_ns() - 10 * MINUTE).await;

    pause.store(true, Ordering::SeqCst);
    let held = tokio::task::spawn_blocking(move || {
        std::panic::catch_unwind(|| {
            common::http_blocking(api, "GET", "/api/v1/graph", "Content-Length: 0\r\n").status
        })
        .ok()
    });
    wait_for_queries(api, 1).await;
    let t0 = Instant::now();
    let done = tokio::time::timeout(Duration::from_secs(20), server.shutdown()).await;
    let took = t0.elapsed();
    // Four deadlines after the shutdown.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let alive = Arc::strong_count(&pause);
    pause.store(false, Ordering::SeqCst);
    let mut freed = None;
    for i in 0..400 {
        if Arc::strong_count(&pause) == 1 {
            freed = Some(i * 25);
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let status = held.await.unwrap();
    eprintln!(
        "shutdown took {took:?} ({:?}); 2 s later {alive} holders of the server's settings; \
         gone {freed:?} ms after the pause was cleared; the client got {status:?}",
        done.as_ref().map(|r| r.is_ok())
    );
    assert!(matches!(done, Ok(Ok(()))));
    assert_eq!(
        alive, 1,
        "a walk of the stopped server still runs, past its deadline"
    );
}

/// Parameters at their edges, and the counters for each outcome.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parameters_at_their_edges_and_the_counters() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let api = server.api_addr();
    let t0 = now_ns() - 10 * MINUTE;
    call(&server, 1, "a", "b", t0).await;
    call(&server, 2, "b", "c", t0 + 1_000).await;
    let (from, to) = (t0 - MINUTE, t0 + MINUTE);
    let r = |q: &str| format!("/api/v1/graph?from={from}&to={to}{q}");
    let all = get(api, &r("")).await;
    let a = all["entities"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["name"] == "a")
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let edges = all["edges"].as_array().unwrap().len();
    assert_eq!(edges, 2, "{all}");
    let before = stats(api).await;

    for (target, want) in [
        (r("&limit=0"), 400),
        (r("&limit=10001"), 400),
        (r("&limit=-1"), 400),
        (r("&limit=1.5"), 400),
        (r("&depth=1"), 400),
        (r("&direction=out"), 400),
        (r(&format!("&root={a}&depth=0")), 400),
        (r(&format!("&root={a}&depth=5")), 400),
        (r(&format!("&root={a}&direction=sideways")), 400),
        (r("&root=zz"), 400),
        (r(&format!("&root={}", "g".repeat(32))), 400),
        (r(&format!("&root={}", "0".repeat(33))), 400),
        (r("&nope=1"), 400),
        (format!("/api/v1/graph?from={to}&to={from}"), 400),
        (format!("/api/v1/graph?from={from}&to={from}"), 400),
        (format!("/api/v1/graph?from=x&to={to}"), 400),
        (format!("/api/v1/graph?from={}", now_ns() + MINUTE), 400),
        (format!("/api/v1/entities?from={from}&to={to}&limit=0"), 400),
    ] {
        let got = raw(api, &target).await;
        assert_eq!(got.status, want, "{target}: {}", got.error());
    }
    let after_bad = stats(api).await;
    assert_eq!(
        after_bad["graph_queries"], before["graph_queries"],
        "a bad request takes no gate: {after_bad}"
    );

    // `limit` at the number of edges is not a cut; one less is.
    let exact = get(api, &r(&format!("&limit={edges}"))).await;
    assert_eq!(exact["truncated"], false);
    let cut = get(api, &r(&format!("&limit={}", edges - 1))).await;
    assert_eq!(cut["truncated"], true);
    assert_eq!(cut["edges"].as_array().unwrap().len(), edges - 1);
    let one = get(api, &r("&limit=1")).await;
    assert_eq!(one["edges"].as_array().unwrap().len(), 1);
    let named: BTreeSet<&str> = one["entities"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["id"].as_str().unwrap())
        .collect();
    let ends: BTreeSet<&str> = one["edges"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|e| [e["src"].as_str().unwrap(), e["dst"].as_str().unwrap()])
        .collect();
    assert_eq!(named, ends, "a cut answer names the ends of its edges");
    // The root in capitals is the same entity.
    let upper = get(api, &r(&format!("&root={}&depth=1", a.to_uppercase()))).await;
    assert_eq!(upper["entities"].as_array().unwrap().len(), 2, "{upper}");
    // An unknown root.
    let missing = raw(api, &r(&format!("&root={}", "0".repeat(32)))).await;
    assert_eq!(missing.status, 404, "{}", missing.error());
    // The same query twice gives the same bytes.
    assert_eq!(
        raw(api, &r("")).await.body,
        raw(api, &r("")).await.body,
        "two runs differ"
    );
    let s = stats(api).await;
    eprintln!("counters: {s}");
    let walked = |v: &Value| v["graph_spans_walked"].as_u64().unwrap();
    // Five successful walks of 4 spans and one 404 after a full walk.
    assert_eq!(walked(&s) - walked(&after_bad), 4 * 7);
    assert_eq!(
        s["graph_queries"].as_u64().unwrap() - after_bad["graph_queries"].as_u64().unwrap(),
        7
    );
    assert_eq!(s["graph_cut_by_cap"], 0);
    server.shutdown().await.unwrap();
}

/// A cycle, a self loop and an entity without edges: the breadth-first walk
/// ends and takes each edge once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycles_self_loops_and_a_root_without_edges() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let api = server.api_addr();
    let t0 = now_ns() - 10 * MINUTE;
    call(&server, 1, "a", "b", t0).await;
    call(&server, 2, "b", "a", t0 + 1_000).await;
    call(&server, 3, "a", "a", t0 + 2_000).await;
    call(&server, 4, "b", "c", t0 + 3_000).await;
    send(
        &server,
        request("lonely", vec![span(5, 1, 0, SERVER, t0 + 4_000)]),
    )
    .await;
    let (from, to) = (t0 - MINUTE, t0 + MINUTE);
    let all = get(api, &format!("/api/v1/graph?from={from}&to={to}")).await;
    let id = |n: &str| {
        all["entities"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["name"] == n)
            .unwrap_or_else(|| panic!("{n}: {all}"))["id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let name_of = |v: &Value, i: &str| {
        v["entities"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["id"] == i)
            .map(|e| e["name"].as_str().unwrap().to_owned())
            .unwrap_or_else(|| format!("?{i}"))
    };
    let pairs = |v: &Value| -> BTreeSet<String> {
        v["edges"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| {
                format!(
                    "{}>{}",
                    name_of(v, e["src"].as_str().unwrap()),
                    name_of(v, e["dst"].as_str().unwrap())
                )
            })
            .collect()
    };
    let set = |s: &[&str]| s.iter().map(|x| (*x).to_owned()).collect::<BTreeSet<_>>();
    assert_eq!(pairs(&all), set(&["a>a", "a>b", "b>a", "b>c"]));
    let q = |root: &str, rest: &str| format!("/api/v1/graph?from={from}&to={to}&root={root}{rest}");
    let a = id("a");
    let out1 = get(api, &q(&a, "&depth=1&direction=out")).await;
    assert_eq!(pairs(&out1), set(&["a>a", "a>b"]));
    let in1 = get(api, &q(&a, "&depth=1&direction=in")).await;
    assert_eq!(pairs(&in1), set(&["a>a", "b>a"]));
    let both4 = get(api, &q(&a, "&depth=4")).await;
    assert_eq!(pairs(&both4), set(&["a>a", "a>b", "b>a", "b>c"]));
    let c_in = get(api, &q(&id("c"), "&depth=1&direction=in")).await;
    assert_eq!(pairs(&c_in), set(&["b>c"]));
    let lonely = get(api, &q(&id("lonely"), "")).await;
    assert_eq!(lonely["edges"].as_array().unwrap().len(), 0, "{lonely}");
    assert_eq!(lonely["entities"].as_array().unwrap().len(), 1, "{lonely}");
    server.shutdown().await.unwrap();
}

/// Ids and answers do not change when the server restarts on the same data;
/// names with quotes, control characters and long text come back as sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ids_survive_a_restart_and_names_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let t0 = now_ns() - 10 * MINUTE;
    let odd = "q\"uo\\te\u{1}\n\t\u{7f}\u{2028}é";
    let long = "x".repeat(4_000);
    let (from, to) = (t0 - MINUTE, t0 + MINUTE);
    let target = format!("/api/v1/graph?from={from}&to={to}");
    let first = {
        let server = Server::start(opts(dir.path())).await.unwrap();
        call(&server, 1, odd, &long, t0).await;
        let api = server.api_addr();
        let r = raw(api, &target).await;
        server.shutdown().await.unwrap();
        r
    };
    assert_eq!(first.status, 200);
    let v = first.json();
    let names: BTreeSet<String> = v["entities"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["name"].as_str().unwrap().to_owned())
        .collect();
    assert!(names.contains(odd), "{names:?}");
    let big = v["entities"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["name"].as_str().unwrap().starts_with("xxx"))
        .unwrap();
    eprintln!(
        "a 4000-byte service name: name {} bytes, key {} bytes, entity JSON {} bytes",
        big["name"].as_str().unwrap().len(),
        big["key"]["service.name"].as_str().unwrap().len(),
        big.to_string().len()
    );
    assert!(big["name"].as_str().unwrap().len() <= 256 + 3);
    let server = Server::start(opts(dir.path())).await.unwrap();
    let second = raw(server.api_addr(), &target).await;
    server.shutdown().await.unwrap();
    assert_eq!(second.status, 200);
    let w = second.json();
    assert_eq!(v["entities"], w["entities"], "entities after a restart");
    assert_eq!(v["edges"], w["edges"], "edges after a restart");
}

/// A service name that is not valid UTF-8: the door refuses it or the graph
/// answers valid JSON, never a broken body.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_name_that_is_not_utf8_never_breaks_the_answer() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let api = server.api_addr();
    let t0 = now_ns() - 10 * MINUTE;
    let mut payload = request("BADNAME!", vec![span(1, 1, 0, SERVER, t0)]);
    let at = payload.windows(8).position(|w| w == b"BADNAME!").unwrap();
    payload[at..at + 3].copy_from_slice(&[0xff, 0xfe, 0xc3]);
    let addr = server.otlp_grpc_addr();
    let stored = tokio::spawn(async move { ingest(addr, payload, false).await })
        .await
        .is_ok();
    let r = raw(
        api,
        &format!("/api/v1/graph?from={}&to={}", t0 - MINUTE, t0 + MINUTE),
    )
    .await;
    eprintln!(
        "stored {stored}; graph {}: {}",
        r.status,
        String::from_utf8_lossy(&r.body)
    );
    assert_eq!(r.status, 200);
    let v: Value = serde_json::from_slice(&r.body).expect("valid JSON");
    assert_eq!(
        v["entities"].as_array().unwrap().len(),
        usize::from(stored),
        "{v}"
    );
    server.shutdown().await.unwrap();
}

/// The reply holds at most `limit` edges and at most 3 x `limit` entities:
/// the ends of the edges, and entities with no edge, sorted by type, name and
/// id; `truncated` says that something was left out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_reply_is_bounded_by_limit_in_edges_and_entities() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let api = server.api_addr();
    let t0 = now_ns() - 10 * MINUTE;
    // a>b three calls, b>c two, c>d one: a total order of the edges.
    for (t, from, to) in [
        (1, "a", "b"),
        (2, "a", "b"),
        (3, "a", "b"),
        (4, "b", "c"),
        (5, "b", "c"),
        (6, "c", "d"),
    ] {
        call(&server, t, from, to, t0 + u64::from(t) * 1_000).await;
    }
    // Four services that call nobody and are called by nobody.
    for i in 1..=4u8 {
        send(
            &server,
            request(
                &format!("l{i}"),
                vec![span(10 + i, 1, 0, SERVER, t0 + 10_000)],
            ),
        )
        .await;
    }
    let (from, to) = (t0 - MINUTE, t0 + MINUTE);
    let names = |v: &Value| -> Vec<String> {
        let mut n: Vec<String> = v["entities"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["name"].as_str().unwrap().to_owned())
            .collect();
        n.sort();
        n
    };
    let list = |v: &[&str]| v.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
    let q = |rest: &str| format!("/api/v1/graph?from={from}&to={to}{rest}");

    // limit 1: the busiest edge, its two ends, the first entity with no edge.
    let v = get(api, &q("&limit=1")).await;
    assert_eq!(v["edges"].as_array().unwrap().len(), 1, "{v}");
    assert_eq!(names(&v), list(&["a", "b", "l1"]), "{v}");
    assert_eq!(v["truncated"], true);
    // limit 3: every edge, its four ends, three of the four lone entities.
    let v = get(api, &q("&limit=3")).await;
    assert_eq!(v["edges"].as_array().unwrap().len(), 3);
    assert_eq!(names(&v), list(&["a", "b", "c", "d", "l1", "l2", "l3"]));
    assert_eq!(v["truncated"], true, "an entity was left out");
    // limit 4: nothing is left out.
    let v = get(api, &q("&limit=4")).await;
    assert_eq!(v["edges"].as_array().unwrap().len(), 3);
    assert_eq!(v["entities"].as_array().unwrap().len(), 8);
    assert_eq!(v["truncated"], false);
    // A root with no edge: the root alone, nothing left out.
    let all = get(api, &q("")).await;
    let id = all["entities"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["name"] == "l3")
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let v = get(api, &q(&format!("&limit=1&root={id}"))).await;
    assert_eq!(names(&v), list(&["l3"]), "{v}");
    assert_eq!(v["edges"].as_array().unwrap().len(), 0);
    assert_eq!(v["truncated"], false);
    // A root with edges, cut to one edge: its end and the root, no lone one.
    let b = all["entities"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["name"] == "b")
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let v = get(api, &q(&format!("&limit=1&depth=1&root={b}"))).await;
    assert_eq!(v["edges"].as_array().unwrap().len(), 1);
    assert_eq!(names(&v), list(&["a", "b"]), "{v}");
    assert_eq!(v["truncated"], true);
    server.shutdown().await.unwrap();
}

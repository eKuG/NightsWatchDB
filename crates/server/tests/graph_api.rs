//! `GET /api/v1/graph` and `GET /api/v1/entities` against a real server: the
//! parameters and status codes, the one-query-at-a-time gate and the deadline,
//! the cap that moves `covered_from_ns`, the counters in `/api/v1/stats`, and
//! one end-to-end comparison of the answer with the truth file of the load
//! generator's topology profile.

use common::{Resp, ingest, now_ns};
use nwdb_engine::CompactionOptions;
use nwdb_server::{Server, ServerOptions};
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value as V};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span, Status};
use prost::Message;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::time::Duration;

mod common;

const SECOND: u64 = 1_000_000_000;
const MINUTE: u64 = 60 * SECOND;
const HOUR: u64 = 60 * MINUTE;

const INTERNAL: i32 = 1;
const SERVER: i32 = 2;
const CLIENT: i32 = 3;

fn opts(dir: &Path) -> ServerOptions {
    let mut o = common::opts(dir);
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

async fn stats(api: SocketAddr) -> Value {
    get(api, "/api/v1/stats").await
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

fn span(
    trace: u8,
    id: u64,
    parent: u64,
    kind: i32,
    start: u64,
    end: u64,
    attrs: &[(&str, &str)],
) -> Span {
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
        end_time_unix_nano: end,
        attributes: attrs.iter().map(|(k, v)| kv(k, v)).collect(),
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

/// One trace, four services in a row: a calls b calls c calls d, each call a
/// client span in the caller and a server span in the callee.
async fn send_chain(server: &Server, trace: u8, start: u64) {
    let t = |n: u64| start + n * 1_000_000;
    send(
        server,
        request(
            "a",
            vec![
                span(trace, 1, 0, SERVER, t(0), t(100), &[]),
                span(trace, 2, 1, CLIENT, t(1), t(99), &[]),
            ],
        ),
    )
    .await;
    send(
        server,
        request(
            "b",
            vec![
                span(trace, 3, 2, SERVER, t(2), t(98), &[]),
                span(trace, 4, 3, CLIENT, t(3), t(97), &[]),
            ],
        ),
    )
    .await;
    send(
        server,
        request(
            "c",
            vec![
                span(trace, 5, 4, SERVER, t(4), t(96), &[]),
                span(trace, 6, 5, CLIENT, t(5), t(95), &[]),
            ],
        ),
    )
    .await;
    send(
        server,
        request("d", vec![span(trace, 7, 6, SERVER, t(6), t(94), &[])]),
    )
    .await;
}

fn names(v: &Value) -> BTreeMap<String, String> {
    v["entities"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| {
            (
                e["id"].as_str().unwrap().to_owned(),
                e["name"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

/// The `src>dst` pairs of the edges of one type, by entity name.
fn pairs(v: &Value, kind: &str) -> BTreeSet<String> {
    let n = names(v);
    v["edges"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["type"] == kind)
        .map(|e| {
            format!(
                "{}>{}",
                n[e["src"].as_str().unwrap()],
                n[e["dst"].as_str().unwrap()]
            )
        })
        .collect()
}

fn set(items: &[&str]) -> BTreeSet<String> {
    items.iter().map(|s| (*s).to_owned()).collect()
}

fn id_of(v: &Value, name: &str) -> String {
    names(v)
        .into_iter()
        .find(|(_, n)| n == name)
        .unwrap_or_else(|| panic!("no entity named {name}"))
        .0
}

// ---- parameters and status codes ----

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graph_default_range_is_last_hour() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let api = server.api_addr();
    let now = now_ns();
    // Trace 1 started 10 minutes ago, trace 2 three hours ago.
    send_chain(&server, 1, now - 10 * MINUTE).await;
    let old = request(
        "old-service",
        vec![span(
            2,
            1,
            0,
            SERVER,
            now - 3 * HOUR,
            now - 3 * HOUR + 1000,
            &[],
        )],
    );
    send(&server, old).await;

    let v = get(api, "/api/v1/graph").await;
    let (from, to) = (v["from_ns"].as_u64().unwrap(), v["to_ns"].as_u64().unwrap());
    assert_eq!(to - from, HOUR);
    assert!(to >= now && to - now < 60 * SECOND, "to is about now");
    assert_eq!(v["covered_from_ns"].as_u64().unwrap(), from);
    assert_eq!(v["complete"], true);
    assert_eq!(v["truncated"], false);
    let found: BTreeSet<String> = names(&v).into_values().collect();
    assert_eq!(found, set(&["a", "b", "c", "d"]), "the old trace is out");
    assert_eq!(v["counts"]["traces"], 1);

    let e = get(api, "/api/v1/entities").await;
    let found: BTreeSet<String> = names(&e).into_values().collect();
    assert_eq!(found, set(&["a", "b", "c", "d"]));
    assert!(e.get("edges").is_none());

    // An explicit range finds the old one.
    let target = format!(
        "/api/v1/entities?from={}&to={}",
        now - 4 * HOUR,
        now - 2 * HOUR
    );
    let e = get(api, &target).await;
    assert_eq!(
        names(&e).into_values().collect::<Vec<_>>(),
        vec!["old-service".to_owned()]
    );
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graph_unknown_parameter_400() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let api = server.api_addr();
    for target in [
        "/api/v1/graph?nope=1",
        "/api/v1/entities?nope=1",
        // `root`, `depth`, `direction` belong to the graph route only.
        "/api/v1/entities?root=00000000000000000000000000000000",
        "/api/v1/entities?direction=out",
        "/api/v1/graph?type=service",
        "/api/v1/graph?q=a",
        "/api/v1/graph?from=10&to=10",
        "/api/v1/graph?from=20&to=10",
        "/api/v1/entities?from=20&to=10",
        "/api/v1/graph?from=abc",
        "/api/v1/graph?root=xyz",
        "/api/v1/graph?root=0000000000000000000000000000000g",
        "/api/v1/graph?root=0000000000000000000000000000000",
        "/api/v1/graph?depth=2",
        "/api/v1/graph?direction=out",
        "/api/v1/graph?root=00000000000000000000000000000000&depth=0",
        "/api/v1/graph?root=00000000000000000000000000000000&depth=5",
        "/api/v1/graph?root=00000000000000000000000000000000&depth=x",
        "/api/v1/graph?root=00000000000000000000000000000000&direction=up",
        "/api/v1/graph?limit=0",
        "/api/v1/graph?limit=10001",
        "/api/v1/entities?limit=0",
        "/api/v1/entities?limit=10001",
        "/api/v1/entities?limit=x",
    ] {
        let r = raw(api, target).await;
        assert_eq!(
            r.status,
            400,
            "{target}: {}",
            String::from_utf8_lossy(&r.body)
        );
        assert!(!r.error().is_empty(), "{target}");
    }
    let r = raw(api, "/api/v1/graph?nope=1").await;
    assert!(
        r.error().contains("unknown parameter `nope`"),
        "{}",
        r.error()
    );
    // None of these walked anything.
    assert_eq!(stats(api).await["graph_queries"], 0);
    // The limits themselves are allowed.
    for target in ["/api/v1/graph?limit=1", "/api/v1/graph?limit=10000"] {
        assert_eq!(raw(api, target).await.status, 200, "{target}");
    }
    // Other methods and paths keep the rules of the rest of the API.
    let r = common::http(api, "POST", "/api/v1/graph", "Content-Length: 0\r\n").await;
    assert_eq!(r.status, 405);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graph_root_depth_direction() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let api = server.api_addr();
    send_chain(&server, 1, now_ns() - 10 * MINUTE).await;
    flush(&server).await;

    let all = get(api, "/api/v1/graph").await;
    assert_eq!(pairs(&all, "calls"), set(&["a>b", "b>c", "c>d"]));
    assert_eq!(all["edges"].as_array().unwrap().len(), 3);
    let (a, b, d) = (id_of(&all, "a"), id_of(&all, "b"), id_of(&all, "d"));

    let ask = |root: &str, extra: &str| {
        let target = format!("/api/v1/graph?root={root}{extra}");
        async move { get(api, &target).await }
    };
    let ents = |v: &Value| names(v).into_values().collect::<BTreeSet<_>>();

    // The default is depth 2 in both directions: from b, a and c at one step,
    // d at two.
    let v = ask(&b, "").await;
    assert_eq!(pairs(&v, "calls"), set(&["a>b", "b>c", "c>d"]));
    assert_eq!(ents(&v), set(&["a", "b", "c", "d"]));

    let v = ask(&b, "&depth=1").await;
    assert_eq!(pairs(&v, "calls"), set(&["a>b", "b>c"]));
    assert_eq!(ents(&v), set(&["a", "b", "c"]));

    let v = ask(&b, "&depth=1&direction=out").await;
    assert_eq!(pairs(&v, "calls"), set(&["b>c"]));
    assert_eq!(ents(&v), set(&["b", "c"]));

    let v = ask(&b, "&depth=1&direction=in").await;
    assert_eq!(pairs(&v, "calls"), set(&["a>b"]));
    assert_eq!(ents(&v), set(&["a", "b"]));

    let v = ask(&b, "&depth=3&direction=out").await;
    assert_eq!(pairs(&v, "calls"), set(&["b>c", "c>d"]));
    assert_eq!(ents(&v), set(&["b", "c", "d"]));

    let v = ask(&a, "&depth=1&direction=out").await;
    assert_eq!(pairs(&v, "calls"), set(&["a>b"]));
    let v = ask(&a, "&depth=4&direction=out").await;
    assert_eq!(pairs(&v, "calls"), set(&["a>b", "b>c", "c>d"]));
    // Nothing leaves d.
    let v = ask(&d, "&direction=out").await;
    assert_eq!(v["edges"].as_array().unwrap().len(), 0);
    assert_eq!(ents(&v), set(&["d"]), "the root is in its own answer");

    // `limit` cuts the edges and `truncated` says so; the entities are those
    // the returned edges name.
    let v = get(api, "/api/v1/graph?limit=1").await;
    assert_eq!(v["truncated"], true);
    assert_eq!(v["edges"].as_array().unwrap().len(), 1);
    assert_eq!(names(&v).len(), 2);
    let v = get(api, "/api/v1/graph?limit=3").await;
    assert_eq!(v["truncated"], false);
    assert_eq!(names(&v).len(), 4);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graph_root_not_found_404() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let api = server.api_addr();
    // An empty range and a range with data answer the same way.
    let r = raw(api, "/api/v1/graph?root=0123456789abcdef0123456789abcdef").await;
    assert_eq!(r.status, 404, "{}", String::from_utf8_lossy(&r.body));
    assert!(r.error().contains("root"), "{}", r.error());
    send_chain(&server, 1, now_ns() - 10 * MINUTE).await;
    let r = raw(api, "/api/v1/graph?root=0123456789abcdef0123456789abcdef").await;
    assert_eq!(r.status, 404);
    // An upper-case id is the same id.
    let all = get(api, "/api/v1/graph").await;
    let a = id_of(&all, "a").to_uppercase();
    let v = get(
        api,
        &format!("/api/v1/graph?root={a}&depth=1&direction=out"),
    )
    .await;
    assert_eq!(pairs(&v, "calls"), set(&["a>b"]));
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn entities_type_and_q_filters() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let api = server.api_addr();
    let start = now_ns() - 10 * MINUTE;
    let db = [
        ("db.system.name", "postgresql"),
        ("server.address", "db.local"),
        ("server.port", "5432"),
        ("db.namespace", "orders"),
    ];
    send(
        &server,
        request(
            "Shop",
            vec![
                span(1, 1, 0, SERVER, start, start + 10_000, &[]),
                span(1, 2, 1, CLIENT, start + 1000, start + 9000, &db),
                span(1, 3, 1, INTERNAL, start + 1000, start + 2000, &[]),
            ],
        ),
    )
    .await;
    send(
        &server,
        request(
            "billing",
            vec![span(2, 1, 0, SERVER, start, start + 10, &[])],
        ),
    )
    .await;
    flush(&server).await;

    let v = get(api, "/api/v1/entities").await;
    let kinds: Vec<(&str, &str)> = v["entities"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| (e["type"].as_str().unwrap(), e["name"].as_str().unwrap()))
        .collect();
    // Sorted by type, then name; names keep their case.
    assert_eq!(
        kinds,
        vec![
            ("database", "postgresql db.local:5432 orders"),
            ("service", "Shop"),
            ("service", "billing"),
        ]
    );
    let first = &v["entities"][0];
    assert_eq!(first["strong"], true);
    assert_eq!(first["key"]["db.system.name"], "postgresql");
    assert_eq!(first["key"]["server.port"], "5432");
    assert_eq!(first["id"].as_str().unwrap().len(), 32);

    let v = get(api, "/api/v1/entities?type=service").await;
    let n: Vec<&str> = v["entities"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["name"].as_str().unwrap())
        .collect();
    assert_eq!(n, vec!["Shop", "billing"]);
    let v = get(api, "/api/v1/entities?type=database").await;
    assert_eq!(v["entities"].as_array().unwrap().len(), 1);
    let v = get(api, "/api/v1/entities?type=Service").await;
    assert_eq!(v["entities"].as_array().unwrap().len(), 0, "type is exact");

    // q is a case-blind substring of the name.
    let v = get(api, "/api/v1/entities?q=SHO").await;
    assert_eq!(names(&v).into_values().collect::<Vec<_>>(), vec!["Shop"]);
    let v = get(api, "/api/v1/entities?q=ILL").await;
    assert_eq!(names(&v).into_values().collect::<Vec<_>>(), vec!["billing"]);
    let v = get(api, "/api/v1/entities?q=db.local").await;
    assert_eq!(v["entities"][0]["type"], "database");
    let v = get(api, "/api/v1/entities?type=service&q=db").await;
    assert_eq!(v["entities"].as_array().unwrap().len(), 0);

    // limit cuts the sorted list and says so.
    let v = get(api, "/api/v1/entities?limit=2").await;
    assert_eq!(v["entities"].as_array().unwrap().len(), 2);
    assert_eq!(v["truncated"], true);
    assert_eq!(v["entities"][1]["name"], "Shop");
    let v = get(api, "/api/v1/entities?limit=3").await;
    assert_eq!(v["truncated"], false);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stats_has_graph_counters() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let api = server.api_addr();
    let names = [
        "graph_queries",
        "graph_refused_busy",
        "graph_cut_by_cap",
        "graph_stopped_by_deadline",
        "graph_spans_walked",
    ];
    let s = stats(api).await;
    for n in names {
        assert_eq!(s[n], 0, "{n}");
    }
    send_chain(&server, 1, now_ns() - 10 * MINUTE).await;
    get(api, "/api/v1/graph").await;
    get(api, "/api/v1/entities?type=service").await;
    // A refused request is not a query.
    raw(api, "/api/v1/graph?limit=0").await;
    let s = stats(api).await;
    assert_eq!(s["graph_queries"], 2);
    assert_eq!(s["graph_spans_walked"], 14, "7 spans, two walks");
    for n in [
        "graph_refused_busy",
        "graph_cut_by_cap",
        "graph_stopped_by_deadline",
    ] {
        assert_eq!(s[n], 0, "{n}");
    }
    server.shutdown().await.unwrap();
}

// ---- the gate, the deadline and the caps ----

/// Waits until `/api/v1/stats` shows `n` graph queries started.
async fn wait_for_queries(api: SocketAddr, n: u64) {
    for _ in 0..400 {
        if stats(api).await["graph_queries"] == n {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("{n} graph queries did not start");
}

/// The first query holds the gate because the test says so: the server's
/// test-only pause keeps it from walking until the flag is cleared (or its
/// deadline passes). No timing decides anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graph_busy_503_with_retry_after() {
    let dir = tempfile::tempdir().unwrap();
    let o = opts(dir.path());
    let pause = o.graph_pause.clone();
    let server = Server::start(o).await.unwrap();
    let api = server.api_addr();
    send_chain(&server, 1, now_ns() - 10 * MINUTE).await;

    pause.store(true, Ordering::SeqCst);
    let held = tokio::spawn(async move { raw(api, "/api/v1/graph").await });
    wait_for_queries(api, 1).await;

    // Both routes share the gate; neither queues.
    for target in ["/api/v1/entities", "/api/v1/graph?limit=5"] {
        let r = raw(api, target).await;
        assert_eq!(
            r.status,
            503,
            "{target}: {}",
            String::from_utf8_lossy(&r.body)
        );
        assert!(r.headers.contains("retry-after: 1"), "{}", r.headers);
        assert!(r.error().contains("another"), "{}", r.error());
    }
    // A bad request is still a 400 while the gate is held.
    assert_eq!(raw(api, "/api/v1/graph?limit=0").await.status, 400);
    // Other routes are not held.
    assert_eq!(raw(api, "/api/v1/traces").await.status, 200);
    let s = stats(api).await;
    assert_eq!(s["graph_refused_busy"], 2);
    assert_eq!(s["graph_queries"], 1);

    pause.store(false, Ordering::SeqCst);
    let r = held.await.unwrap();
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    assert_eq!(r.json()["counts"]["traces"], 1);

    // The gate is free again.
    assert_eq!(raw(api, "/api/v1/entities").await.status, 200);
    let s = stats(api).await;
    assert_eq!(s["graph_queries"], 2);
    assert_eq!(s["graph_refused_busy"], 2);
    server.shutdown().await.unwrap();
}

/// The pause keeps the walk from starting until the deadline has set the stop
/// flag, so the walk is stopped before its first step.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graph_deadline_503() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.graph_deadline = Duration::from_millis(300);
    let pause = o.graph_pause.clone();
    let server = Server::start(o).await.unwrap();
    let api = server.api_addr();
    send_chain(&server, 1, now_ns() - 10 * MINUTE).await;

    pause.store(true, Ordering::SeqCst);
    let r = raw(api, "/api/v1/graph").await;
    assert_eq!(r.status, 503, "{}", String::from_utf8_lossy(&r.body));
    assert!(r.error().contains("narrow the range"), "{}", r.error());
    assert!(!r.headers.contains("retry-after"), "{}", r.headers);
    let s = stats(api).await;
    assert_eq!(s["graph_stopped_by_deadline"], 1);
    assert_eq!(s["graph_queries"], 1);
    assert_eq!(s["graph_spans_walked"], 0);

    // The gate was released: the next query runs, here without a pause.
    pause.store(false, Ordering::SeqCst);
    let r = raw(api, "/api/v1/entities").await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    let s = stats(api).await;
    assert_eq!(s["graph_stopped_by_deadline"], 1);
    assert_eq!(s["graph_queries"], 2);
    server.shutdown().await.unwrap();
}

/// Two traces three minutes apart, three spans each, under a cap of four
/// spans: the walk starts later, at a minute boundary, and says so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graph_cap_sets_covered_from() {
    let base = 1_800_000_000_000_000_000u64;
    assert_eq!(base % MINUTE, 0);
    let three = |trace: u8, service: &str, start: u64| {
        request(
            service,
            vec![
                span(trace, 1, 0, SERVER, start, start + 1000, &[]),
                span(trace, 2, 1, INTERNAL, start + 1, start + 2, &[]),
                span(trace, 3, 1, INTERNAL, start + 3, start + 4, &[]),
            ],
        )
    };
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.graph_max_spans = 4;
    let server = Server::start(o).await.unwrap();
    let api = server.api_addr();
    send(&server, three(1, "early", base + 10 * SECOND)).await;
    send(&server, three(2, "late", base + 190 * SECOND)).await;
    flush(&server).await;

    let target = format!("/api/v1/graph?from={base}&to={}", base + HOUR);
    let v = get(api, &target).await;
    let covered = v["covered_from_ns"].as_u64().unwrap();
    assert_eq!(v["from_ns"].as_u64().unwrap(), base);
    assert!(covered > base + 10 * SECOND, "{covered}");
    assert!(covered <= base + 190 * SECOND, "{covered}");
    assert_eq!(covered % MINUTE, 0, "a minute boundary");
    assert_eq!(v["complete"], true);
    let found: BTreeSet<String> = names(&v).into_values().collect();
    assert_eq!(found, set(&["late"]));
    assert_eq!(v["counts"]["traces"], 1);
    assert_eq!(v["counts"]["spans"], 3);
    let e = get(
        api,
        &format!("/api/v1/entities?from={base}&to={}", base + HOUR),
    )
    .await;
    assert_eq!(e["covered_from_ns"].as_u64().unwrap(), covered);
    let s = stats(api).await;
    assert_eq!(s["graph_cut_by_cap"], 2);
    assert_eq!(s["graph_spans_walked"], 6);

    // A range that holds only the early trace fits under the cap.
    let target = format!("/api/v1/graph?from={base}&to={}", base + 100 * SECOND);
    let v = get(api, &target).await;
    assert_eq!(v["covered_from_ns"].as_u64().unwrap(), base);
    let found: BTreeSet<String> = names(&v).into_values().collect();
    assert_eq!(found, set(&["early"]));
    assert_eq!(stats(api).await["graph_cut_by_cap"], 2);
    server.shutdown().await.unwrap();
}

/// One minute that alone is over the cap cannot be shortened: 400.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graph_one_minute_over_the_cap_is_400() {
    let base = 1_800_000_000_000_000_000u64;
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.graph_max_spans = 2;
    let server = Server::start(o).await.unwrap();
    let api = server.api_addr();
    send(
        &server,
        request(
            "svc",
            vec![
                span(1, 1, 0, SERVER, base + SECOND, base + 2 * SECOND, &[]),
                span(1, 2, 1, INTERNAL, base + SECOND, base + 2 * SECOND, &[]),
                span(1, 3, 1, INTERNAL, base + SECOND, base + 2 * SECOND, &[]),
            ],
        ),
    )
    .await;
    let r = raw(
        api,
        &format!("/api/v1/graph?from={base}&to={}", base + HOUR),
    )
    .await;
    assert_eq!(r.status, 400, "{}", String::from_utf8_lossy(&r.body));
    assert!(!r.error().is_empty());
    let s = stats(api).await;
    assert_eq!(s["graph_cut_by_cap"], 1);
    assert_eq!(s["graph_queries"], 1);
    server.shutdown().await.unwrap();
}

// ---- end to end against the truth file of the load generator ----

/// The requests of the fixture: a 4-byte big-endian length, then that many
/// bytes of an OTLP `ExportTraceServiceRequest`, again and again.
fn fixture_requests() -> Vec<Vec<u8>> {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/topology/requests.bin"
    );
    let all = std::fs::read(path).unwrap();
    let mut out = Vec::new();
    let mut at = 0;
    while at < all.len() {
        let n = u32::from_be_bytes(all[at..at + 4].try_into().unwrap()) as usize;
        out.push(all[at + 4..at + 4 + n].to_vec());
        at += 4 + n;
    }
    assert_eq!(at, all.len());
    out
}

/// The ids of the traces of the fixture, as the answer prints them.
fn fixture_trace_ids() -> BTreeSet<String> {
    fixture_requests()
        .iter()
        .flat_map(|r| {
            ExportTraceServiceRequest::decode(&r[..])
                .unwrap()
                .resource_spans
        })
        .flat_map(|rs| rs.scope_spans)
        .flat_map(|ss| ss.spans)
        .map(|sp| sp.trace_id.iter().map(|b| format!("{b:02x}")).collect())
        .collect()
}

fn fixture_truth() -> Value {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/topology/truth.json"
    );
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

fn text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        other => panic!("not text: {other}"),
    }
}

fn label(kind: &str, key: &[(&str, String)]) -> String {
    let mut key: Vec<String> = key.iter().map(|(k, v)| format!("{k}={v}")).collect();
    key.sort();
    format!("{kind}{{{}}}", key.join(","))
}

/// What the graph says about one edge, or what the truth expects of it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Stat {
    calls: u64,
    errors: u64,
    sum: u64,
    max: u64,
    /// The truth gives errors and durations for this edge.
    timed: bool,
}

impl Stat {
    fn add(&mut self, o: Stat) {
        self.calls += o.calls;
        self.errors += o.errors;
        self.sum += o.sum;
        self.max = self.max.max(o.max);
    }
}

type EdgeKey = (String, String, String);

struct Ent {
    kind: String,
    key: BTreeMap<String, String>,
    first_ns: i64,
    last_ns: i64,
}

impl Ent {
    fn label(&self) -> String {
        let key: Vec<(&str, String)> = self
            .key
            .iter()
            .map(|(k, v)| (k.as_str(), v.clone()))
            .collect();
        label(&self.kind, &key)
    }
}

struct Answer {
    ents: HashMap<String, Ent>,
    edges: BTreeMap<EdgeKey, Stat>,
    /// The example trace ids of each edge that has calls.
    examples: BTreeMap<EdgeKey, Vec<String>>,
}

fn parse_answer(v: &Value) -> Answer {
    let mut ents = HashMap::new();
    for e in v["entities"].as_array().unwrap() {
        let key = e["key"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), text(v)))
            .collect();
        let ent = Ent {
            kind: e["type"].as_str().unwrap().to_owned(),
            key,
            first_ns: e["first_ns"].as_i64().unwrap(),
            last_ns: e["last_ns"].as_i64().unwrap(),
        };
        assert!(
            ents.insert(e["id"].as_str().unwrap().to_owned(), ent)
                .is_none()
        );
    }
    let mut edges = BTreeMap::new();
    let mut examples = BTreeMap::new();
    for e in v["edges"].as_array().unwrap() {
        let src = ents[e["src"].as_str().unwrap()].label();
        let dst = ents[e["dst"].as_str().unwrap()].label();
        let kind = e["type"].as_str().unwrap().to_owned();
        let stat = if kind == "on" {
            Stat::default()
        } else {
            Stat {
                calls: e["calls"].as_u64().unwrap(),
                errors: e["errors"].as_u64().unwrap(),
                sum: e["duration_sum_ns"].as_u64().unwrap(),
                max: e["duration_max_ns"].as_u64().unwrap(),
                timed: true,
            }
        };
        if kind != "on" {
            let ids = e["examples"]
                .as_array()
                .unwrap()
                .iter()
                .map(|t| t.as_str().unwrap().to_owned())
                .collect();
            examples.insert((src.clone(), dst.clone(), kind.clone()), ids);
        }
        let was = edges.insert((src.clone(), dst.clone(), kind.clone()), stat);
        assert!(was.is_none(), "two edges {src} {kind} {dst}");
    }
    Answer {
        ents,
        edges,
        examples,
    }
}

fn svc(v: &Value) -> String {
    label(
        "service",
        &[
            ("service.namespace", text(&v["namespace"])),
            ("service.name", text(&v["name"])),
        ],
    )
}

fn agent(service: &Value, name: &Value) -> String {
    label(
        "agent",
        &[
            ("service.namespace", text(&service["namespace"])),
            ("service.name", text(&service["name"])),
            ("gen_ai.agent.name", text(name)),
        ],
    )
}

fn tool(service: &Value, name: &Value) -> String {
    label(
        "tool",
        &[
            ("service.namespace", text(&service["namespace"])),
            ("service.name", text(&service["name"])),
            ("gen_ai.tool.name", text(name)),
        ],
    )
}

fn model(provider: &Value, name: &Value) -> String {
    label(
        "model",
        &[
            ("gen_ai.provider.name", text(provider)),
            ("gen_ai.request.model", text(name)),
        ],
    )
}

fn database(d: &Value) -> String {
    let mut key = vec![
        ("db.system.name", text(&d["system"])),
        ("server.address", text(&d["address"])),
        ("server.port", text(&d["port"])),
    ];
    let ns = text(&d["namespace"]);
    if !ns.is_empty() {
        key.push(("db.namespace", ns));
    }
    label("database", &key)
}

fn destination(m: &Value) -> String {
    label(
        "messaging.destination",
        &[
            ("messaging.system", text(&m["system"])),
            ("messaging.destination.name", text(&m["destination"])),
        ],
    )
}

/// The external service a set of peer attributes names: by name when there is
/// one, else by address and port. The truth lists the attributes a span had;
/// two spans that name one service differently are one entity.
fn external(a: &Value) -> String {
    let get = |k: &str| a.get(k).map(text);
    if let Some(name) = get("server.service.name")
        .or_else(|| get("service.peer.name"))
        .or_else(|| get("peer.service"))
    {
        return label("external", &[("server.service.name", name)]);
    }
    let addr = get("server.address")
        .or_else(|| get("net.peer.name"))
        .unwrap()
        .to_lowercase();
    let mut key = vec![("server.address", addr)];
    if let Some(p) = get("server.port").or_else(|| get("net.peer.port")) {
        key.push(("server.port", p));
    }
    label("external", &key)
}

struct Expected {
    edges: BTreeMap<EdgeKey, Stat>,
    /// The entities every resource of the truth makes.
    resource_entities: BTreeSet<String>,
    /// For each of them, the earliest span start and the latest span start
    /// over the resources that make it. The truth has span starts only, so
    /// the latest end of an entity is known to be at or after the second.
    resource_times: BTreeMap<String, (u64, u64)>,
}

fn put(m: &mut BTreeMap<EdgeKey, Stat>, src: String, dst: String, kind: &str, s: Stat) {
    m.entry((src, dst, kind.to_owned())).or_default().add(s);
}

fn stat_of(c: &Value, timed: bool) -> Stat {
    Stat {
        calls: c["calls"].as_u64().unwrap(),
        errors: c["errors"].as_u64().unwrap_or(0),
        sum: c["duration_sum_ns"].as_u64().unwrap_or(0),
        max: c["duration_max_ns"].as_u64().unwrap_or(0),
        timed,
    }
}

fn expected(truth: &Value) -> Expected {
    let mut edges: BTreeMap<EdgeKey, Stat> = BTreeMap::new();
    for c in truth["calls"].as_array().unwrap() {
        let caller = svc(&c["caller"]);
        let callee = &c["callee"];
        let s = stat_of(c, true);
        if !callee["service"].is_null() {
            put(&mut edges, caller, svc(&callee["service"]), "calls", s);
        } else if !callee["database"].is_null() {
            put(
                &mut edges,
                caller,
                database(&callee["database"]),
                "calls",
                s,
            );
        } else if !callee["messaging"].is_null() {
            let m = &callee["messaging"];
            let dest = destination(m);
            match m["direction"].as_str().unwrap() {
                "publish" => put(&mut edges, caller, dest, "publishes", s),
                "consume" => put(&mut edges, dest, caller, "consumes", s),
                other => panic!("direction {other}"),
            }
        } else if !callee["external"].is_null() {
            put(
                &mut edges,
                caller,
                external(&callee["external"]),
                "calls",
                s,
            );
        } else {
            // A model call is under an agent: checked as `uses` below.
            assert!(!callee["model"].is_null(), "{callee}");
        }
    }
    let agents = &truth["agents"];
    for r in agents["invocations"].as_array().unwrap() {
        let s = Stat {
            calls: r["invocations"].as_u64().unwrap(),
            ..Stat::default()
        };
        put(
            &mut edges,
            svc(&r["service"]),
            agent(&r["service"], &r["agent"]),
            "runs",
            s,
        );
    }
    for r in agents["tool_calls"].as_array().unwrap() {
        let s = Stat {
            calls: r["calls"].as_u64().unwrap(),
            ..Stat::default()
        };
        put(
            &mut edges,
            agent(&r["service"], &r["agent"]),
            tool(&r["service"], &r["tool"]),
            "uses",
            s,
        );
    }
    for r in agents["chat_calls"].as_array().unwrap() {
        let s = Stat {
            calls: r["calls"].as_u64().unwrap(),
            ..Stat::default()
        };
        put(
            &mut edges,
            agent(&r["service"], &r["agent"]),
            model(&r["provider"], &r["model"]),
            "uses",
            s,
        );
    }
    for r in agents["agent_calls"].as_array().unwrap() {
        let (a, b) = (&r["caller"], &r["callee"]);
        let s = Stat {
            calls: r["calls"].as_u64().unwrap(),
            ..Stat::default()
        };
        put(
            &mut edges,
            agent(&a["service"], &a["agent"]),
            agent(&b["service"], &b["agent"]),
            "invokes",
            s,
        );
    }

    let mut resource_entities = BTreeSet::new();
    let mut resource_times: BTreeMap<String, (u64, u64)> = BTreeMap::new();
    for r in truth["resources"].as_array().unwrap() {
        let seen = (
            r["first_span_start_unix_nano"].as_u64().unwrap(),
            r["last_span_start_unix_nano"].as_u64().unwrap(),
        );
        let a = &r["attributes"];
        let get = |k: &str| a.get(k).map(text);
        let service = label(
            "service",
            &[
                ("service.namespace", get("service.namespace").unwrap()),
                ("service.name", get("service.name").unwrap()),
            ],
        );
        resource_entities.insert(service.clone());
        let host = get("host.id")
            .map(|id| label("host", &[("host.id", id)]))
            .or_else(|| {
                get("host.name").map(|n| label("host", &[("host.name", n.to_lowercase())]))
            });
        if let Some(h) = &host {
            resource_entities.insert(h.clone());
        }
        let one = |attr: &'static str| get(attr).map(|v| (attr, v));
        let ent =
            |kind: &str, key: Vec<(&str, String)>| (!key.is_empty()).then(|| label(kind, &key));
        let cluster = ent("k8s.cluster", one("k8s.cluster.uid").into_iter().collect());
        let namespace = ent(
            "k8s.namespace",
            one("k8s.cluster.uid")
                .into_iter()
                .chain(one("k8s.namespace.name"))
                .collect(),
        )
        .filter(|_| get("k8s.namespace.name").is_some());
        let node = ent("k8s.node", one("k8s.node.uid").into_iter().collect());
        let workload = ent(
            "k8s.workload",
            one("k8s.deployment.uid").into_iter().collect(),
        );
        let pod = ent("k8s.pod", one("k8s.pod.uid").into_iter().collect());
        for e in [&cluster, &namespace, &node, &workload, &pod]
            .into_iter()
            .flatten()
        {
            resource_entities.insert(e.clone());
        }
        let on = Stat::default();
        let mut link = |a: &Option<String>, b: &Option<String>| {
            if let (Some(a), Some(b)) = (a, b) {
                put(&mut edges, a.clone(), b.clone(), "on", on);
            }
        };
        link(&Some(service.clone()), &pod.clone().or(host.clone()));
        link(&pod, &node);
        link(&pod, &workload);
        link(&workload, &namespace);
        link(&namespace, &cluster);
        // Every entity this resource names, new or not, has these times.
        for e in [
            Some(&service),
            host.as_ref(),
            cluster.as_ref(),
            namespace.as_ref(),
        ]
        .into_iter()
        .chain([node.as_ref(), workload.as_ref(), pod.as_ref()])
        .flatten()
        {
            let t = resource_times.entry(e.clone()).or_insert(seen);
            t.0 = t.0.min(seen.0);
            t.1 = t.1.max(seen.1);
        }
    }
    Expected {
        edges,
        resource_entities,
        resource_times,
    }
}

/// Compares an answer with the truth and returns every disagreement.
fn disagreements(answer: &Value, truth: &Value) -> Vec<String> {
    let mut bad = Vec::new();
    let got = parse_answer(answer);
    let want = expected(truth);
    let mut left = got.edges.clone();
    for (k, w) in &want.edges {
        let (src, dst, kind) = k;
        match left.remove(k) {
            None => bad.push(format!("missing edge {src} -{kind}-> {dst}: want {w:?}")),
            Some(g) => {
                let same = if w.timed {
                    (g.calls, g.errors, g.sum, g.max) == (w.calls, w.errors, w.sum, w.max)
                } else {
                    g.calls == w.calls
                };
                if !same {
                    bad.push(format!(
                        "edge {src} -{kind}-> {dst}: got {g:?}, truth {w:?}"
                    ));
                }
            }
        }
    }
    // Model calls: the truth counts them by caller service, the graph by
    // agent. Sum the `uses` edges of a service's agents to the model.
    for c in truth["calls"].as_array().unwrap() {
        let m = &c["callee"]["model"];
        if m.is_null() {
            continue;
        }
        let want = stat_of(c, true);
        let dst = model(&m["provider"], &m["request_model"]);
        let mut sum = Stat::default();
        for ((src, d, kind), s) in &got.edges {
            let from_service = got
                .ents
                .values()
                .find(|e| e.label() == *src)
                .is_some_and(|e| {
                    e.kind == "agent"
                        && e.key["service.name"] == text(&c["caller"]["name"])
                        && e.key["service.namespace"] == text(&c["caller"]["namespace"])
                });
            if kind == "uses" && *d == dst && from_service {
                sum.add(*s);
            }
        }
        if (sum.calls, sum.errors, sum.sum, sum.max)
            != (want.calls, want.errors, want.sum, want.max)
        {
            bad.push(format!(
                "model {dst} called by {}: agents' uses edges give {sum:?}, truth {want:?}",
                svc(&c["caller"])
            ));
        }
    }
    for ((src, dst, kind), s) in &left {
        bad.push(format!("unexpected edge {src} -{kind}-> {dst}: {s:?}"));
    }
    // Entities: the resources', and the ends of the edges the truth expects.
    let mut want_ents = want.resource_entities.clone();
    for (src, dst, _) in want.edges.keys() {
        want_ents.insert(src.clone());
        want_ents.insert(dst.clone());
    }
    let got_ents: BTreeSet<String> = got.ents.values().map(Ent::label).collect();
    for e in want_ents.difference(&got_ents) {
        bad.push(format!("missing entity {e}"));
    }
    for e in got_ents.difference(&want_ents) {
        bad.push(format!("unexpected entity {e}"));
    }
    // Times of the entities the resources make: `first_ns` is the earliest
    // span start of the resources that carry it; `last_ns` is the latest end,
    // so at or after their latest start.
    for e in got.ents.values() {
        if let Some(&(first, last)) = want.resource_times.get(&e.label()) {
            if e.first_ns != first as i64 {
                bad.push(format!(
                    "entity {}: first_ns {} but the earliest span start is {first}",
                    e.label(),
                    e.first_ns
                ));
            }
            if e.last_ns < last as i64 {
                bad.push(format!(
                    "entity {}: last_ns {} is before the latest span start {last}",
                    e.label(),
                    e.last_ns
                ));
            }
        }
    }
    // Examples: 1 to 3 distinct traces of the fixture on every edge with
    // calls.
    let known = fixture_trace_ids();
    for (k, ids) in &got.examples {
        let calls = got.edges[k].calls;
        let distinct: BTreeSet<&String> = ids.iter().collect();
        if calls > 0 && !(1..=3).contains(&ids.len()) {
            bad.push(format!("edge {k:?}: {} examples", ids.len()));
        }
        if distinct.len() != ids.len() {
            bad.push(format!("edge {k:?}: an example twice: {ids:?}"));
        }
        for id in ids {
            if !known.contains(id) {
                bad.push(format!("edge {k:?}: example {id} is not a trace sent"));
            }
        }
    }
    // The counters.
    let odd = &truth["oddities"];
    let counts = &answer["counts"];
    if counts["parent_missing"] != odd["missing_parent_spans"] {
        bad.push(format!(
            "parent_missing {} but the truth has {} missing_parent_spans",
            counts["parent_missing"], odd["missing_parent_spans"]
        ));
    }
    // A copy that reaches the same part as its twin is dropped by the flush,
    // and one dropped by a merge is gone before the walk: the walk sees
    // at most as many as were sent.
    if counts["duplicates_dropped"].as_u64().unwrap() > odd["duplicate_sends"].as_u64().unwrap() {
        bad.push(format!(
            "duplicates_dropped {} is over duplicate_sends {}",
            counts["duplicates_dropped"], odd["duplicate_sends"]
        ));
    }
    if counts["traces"] != odd["traces"] {
        bad.push(format!(
            "traces {} but the truth has {}",
            counts["traces"], odd["traces"]
        ));
    }
    if counts["spans"] != odd["spans"] {
        bad.push(format!(
            "spans {} but the truth has {}",
            counts["spans"], odd["spans"]
        ));
    }
    for (name, want) in [
        ("unnamed_calls", 0),
        ("unreadable_attrs", 0),
        ("traces_over_cap", 0),
    ] {
        if counts[name] != want {
            bad.push(format!("{name} is {}, want {want}", counts[name]));
        }
    }
    if answer["complete"] != true {
        bad.push("complete is not true".into());
    }
    if answer["truncated"] != false {
        bad.push("truncated".into());
    }
    if answer["covered_from_ns"] != answer["from_ns"] {
        bad.push(format!(
            "covered_from_ns {} is not from_ns {}",
            answer["covered_from_ns"], answer["from_ns"]
        ));
    }
    bad
}

/// The answer as sets of strings, for comparing two states of the store.
fn as_sets(answer: &Value) -> (BTreeSet<String>, BTreeSet<String>) {
    let strings = |k: &str| {
        answer[k]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e.to_string())
            .collect()
    };
    (strings("entities"), strings("edges"))
}

async fn ask(api: SocketAddr, truth: &Value) -> (Value, Value) {
    let t = &truth["time_range"];
    let from = t["first_span_start_unix_nano"].as_u64().unwrap() - SECOND;
    let to = t["last_span_end_unix_nano"].as_u64().unwrap() + SECOND;
    let g = get(
        api,
        &format!("/api/v1/graph?from={from}&to={to}&limit=10000"),
    )
    .await;
    let e = get(
        api,
        &format!("/api/v1/entities?from={from}&to={to}&limit=10000"),
    )
    .await;
    (g, e)
}

fn check(answer: &Value, entities: &Value, truth: &Value, when: &str) {
    eprintln!(
        "{when}: {} entities, {} edges, counts {}",
        answer["entities"].as_array().unwrap().len(),
        answer["edges"].as_array().unwrap().len(),
        answer["counts"]
    );
    let bad = disagreements(answer, truth);
    assert!(
        bad.is_empty(),
        "{when}: {} disagreements with the truth file:\n{}",
        bad.len(),
        bad.iter().take(40).cloned().collect::<Vec<_>>().join("\n")
    );
    // The entities route lists what the graph route's answer holds.
    let a: BTreeSet<&str> = answer["entities"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["id"].as_str().unwrap())
        .collect();
    let b: BTreeSet<&str> = entities["entities"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["id"].as_str().unwrap())
        .collect();
    assert_eq!(a, b, "{when}: the two routes disagree on the entities");
    assert_eq!(entities["covered_from_ns"], answer["covered_from_ns"]);
    assert_eq!(entities["counts"], answer["counts"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graph_matches_the_truth_file_of_the_topology_profile() {
    let truth = fixture_truth();
    let requests = fixture_requests();
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    // Merges only when the test asks.
    o.engine.compaction = CompactionOptions {
        enabled: true,
        quiet: Duration::ZERO,
        retry_backoff: Duration::ZERO,
        background: false,
        ..CompactionOptions::default()
    };
    let server = Server::start(o).await.unwrap();
    let api = server.api_addr();

    // Flushes in the middle: traces end up split over four parts, and the
    // last requests stay in the buffer.
    let flush_after: BTreeSet<usize> = [30, 80, 130, 180].into();
    for (i, r) in requests.iter().enumerate() {
        send(&server, r.clone()).await;
        if flush_after.contains(&i) {
            flush(&server).await;
        }
    }
    let engine = server.engine().stats();
    assert!(engine.buffered_bytes > 0, "something stays in the buffer");
    assert!(engine.parts >= 4, "{} parts", engine.parts);

    let (g1, e1) = ask(api, &truth).await;
    assert!(
        g1["counts"]["split_traces"].as_u64().unwrap() > 0,
        "the setup splits traces: {}",
        g1["counts"]
    );
    check(&g1, &e1, &truth, "parts and buffer");

    // Everything flushed.
    flush(&server).await;
    assert_eq!(server.engine().stats().buffered_bytes, 0);
    let (g2, e2) = ask(api, &truth).await;
    check(&g2, &e2, &truth, "all flushed");
    assert_eq!(as_sets(&g1), as_sets(&g2), "flushing changed the answer");

    // Merged into one part per window.
    let engine = server.engine().clone();
    tokio::task::spawn_blocking(move || {
        for _ in 0..300 {
            engine.run_maintenance().unwrap();
            if engine.stats().windows_with_many_parts == 0 {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("the parts did not merge");
    })
    .await
    .unwrap();
    assert!(server.engine().stats().merges_done > 0);
    let (g3, e3) = ask(api, &truth).await;
    check(&g3, &e3, &truth, "merged");
    assert_eq!(as_sets(&g2), as_sets(&g3), "merging changed the answer");
    assert_eq!(
        g3["counts"]["split_traces"], 0,
        "one part holds every trace"
    );

    // Three full queries, nothing refused, nothing cut.
    let s = stats(api).await;
    assert_eq!(s["graph_refused_busy"], 0);
    assert_eq!(s["graph_cut_by_cap"], 0);
    assert_eq!(s["graph_stopped_by_deadline"], 0);
    server.shutdown().await.unwrap();
}

// ---- examples and copies, with the answers known exactly ----

fn trace_hex(t: u8) -> String {
    format!("{t:02x}").repeat(16)
}

/// An edge fed by four traces that arrive out of order, one with an error:
/// the examples are the error trace, then the two smallest ids of the rest.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn examples_are_the_error_trace_then_the_smallest_ids() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let api = server.api_addr();
    let t0 = now_ns() - 10 * MINUTE;
    let failed = Some(Status {
        code: 2,
        ..Default::default()
    });
    let (mut clients, mut servers) = (Vec::new(), Vec::new());
    for (i, t) in [7u8, 3, 9, 5].into_iter().enumerate() {
        let start = t0 + i as u64 * 1_000;
        let mut c = span(t, 1, 0, CLIENT, start, start + 500, &[]);
        let mut s = span(t, 2, 1, SERVER, start + 10, start + 400, &[]);
        if t == 9 {
            c.status = failed.clone();
            s.status = failed.clone();
        }
        clients.push(c);
        servers.push(s);
    }
    send(&server, request("a", clients)).await;
    send(&server, request("b", servers)).await;
    let (from, to) = (t0 - MINUTE, t0 + MINUTE);
    let v = get(api, &format!("/api/v1/graph?from={from}&to={to}")).await;
    let n = names(&v);
    let e = v["edges"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| n[e["src"].as_str().unwrap()] == "a" && n[e["dst"].as_str().unwrap()] == "b")
        .unwrap_or_else(|| panic!("no edge a to b: {v}"));
    assert_eq!(e["calls"], 4);
    assert_eq!(e["errors"], 1);
    assert_eq!(
        e["examples"],
        serde_json::json!([trace_hex(9), trace_hex(3), trace_hex(5)])
    );
    server.shutdown().await.unwrap();
}

/// A span sent twice, the copies differing in the peer address that decides
/// the entity on the other end of the edge: the copy that arrived first wins,
/// with the copies in two parts and after they are merged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_first_copy_of_a_span_wins_in_parts_and_after_a_merge() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.engine.compaction = CompactionOptions {
        enabled: true,
        quiet: Duration::ZERO,
        retry_backoff: Duration::ZERO,
        background: false,
        ..CompactionOptions::default()
    };
    let server = Server::start(o).await.unwrap();
    let api = server.api_addr();
    let t0 = now_ns() - 10 * MINUTE;
    let copy = |address: &str| {
        request(
            "a",
            vec![span(
                1,
                1,
                0,
                CLIENT,
                t0,
                t0 + 1_000,
                &[("server.address", address)],
            )],
        )
    };
    send(&server, copy("first.example")).await;
    flush(&server).await;
    send(&server, copy("second.example")).await;
    flush(&server).await;
    assert_eq!(server.engine().stats().parts, 2);
    let (from, to) = (t0 - MINUTE, t0 + MINUTE);
    let query = format!("/api/v1/graph?from={from}&to={to}");
    let check = |v: &Value, when: &str| {
        let n: BTreeSet<String> = names(v).into_values().collect();
        assert!(
            n.iter().any(|x| x.contains("first.example")),
            "{when}: {n:?}"
        );
        assert!(
            !n.iter().any(|x| x.contains("second.example")),
            "{when}: the later copy won: {n:?}"
        );
        assert_eq!(v["counts"]["spans"], 1, "{when}");
    };
    let v = get(api, &query).await;
    check(&v, "in two parts");
    assert_eq!(v["counts"]["duplicates_dropped"], 1);
    let engine = server.engine().clone();
    tokio::task::spawn_blocking(move || {
        for _ in 0..300 {
            engine.run_maintenance().unwrap();
            if engine.stats().windows_with_many_parts == 0 {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("the parts did not merge");
    })
    .await
    .unwrap();
    assert_eq!(server.engine().stats().parts, 1);
    check(&get(api, &query).await, "merged");
    server.shutdown().await.unwrap();
}

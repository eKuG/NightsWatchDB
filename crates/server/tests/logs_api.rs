//! `GET /api/v1/logs` against a real server: what a record looks like, the
//! filters, paging with cursors over equal times, text search, every bad
//! parameter, the `Host` check, and stored bytes that are not what they should
//! be.

mod common;
mod logs_common;

use common::now_ns;
use logs_common::{get, kv, list_all, logs, record, resource_logs, send, text};
use nwdb_core::{BatchLimits, LogBatchBuilder, LogRecord as StoredLog, Origin};
use nwdb_otlp::RECORD_TAG_OTLP_LOGS;
use nwdb_server::{Server, ServerOptions};
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, InstrumentationScope, KeyValueList, any_value::Value as V,
};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use serde_json::{Value, json};
use std::path::Path;
use std::time::Duration;

fn opts(dir: &Path) -> ServerOptions {
    let mut o = common::opts(dir);
    // Nothing is flushed unless a test asks for it.
    o.engine.flush_interval = Duration::from_secs(3600);
    o.engine.compaction.enabled = false;
    o
}

/// A time inside the default range (the last hour).
fn base() -> u64 {
    now_ns() - 600_000_000_000
}

/// The `r<N>` that starts the body of a test record.
fn id(log: &Value) -> String {
    log["body"]
        .as_str()
        .unwrap()
        .split(' ')
        .next()
        .unwrap()
        .to_owned()
}

fn ids(logs: &[Value]) -> Vec<String> {
    logs.iter().map(id).collect()
}

/// The three parts of a `key`.
fn key_of(log: &Value) -> (u64, u64, u32) {
    let k = log["key"].as_str().unwrap();
    let mut p = k.split('.');
    let key = (
        p.next().unwrap().parse().unwrap(),
        p.next().unwrap().parse().unwrap(),
        p.next().unwrap().parse().unwrap(),
    );
    assert!(p.next().is_none(), "{k}");
    key
}

fn any(v: V) -> Option<AnyValue> {
    Some(AnyValue { value: Some(v) })
}

// ---- what a record looks like ----

fn full_record(t: u64) -> ResourceLogs {
    ResourceLogs {
        resource: Some(Resource {
            attributes: vec![kv("service.name", "checkout"), kv("host", "h1")],
            dropped_attributes_count: 2,
            ..Default::default()
        }),
        schema_url: "https://r.example/1".into(),
        scope_logs: vec![ScopeLogs {
            scope: Some(InstrumentationScope {
                name: "lib".into(),
                version: "1.2".into(),
                attributes: vec![kv("sk", "sv")],
                dropped_attributes_count: 4,
            }),
            schema_url: "https://s.example/1".into(),
            log_records: vec![LogRecord {
                time_unix_nano: t,
                observed_time_unix_nano: t + 5,
                severity_number: 17,
                severity_text: "ERROR".into(),
                body: text("payment failed"),
                attributes: vec![
                    kv("a", "b"),
                    opentelemetry_proto::tonic::common::v1::KeyValue {
                        key: "n".into(),
                        value: any(V::IntValue(7)),
                        ..Default::default()
                    },
                ],
                dropped_attributes_count: 3,
                flags: 1,
                trace_id: vec![0xab; 16],
                span_id: vec![0xcd; 8],
                event_name: "payment.failed".into(),
            }],
        }],
    }
}

/// Every field of a record is listed, equal to what was sent, in the order
/// the README gives, whether the record is in the buffer or in a part.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_record_is_listed_with_every_field() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let t = base();
    logs_common::export(server.otlp_grpc_addr(), vec![full_record(t)]).await;

    let buffered = get(&server, "/api/v1/logs").await;
    logs_common::flush(&server).await;
    let flushed = get(&server, "/api/v1/logs").await;
    server.shutdown().await.unwrap();

    assert!(buffered.headers.contains("content-type: application/json"));
    assert!(buffered.headers.contains("transfer-encoding: chunked"));
    assert_eq!(
        buffered.body, flushed.body,
        "the same record, bytes and all"
    );
    let all = buffered.json();
    assert!(all.get("next").is_none(), "{all}");
    assert!(all.get("searched_through_lsn").is_none(), "{all}");
    let list = all["logs"].as_array().unwrap();
    assert_eq!(list.len(), 1);
    let (time, arrival, seq) = key_of(&list[0]);
    assert_eq!((time, seq), (t, 0));
    assert!(arrival > 0);
    let want = json!({
        "key": format!("{t}.{arrival}.0"),
        "time_ns": t,
        "time_unix_nano": t,
        "observed_time_unix_nano": t + 5,
        "severity_number": 17,
        "severity_text": "ERROR",
        "body": "payment failed",
        "trace_id": "ab".repeat(16),
        "span_id": "cd".repeat(8),
        "event_name": "payment.failed",
        "flags": 1,
        "dropped_attributes_count": 3,
        "service_name": "checkout",
        "scope_name": "lib",
        "scope_version": "1.2",
        "resource_schema_url": "https://r.example/1",
        "scope_schema_url": "https://s.example/1",
        "resource": {"service.name": "checkout", "host": "h1"},
        "resource_dropped_attributes_count": 2,
        "scope_attributes": {"sk": "sv"},
        "scope_dropped_attributes_count": 4,
        "attributes": {"a": "b", "n": 7},
    });
    assert_eq!(list[0], want);

    // The fields come in the documented order.
    let raw = String::from_utf8(buffered.body.clone()).unwrap();
    let mut at = 0;
    for field in [
        "key",
        "time_ns",
        "time_unix_nano",
        "observed_time_unix_nano",
        "severity_number",
        "severity_text",
        "body",
        "trace_id",
        "span_id",
        "event_name",
        "flags",
        "dropped_attributes_count",
        "service_name",
        "scope_name",
        "scope_version",
        "resource_schema_url",
        "scope_schema_url",
        "resource",
        "resource_dropped_attributes_count",
        "scope_attributes",
        "scope_dropped_attributes_count",
        "attributes",
    ] {
        let found = raw[at..]
            .find(&format!("\"{field}\":"))
            .unwrap_or_else(|| panic!("{field} is missing or out of order in {raw}"));
        at += found + field.len();
    }
}

/// A record that carries only a time shows only what it has.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bare_record_shows_only_what_it_has() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let t = base();
    logs_common::export(
        server.otlp_grpc_addr(),
        vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records: vec![LogRecord {
                    time_unix_nano: t,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    )
    .await;
    let r = get(&server, "/api/v1/logs").await;
    server.shutdown().await.unwrap();
    let list = logs(&r);
    let (_, arrival, _) = key_of(&list[0]);
    assert_eq!(
        list[0],
        json!({
            "key": format!("{t}.{arrival}.0"),
            "time_ns": t,
            "time_unix_nano": t,
            "observed_time_unix_nano": 0,
            "severity_number": 0,
            "attributes": {},
        })
    );
}

/// A body is shown as the value it is: a string, a number, a bool, an array,
/// a map, bytes as base64, `null` for an empty value, and no `body` when the
/// record had none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bodies_of_every_kind() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let t = base();
    let bodies: Vec<Option<AnyValue>> = vec![
        text("plain"),
        any(V::IntValue(-42)),
        any(V::DoubleValue(1.5)),
        any(V::BoolValue(true)),
        any(V::ArrayValue(ArrayValue {
            values: vec![
                AnyValue {
                    value: Some(V::IntValue(1)),
                },
                text("x").unwrap(),
            ],
        })),
        any(V::KvlistValue(KeyValueList {
            values: vec![kv("k", "v")],
        })),
        any(V::BytesValue(vec![1, 2, 3])),
        Some(AnyValue { value: None }),
        None,
    ];
    let records = bodies
        .iter()
        .enumerate()
        .map(|(i, b)| LogRecord {
            time_unix_nano: t + i as u64,
            body: b.clone(),
            ..Default::default()
        })
        .collect();
    send(&server, "svc", records).await;
    let buffered = logs(&get(&server, "/api/v1/logs").await);
    logs_common::flush(&server).await;
    let flushed = logs(&get(&server, "/api/v1/logs").await);
    server.shutdown().await.unwrap();

    assert_eq!(buffered, flushed);
    // Newest first: the last body sent comes first.
    let shown: Vec<Option<&Value>> = buffered.iter().rev().map(|l| l.get("body")).collect();
    let want = [
        json!("plain"),
        json!(-42),
        json!(1.5),
        json!(true),
        json!([1, "x"]),
        json!({"k": "v"}),
        json!("AQID"),
        Value::Null,
    ];
    assert_eq!(shown.len(), 9);
    for (i, w) in want.iter().enumerate() {
        assert_eq!(shown[i], Some(w), "body {i}");
    }
    assert_eq!(shown[8], None, "a record without a body shows none");
}

// ---- filters ----

struct Spec {
    i: usize,
    time: u64,
    service: &'static str,
    severity: i32,
    trace: Option<u8>,
}

/// 48 records sent in order, in three equal-time groups of one time each
/// plus distinct ones, half flushed and half buffered.
async fn model(server: &Server) -> Vec<Spec> {
    let t = base();
    let services = ["a", "b", "c"];
    let severities = [0, 1, 5, 9, 13, 17, 21, 24];
    let specs: Vec<Spec> = (0..48)
        .map(|i| Spec {
            i,
            time: t + (i as u64 / 3) * 1_000,
            service: services[(i * 7) % 3],
            severity: severities[i % 8],
            trace: (i % 4 != 0).then_some((i % 3) as u8 + 1),
        })
        .collect();
    for (n, chunk) in specs.chunks(6).enumerate() {
        let resources = chunk
            .iter()
            .map(|s| {
                let mut r = record(s.time, s.severity, &format!("r{} body", s.i));
                if let Some(b) = s.trace {
                    r.trace_id = vec![b; 16];
                }
                resource_logs(s.service, vec![r])
            })
            .collect();
        logs_common::export(server.otlp_grpc_addr(), resources).await;
        if n == 3 {
            logs_common::flush(server).await;
        }
    }
    specs
}

/// Each filter alone and some together return what a model of the records
/// says, in the order of the records, in one page and in small pages.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn filters_match_a_model() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let specs = model(&server).await;
    let t = base();
    assert!(server.engine().stats().logs_buffered > 0);
    assert!(server.engine().stats().log_parts > 0);

    // Newest first: by time, and among equal times the one sent last.
    let mut order: Vec<&Spec> = specs.iter().collect();
    order.sort_by_key(|s| std::cmp::Reverse((s.time, s.i)));
    let want = |keep: &dyn Fn(&Spec) -> bool| -> Vec<String> {
        order
            .iter()
            .filter(|s| keep(s))
            .map(|s| format!("r{}", s.i))
            .collect()
    };

    let trace2 = "02".repeat(16);
    let cases: Vec<(String, Vec<String>)> = vec![
        (String::new(), want(&|_| true)),
        ("&service=b".into(), want(&|s| s.service == "b")),
        ("&service=nobody".into(), vec![]),
        ("&severity_min=17".into(), want(&|s| s.severity >= 17)),
        ("&severity_min=ERROR".into(), want(&|s| s.severity >= 17)),
        ("&severity_min=warn".into(), want(&|s| s.severity >= 13)),
        ("&severity_min=Fatal".into(), want(&|s| s.severity >= 21)),
        ("&severity_min=1".into(), want(&|s| s.severity >= 1)),
        ("&severity_min=24".into(), want(&|s| s.severity == 24)),
        (format!("&trace_id={trace2}"), want(&|s| s.trace == Some(2))),
        (
            format!("&trace_id={}", trace2.to_uppercase()),
            want(&|s| s.trace == Some(2)),
        ),
        (
            format!("&from={}&to={}", t + 3_000, t + 9_000),
            want(&|s| (t + 3_000..t + 9_000).contains(&s.time)),
        ),
        (
            format!(
                "&service=a&severity_min=INFO&trace_id={trace2}&from={}",
                t + 2_000
            ),
            want(&|s| {
                s.service == "a" && s.severity >= 9 && s.trace == Some(2) && s.time >= t + 2_000
            }),
        ),
        (
            "&service=c&severity_min=13".into(),
            want(&|s| s.service == "c" && s.severity >= 13),
        ),
    ];
    for (query, want) in cases {
        for limit in [1000, 5] {
            let got = ids(&list_all(&server, &query, limit).await);
            assert_eq!(got, want, "{query} with pages of {limit}");
        }
    }
    // A limit alone is the newest of them.
    let top = ids(&logs(&get(&server, "/api/v1/logs?limit=4").await));
    assert_eq!(top, want(&|_| true)[..4]);

    // The default range is the last hour.
    send(
        &server,
        "old",
        vec![{
            let mut r = record(now_ns() - 7_200_000_000_000, 9, "r999 old");
            r.severity_number = 9;
            r
        }],
    )
    .await;
    assert!(!ids(&logs(&get(&server, "/api/v1/logs?limit=1000").await)).contains(&"r999".into()));
    let from = now_ns() - 8_000_000_000_000;
    let all = logs(&get(&server, &format!("/api/v1/logs?limit=1000&from={from}")).await);
    assert_eq!(id(all.last().unwrap()), "r999");
    server.shutdown().await.unwrap();
}

// ---- paging ----

/// Records with equal times are listed once each, in strictly descending key
/// order, page after page, whether they are in a part or in the buffer, and
/// when a flush happens between two pages.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn paging_over_equal_times_returns_every_record_once() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let t = base();
    for n in 0..12u64 {
        let records = (0..5u64)
            .map(|k| {
                let i = n * 5 + k;
                // Ten distinct times, six records each, spread over requests.
                record(t + (i % 10) * 1_000, 9, &format!("r{i}"))
            })
            .collect();
        send(&server, "svc", records).await;
        if n == 5 {
            logs_common::flush(&server).await;
        }
    }
    assert!(server.engine().stats().log_parts > 0);
    assert!(server.engine().stats().logs_buffered > 0);

    let mut seen = Vec::new();
    let mut before = String::new();
    let mut pages = 0;
    loop {
        let r = get(&server, &format!("/api/v1/logs?limit=7{before}")).await;
        let next = r.json().get("next").map(|n| n.as_str().unwrap().to_owned());
        let page = logs(&r);
        assert!(!page.is_empty());
        if next.is_some() {
            assert_eq!(page.len(), 7);
            assert_eq!(
                next.as_deref(),
                Some(page.last().unwrap()["key"].as_str().unwrap())
            );
        }
        seen.extend(page);
        pages += 1;
        if pages == 3 {
            // Everything buffered is now in parts, in the middle of the paging.
            logs_common::flush(&server).await;
            assert_eq!(server.engine().stats().logs_buffered, 0);
        }
        match next {
            Some(n) => before = format!("&before={n}"),
            None => break,
        }
    }
    server.shutdown().await.unwrap();

    assert_eq!(pages, 9);
    let mut names = ids(&seen);
    names.sort();
    let mut want: Vec<String> = (0..60).map(|i| format!("r{i}")).collect();
    want.sort();
    assert_eq!(names, want, "every record once");
    let keys: Vec<_> = seen.iter().map(key_of).collect();
    assert!(
        keys.windows(2).all(|w| w[0] > w[1]),
        "keys are not strictly descending: {keys:?}"
    );
    // Equal times are in the order they were sent, newest first.
    for w in seen.windows(2) {
        if w[0]["time_ns"] == w[1]["time_ns"] {
            let n = |l: &Value| id(l)[1..].parse::<u64>().unwrap();
            assert!(n(&w[0]) > n(&w[1]));
        }
    }
}

/// A record's `key` as `before` excludes that record and gives the next older
/// one; so does a time near the largest the door accepts, i64::MAX.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_as_before_excludes_its_record() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let t = base();
    send(
        &server,
        "svc",
        (0..5).map(|i| record(t, 9, &format!("r{i}"))).collect(),
    )
    .await;
    logs_common::flush(&server).await;
    send(&server, "svc", vec![record(t, 9, "r5")]).await;
    let all = logs(&get(&server, "/api/v1/logs").await);
    assert_eq!(ids(&all), ["r5", "r4", "r3", "r2", "r1", "r0"]);
    for (i, l) in all.iter().enumerate() {
        let k = l["key"].as_str().unwrap();
        let rest = logs(&get(&server, &format!("/api/v1/logs?before={k}")).await);
        assert_eq!(ids(&rest), ids(&all[i + 1..]), "before {k}");
    }

    // The door files no record above i64::MAX, the largest time it accepts;
    // that one is listed and its cursor round-trips.
    let top = i64::MAX as u64;
    send(
        &server,
        "svc",
        vec![
            record(top, 9, "top"),
            record(top - 4, 9, "b1"),
            record(top - 8, 9, "b2"),
        ],
    )
    .await;
    logs_common::flush(&server).await;
    let q = format!("from={}&to={}", top - 100, i64::MAX);
    let all = logs(&get(&server, &format!("/api/v1/logs?{q}&limit=3")).await);
    assert_eq!(ids(&all), ["top", "b1", "b2"]);
    assert_eq!(all[0]["time_ns"], top);
    let k = all[0]["key"].as_str().unwrap();
    assert!(k.starts_with(&format!("{top}.")), "{k}");
    let rest = logs(&get(&server, &format!("/api/v1/logs?{q}&before={k}&limit=1000")).await);
    assert_eq!(ids(&rest), ["b1", "b2"]);
    // A page of two ends in a cursor that gives the third.
    let page = get(&server, &format!("/api/v1/logs?{q}&limit=2")).await;
    assert_eq!(ids(&logs(&page)), ["top", "b1"]);
    let next = page.json()["next"].as_str().unwrap().to_owned();
    let rest = logs(&get(&server, &format!("/api/v1/logs?{q}&before={next}&limit=2")).await);
    assert_eq!(ids(&rest), ["b2"]);
    server.shutdown().await.unwrap();
}

// ---- text ----

/// `q` finds a flushed record by a word of its body (a body under 8 bytes
/// too) and by a phrase, does not find one that is still in the buffer, and
/// the reply says how far it searched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn q_searches_flushed_records() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let t = base();
    send(
        &server,
        "svc",
        vec![
            record(t, 9, "timeout"),
            record(t + 1, 9, "r1 error"),
            record(t + 2, 17, "connection refused by peer"),
            record(t + 3, 9, "something else entirely different"),
        ],
    )
    .await;
    logs_common::flush(&server).await;
    send(&server, "svc", vec![record(t + 4, 9, "timeout again")]).await;

    let q = |q: &str| format!("/api/v1/logs?q={}", q.replace(' ', "+").replace('"', "%22"));
    let found = |r: &common::Resp| -> Vec<String> {
        logs(r)
            .iter()
            .map(|l| l["body"].as_str().unwrap().to_owned())
            .collect()
    };
    let r = get(&server, &q("timeout")).await;
    assert_eq!(found(&r), ["timeout"], "the buffered one is not searched");
    let flushed = server.engine().stats().flushed_lsn;
    assert_eq!(r.json()["searched_through_lsn"], flushed);
    assert!(flushed > 0);
    assert_eq!(found(&get(&server, &q("error")).await), ["r1 error"]);
    assert_eq!(
        found(&get(&server, &q("\"refused by peer\"")).await),
        ["connection refused by peer"]
    );
    assert!(found(&get(&server, &q("\"peer refused\"")).await).is_empty());
    assert_eq!(
        found(&get(&server, &q("refused OR error")).await),
        ["connection refused by peer", "r1 error"]
    );
    assert_eq!(
        found(
            &get(
                &server,
                &format!("{}&severity_min=ERROR", q("refused OR error"))
            )
            .await
        ),
        ["connection refused by peer"]
    );
    assert!(found(&get(&server, &format!("{}&service=other", q("error"))).await).is_empty());
    // An empty result still says how far it searched.
    let none = get(&server, &q("nothinglikeit")).await;
    assert!(logs(&none).is_empty());
    assert_eq!(none.json()["searched_through_lsn"], flushed);
    // Without `q` the buffer is listed and nothing is said about searching.
    let plain = get(&server, "/api/v1/logs").await;
    assert_eq!(logs(&plain).len(), 5);
    assert!(plain.json().get("searched_through_lsn").is_none());

    logs_common::flush(&server).await;
    assert_eq!(
        found(&get(&server, &q("timeout")).await),
        ["timeout again", "timeout"]
    );
    server.shutdown().await.unwrap();
}

// ---- errors ----

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_bad_parameter_is_a_400_with_a_short_message() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    send(&server, "svc", vec![record(base(), 9, "x")]).await;
    let trace = "0".repeat(31);
    let cases: Vec<(String, &str)> = vec![
        ("limit=0".into(), "limit"),
        ("limit=1001".into(), "limit"),
        ("limit=abc".into(), "limit"),
        ("limit=-1".into(), "limit"),
        ("limit=".into(), "limit"),
        ("severity_min=0".into(), "severity_min"),
        ("severity_min=25".into(), "severity_min"),
        ("severity_min=LOUD".into(), "severity_min"),
        ("severity_min=".into(), "severity_min"),
        ("severity_min=-1".into(), "severity_min"),
        ("severity_min=1.5".into(), "severity_min"),
        ("severity_min=+5".into(), "severity_min"),
        (format!("trace_id={trace}"), "trace_id"),
        (format!("trace_id={trace}00"), "trace_id"),
        (format!("trace_id={trace}g"), "trace_id"),
        ("trace_id=".into(), "trace_id"),
        ("before=".into(), "before"),
        ("before=1".into(), "before"),
        ("before=1.2".into(), "before"),
        ("before=1.2.3.4".into(), "before"),
        ("before=a.2.3".into(), "before"),
        ("before=1.b.3".into(), "before"),
        ("before=1.2.c".into(), "before"),
        ("before=.2.3".into(), "before"),
        ("before=1..3".into(), "before"),
        ("before=1.2.".into(), "before"),
        ("before=-1.2.3".into(), "before"),
        ("before=1.-2.3".into(), "before"),
        ("before=1.2.-3".into(), "before"),
        ("before=01.2.3".into(), "before"),
        ("before=1.2.03".into(), "before"),
        ("before=%2B1.2.3".into(), "before"),
        ("before=18446744073709551616.2.3".into(), "before"),
        ("before=1.18446744073709551616.3".into(), "before"),
        ("before=1.2.4294967296".into(), "before"),
        ("from=abc".into(), "from"),
        ("to=1.5".into(), "to"),
        ("from=99999999999999999999".into(), "from"),
        ("q=".into(), ""),
        ("q=%22unterminated".into(), ""),
        ("q=-only".into(), ""),
        ("q=(a".into(), ""),
        ("severity=9".into(), "severity"),
        ("%zz=1".into(), ""),
    ];
    for (query, name) in cases {
        let r = get(&server, &format!("/api/v1/logs?{query}")).await;
        assert_eq!(
            r.status,
            400,
            "{query}: {}",
            String::from_utf8_lossy(&r.body)
        );
        let e = r.error();
        assert!(e.len() < 200, "{query}: {e}");
        assert!(e.contains(name), "{query}: {e}");
        assert!(r.headers.contains("application/json"));
    }
    // The last one of a repeated parameter wins, as for the other routes.
    let r = get(&server, "/api/v1/logs?limit=0&limit=1").await;
    assert_eq!(logs(&r).len(), 1);
    // A limit at both ends is fine.
    for limit in [1, 1000] {
        assert_eq!(
            get(&server, &format!("/api/v1/logs?limit={limit}"))
                .await
                .status,
            200
        );
    }
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_host_check_and_the_methods_are_those_of_the_other_routes() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    send(&server, "svc", vec![record(base(), 9, "x")]).await;
    let api = server.api_addr();
    for host in [
        "evil.example",
        "evil.example:80",
        "127.0.0.1.evil.example",
        "localhost.evil.example",
    ] {
        let r = common::http(api, "GET", "/api/v1/logs", &format!("Host: {host}\r\n")).await;
        assert_eq!(r.status, 421, "{host}");
        assert!(r.error().contains("Host"), "{host}");
        // The same as another read route says.
        let other = common::http(api, "GET", "/api/v1/traces", &format!("Host: {host}\r\n")).await;
        assert_eq!((other.status, other.body), (r.status, r.body));
    }
    let ok = common::http(api, "GET", "/api/v1/logs", "Host: 127.0.0.1:4320\r\n").await;
    assert_eq!(ok.status, 200);
    let none = common::http(api, "GET", "/api/v1/logs", "Host: \r\n").await;
    assert_eq!(none.status, 421);
    for method in ["POST", "PUT", "DELETE", "PATCH"] {
        let r = common::http_body(
            api,
            method,
            "/api/v1/logs",
            "Content-Type: application/json\r\n",
            Some(b"{}".to_vec()),
            None,
        )
        .await;
        assert_eq!(r.status, 405, "{method}");
        assert!(r.error().contains("method"));
    }
    // A rebound page sends a POST with a host name of its own: the Host check
    // answers first.
    let r = common::http_body(
        api,
        "POST",
        "/api/v1/logs",
        "Host: evil.example\r\nOrigin: http://evil.example\r\nContent-Type: application/json\r\n",
        Some(b"{}".to_vec()),
        None,
    )
    .await;
    assert_eq!(r.status, 421);
    server.shutdown().await.unwrap();
}

// ---- stored bytes that are not what they should be ----

/// Bodies, attributes, resources and scopes that are damaged, or are not UTF-8
/// where they hold text, are shown as valid JSON, in the buffer and in parts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hostile_stored_bytes_still_give_valid_json() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let t = base() as i64;
    let bodies: Vec<Option<&[u8]>> = vec![
        Some(&[0xff; 5]),
        Some(&[0x0a, 0xff, 0xff, 0xff, 0x0f]),
        Some(b"\x0a\x03\xff\xfe\xfd"),
        Some(&[0x0a, 0x02, b'"', b'\\']),
        Some(&[0x32, 0x04, 0x0a, 0x02]),
        Some(b""),
        None,
    ];
    let attrs: Vec<&[u8]> = vec![
        &[0x05, 0x0a, 0x01, 0xff, 0x12],
        &[0xff; 3],
        &[0x80],
        &[0x02, 0x0a, 0x00],
        b"",
        &[0x09, 0x0a, 0x03, 0xff, 0xfe, 0xfd, 0x12, 0x02, 0x0a, 0x00],
        &[0x00, 0x00],
    ];
    let mut builder = LogBatchBuilder::new(BatchLimits::default());
    let origin = Origin {
        resource: Some(&[0xff, 0x01, 0x80]),
        service_name: Some("svc"),
        scope: Some(&[0x0a, 0xff, 0xfe]),
        scope_name: Some("lib"),
        ..Default::default()
    };
    for (i, (body, attrs)) in bodies.iter().zip(&attrs).enumerate() {
        builder.append(
            &StoredLog {
                time_ns: t + i as i64,
                time_unix_nano: t + i as i64,
                body: *body,
                attrs,
                ..Default::default()
            },
            &origin,
        );
    }
    let batch = builder.finish();
    let (tx, rx) = std::sync::mpsc::channel();
    server
        .engine()
        .ingest(RECORD_TAG_OTLP_LOGS, Vec::new(), vec![batch], move |r| {
            tx.send(r).unwrap()
        })
        .unwrap();
    rx.recv().unwrap().unwrap();

    let check = |r: &common::Resp| {
        assert_eq!(r.status, 200);
        let v: Value = serde_json::from_slice(&r.body).expect("valid JSON");
        assert_eq!(v["logs"].as_array().unwrap().len(), bodies.len());
    };
    let before = get(&server, "/api/v1/logs").await;
    check(&before);
    logs_common::flush(&server).await;
    assert_eq!(server.engine().stats().log_parts, 1);
    let after = get(&server, "/api/v1/logs").await;
    check(&after);
    assert_eq!(before.body, after.body);
    server.shutdown().await.unwrap();
}

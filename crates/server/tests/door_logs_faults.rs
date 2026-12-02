//! The log door under faults and with mixed requests: a sync that fails is
//! never acknowledged and its records are never listed; a retry is stored
//! twice and both copies are listed under different keys; rejections across
//! resources and scopes are counted and the first is named by its position.

mod common;
mod logs_common;

use bytes::Bytes;
use http::Request;
use http_body_util::{BodyExt, Full};
use logs_common::{LOGS, get, logs};
use nwdb_server::Server;
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// The status, message and reply message of one call.
async fn call(addr: std::net::SocketAddr, payload: &[u8]) -> (String, String, Vec<u8>) {
    let mut m = vec![0u8];
    m.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    m.extend_from_slice(payload);
    let mut send = common::connect::<Full<Bytes>>(addr).await;
    let req = Request::post(format!("http://localhost{LOGS}"))
        .header("content-type", "application/grpc")
        .body(Full::new(Bytes::from(m)))
        .unwrap();
    send.ready().await.unwrap();
    let resp = send.send_request(req).await.unwrap();
    let (parts, body) = resp.into_parts();
    let collected = body.collect().await.unwrap();
    let trailers = collected.trailers().cloned();
    let get = |h: &http::HeaderMap, k: &str| h.get(k).map(|v| v.to_str().unwrap().to_owned());
    let status = get(&parts.headers, "grpc-status")
        .or_else(|| trailers.as_ref().and_then(|t| get(t, "grpc-status")))
        .unwrap_or_default();
    let message = get(&parts.headers, "grpc-message").unwrap_or_default();
    let data = collected.to_bytes();
    (status, message, data.get(5..).unwrap_or_default().to_vec())
}

fn rec(t: u64, body: &str) -> LogRecord {
    logs_common::record(t, 9, body)
}

fn request(resource_logs: Vec<ResourceLogs>) -> Vec<u8> {
    ExportLogsServiceRequest { resource_logs }.encode_to_vec()
}

fn listing() -> String {
    format!("/api/v1/logs?from=0&to={}&limit=1000", i64::MAX)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_sync_is_never_acknowledged_nor_listed() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = common::opts(dir.path());
    o.engine.flush_interval = Duration::from_secs(3600);
    let armed = Arc::new(AtomicBool::new(false));
    let hook = armed.clone();
    o.engine.wal.sync_hook = Some(Arc::new(move || {
        if hook.load(Ordering::SeqCst) {
            Err(std::io::Error::other("injected sync failure"))
        } else {
            Ok(())
        }
    }));
    let server = Server::start(o).await.unwrap();
    armed.store(true, Ordering::SeqCst);
    let payload = request(vec![logs_common::resource_logs(
        "svc",
        vec![rec(1_000, "not durable")],
    )]);
    let (status, message, _) = call(server.otlp_grpc_addr(), &payload).await;
    assert_ne!(status, "0", "acknowledged although the sync failed");
    assert_eq!(status, "14", "{message}");
    let r = get(&server, &listing()).await;
    if r.status == 200 {
        assert!(
            logs(&r).is_empty(),
            "a record that was not acknowledged is listed"
        );
    } else {
        assert_eq!(r.status, 503, "{}", String::from_utf8_lossy(&r.body));
    }
    let _ = server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retried_request_is_listed_twice_under_different_keys() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(common::opts(dir.path())).await.unwrap();
    let payload = request(vec![logs_common::resource_logs(
        "svc",
        vec![rec(1_000, "same"), rec(1_000, "same")],
    )]);
    for _ in 0..2 {
        assert_eq!(call(server.otlp_grpc_addr(), &payload).await.0, "0");
    }
    let mut keys: Vec<String> = Vec::new();
    for page in [logs(&get(&server, &listing()).await), {
        logs_common::flush(&server).await;
        logs(&get(&server, &listing()).await)
    }] {
        assert_eq!(page.len(), 4);
        let mut k: Vec<String> = page
            .iter()
            .map(|l| l["key"].as_str().unwrap().to_owned())
            .collect();
        k.sort();
        k.dedup();
        assert_eq!(k.len(), 4, "four distinct keys: {k:?}");
        keys = k;
    }
    assert!(keys.iter().all(|k| k.starts_with("1000.")));
    server.shutdown().await.unwrap();
}

fn kv(key: &str, value: String) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: Some(AnyValue {
            value: Some(Value::StringValue(value)),
        }),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejections_across_resources_and_scopes_are_counted_and_the_first_is_named() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(common::opts(dir.path())).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let bad_trace = LogRecord {
        trace_id: vec![1; 15],
        ..rec(3_000, "bad trace")
    };
    let no_time = rec(0, "no time");
    let payload = request(vec![
        // Records 1 and 2: stored.
        logs_common::resource_logs("a", vec![rec(1_000, "a1"), rec(1_001, "a2")]),
        // Records 3 and 4: a resource over the 64 KiB limit.
        ResourceLogs {
            resource: Some(Resource {
                attributes: vec![kv("big", "x".repeat(70_000))],
                ..Default::default()
            }),
            scope_logs: vec![ScopeLogs {
                log_records: vec![rec(2_000, "big1"), rec(2_001, "big2")],
                ..Default::default()
            }],
            ..Default::default()
        },
        // Records 5 and 6, then 7 in another scope.
        ResourceLogs {
            scope_logs: vec![
                ScopeLogs {
                    log_records: vec![bad_trace, rec(3_001, "c ok")],
                    ..Default::default()
                },
                ScopeLogs {
                    log_records: vec![no_time],
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
        // A resource and a scope with no records.
        ResourceLogs {
            scope_logs: vec![ScopeLogs::default()],
            ..Default::default()
        },
    ]);
    let (status, message, reply) = call(addr, &payload).await;
    assert_eq!(status, "0", "{message}");
    let reply = ExportLogsServiceResponse::decode(reply.as_slice()).unwrap();
    let partial = reply.partial_success.unwrap();
    assert_eq!(partial.rejected_log_records, 4);
    assert_eq!(
        partial.error_message,
        "record 3 of the request: its resource or resource schema URL is over the size limit"
    );
    let listed = logs(&get(&server, &listing()).await);
    let mut bodies: Vec<&str> = listed.iter().map(|l| l["body"].as_str().unwrap()).collect();
    bodies.sort();
    assert_eq!(bodies, ["a1", "a2", "c ok"]);

    // Only records that are not stored; and a request with resources but no
    // records: both acknowledged with nothing written to the log.
    let before = server.engine().stats().records_ingested;
    let only_bad = request(vec![logs_common::resource_logs(
        "a",
        vec![rec(0, "x"), rec(0, "y")],
    )]);
    let (status, _, reply) = call(addr, &only_bad).await;
    assert_eq!(status, "0");
    let partial = ExportLogsServiceResponse::decode(reply.as_slice())
        .unwrap()
        .partial_success
        .unwrap();
    assert_eq!(partial.rejected_log_records, 2);
    assert!(partial.error_message.starts_with("record 1 of the request"));
    for empty in [
        Vec::new(),
        request(vec![ResourceLogs::default(), ResourceLogs::default()]),
    ] {
        let (status, _, reply) = call(addr, &empty).await;
        assert_eq!((status.as_str(), reply.len()), ("0", 0));
    }
    assert_eq!(server.engine().stats().records_ingested, before);
    server.shutdown().await.unwrap();
}

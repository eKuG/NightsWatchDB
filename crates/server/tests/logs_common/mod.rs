//! What the log API tests share: sending log records through the gRPC door,
//! building records, and reading the listing. A test file that uses it has
//! `mod common;` and `mod logs_common;`.
#![allow(dead_code)]

use super::common;
use bytes::Bytes;
use http::Request;
use http_body_util::{BodyExt, Full};
use nwdb_server::Server;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use serde_json::Value as Json;
use std::net::SocketAddr;

pub const LOGS: &str = "/opentelemetry.proto.collector.logs.v1.LogsService/Export";

pub fn text(s: &str) -> Option<AnyValue> {
    Some(AnyValue {
        value: Some(Value::StringValue(s.to_owned())),
    })
}

pub fn kv(key: &str, v: &str) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: text(v),
        ..Default::default()
    }
}

/// A record with a time, a severity number and a string body.
pub fn record(time: u64, severity: i32, body: &str) -> LogRecord {
    LogRecord {
        time_unix_nano: time,
        severity_number: severity,
        body: text(body),
        ..Default::default()
    }
}

/// Records of one service in one scope.
pub fn resource_logs(service: &str, records: Vec<LogRecord>) -> ResourceLogs {
    ResourceLogs {
        resource: Some(Resource {
            attributes: vec![kv("service.name", service)],
            ..Default::default()
        }),
        scope_logs: vec![ScopeLogs {
            log_records: records,
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// Sends one request and checks that it is acknowledged with nothing
/// rejected.
pub async fn export(addr: SocketAddr, resource_logs: Vec<ResourceLogs>) {
    let payload = ExportLogsServiceRequest { resource_logs }.encode_to_vec();
    let mut message = vec![0u8];
    message.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    message.extend_from_slice(&payload);
    drop(payload);
    let mut send = common::connect::<Full<Bytes>>(addr).await;
    let req = Request::post(format!("http://localhost{LOGS}"))
        .header("content-type", "application/grpc")
        .body(Full::new(Bytes::from(message)))
        .unwrap();
    send.ready().await.unwrap();
    let resp = send.send_request(req).await.unwrap();
    let (parts, body) = resp.into_parts();
    let collected = body.collect().await.unwrap();
    let trailers = collected.trailers().cloned();
    let status = |h: &http::HeaderMap| h.get("grpc-status").map(|v| v.to_str().unwrap().to_owned());
    let got = status(&parts.headers).or_else(|| trailers.as_ref().and_then(status));
    assert_eq!(got.as_deref(), Some("0"));
    // The reply is an empty message in its gRPC frame when nothing is rejected.
    let data = collected.to_bytes();
    assert!(
        data.get(5..).unwrap_or_default().is_empty(),
        "a record was rejected"
    );
}

/// Sends the records of one service as one request.
pub async fn send(server: &Server, service: &str, records: Vec<LogRecord>) {
    export(
        server.otlp_grpc_addr(),
        vec![resource_logs(service, records)],
    )
    .await;
}

/// Flushes the engine: everything acknowledged so far is in parts.
pub async fn flush(server: &Server) {
    let engine = server.engine().clone();
    tokio::task::spawn_blocking(move || engine.flush().unwrap())
        .await
        .unwrap();
}

pub async fn get(server: &Server, target: &str) -> common::Resp {
    common::http(server.api_addr(), "GET", target, "").await
}

/// The `logs` of a 200 reply.
pub fn logs(resp: &common::Resp) -> Vec<Json> {
    assert_eq!(
        resp.status,
        200,
        "{}",
        String::from_utf8_lossy(&resp.body[..resp.body.len().min(300)])
    );
    resp.json()["logs"].as_array().unwrap().clone()
}

/// Every record of the listing in `from`..`to`, newest first, by following
/// `next` with pages of `limit`.
pub async fn list_all(server: &Server, query: &str, limit: usize) -> Vec<Json> {
    let mut out = Vec::new();
    let mut before = String::new();
    loop {
        let r = get(
            server,
            &format!("/api/v1/logs?limit={limit}{query}{before}"),
        )
        .await;
        out.extend(logs(&r));
        match r.json().get("next") {
            Some(n) => before = format!("&before={}", n.as_str().unwrap()),
            None => return out,
        }
        assert!(out.len() < 100_000, "paging does not end");
    }
}

//! What the metric API tests share: sending metrics through the gRPC door,
//! building points and reading the routes. A test file that uses it has
//! `mod common;` and `mod metrics_common;`.
#![allow(dead_code)]

use super::common;
use bytes::Bytes;
use http::Request;
use http_body_util::{BodyExt, Full};
use nwdb_server::Server;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, InstrumentationScope, KeyValue, any_value::Value,
};
use opentelemetry_proto::tonic::metrics::v1::{
    Exemplar, Gauge, Histogram, HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics,
    ScopeMetrics, Sum, exemplar, metric, number_data_point,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use serde_json::Value as Json;
use std::net::SocketAddr;

pub const METRICS: &str = "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export";
pub const SECOND: i64 = 1_000_000_000;
const DELTA: i32 = 1;
const CUMULATIVE: i32 = 2;

/// A time a little in the past, on a multiple of 100 seconds, so that every
/// point of a test is in one window of the engine's retention.
pub fn t0() -> i64 {
    (common::now_ns() as i64 / SECOND / 100 - 20) * 100 * SECOND
}

pub fn any(v: Value) -> Option<AnyValue> {
    Some(AnyValue { value: Some(v) })
}

pub fn kv(key: &str, v: &str) -> KeyValue {
    kv_any(key, Value::StringValue(v.to_owned()))
}

pub fn kv_any(key: &str, v: Value) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: any(v),
        ..Default::default()
    }
}

/// A gauge or sum point with an integer value.
pub fn int_point(time: i64, start: i64, v: i64, attrs: Vec<KeyValue>) -> NumberDataPoint {
    NumberDataPoint {
        attributes: attrs,
        start_time_unix_nano: start as u64,
        time_unix_nano: time as u64,
        value: Some(number_data_point::Value::AsInt(v)),
        ..Default::default()
    }
}

/// A gauge or sum point with a double value.
pub fn point(time: i64, start: i64, v: f64, attrs: Vec<KeyValue>) -> NumberDataPoint {
    NumberDataPoint {
        value: Some(number_data_point::Value::AsDouble(v)),
        ..int_point(time, start, 0, attrs)
    }
}

pub fn gauge(name: &str, unit: &str, points: Vec<NumberDataPoint>) -> Metric {
    Metric {
        name: name.into(),
        unit: unit.into(),
        data: Some(metric::Data::Gauge(Gauge {
            data_points: points,
        })),
        ..Default::default()
    }
}

pub fn sum(
    name: &str,
    unit: &str,
    cumulative: bool,
    monotonic: bool,
    points: Vec<NumberDataPoint>,
) -> Metric {
    Metric {
        name: name.into(),
        unit: unit.into(),
        data: Some(metric::Data::Sum(Sum {
            data_points: points,
            aggregation_temporality: if cumulative { CUMULATIVE } else { DELTA },
            is_monotonic: monotonic,
        })),
        ..Default::default()
    }
}

/// An explicit histogram point.
pub fn hist_point(
    time: i64,
    start: i64,
    bounds: &[f64],
    counts: &[u64],
    exemplars: Vec<Exemplar>,
) -> HistogramDataPoint {
    HistogramDataPoint {
        start_time_unix_nano: start as u64,
        time_unix_nano: time as u64,
        count: counts.iter().sum(),
        bucket_counts: counts.to_vec(),
        explicit_bounds: bounds.to_vec(),
        exemplars,
        ..Default::default()
    }
}

pub fn histogram(
    name: &str,
    unit: &str,
    cumulative: bool,
    points: Vec<HistogramDataPoint>,
) -> Metric {
    Metric {
        name: name.into(),
        unit: unit.into(),
        data: Some(metric::Data::Histogram(Histogram {
            data_points: points,
            aggregation_temporality: if cumulative { CUMULATIVE } else { DELTA },
        })),
        ..Default::default()
    }
}

pub fn exemplar_double(time: i64, v: f64) -> Exemplar {
    Exemplar {
        time_unix_nano: time as u64,
        value: Some(exemplar::Value::AsDouble(v)),
        ..Default::default()
    }
}

/// Metrics of one service, in a scope with a name and a version.
pub fn resource_metrics(service: &str, metrics: Vec<Metric>) -> ResourceMetrics {
    ResourceMetrics {
        resource: Some(Resource {
            attributes: vec![kv("service.name", service), kv("host.name", "h1")],
            ..Default::default()
        }),
        scope_metrics: vec![ScopeMetrics {
            scope: Some(InstrumentationScope {
                name: "meter".into(),
                version: "1.0".into(),
                ..Default::default()
            }),
            metrics,
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// Sends an encoded request and checks that it is acknowledged with nothing
/// rejected.
pub async fn export_raw(addr: SocketAddr, payload: Vec<u8>) {
    let mut message = vec![0u8];
    message.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    message.extend_from_slice(&payload);
    drop(payload);
    let mut send = common::connect::<Full<Bytes>>(addr).await;
    let req = Request::post(format!("http://localhost{METRICS}"))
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
    let data = collected.to_bytes();
    assert!(
        data.get(5..).unwrap_or_default().is_empty(),
        "a point was rejected"
    );
}

pub async fn export(server: &Server, resource_metrics: Vec<ResourceMetrics>) {
    let payload = ExportMetricsServiceRequest { resource_metrics }.encode_to_vec();
    export_raw(server.otlp_grpc_addr(), payload).await;
}

/// Sends the metrics of one service as one request.
pub async fn send(server: &Server, service: &str, metrics: Vec<Metric>) {
    export(server, vec![resource_metrics(service, metrics)]).await;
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

/// The JSON of a 200 reply.
pub async fn ok(server: &Server, target: &str) -> Json {
    let r = get(server, target).await;
    assert_eq!(
        r.status,
        200,
        "{target}: {}",
        String::from_utf8_lossy(&r.body[..r.body.len().min(300)])
    );
    r.json()
}

/// The `error` of a 400 reply.
pub async fn bad(server: &Server, target: &str) -> String {
    let r = get(server, target).await;
    assert_eq!(
        r.status,
        400,
        "{target}: {}",
        String::from_utf8_lossy(&r.body[..r.body.len().min(300)])
    );
    r.error()
}

/// A server whose buffer is not flushed unless the test asks.
pub async fn server(dir: &std::path::Path) -> Server {
    let mut o = common::opts(dir);
    o.engine.flush_interval = std::time::Duration::from_secs(3600);
    o.engine.compaction.enabled = false;
    o.max_inflight_bytes = 1 << 30;
    Server::start(o).await.unwrap()
}

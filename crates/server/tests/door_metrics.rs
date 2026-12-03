//! The gRPC door's metrics service: `MetricsService/Export` is served by the
//! same code as the other two services, so these tests check the routing, the
//! reply, the charge against the pool and that the reply waits for the log.
//! What was stored is read from `metrics_buffered`, and from the buffer or the
//! parts after a restart.

use bytes::Bytes;
use common::{connect, opts};
use http::Request;
use http_body_util::{BodyExt, Full};
use nwdb_otlp::METRICS_DECODE_FIXED;
use nwdb_server::{METRICS_DOOR_FACTOR, Server};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsPartialSuccess, ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::{
    Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, metric, number_data_point,
};
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
use prost::Message;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

mod common;

const METRICS: &str = "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export";
const LOGS: &str = "/opentelemetry.proto.collector.logs.v1.LogsService/Export";
const TRACES: &str = "/opentelemetry.proto.collector.trace.v1.TraceService/Export";

const OK: u8 = 0;
const RESOURCE_EXHAUSTED: u8 = 8;
const UNIMPLEMENTED: u8 = 12;

struct Reply {
    code: u8,
    message: String,
    /// The reply message, without its gRPC framing.
    body: Vec<u8>,
}

fn framed(compressed: bool, payload: &[u8]) -> Bytes {
    let mut m = vec![u8::from(compressed)];
    m.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    m.extend_from_slice(payload);
    m.into()
}

/// One call with one message, on a connection of its own.
async fn call(
    addr: std::net::SocketAddr,
    path: &str,
    encoding: Option<&str>,
    message: Bytes,
) -> Reply {
    let mut send = connect::<Full<Bytes>>(addr).await;
    let mut req = Request::post(format!("http://localhost{path}"))
        .header("content-type", "application/grpc")
        .header("te", "trailers");
    if let Some(e) = encoding {
        req = req.header("grpc-encoding", e);
    }
    send.ready().await.unwrap();
    let resp = send
        .send_request(req.body(Full::new(message)).unwrap())
        .await
        .unwrap();
    let (parts, body) = resp.into_parts();
    let collected = body.collect().await.unwrap();
    let trailers = collected.trailers().cloned();
    let data = collected.to_bytes();
    let status = |h: &http::HeaderMap| {
        h.get("grpc-status")
            .map(|v| v.to_str().unwrap().parse::<u8>().unwrap())
    };
    Reply {
        code: status(&parts.headers)
            .or_else(|| trailers.as_ref().and_then(status))
            .expect("no grpc-status"),
        message: parts
            .headers
            .get("grpc-message")
            .map(|v| v.to_str().unwrap().to_owned())
            .unwrap_or_default(),
        body: data.get(5..).unwrap_or_default().to_vec(),
    }
}

async fn export_metrics(addr: std::net::SocketAddr, request: &[u8]) -> Reply {
    call(addr, METRICS, None, framed(false, request)).await
}

fn gzip(data: &[u8]) -> Vec<u8> {
    let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    e.write_all(data).unwrap();
    e.finish().unwrap()
}

/// The encoding header and the framed message for `request`.
fn compressed(kind: Option<&'static str>, request: &[u8]) -> (Option<&'static str>, Bytes) {
    match kind {
        None => (None, framed(false, request)),
        Some("gzip") => (kind, framed(true, &gzip(request))),
        Some(_) => (
            kind,
            framed(true, &zstd::bulk::compress(request, 3).unwrap()),
        ),
    }
}

/// A gauge point; a time of 0 is rejected by the decoder.
fn point(time: u64, v: i64) -> NumberDataPoint {
    NumberDataPoint {
        time_unix_nano: time,
        value: Some(number_data_point::Value::AsInt(v)),
        ..Default::default()
    }
}

fn metrics_request(points: Vec<NumberDataPoint>) -> Vec<u8> {
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: "queue.depth".into(),
                    data: Some(metric::Data::Gauge(Gauge {
                        data_points: points,
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

fn logs_request() -> Vec<u8> {
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records: vec![LogRecord {
                    time_unix_nano: 5,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

fn traces_request() -> Vec<u8> {
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![Span {
                    trace_id: vec![5; 16],
                    span_id: vec![1; 8],
                    name: "s".into(),
                    start_time_unix_nano: 1_000,
                    end_time_unix_nano: 2_000,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

/// With the log sync held, the call does not reply and nothing is buffered;
/// once it is released the reply comes and the points are buffered, and they
/// are still there after a restart (replayed from the log).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn metrics_export_replies_only_after_the_record_is_durable() {
    for encoding in [None, Some("gzip"), Some("zstd")] {
        let dir = tempfile::tempdir().unwrap();
        let held = Arc::new(AtomicBool::new(true));
        let mut o = opts(dir.path());
        let hook = held.clone();
        o.engine.wal.sync_hook = Some(Arc::new(move || {
            while hook.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(2));
            }
            Ok(())
        }));
        let server = Server::start(o).await.unwrap();
        let addr = server.otlp_grpc_addr();
        let req = metrics_request(vec![point(10, 1), point(20, 2), point(30, 3)]);
        let (enc, message) = compressed(encoding, &req);
        let task = tokio::spawn(async move { call(addr, METRICS, enc, message).await });

        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            !task.is_finished(),
            "{encoding:?}: replied before the sync finished"
        );
        assert_eq!(server.engine().stats().metrics_buffered, 0);

        held.store(false, Ordering::SeqCst);
        let r = tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r.code, OK, "{encoding:?}: {}", r.message);
        assert!(r.body.is_empty());
        let stats = server.engine().stats();
        assert_eq!(
            (stats.records_ingested, stats.metrics_buffered),
            (1, 3),
            "{encoding:?}"
        );
        server.shutdown().await.unwrap();

        let server = Server::start(opts(dir.path())).await.unwrap();
        // A clean stop flushes the buffer into a part, so the points are in a
        // part or, after a crash, replayed into the buffer.
        let stats = server.engine().stats();
        assert_eq!(
            stats.metrics_buffered as u64 + stats.metric_points,
            3,
            "{encoding:?}: not stored"
        );
        server.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejected_points_come_back_in_partial_success() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let r = export_metrics(
        addr,
        &metrics_request(vec![point(10, 1), point(0, 2), point(30, 3)]),
    )
    .await;
    assert_eq!(r.code, OK, "{}", r.message);
    // The reply is the prost message, byte for byte.
    let want = ExportMetricsServiceResponse {
        partial_success: Some(ExportMetricsPartialSuccess {
            rejected_data_points: 1,
            error_message: "data point 2 of the request: time_unix_nano is zero".into(),
        }),
    };
    assert_eq!(r.body, want.encode_to_vec());
    assert_eq!(server.engine().stats().metrics_buffered, 2);

    // A request of only rejected points is acknowledged and stores nothing.
    let before = server.engine().stats().records_ingested;
    let r = export_metrics(addr, &metrics_request(vec![point(0, 1), point(0, 2)])).await;
    assert_eq!(r.code, OK, "{}", r.message);
    let reply = ExportMetricsServiceResponse::decode(r.body.as_slice()).unwrap();
    assert_eq!(reply.partial_success.unwrap().rejected_data_points, 2);
    assert_eq!(server.engine().stats().records_ingested, before);
    assert_eq!(server.engine().stats().metrics_buffered, 2);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn other_service_paths_are_unimplemented() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let m = framed(false, &metrics_request(vec![point(1, 1)]));
    for path in [
        "/opentelemetry.proto.collector.metrics.v1.MetricsService/Other",
        "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export/",
        "/opentelemetry.proto.collector.profiles.v1development.ProfilesService/Export",
    ] {
        let r = call(addr, path, None, m.clone()).await;
        assert_eq!(r.code, UNIMPLEMENTED, "{path}");
    }
    assert_eq!(server.engine().stats().records_ingested, 0);
    server.shutdown().await.unwrap();
}

/// The charge of a request is more than the decoding half of the pool: it is
/// refused for good, not run alone, and nothing is stored. The largest request
/// the pool takes is served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_over_pool_metrics_request_is_resource_exhausted_and_stores_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    // The decoding half is 4 MiB.
    o.max_inflight_bytes = 8 << 20;
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let pool = 4usize << 20;
    let charge = |req: &[u8]| METRICS_DOOR_FACTOR * req.len() + METRICS_DECODE_FIXED;

    let points = |n: usize| {
        (0..n)
            .map(|i| point(1 + (i % 100) as u64, 1))
            .collect::<Vec<_>>()
    };
    // Every point has the same size, so the request size is linear in `n` (20 bytes each).
    let mut n = (pool - METRICS_DECODE_FIXED) / METRICS_DOOR_FACTOR / 20;
    while charge(&metrics_request(points(n))) > pool {
        n -= 1;
    }
    let fits = metrics_request(points(n));
    let over = metrics_request(points(n + 1000));
    assert!(charge(&fits) <= pool && charge(&over) > pool);

    for (enc, message) in [
        compressed(None, &over),
        compressed(Some("gzip"), &over),
        compressed(Some("zstd"), &over),
    ] {
        let r = call(addr, METRICS, enc, message).await;
        assert_eq!(r.code, RESOURCE_EXHAUSTED, "{enc:?}: {}", r.message);
    }
    let stats = server.engine().stats();
    assert_eq!((stats.records_ingested, stats.metrics_buffered), (0, 0));

    let r = export_metrics(addr, &fits).await;
    assert_eq!(r.code, OK, "{}", r.message);
    assert_eq!(server.engine().stats().metrics_buffered, n);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn traces_logs_and_metrics_share_one_port() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let addr = server.otlp_grpc_addr();
    for (path, req) in [
        (TRACES, traces_request()),
        (LOGS, logs_request()),
        (METRICS, metrics_request(vec![point(7, 7)])),
    ] {
        let r = call(addr, path, None, framed(false, &req)).await;
        assert_eq!(r.code, OK, "{path}: {}", r.message);
    }
    let stats = server.engine().stats();
    assert_eq!(stats.records_ingested, 3);
    assert_eq!((stats.logs_buffered, stats.metrics_buffered), (1, 1));
    server.shutdown().await.unwrap();
}

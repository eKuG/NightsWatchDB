//! The gRPC door's log service: `LogsService/Export` is served by the same
//! code as the trace service, so these tests check the routing, the reply and
//! that the shared limits apply on this path.

use bytes::Bytes;
use common::{Feed, connect, opts};
use http::Request;
use http_body_util::{BodyExt, Full};
use nwdb_core::LogColumns;
use nwdb_engine::{Engine, LogQuery};
use nwdb_server::{MAX_MESSAGE, Server};
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsPartialSuccess, ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, any_value::Value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
use prost::Message;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::mpsc;

mod common;

const LOGS: &str = "/opentelemetry.proto.collector.logs.v1.LogsService/Export";
const TRACES: &str = "/opentelemetry.proto.collector.trace.v1.TraceService/Export";

const OK: u8 = 0;
const INVALID_ARGUMENT: u8 = 3;
const RESOURCE_EXHAUSTED: u8 = 8;
const UNIMPLEMENTED: u8 = 12;
const UNAVAILABLE: u8 = 14;

const NO_TIME: &str = "time_unix_nano and observed_time_unix_nano are both zero";

// ---- client ----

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

async fn export_logs(addr: std::net::SocketAddr, request: &[u8]) -> Reply {
    call(addr, LOGS, None, framed(false, request)).await
}

fn gzip(data: &[u8]) -> Vec<u8> {
    let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    e.write_all(data).unwrap();
    e.finish().unwrap()
}

// ---- payloads ----

fn text(s: &str) -> Option<AnyValue> {
    Some(AnyValue {
        value: Some(Value::StringValue(s.to_owned())),
    })
}

fn record(time: u64, body: &str) -> LogRecord {
    LogRecord {
        time_unix_nano: time,
        severity_number: 9,
        body: text(body),
        ..Default::default()
    }
}

fn logs_request(records: Vec<LogRecord>) -> Vec<u8> {
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records: records,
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

// ---- reading back ----

/// Every buffered log record: `time_ns` and the stored body bytes, oldest
/// first.
fn stored(engine: &Engine) -> Vec<(i64, Vec<u8>)> {
    let page = engine
        .list_logs(&LogQuery {
            from_ns: i64::MIN,
            to_ns: i64::MAX,
            service: None,
            severity_min: None,
            trace_id: None,
            text: None,
            before: None,
            limit: 1000,
            max_bytes: u64::MAX,
        })
        .unwrap();
    let mut out = Vec::new();
    for batch in &page.batches {
        let cols = LogColumns::try_new(batch).unwrap();
        for row in 0..cols.len() {
            let r = cols.record(row);
            out.push((r.time_ns, r.body.unwrap_or_default().to_vec()));
        }
    }
    out.sort();
    out
}

fn body_bytes(s: &str) -> Vec<u8> {
    text(s).unwrap().encode_to_vec()
}

// ---- tests ----

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_logs_export_is_acknowledged_and_its_records_are_listed() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let r = export_logs(
        server.otlp_grpc_addr(),
        &logs_request(vec![record(300, "c"), record(100, "a"), record(200, "b")]),
    )
    .await;
    assert_eq!(r.code, OK, "{}", r.message);
    assert!(r.body.is_empty());
    assert_eq!(
        stored(server.engine()),
        vec![
            (100, body_bytes("a")),
            (200, body_bytes("b")),
            (300, body_bytes("c"))
        ]
    );
    let stats = server.engine().stats();
    assert_eq!((stats.records_ingested, stats.logs_buffered), (1, 3));
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gzip_and_zstd_logs_requests_are_stored() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let a = logs_request(vec![record(1, "gz")]);
    let r = call(addr, LOGS, Some("gzip"), framed(true, &gzip(&a))).await;
    assert_eq!(r.code, OK, "{}", r.message);
    let b = logs_request(vec![record(2, "zstd")]);
    let z = zstd::bulk::compress(&b, 3).unwrap();
    let r = call(addr, LOGS, Some("zstd"), framed(true, &z)).await;
    assert_eq!(r.code, OK, "{}", r.message);
    assert_eq!(
        stored(server.engine()),
        vec![(1, body_bytes("gz")), (2, body_bytes("zstd"))]
    );
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejected_records_are_counted_in_the_reply_and_the_rest_is_stored() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let r = export_logs(
        addr,
        &logs_request(vec![record(10, "a"), record(0, "no time"), record(30, "c")]),
    )
    .await;
    assert_eq!(r.code, OK, "{}", r.message);
    // The reply is the prost message, byte for byte.
    let want = ExportLogsServiceResponse {
        partial_success: Some(ExportLogsPartialSuccess {
            rejected_log_records: 1,
            error_message: format!("record 2 of the request: {NO_TIME}"),
        }),
    };
    assert_eq!(r.body, want.encode_to_vec());
    assert_eq!(
        stored(server.engine()),
        vec![(10, body_bytes("a")), (30, body_bytes("c"))]
    );

    // A request of only rejected records is acknowledged and stores nothing.
    let before = server.engine().stats().records_ingested;
    let r = export_logs(addr, &logs_request(vec![record(0, "x"), record(0, "y")])).await;
    assert_eq!(r.code, OK, "{}", r.message);
    let reply = ExportLogsServiceResponse::decode(r.body.as_slice()).unwrap();
    assert_eq!(reply.partial_success.unwrap().rejected_log_records, 2);
    assert_eq!(server.engine().stats().records_ingested, before);
    assert_eq!(stored(server.engine()).len(), 2);
    server.shutdown().await.unwrap();
}

/// A record whose filing time does not fit a signed 64-bit number would be
/// stored as a negative time, in the far past, and deleted by the next
/// retention pass after it was acknowledged: it is refused in the reply, and
/// the rest of the request is stored. The largest time that fits is accepted,
/// and a time that is not the filing time may be anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_record_filed_past_the_year_2262_is_rejected_in_the_reply() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let max = i64::MAX as u64;
    let observed_only = |observed| LogRecord {
        observed_time_unix_nano: observed,
        ..record(0, "observed")
    };
    let r = export_logs(
        addr,
        &logs_request(vec![
            record(10, "a"),
            record(max + 1, "past"),
            record(max, "largest"),
            observed_only(u64::MAX),
            // The observed time is not the filing time here: stored as sent.
            LogRecord {
                observed_time_unix_nano: u64::MAX,
                ..record(20, "b")
            },
            record(u64::MAX, "past too"),
        ]),
    )
    .await;
    assert_eq!(r.code, OK, "{}", r.message);
    let want = ExportLogsServiceResponse {
        partial_success: Some(ExportLogsPartialSuccess {
            rejected_log_records: 3,
            error_message: "record 2 of the request: its time is past the year 2262".into(),
        }),
    };
    assert_eq!(r.body, want.encode_to_vec());
    assert_eq!(
        stored(server.engine()),
        vec![
            (10, body_bytes("a")),
            (20, body_bytes("b")),
            (i64::MAX, body_bytes("largest"))
        ]
    );
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retried_request_is_stored_again() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let req = logs_request(vec![record(5, "same")]);
    for _ in 0..2 {
        assert_eq!(export_logs(server.otlp_grpc_addr(), &req).await.code, OK);
    }
    assert_eq!(stored(server.engine()).len(), 2);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn other_service_paths_are_unimplemented() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let m = framed(false, &logs_request(vec![record(1, "a")]));
    for path in [
        "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export",
        "/opentelemetry.proto.collector.logs.v1.LogsService/Other",
        "/opentelemetry.proto.collector.logs.v1.LogsService/Export/",
        "/",
        "/nothing/here",
    ] {
        let r = call(addr, path, None, m.clone()).await;
        assert_eq!(r.code, UNIMPLEMENTED, "{path}");
    }
    assert_eq!(server.engine().stats().records_ingested, 0);
    server.shutdown().await.unwrap();
}

/// The two requests share field numbers, so each decoder meets the other
/// signal's message. What happens is pinned here: the call is acknowledged
/// or refused, never stored as a record of the other table.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_for_the_other_service_is_refused_or_stores_nothing_of_the_wrong_kind() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let addr = server.otlp_grpc_addr();

    let r = call(addr, LOGS, None, framed(false, &traces_request())).await;
    eprintln!(
        "traces request to the logs path: code {}, {:?}, reply {:?}",
        r.code, r.message, r.body
    );
    assert_eq!(r.code, INVALID_ARGUMENT, "{}", r.message);
    let r = call(
        addr,
        TRACES,
        None,
        framed(false, &logs_request(vec![record(7, "x")])),
    )
    .await;
    eprintln!(
        "logs request to the traces path: code {}, {:?}, reply {:?}",
        r.code, r.message, r.body
    );
    assert_eq!(r.code, INVALID_ARGUMENT, "{}", r.message);
    let stats = server.engine().stats();
    assert_eq!(stats.records_ingested, 0);
    assert_eq!(stats.logs_buffered, 0);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_logs_message_over_the_limit_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    // Only the header of the message is sent, announcing too many bytes.
    let mut header = vec![0u8];
    header.extend_from_slice(&(MAX_MESSAGE as u32 + 1).to_be_bytes());
    let r = call(server.otlp_grpc_addr(), LOGS, None, header.into()).await;
    assert_eq!(r.code, RESOURCE_EXHAUSTED, "{}", r.message);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_reply_waits_for_the_log_sync() {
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
    let req = logs_request(vec![record(1, "a")]);
    let call = tokio::spawn(async move { export_logs(addr, &req).await });

    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!call.is_finished(), "replied before the sync finished");

    held.store(false, Ordering::SeqCst);
    let r = tokio::time::timeout(Duration::from_secs(10), call)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(r.code, OK, "{}", r.message);
    assert_eq!(stored(server.engine()), vec![(1, body_bytes("a"))]);
    server.shutdown().await.unwrap();
}

/// A call that is reset in the middle of its message gives back the budget
/// it took, so the next call is not refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reset_logs_call_gives_back_its_budget() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.max_inflight_bytes = 1 << 20;
    o.budget_wait = Duration::from_millis(500);
    // Long, so that it is the reset that frees the budget and not a timeout.
    o.stall_timeout = Duration::from_secs(60);
    o.receive_timeout = Duration::from_secs(60);
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let good = logs_request(vec![record(1, "a")]);

    for round in 0..4 {
        // A message that announces the whole bytes-read half of the budget
        // and sends a part of it.
        let mut send = connect::<Feed>(addr).await;
        let (tx, rx) = mpsc::unbounded_channel();
        let mut head = vec![0u8];
        head.extend_from_slice(&((1u32 << 20) / 2).to_be_bytes());
        head.extend_from_slice(&[0; 100]);
        tx.send(head.into()).unwrap();
        send.ready().await.unwrap();
        let fut = send.send_request(
            Request::post(format!("http://localhost{LOGS}"))
                .header("content-type", "application/grpc")
                .body(Feed(rx))
                .unwrap(),
        );
        let stalled = tokio::spawn(fut);
        tokio::time::sleep(Duration::from_millis(200)).await;
        // While it is open the budget is taken.
        let r = export_logs(addr, &good).await;
        assert_eq!(r.code, UNAVAILABLE, "round {round}: {}", r.message);
        // Dropping the response future resets the stream.
        stalled.abort();
        let _ = stalled.await;
        drop(tx);
        drop(send);
        let r = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let r = export_logs(addr, &good).await;
                if r.code != UNAVAILABLE {
                    return r;
                }
            }
        })
        .await
        .expect("the budget was not given back after the reset");
        assert_eq!(r.code, OK, "round {round}: {}", r.message);
    }
    assert_eq!(stored(server.engine()).len(), 4);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn logs_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let r = export_logs(
        server.otlp_grpc_addr(),
        &logs_request(vec![record(20, "b"), record(10, "a")]),
    )
    .await;
    assert_eq!(r.code, OK, "{}", r.message);
    let before = stored(server.engine());
    assert_eq!(before.len(), 2);
    server.shutdown().await.unwrap();

    let server = Server::start(opts(dir.path())).await.unwrap();
    assert_eq!(stored(server.engine()), before);
    server.shutdown().await.unwrap();
}

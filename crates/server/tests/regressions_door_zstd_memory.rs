//! The door charges a compressed request `LOGS_DECODE_FACTOR` times the size
//! its frame states plus `DECODE_FIXED` (64 KiB), and for zstd also
//! `ZSTD_DECODE_FIXED`, and the README says that
//! covers the decoder's peak and the decompressed request. The zstd decoder
//! the door creates for the call (door.rs: `Decoder::with_buffer`,
//! `window_log_max(23)`, then `read_to_end`, whose first read is a 32-byte
//! probe) is allocated by the C library, outside the heap the charge was
//! measured with: its context, and for a frame that states a size larger
//! than the probe, an input buffer of one block (up to 128 KiB, set by the
//! frame's window, which the sender chooses) and an output buffer.
//!
//! This test sends small zstd frames through the door (they are accepted),
//! builds the same decoder with the same settings and the same first read,
//! asks zstd how much it holds, and adds the Rust heap the decoder of the
//! request needs at its peak, counted as `regressions_decode_peak_logs.rs`
//! counts it, plus the decompressed request. The sum must be within the
//! charge.
//!
//! The allocator counts the whole process, so this is the only test of the
//! file.

mod common;

use bytes::Bytes;
use http::Request;
use http_body_util::{BodyExt, Full};
use nwdb_core::BatchLimits;
use nwdb_otlp::LogDecoder;
use nwdb_server::{DECODE_FIXED, LOGS_DECODE_FACTOR, Server, ZSTD_DECODE_FIXED};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, any_value::Value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use prost::Message;
use zstd::zstd_safe::{DCtx, DParameter, InBuffer, OutBuffer};

#[global_allocator]
static ALLOC: Counting = Counting;

const LOGS: &str = "/opentelemetry.proto.collector.logs.v1.LogsService/Export";

fn request(records: usize) -> Vec<u8> {
    let log_records = (0..records)
        .map(|i| LogRecord {
            time_unix_nano: 1_700_000_000_000_000_000 + i as u64,
            severity_number: 9,
            body: Some(AnyValue {
                value: Some(Value::StringValue(format!("record {i}"))),
            }),
            ..Default::default()
        })
        .collect();
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records,
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

/// A frame as a library encoder writes it for a small input.
fn ordinary_frame(data: &[u8]) -> Vec<u8> {
    zstd::bulk::compress(data, 3).unwrap()
}

/// A frame that states its size and asks for the largest window the door
/// accepts (2^23), holding `data` in one raw block.
fn large_window_frame(data: &[u8]) -> Vec<u8> {
    let mut f = vec![0x28, 0xb5, 0x2f, 0xfd];
    // Frame header descriptor: a 4-byte content size, not a single segment,
    // no checksum, no dictionary.
    f.push(0b1000_0000);
    // Window descriptor: exponent 13, mantissa 0: 2^(10 + 13) bytes.
    f.push(13 << 3);
    f.extend_from_slice(&(data.len() as u32).to_le_bytes());
    // One last raw block.
    let header = (data.len() as u32) << 3 | 1;
    f.extend_from_slice(&header.to_le_bytes()[..3]);
    f.extend_from_slice(data);
    f
}

/// The status of one call to the logs service with `frame` as its message.
async fn export_zstd(addr: std::net::SocketAddr, frame: &[u8]) -> String {
    let mut m = vec![1u8];
    m.extend_from_slice(&(frame.len() as u32).to_be_bytes());
    m.extend_from_slice(frame);
    let mut send = common::connect::<Full<Bytes>>(addr).await;
    let req = Request::post(format!("http://localhost{LOGS}"))
        .header("content-type", "application/grpc")
        .header("grpc-encoding", "zstd")
        .body(Full::new(Bytes::from(m)))
        .unwrap();
    send.ready().await.unwrap();
    let resp = send.send_request(req).await.unwrap();
    let (parts, body) = resp.into_parts();
    let trailers = body.collect().await.unwrap().trailers().cloned();
    let status = |h: &http::HeaderMap| h.get("grpc-status").map(|v| v.to_str().unwrap().to_owned());
    status(&parts.headers)
        .or_else(|| trailers.as_ref().and_then(status))
        .unwrap_or_default()
}

/// What zstd holds for the door's decoder of `frame` after the first read.
fn zstd_held(frame: &[u8]) -> usize {
    let mut d = DCtx::create();
    d.set_parameter(DParameter::WindowLogMax(23)).unwrap();
    let mut probe = [0u8; 32];
    let mut out = OutBuffer::around(&mut probe[..]);
    let mut input = InBuffer::around(frame);
    d.decompress_stream(&mut out, &mut input).unwrap();
    d.sizeof()
}

/// The Rust heap the log decoder needs at its peak for `req`.
fn decode_peak(req: &[u8]) -> usize {
    let decoder = LogDecoder::new(BatchLimits::DEFAULT);
    let base = live();
    reset_peak();
    let decoded = decoder.decode_with_stats(req).unwrap();
    let grown = peak() - base;
    drop(decoded);
    grown as usize
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_small_zstd_request_needs_no_more_than_the_door_charges() {
    let mut cases = Vec::new();
    for records in [4usize, 16, 64] {
        let req = request(records);
        for (shape, frame) in [
            ("an ordinary frame", ordinary_frame(&req)),
            ("a frame with an 8 MiB window", large_window_frame(&req)),
        ] {
            assert_eq!(zstd::bulk::decompress(&frame, 1 << 20).unwrap(), req);
            cases.push((records, shape, req.clone(), frame));
        }
    }
    // Every frame is accepted by the door.
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(common::opts(dir.path())).await.unwrap();
    for (records, shape, _, frame) in &cases {
        let status = export_zstd(server.otlp_grpc_addr(), frame).await;
        assert_eq!(
            status, "0",
            "{records} records, {shape}: the door accepts the frame"
        );
    }
    server.shutdown().await.unwrap();
    drop(dir);

    // Measured with the server gone, so that nothing else allocates.
    let mut over = Vec::new();
    for (records, shape, req, frame) in &cases {
        let charge = LOGS_DECODE_FACTOR * req.len() + DECODE_FIXED + ZSTD_DECODE_FIXED;
        let zstd = zstd_held(frame);
        let rust = decode_peak(req) + req.len();
        let used = zstd + rust;
        eprintln!(
            "{records} records, {shape}: request {} bytes, charge {charge}; zstd holds {zstd}, \
             the decoder and the request {rust}: {:.2} of the charge",
            req.len(),
            used as f64 / charge as f64
        );
        if used > charge {
            over.push(format!(
                "{records} records, {shape}: {used} bytes ({zstd} of them in zstd) for a request \
                 of {} bytes charged {charge}",
                req.len()
            ));
        }
    }
    assert!(over.is_empty(), "{}", over.join("\n"));
}

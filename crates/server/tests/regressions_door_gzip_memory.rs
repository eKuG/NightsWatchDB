//! The door charges a compressed request `LOGS_DECODE_FACTOR` times the size
//! its frame states plus `DECODE_FIXED` (64 KiB). The inflate state of a gzip
//! frame is allocated in the Rust heap by flate2's backend, so unlike zstd's
//! it can be counted: this test counts it as the door reads it (a
//! `bufread::GzDecoder` read to the end into a vector), adds the Rust heap the
//! decoder of the request needs at its peak, counted as
//! `regressions_decode_peak_logs.rs` counts it, plus the decompressed request,
//! and checks that the larger of the two is within the charge: the door frees
//! the inflate state before it decodes (`expand_and_decode`), so they are not
//! held together. (Their sum is over the charge for a request of a few records.)
//!
//! The allocator counts the whole process, so this is the only test of the
//! file.

use nwdb_core::BatchLimits;
use nwdb_otlp::LogDecoder;
use nwdb_server::{DECODE_FIXED, LOGS_DECODE_FACTOR};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, any_value::Value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use prost::Message;
use std::io::{Read, Write};

#[global_allocator]
static ALLOC: Counting = Counting;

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

fn gzip(data: &[u8]) -> Vec<u8> {
    let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    e.write_all(data).unwrap();
    e.finish().unwrap()
}

/// The heap the door's gzip read of `frame` grows by at its peak, with the
/// vector it expands into.
fn inflate_peak(frame: &[u8], claim: usize) -> usize {
    let mut input = frame;
    let mut out = Vec::new();
    let base = live();
    reset_peak();
    let mut d = flate2::bufread::GzDecoder::new(&mut input);
    (&mut d)
        .take(claim as u64 + 1)
        .read_to_end(&mut out)
        .unwrap();
    let grown = peak() - base;
    drop(d);
    assert_eq!(out.len(), claim);
    grown as usize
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

#[test]
fn a_small_gzip_request_needs_no_more_than_the_door_charges() {
    let mut over = Vec::new();
    for records in [1usize, 4, 16, 64, 256] {
        let req = request(records);
        let frame = gzip(&req);
        let charge = LOGS_DECODE_FACTOR * req.len() + DECODE_FIXED;
        let inflate = inflate_peak(&frame, req.len());
        let rust = decode_peak(&req) + req.len();
        let used = inflate.max(rust);
        eprintln!(
            "{records} records: request {} bytes, charge {charge}; inflating holds {inflate}, \
             the decoder and the request {rust}: the larger is {:.2} of the charge",
            req.len(),
            used as f64 / charge as f64
        );
        if used > charge {
            over.push(format!(
                "{records} records: {used} bytes ({inflate} of them inflating) for a request of \
                 {} bytes charged {charge}",
                req.len()
            ));
        }
    }
    assert!(over.is_empty(), "{}", over.join("\n"));
}

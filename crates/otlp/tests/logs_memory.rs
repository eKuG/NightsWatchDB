//! The heap a logs request needs to decode, counted with a global allocator
//! (the heap alive at the peak above what was alive before decoding, the
//! batches included), as bytes per byte of request. The worst shape is
//! records with only a time, just past a power of two (the builders' buffers
//! double as they grow). The door's own test, in the server crate, is where
//! the charge it takes for decoding is checked; this one pins what the
//! decoder needs. This is the only test in the file because the allocator
//! counts the whole process.

mod common;

use common::{f64f, kv_bytes, ld, rand_resource};
use nwdb_core::BatchLimits;
use nwdb_otlp::LogDecoder;
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use opentelemetry_proto::tonic::common::v1::{AnyValue, any_value::Value};
use prost::Message;

#[global_allocator]
static ALLOC: Counting = Counting;

const N: usize = 100_000;
const SLACK: usize = 64 * 1024;
/// Heap growth allowed per byte of request, besides `SLACK`. The worst shape
/// measured (1,025 records with only a time) needs 22.1.
const PER_BYTE: usize = 24;

fn timed() -> Vec<u8> {
    f64f(1, 1_700_000_000_000_000_000)
}

fn scope_of(records: Vec<Vec<u8>>) -> Vec<u8> {
    records.into_iter().flat_map(|r| ld(2, &r)).collect()
}

fn resource_logs(resource: Option<Vec<u8>>, scopes: Vec<Vec<u8>>) -> Vec<u8> {
    let mut out = resource.map(|r| ld(1, &r)).unwrap_or_default();
    for s in scopes {
        out.extend(ld(2, &s));
    }
    out
}

fn request(resources: Vec<Vec<u8>>) -> Vec<u8> {
    resources.iter().flat_map(|r| ld(1, r)).collect()
}

fn service(i: usize) -> Vec<u8> {
    ld(
        1,
        &kv_bytes(b"service.name", &ld(1, format!("svc-{i}").as_bytes())),
    )
}

fn scope_named(i: usize) -> Vec<u8> {
    ld(1, format!("scope-{i}").as_bytes())
}

/// A record with the fields real senders set.
fn ordinary(i: usize) -> Vec<u8> {
    let body = AnyValue {
        value: Some(Value::StringValue(format!("request {i} took too long"))),
    }
    .encode_to_vec();
    [
        timed(),
        f64f(11, 1_700_000_000_000_000_001),
        ld(3, b"WARN"),
        ld(5, &body),
        ld(6, &kv_bytes(b"http.route", &ld(1, b"/orders"))),
        ld(9, &[i as u8 | 1; 16]),
        ld(10, &[i as u8 | 1; 8]),
    ]
    .concat()
}

fn shapes(n: usize) -> Vec<(&'static str, Vec<u8>)> {
    let one_scope =
        |records: Vec<Vec<u8>>| request(vec![resource_logs(None, vec![scope_of(records)])]);
    vec![
        (
            "empty records",
            one_scope((0..n).map(|_| timed()).collect()),
        ),
        (
            "records without a time (all rejected)",
            one_scope((0..n).map(|_| Vec::new()).collect()),
        ),
        (
            "one resource per record",
            request(
                (0..n)
                    .map(|i| resource_logs(Some(service(i)), vec![scope_of(vec![timed()])]))
                    .collect(),
            ),
        ),
        (
            "one resource per record, empty resource",
            request(
                (0..n)
                    .map(|_| resource_logs(None, vec![scope_of(vec![timed()])]))
                    .collect(),
            ),
        ),
        (
            "one scope per record",
            request(vec![resource_logs(
                None,
                (0..n)
                    .map(|i| [ld(1, &scope_named(i)), ld(2, &timed())].concat())
                    .collect(),
            )]),
        ),
        (
            "one resource and one scope per record",
            request(
                (0..n)
                    .map(|i| {
                        resource_logs(
                            Some(service(i)),
                            vec![[ld(1, &scope_named(i)), ld(2, &timed())].concat()],
                        )
                    })
                    .collect(),
            ),
        ),
        (
            "ordinary records",
            one_scope((0..n).map(ordinary).collect()),
        ),
        (
            "ordinary records, a random resource each",
            request(
                (0..n / 10)
                    .map(|i| {
                        let res = rand_resource(&mut common::rng(i as u64)).encode_to_vec();
                        resource_logs(
                            Some(res),
                            vec![scope_of((0..10).map(|j| ordinary(i + j)).collect())],
                        )
                    })
                    .collect(),
            ),
        ),
    ]
}

#[test]
fn decoding_logs_stays_within_its_heap_bound() {
    let decoder = LogDecoder::new(BatchLimits::DEFAULT);
    let mut worst = 0f64;
    for n in [1, 10, 63, 65, 1_000, 1_025, 2_049, 4_097, 8_192, 8_193, N] {
        for (what, req) in shapes(n) {
            let base = live();
            reset_peak();
            let batches = decoder.decode(&req).unwrap();
            let used = (peak() - base) as usize;
            drop(batches);
            let per_byte = used as f64 / req.len() as f64;
            if n >= 1_000 {
                worst = worst.max(per_byte);
            }
            eprintln!(
                "{what}, {n} records: {} request bytes, peak heap {used} bytes ({per_byte:.1} per request byte)",
                req.len(),
            );
            assert!(
                used <= PER_BYTE * req.len() + SLACK,
                "{what}, {n} records: decoding needed {used} bytes for a request of {} bytes",
                req.len()
            );
        }
    }
    eprintln!("worst peak heap per request byte (1,000 records and more): {worst:.1}");
}

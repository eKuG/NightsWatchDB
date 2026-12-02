//! The twin of `regressions_decode_peak.rs` for log requests: decoding one
//! never needs more heap than the door charges for it (`LOGS_DECODE_FACTOR`
//! times the size plus `DECODE_FIXED`), with the
//! batch limits the server uses and with the smallest and a very large row
//! limit, which a server can be configured with.
//!
//! It is the only test in this file because the allocator counts the whole
//! process.

use nwdb_core::BatchLimits;
use nwdb_otlp::LogDecoder;
use nwdb_server::{DECODE_FIXED, LOGS_DECODE_FACTOR};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use nwdb_testkit::proto::{ld, varint};

#[global_allocator]
static ALLOC: Counting = Counting;

/// A fixed64 field.
fn f64f(field: u32, v: u64) -> Vec<u8> {
    let mut out = varint(u64::from(field) << 3 | 1);
    out.extend(v.to_le_bytes());
    out
}

/// A record with only its time.
fn timed() -> Vec<u8> {
    f64f(1, 1_700_000_000_000_000_000)
}

/// A record with the fields real senders set; `i` makes it differ.
fn ordinary(i: usize) -> Vec<u8> {
    let body = ld(1, format!("request {i} took too long").as_bytes());
    let attr = [ld(1, b"http.route"), ld(2, &ld(1, b"/orders"))].concat();
    [
        timed(),
        f64f(11, 1_700_000_000_000_000_001),
        ld(3, b"WARN"),
        ld(5, &body),
        ld(6, &attr),
        ld(9, &[i as u8 | 1; 16]),
        ld(10, &[i as u8 | 1; 8]),
    ]
    .concat()
}

/// The `resource` field of a `ResourceLogs`: a `service.name` that differs
/// with `i`.
fn resource(i: usize) -> Vec<u8> {
    let kv = [
        ld(1, b"service.name"),
        ld(2, &ld(1, format!("svc-{i}").as_bytes())),
    ]
    .concat();
    ld(1, &ld(1, &kv))
}

/// The `scope` field of a `ScopeLogs`.
fn scope(i: usize) -> Vec<u8> {
    ld(1, &ld(1, format!("scope-{i}").as_bytes()))
}

/// A `ScopeLogs` field of a `ResourceLogs`, with the given scope bytes.
fn scope_logs(scope: &[u8], records: impl Iterator<Item = Vec<u8>>) -> Vec<u8> {
    let records: Vec<u8> = records.flat_map(|r| ld(2, &r)).collect();
    ld(2, &[scope, &records].concat())
}

/// An `ExportLogsServiceRequest` of the given `ResourceLogs` bodies.
fn request(resources: Vec<Vec<u8>>) -> Vec<u8> {
    resources.iter().flat_map(|r| ld(1, r)).collect()
}

fn shapes(n: usize) -> Vec<(&'static str, Vec<u8>)> {
    vec![
        (
            "only a time",
            request(vec![scope_logs(&[], (0..n).map(|_| timed()))]),
        ),
        (
            "a resource per record",
            request(
                (0..n)
                    .map(|i| [resource(i), scope_logs(&[], [timed()].into_iter())].concat())
                    .collect(),
            ),
        ),
        (
            "a scope per record",
            request(vec![
                (0..n)
                    .flat_map(|i| scope_logs(&scope(i), [timed()].into_iter()))
                    .collect(),
            ]),
        ),
        (
            "a resource and a scope per record",
            request(
                (0..n)
                    .map(|i| [resource(i), scope_logs(&scope(i), [timed()].into_iter())].concat())
                    .collect(),
            ),
        ),
        (
            "ordinary records",
            request(vec![scope_logs(&[], (0..n).map(ordinary))]),
        ),
        (
            "ordinary records, a resource and a scope per ten",
            request(
                (0..n.div_ceil(10))
                    .map(|i| {
                        let records = (i * 10..n.min(i * 10 + 10)).map(ordinary);
                        [resource(i), scope_logs(&scope(i), records)].concat()
                    })
                    .collect(),
            ),
        ),
    ]
}

#[test]
fn decoding_logs_never_needs_more_than_the_door_charges() {
    let limits = [
        ("the server's default limits", BatchLimits::DEFAULT),
        (
            "a very large row limit",
            BatchLimits {
                max_rows: 1 << 30,
                max_bytes: 1 << 30,
            },
        ),
    ];
    // Powers of two and their neighbours (builders double as they grow), and
    // the batch row limit of the default (8,192) and its neighbours.
    let counts = [
        1usize, 2, 3, 100, 1_023, 1_024, 1_025, 2_049, 4_095, 4_096, 4_097, 8_191, 8_192, 8_193,
        20_000,
    ];
    let mut worst = (0.0f64, String::new());
    let mut over = Vec::new();
    for (name, limits) in limits {
        let decoder = LogDecoder::new(limits);
        for n in counts {
            for (shape, req) in shapes(n) {
                let base = live();
                reset_peak();
                let (batches, stats) = decoder.decode_with_stats(&req).unwrap();
                // A compressed request is in the pool too.
                let used = (peak() - base) + req.len() as isize;
                assert_eq!((stats.rows, stats.rejected), (n as u64, 0), "{shape}");
                drop(batches);
                let charge = (LOGS_DECODE_FACTOR * req.len() + DECODE_FIXED) as isize;
                let ratio = used as f64 / charge as f64;
                eprintln!(
                    "{name}, {shape}, {n} records: request {} bytes, peak with the request \
                     {used}, charge {charge} ({ratio:.2} of it)",
                    req.len()
                );
                if used > charge {
                    over.push(format!(
                        "{name}, {shape}, {n} records: decoding needs {used} bytes at its \
                         peak (the request included); the door charges {charge}"
                    ));
                }
                if ratio > worst.0 {
                    worst = (ratio, format!("{name}, {shape}, {n} records"));
                }
            }
        }
    }
    eprintln!("worst: {:.3} of the charge ({})", worst.0, worst.1);
    assert!(over.is_empty(), "{}", over.join("\n"));
}

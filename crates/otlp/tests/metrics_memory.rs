//! The heap a metrics request needs to decode, counted with a global
//! allocator (the heap alive at the peak above what was alive before
//! decoding, the batches included), as bytes per byte of request.
//!
//! The eight shapes are the ones that make the heap largest against the wire:
//! tiny points, a name per point, a scope per point, a resource per point,
//! zero exponential buckets, empty exemplars, unpacked bucket counts and
//! unsorted attributes. Each is measured at counts just below and just past
//! powers of two, where the builders double. This is the only test in the
//! file because the allocator counts the whole process.

mod common;

use common::{f64f, kv_bytes, ld, vf};
use nwdb_core::BatchLimits;
use nwdb_otlp::{METRICS_DECODE_FACTOR, METRICS_DECODE_FIXED as FIXED, MetricDecoder};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};

#[global_allocator]
static ALLOC: Counting = Counting;

const T0: u64 = 1_700_000_000_000_000_000;

/// A point with a time and the no-recorded-value flag: 11 bytes, 13 framed.
fn tiny() -> Vec<u8> {
    [f64f(3, T0), vf(8, 1)].concat()
}

fn gauge(name: &[u8], points: &[Vec<u8>]) -> Vec<u8> {
    let data: Vec<u8> = points.iter().flat_map(|p| ld(1, p)).collect();
    [ld(1, name), ld(5, &data)].concat()
}

fn scope_metrics(scope: Option<Vec<u8>>, metrics: &[Vec<u8>]) -> Vec<u8> {
    let mut out = scope.map(|s| ld(1, &s)).unwrap_or_default();
    for m in metrics {
        out.extend(ld(2, m));
    }
    out
}

fn resource_metrics(resource: Option<Vec<u8>>, scopes: &[Vec<u8>]) -> Vec<u8> {
    let mut out = resource.map(|r| ld(1, &r)).unwrap_or_default();
    for s in scopes {
        out.extend(ld(2, s));
    }
    out
}

fn request(resources: &[Vec<u8>]) -> Vec<u8> {
    resources.iter().flat_map(|r| ld(1, r)).collect()
}

fn one_metric(points: &[Vec<u8>]) -> Vec<u8> {
    request(&[resource_metrics(
        None,
        &[scope_metrics(None, &[gauge(b"m", points)])],
    )])
}

fn service(i: usize) -> Vec<u8> {
    ld(
        1,
        &kv_bytes(b"service.name", &ld(1, format!("svc-{i}").as_bytes())),
    )
}

type Shape = (&'static str, fn(usize) -> Vec<u8>, &'static [usize]);

/// Counts of the shapes that have one small item each: below and past each
/// power of two from 2^10 to 2^20, and 1,000,000.
const COUNTS: &[usize] = &[
    1, 2, 10, 63, 65, 129, 257, 513, 1_000, 1_023, 1_025, 2_047, 2_049, 4_095, 4_097, 8_191, 8_192,
    8_193, 16_383, 16_385, 32_767, 32_769, 65_535, 65_537, 131_071, 131_073, 262_143, 262_145,
    524_287, 524_289, 1_000_000,
];

/// Sizes of the one-point shapes whose point holds a list.
const ELEMENTS: &[usize] = &[
    1, 10, 100, 1_000, 1_023, 1_025, 4_095, 4_097, 8_191, 8_193, 10_000, 16_383, 16_385, 65_535,
    65_537, 262_143, 262_145, 1_000_000,
];

fn shapes() -> Vec<Shape> {
    vec![
        ("tiny points", |n| one_metric(&vec![tiny(); n]), COUNTS),
        (
            "a name per point",
            |n| {
                let ms: Vec<Vec<u8>> = (0..n)
                    .map(|i| gauge(format!("metric.{i}").as_bytes(), &[tiny()]))
                    .collect();
                request(&[resource_metrics(None, &[scope_metrics(None, &ms)])])
            },
            COUNTS,
        ),
        (
            "a scope per point",
            |n| {
                let ss: Vec<Vec<u8>> = (0..n)
                    .map(|i| {
                        scope_metrics(
                            Some(ld(1, format!("scope-{i}").as_bytes())),
                            &[gauge(b"m", &[tiny()])],
                        )
                    })
                    .collect();
                request(&[resource_metrics(None, &ss)])
            },
            COUNTS,
        ),
        (
            "a resource per point",
            |n| {
                let rs: Vec<Vec<u8>> = (0..n)
                    .map(|i| {
                        resource_metrics(
                            Some(service(i)),
                            &[scope_metrics(None, &[gauge(b"m", &[tiny()])])],
                        )
                    })
                    .collect();
                request(&rs)
            },
            COUNTS,
        ),
        (
            "zero exponential buckets, one point",
            |k| {
                let point = [f64f(3, T0), ld(8, &ld(2, &vec![0u8; k]))].concat();
                let data = ld(1, &point);
                request(&[resource_metrics(
                    None,
                    &[scope_metrics(
                        None,
                        &[[ld(1, b"e"), ld(10, &[data, vf(2, 1)].concat())].concat()],
                    )],
                )])
            },
            ELEMENTS,
        ),
        (
            "empty exemplars, one point",
            |k| {
                let point = [f64f(3, T0), f64f(6, 1), ld(5, &[]).repeat(k)].concat();
                one_metric(&[point])
            },
            ELEMENTS,
        ),
        (
            "unpacked bucket counts and bounds, one point",
            |k| {
                let mut point = f64f(3, T0);
                for i in 0..k {
                    point.extend(f64f(7, (i as f64).to_bits()));
                }
                for _ in 0..=k {
                    point.extend(f64f(6, 0));
                }
                request(&[resource_metrics(
                    None,
                    &[scope_metrics(
                        None,
                        &[[ld(1, b"h"), ld(9, &[ld(1, &point), vf(2, 1)].concat())].concat()],
                    )],
                )])
            },
            ELEMENTS,
        ),
        (
            "unsorted attributes, one point",
            |k| {
                let mut point = [f64f(3, T0), f64f(6, 1)].concat();
                for i in (0..k).rev() {
                    point.extend(ld(7, &kv_bytes(format!("k{i}").as_bytes(), &ld(1, b"v"))));
                }
                one_metric(&[point])
            },
            ELEMENTS,
        ),
        (
            "empty attributes, one point",
            |k| {
                let point = [f64f(3, T0), f64f(6, 1), ld(7, &[]).repeat(k)].concat();
                one_metric(&[point])
            },
            ELEMENTS,
        ),
        (
            "zero exponential buckets, 10,000 in each of n points",
            |n| {
                let point = [f64f(3, T0), ld(8, &ld(2, &vec![0u8; 10_000]))].concat();
                let data: Vec<u8> = (0..n).flat_map(|_| ld(1, &point)).collect();
                request(&[resource_metrics(
                    None,
                    &[scope_metrics(
                        None,
                        &[[ld(1, b"e"), ld(10, &[data, vf(2, 1)].concat())].concat()],
                    )],
                )])
            },
            &[1, 2, 3, 5, 10, 100, 300],
        ),
    ]
}

#[test]
fn decoding_metrics_stays_within_its_heap_bound() {
    let decoder = MetricDecoder::new(BatchLimits::DEFAULT);
    let mut worst = (0f64, String::new());
    let mut failures = Vec::new();
    eprintln!(
        "| Shape | n | Request bytes | Peak heap | Peak per byte | Beyond the fixed 96 KiB per byte |"
    );
    for (what, make, sizes) in shapes() {
        for &n in sizes {
            let req = make(n);
            let base = live();
            reset_peak();
            let (batches, stats) = decoder.decode_with_stats(&req).unwrap();
            let used = (peak() - base) as usize;
            let points = stats.rows + stats.rejected;
            drop(batches);
            let per_byte = used as f64 / req.len() as f64;
            let net = used.saturating_sub(FIXED) as f64 / req.len() as f64;
            eprintln!(
                "| {what} | {n} ({points} points) | {} | {used} | {per_byte:.1} | {net:.1} |",
                req.len()
            );
            if net > worst.0 {
                worst = (net, format!("{what}, n = {n}"));
            }
            if used > METRICS_DECODE_FACTOR * req.len() + FIXED {
                failures.push(format!(
                    "{what}, n = {n}: decoding needed {used} bytes for a request of {} bytes",
                    req.len()
                ));
            }
        }
    }
    eprintln!(
        "worst peak beyond the fixed part per request byte: {:.2} ({})",
        worst.0, worst.1
    );
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

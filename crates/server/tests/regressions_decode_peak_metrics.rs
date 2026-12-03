//! The twin of `regressions_decode_peak_logs.rs` for metric requests:
//! decoding one never needs more heap than the door charges for it
//! (`METRICS_DOOR_FACTOR` times the size plus `METRICS_DECODE_FIXED`), with
//! the server's batch limits. The shapes are the ones that cost the most heap
//! against their bytes on the wire: tiny points (a gauge point of 13 bytes,
//! and histogram, exponential histogram and summary points of 11 bytes that
//! hold a time and nothing else), a metric per point, a resource per point,
//! one point with very many exponential buckets, points with many exemplars,
//! and a point with many empty quantiles or zero buckets followed by a small
//! one. The worst of them are also sent gzip and zstd compressed, with the
//! decompressed request held as the door holds it (its capacity, not its
//! length) and the compressed frame, which the door keeps while it decodes.
//!
//! It is the only test in this file because the allocator counts the whole
//! process.

use nwdb_core::BatchLimits;
use nwdb_otlp::{METRICS_DECODE_FIXED, MetricDecoder};
use nwdb_server::METRICS_DOOR_FACTOR;
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use nwdb_testkit::proto::{ld, varint};
use std::io::{Read, Write};

#[global_allocator]
static ALLOC: Counting = Counting;

const T0: u64 = 1_700_000_000_000_000_000;

/// A fixed64 field.
fn f64f(field: u32, v: u64) -> Vec<u8> {
    let mut out = varint(u64::from(field) << 3 | 1);
    out.extend(v.to_le_bytes());
    out
}

/// A varint field.
fn vf(field: u32, v: u64) -> Vec<u8> {
    let mut out = varint(u64::from(field) << 3);
    out.extend(varint(v));
    out
}

/// A point with a time and the no-recorded-value flag: 13 bytes framed.
fn tiny() -> Vec<u8> {
    [f64f(3, T0), vf(8, 1)].concat()
}

/// A gauge metric of the given name and points.
fn gauge(name: &[u8], points: &[Vec<u8>]) -> Vec<u8> {
    let data: Vec<u8> = points.iter().flat_map(|p| ld(1, p)).collect();
    [ld(1, name), ld(5, &data)].concat()
}

/// A request of one resource with one scope and these metrics.
fn plain(metrics: &[Vec<u8>]) -> Vec<u8> {
    let scope: Vec<u8> = metrics.iter().flat_map(|m| ld(2, m)).collect();
    ld(1, &ld(2, &scope))
}

/// A request of `n` resources, each with a `service.name` of its own and one
/// metric with one point.
fn resource_per_point(n: usize) -> Vec<u8> {
    (0..n)
        .flat_map(|i| {
            let kv = [
                ld(1, b"service.name"),
                ld(2, &ld(1, format!("svc-{i}").as_bytes())),
            ]
            .concat();
            let scope = ld(2, &gauge(b"m", &[tiny()]));
            ld(1, &[ld(1, &ld(1, &kv)), ld(2, &scope)].concat())
        })
        .collect()
}

/// One exponential histogram point with `k` zero buckets (one byte each on the
/// wire, eight in a column).
fn buckets(k: usize) -> Vec<u8> {
    let point = [f64f(3, T0), ld(8, &ld(2, &vec![0u8; k]))].concat();
    let data = [ld(1, &point), vf(2, 1)].concat();
    plain(&[[ld(1, b"e"), ld(10, &data)].concat()])
}

/// `n` points with `k` empty exemplars each (two bytes each on the wire).
fn exemplars(n: usize, k: usize) -> Vec<u8> {
    let point = [f64f(3, T0), f64f(6, 1), ld(5, &[]).repeat(k)].concat();
    plain(&[gauge(b"m", &vec![point; n])])
}

/// A metric of `n` points of a kind that holds nothing but a time: 11 bytes
/// framed. `field` is 9 (histogram), 10 (exponential histogram) or 11
/// (summary).
fn bare(name: &[u8], field: u32, n: usize) -> Vec<u8> {
    let data: Vec<u8> = (0..n).flat_map(|_| ld(1, &f64f(3, T0))).collect();
    let data = if field == 11 {
        data
    } else {
        [data, vf(2, 1)].concat()
    };
    [ld(1, name), ld(field, &data)].concat()
}

/// A summary point of `k` empty quantile values, then one of a single one.
fn empty_quantiles_then_one(k: usize) -> Vec<u8> {
    let big = [f64f(3, T0), ld(6, &[]).repeat(k)].concat();
    let small = [f64f(3, T0), ld(6, &[])].concat();
    let data = [ld(1, &big), ld(1, &small)].concat();
    plain(&[[ld(1, b"q"), ld(11, &data)].concat()])
}

/// An exponential histogram point of `k` zero buckets, then one of a single one.
fn zero_buckets_then_one(k: usize) -> Vec<u8> {
    let big = [f64f(3, T0), ld(8, &ld(2, &vec![0u8; k]))].concat();
    let small = [f64f(3, T0), ld(8, &ld(2, &[0]))].concat();
    let data = [ld(1, &big), ld(1, &small), vf(2, 1)].concat();
    plain(&[[ld(1, b"e"), ld(10, &data)].concat()])
}

fn shapes(n: usize) -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("tiny points", plain(&[gauge(b"m", &vec![tiny(); n])])),
        ("tiny histogram points", plain(&[bare(b"h", 9, n)])),
        ("tiny exponential points", plain(&[bare(b"e", 10, n)])),
        ("tiny summary points", plain(&[bare(b"s", 11, n)])),
        (
            "empty quantiles, then one point",
            empty_quantiles_then_one(n),
        ),
        ("zero buckets, then one point", zero_buckets_then_one(n)),
        (
            "a metric per point",
            plain(
                &(0..n)
                    .map(|i| gauge(format!("metric.{i}").as_bytes(), &[tiny()]))
                    .collect::<Vec<_>>(),
            ),
        ),
        ("a resource per point", resource_per_point(n)),
        ("many exponential buckets in one point", buckets(n)),
        ("one point with many exemplars", exemplars(1, n)),
        ("exemplar-heavy points", exemplars(n.div_ceil(100), 100)),
    ]
}

#[test]
fn decoding_never_needs_more_than_the_door_charges() {
    let decoder = MetricDecoder::new(BatchLimits::DEFAULT);
    // Powers of two and their neighbours (builders double as they grow), the
    // batch row limit of the default (8,192) and its neighbours.
    let counts = [
        1usize, 2, 3, 100, 1_023, 1_024, 1_025, 2_049, 4_095, 4_096, 4_097, 8_191, 8_192, 8_193,
        20_000, 100_000,
    ];
    let mut worst: std::collections::BTreeMap<&str, (f64, usize)> = Default::default();
    let mut over = Vec::new();
    for n in counts {
        for (shape, req) in shapes(n) {
            let base = live();
            reset_peak();
            let (batches, stats) = decoder.decode_with_stats(&req).unwrap();
            // A compressed request is in the pool too.
            let used = (peak() - base) + req.len() as isize;
            assert!(stats.rows > 0 && stats.rejected == 0, "{shape}, {n}");
            drop(batches);
            let charge = (METRICS_DOOR_FACTOR * req.len() + METRICS_DECODE_FIXED) as isize;
            let ratio = used as f64 / charge as f64;
            eprintln!(
                "{shape}, {n}: request {} bytes, peak with the request {used}, charge {charge} \
                 ({ratio:.2} of it)",
                req.len()
            );
            if used > charge {
                over.push(format!(
                    "{shape}, {n}: decoding needs {used} bytes at its peak (the request \
                     included); the door charges {charge}"
                ));
            }
            let w = worst.entry(shape).or_default();
            if ratio > w.0 {
                *w = (ratio, n);
            }
        }
    }
    for (shape, (ratio, n)) in worst {
        eprintln!("worst of {shape}: {ratio:.3} of the charge (n = {n})");
    }

    // The worst shapes compressed. The door reads the frame into a vector
    // that grows as it is read (so its capacity can be up to twice the
    // request), frees the inflate state, and decodes with the frame and that
    // vector alive.
    for n in [1_025usize, 4_097, 8_193] {
        for (shape, req) in shapes(n) {
            if !shape.starts_with("tiny ") && !shape.contains(", then one") {
                continue;
            }
            for enc in ["gzip", "zstd"] {
                let frame = if enc == "gzip" {
                    let mut e =
                        flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
                    e.write_all(&req).unwrap();
                    e.finish().unwrap()
                } else {
                    zstd::bulk::compress(&req, 3).unwrap()
                };
                let mut out = Vec::new();
                let mut input = &frame[..];
                if enc == "gzip" {
                    flate2::bufread::GzDecoder::new(&mut input)
                        .take(req.len() as u64 + 1)
                        .read_to_end(&mut out)
                        .unwrap();
                } else {
                    zstd::stream::read::Decoder::with_buffer(&mut input)
                        .unwrap()
                        .single_frame()
                        .take(req.len() as u64 + 1)
                        .read_to_end(&mut out)
                        .unwrap();
                }
                assert_eq!(out, req, "{shape}, {enc}");
                let base = live();
                reset_peak();
                let (batches, stats) = decoder.decode_with_stats(&out).unwrap();
                let used = (peak() - base) + out.capacity() as isize + frame.len() as isize;
                assert!(stats.rows > 0 && stats.rejected == 0, "{shape}, {n}");
                drop(batches);
                let charge = (METRICS_DOOR_FACTOR * req.len() + METRICS_DECODE_FIXED) as isize;
                eprintln!(
                    "{shape}, {n}, {enc}: request {} bytes, frame {}, vector {}, peak with \
                     both {used}, charge {charge} ({:.3} of it)",
                    req.len(),
                    frame.len(),
                    out.capacity(),
                    used as f64 / charge as f64
                );
                if used > charge {
                    over.push(format!(
                        "{shape}, {n}, {enc}: {used} bytes at the peak, charged {charge}"
                    ));
                }
            }
        }
    }
    assert!(over.is_empty(), "{}", over.join("\n"));
}

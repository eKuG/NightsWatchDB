//! The `Metric` leaf of the metrics walk, the series id and the rejections.
//!
//! A `Metric` is read in two passes, as a `ResourceSpans` is: the first finds
//! name, unit, description, metadata and the last data field; the second walks
//! the points of that field. Every point is read whole before it is stored or
//! rejected, so damage in a rejected point still fails the request.

use crate::decode::{ResourceCtx, ScopeCtx, Sink, current_keys, optional_str, push_prefixed};
use crate::wire::{At, Cur, Fault, R, utf8};
use nwdb_core::{MetricBatchBuilder, MetricRecord, OriginKeys};
use twox_hash::{XxHash3_64, XxHash3_128};

/// Heap the decoder needs at its peak per byte of decompressed request, as
/// the test `decoding_metrics_stays_within_its_heap_bound` measures it: the
/// largest ratio over the shapes and point counts it tries (34.4 beyond the
/// fixed part, for 4,097 histogram or summary points of 11 bytes, which hold
/// a time and nothing else), with a margin: the worst measurement is 0.83 of
/// the bound. The bound is this times the request size plus
/// [`METRICS_DECODE_FIXED`].
pub const METRICS_DECODE_FACTOR: usize = 42;

/// The fixed part of the bound: what decoding a request of one point holds
/// at its peak (about 90,000 bytes, the empty builders of 37 columns and the
/// first-use tables), rounded up to 96 KiB. It is more than the 64 KiB the
/// span and log bounds use.
pub const METRICS_DECODE_FIXED: usize = 96 * 1024;

/// Longest metric name or unit stored.
const MAX_NAME_BYTES: usize = 1024;
const MIN_SCALE: i32 = -10;
const MAX_SCALE: i32 = 20;

const GAUGE: u32 = 5;
const SUM: u32 = 7;
const HISTOGRAM: u32 = 9;
const EXPONENTIAL: u32 = 10;
const SUMMARY: u32 = 11;

const FLAG_NO_RECORDED_VALUE: u32 = 1;

/// Reusable buffers, so nothing is allocated per point once they have grown.
#[derive(Default)]
pub(crate) struct MetricScratch {
    attrs: Vec<u8>,
    metadata: Vec<u8>,
    exemplars: Vec<u8>,
    /// Where each attribute lies in the message being hashed.
    ranges: Vec<(u32, u32)>,
    canon: Vec<u8>,
    /// The part of the canonical encoding that is the same for every point of
    /// a metric.
    prefix: Vec<u8>,
    bucket_counts: Vec<u64>,
    bounds: Vec<f64>,
    positive: Vec<u64>,
    negative: Vec<u64>,
    quantiles: Vec<f64>,
    quantile_values: Vec<f64>,
}

/// The scalar fields of a point; its lists are in the scratch.
#[derive(Default)]
struct Point {
    time: u64,
    start: u64,
    flags: u32,
    int: Option<i64>,
    double: Option<f64>,
    count: u64,
    sum: Option<f64>,
    min: Option<f64>,
    max: Option<f64>,
    scale: i32,
    zero_count: u64,
    zero_threshold: f64,
    positive_offset: i32,
    negative_offset: i32,
}

fn sint32(v: u64) -> i32 {
    let v = v as u32;
    ((v >> 1) as i32) ^ -((v & 1) as i32)
}

/// Reads a `Buckets` message; a repeated one replaces the earlier.
fn buckets(body: &[u8], offset: &mut i32, counts: &mut Vec<u64>) -> R<()> {
    *offset = 0;
    counts.clear();
    let mut c = Cur::new(body);
    while let Some((f, w)) = c.next_field()? {
        match f {
            1 => *offset = sint32(c.expect_varint(w).at("offset")?),
            2 => c.repeated_varint(w, counts).at("bucket_counts")?,
            _ => c.skip(w)?,
        }
    }
    Ok(())
}

/// The `quantile` and `value` of a `ValueAtQuantile`.
fn quantile_value(body: &[u8]) -> R<(f64, f64)> {
    let (mut q, mut v) = (0.0, 0.0);
    let mut c = Cur::new(body);
    while let Some((f, w)) = c.next_field()? {
        match f {
            1 => q = f64::from_bits(c.expect_fixed64(w).at("quantile")?),
            2 => v = f64::from_bits(c.expect_fixed64(w).at("value")?),
            _ => c.skip(w)?,
        }
    }
    Ok((q, v))
}

fn read_point(kind: u32, body: &[u8], s: &mut MetricScratch) -> R<Point> {
    s.attrs.clear();
    s.exemplars.clear();
    s.ranges.clear();
    s.bucket_counts.clear();
    s.bounds.clear();
    s.positive.clear();
    s.negative.clear();
    s.quantiles.clear();
    s.quantile_values.clear();
    let mut p = Point::default();
    let mut c = Cur::new(body);
    while let Some((f, w)) = c.next_field()? {
        match (kind, f) {
            (_, 2) => p.start = c.expect_fixed64(w).at("start_time_unix_nano")?,
            (_, 3) => p.time = c.expect_fixed64(w).at("time_unix_nano")?,
            (GAUGE | SUM, 7) | (HISTOGRAM, 9) | (EXPONENTIAL, 1) | (SUMMARY, 7) => {
                let kv = c.expect_len(w).at("attributes")?;
                push_prefixed(&mut s.attrs, kv);
                let end = u32::try_from(body.len() - c.remaining())
                    .map_err(|_| Fault::new("data point over 4 GiB"))
                    .at("attributes")?;
                // The length fits too: it is not more than `end`.
                s.ranges.push((end - kv.len() as u32, end));
            }
            (GAUGE | SUM, 4) => {
                p.double = Some(f64::from_bits(c.expect_fixed64(w).at("as_double")?));
                p.int = None;
            }
            (GAUGE | SUM, 6) => {
                p.int = Some(c.expect_fixed64(w).at("as_int")? as i64);
                p.double = None;
            }
            (GAUGE | SUM, 5) | (HISTOGRAM, 8) | (EXPONENTIAL, 11) => {
                push_prefixed(&mut s.exemplars, c.expect_len(w).at("exemplars")?)
            }
            (GAUGE | SUM | SUMMARY, 8) | (HISTOGRAM | EXPONENTIAL, 10) => {
                p.flags = c.expect_varint(w).at("flags")? as u32
            }
            (HISTOGRAM | EXPONENTIAL | SUMMARY, 4) => p.count = c.expect_fixed64(w).at("count")?,
            (HISTOGRAM | EXPONENTIAL | SUMMARY, 5) => {
                p.sum = Some(f64::from_bits(c.expect_fixed64(w).at("sum")?))
            }
            (HISTOGRAM, 6) => c
                .repeated_fixed64(w, &mut s.bucket_counts)
                .at("bucket_counts")?,
            (HISTOGRAM, 7) => c.repeated_double(w, &mut s.bounds).at("explicit_bounds")?,
            (HISTOGRAM, 11) | (EXPONENTIAL, 12) => {
                p.min = Some(f64::from_bits(c.expect_fixed64(w).at("min")?))
            }
            (HISTOGRAM, 12) | (EXPONENTIAL, 13) => {
                p.max = Some(f64::from_bits(c.expect_fixed64(w).at("max")?))
            }
            (EXPONENTIAL, 6) => p.scale = sint32(c.expect_varint(w).at("scale")?),
            (EXPONENTIAL, 7) => p.zero_count = c.expect_fixed64(w).at("zero_count")?,
            (EXPONENTIAL, 14) => {
                p.zero_threshold = f64::from_bits(c.expect_fixed64(w).at("zero_threshold")?)
            }
            (EXPONENTIAL, 8) => buckets(
                c.expect_len(w).at("positive")?,
                &mut p.positive_offset,
                &mut s.positive,
            )
            .at("positive")?,
            (EXPONENTIAL, 9) => buckets(
                c.expect_len(w).at("negative")?,
                &mut p.negative_offset,
                &mut s.negative,
            )
            .at("negative")?,
            (SUMMARY, 6) => {
                let (q, v) =
                    quantile_value(c.expect_len(w).at("quantile_values")?).at("quantile_values")?;
                s.quantiles.push(q);
                s.quantile_values.push(v);
            }
            _ => c.skip(w)?,
        }
    }
    if kind == SUMMARY {
        p.sum = Some(p.sum.unwrap_or(0.0));
    }
    Ok(p)
}

/// How many points a data message holds; a damaged one counts what it has.
fn count_points(data: &[u8]) -> u64 {
    let mut c = Cur::new(data);
    let mut n = 0;
    while let Ok(Some((f, w))) = c.next_field() {
        if f == 1 {
            n += 1;
        }
        if c.skip(w).is_err() {
            break;
        }
    }
    n
}

/// The temporality and monotonic flag of the data message.
fn data_header(kind: u32, data: &[u8]) -> R<(u64, bool)> {
    let (mut temporality, mut monotonic) = (0, false);
    if matches!(kind, SUM | HISTOGRAM | EXPONENTIAL) {
        let mut c = Cur::new(data);
        while let Some((f, w)) = c.next_field()? {
            match f {
                2 => temporality = c.expect_varint(w).at("aggregation_temporality")?,
                3 if kind == SUM => monotonic = c.expect_varint(w).at("is_monotonic")? != 0,
                _ => c.skip(w)?,
            }
        }
    }
    Ok((temporality, monotonic))
}

const EMPTY_NAME: &str = "the metric name is empty";
const NAME_TOO_LONG: &str = "the metric name is over 1,024 bytes";
const UNIT_TOO_LONG: &str = "the metric unit is over 1,024 bytes";
const UNSPECIFIED: &str = "aggregation_temporality is unspecified";
const BAD_TEMPORALITY: &str = "aggregation_temporality is neither delta nor cumulative";
const NO_TIME: &str = "time_unix_nano is zero";
const TIME_TOO_LATE: &str = "its time is past the year 2262";
const START_TOO_LATE: &str = "its start_time_unix_nano is past the year 2262";
const NO_VALUE: &str = "the point has no value and not the no-recorded-value flag";
const COUNTS: &str = "bucket_counts is not one longer than explicit_bounds";
const NOT_FINITE: &str = "explicit_bounds holds a value that is not finite";
const NOT_INCREASING: &str = "explicit_bounds are not strictly increasing";
const BAD_SCALE: &str = "the scale is outside -10 to 20";
const BAD_THRESHOLD: &str = "zero_threshold is negative or not finite";
const REPLACED: &str = "a later data field of the same metric replaced the field holding it";
const OFFSET_OVERFLOW: &str = "a bucket offset plus its length does not fit in 32 bits";

fn point_refusal(kind: u32, p: &Point, s: &MetricScratch) -> Option<&'static str> {
    if p.time == 0 {
        return Some(NO_TIME);
    }
    if p.time > i64::MAX as u64 {
        return Some(TIME_TOO_LATE);
    }
    if p.start > i64::MAX as u64 {
        return Some(START_TOO_LATE);
    }
    match kind {
        GAUGE | SUM if p.int.is_none() && p.double.is_none() => {
            (p.flags & FLAG_NO_RECORDED_VALUE == 0).then_some(NO_VALUE)
        }
        HISTOGRAM => {
            let (n, m) = (s.bucket_counts.len(), s.bounds.len());
            if n != m + 1 && !(n == 0 && m == 0) {
                Some(COUNTS)
            } else if s.bounds.iter().any(|b| !b.is_finite()) {
                Some(NOT_FINITE)
            } else if s.bounds.windows(2).any(|w| w[0] >= w[1]) {
                Some(NOT_INCREASING)
            } else {
                None
            }
        }
        EXPONENTIAL => {
            let end = |offset: i32, len: usize| i64::from(offset) + len as i64;
            if !(MIN_SCALE..=MAX_SCALE).contains(&p.scale) {
                Some(BAD_SCALE)
            } else if end(p.positive_offset, s.positive.len()) > i64::from(i32::MAX)
                || end(p.negative_offset, s.negative.len()) > i64::from(i32::MAX)
            {
                Some(OFFSET_OVERFLOW)
            } else if !(p.zero_threshold >= 0.0 && p.zero_threshold.is_finite()) {
                Some(BAD_THRESHOLD)
            } else {
                None
            }
        }
        _ => None,
    }
}

fn put_u32(out: &mut Vec<u8>, n: usize) {
    out.extend_from_slice(&(n as u32).to_le_bytes());
}

/// A `u32` length, then the bytes.
fn put_item(out: &mut Vec<u8>, bytes: &[u8]) {
    put_u32(out, bytes.len());
    out.extend_from_slice(bytes);
}

fn at(body: &[u8], r: (u32, u32)) -> &[u8] {
    body.get(r.0 as usize..r.1 as usize).unwrap_or(&[])
}

/// The ranges of the `KeyValue` messages in field `field` of `msg`.
fn collect_attrs(msg: &[u8], field: u32, ranges: &mut Vec<(u32, u32)>) -> R<()> {
    ranges.clear();
    let mut c = Cur::new(msg);
    while let Some((f, w)) = c.next_field()? {
        if f == field {
            let kv = c.expect_len(w).at("attributes")?;
            let end = u32::try_from(msg.len() - c.remaining())
                .map_err(|_| Fault::new("message over 4 GiB"))
                .at("attributes")?;
            ranges.push((end - kv.len() as u32, end));
        } else {
            c.skip(w)?;
        }
    }
    Ok(())
}

/// A `u32` count, then the attributes in byte order, each as an item.
fn put_sorted(out: &mut Vec<u8>, msg: &[u8], ranges: &mut [(u32, u32)]) {
    ranges.sort_unstable_by(|a, b| at(msg, *a).cmp(at(msg, *b)));
    put_u32(out, ranges.len());
    for r in ranges.iter() {
        put_item(out, at(msg, *r));
    }
}

/// The XXH3-128 digest of the resource attributes, and the first four bytes
/// of the series id: the high 32 bits of their XXH3-64.
fn resource_digest_of(r: &mut ResourceCtx<'_>, s: &mut MetricScratch) -> R<(u128, u32)> {
    if let Some(d) = r.digest {
        return Ok(d);
    }
    let msg = r.origin.resource.unwrap_or(&[]);
    collect_attrs(msg, 1, &mut s.ranges)?;
    s.canon.clear();
    put_sorted(&mut s.canon, msg, &mut s.ranges);
    let id_prefix = (XxHash3_64::oneshot(&s.canon) >> 32) as u32;
    Ok(*r.digest.insert((XxHash3_128::oneshot(&s.canon), id_prefix)))
}

fn scope_digest(sc: &mut ScopeCtx<'_>, s: &mut MetricScratch) -> R<u128> {
    if let Some(d) = sc.digest {
        return Ok(d);
    }
    let msg = sc.origin.scope.unwrap_or(&[]);
    collect_attrs(msg, 3, &mut s.ranges)?;
    s.canon.clear();
    put_item(&mut s.canon, sc.origin.scope_name.unwrap_or("").as_bytes());
    put_item(
        &mut s.canon,
        sc.origin.scope_version.unwrap_or("").as_bytes(),
    );
    put_sorted(&mut s.canon, msg, &mut s.ranges);
    Ok(*sc.digest.insert(XxHash3_128::oneshot(&s.canon)))
}

/// The series id of the point in `dp`: the one place the id is built.
/// `s.prefix` holds the resource and scope digests, name, unit, kind,
/// temporality and monotonic flag; `s.ranges` the point's attributes.
/// Bytes 0..4 are `resource_prefix`, big-endian; bytes 4..16 are the high 96
/// bits of the XXH3-128 of the whole canonical identity, big-endian.
fn series_id(s: &mut MetricScratch, dp: &[u8], resource_prefix: u32) -> [u8; 16] {
    s.canon.clear();
    s.canon.extend_from_slice(&s.prefix);
    put_sorted(&mut s.canon, dp, &mut s.ranges);
    let hash = XxHash3_128::oneshot(&s.canon).to_be_bytes();
    let mut id = [0u8; 16];
    id[..4].copy_from_slice(&resource_prefix.to_be_bytes());
    id[4..].copy_from_slice(&hash[..12]);
    id
}

/// Reads one `Metric` and stores its points, or counts them as rejected.
pub(crate) fn metric(
    body: &[u8],
    resource: &mut ResourceCtx<'_>,
    scope: &mut ScopeCtx<'_>,
    sink: &mut Sink<MetricBatchBuilder>,
) -> R<()> {
    let Sink {
        builder,
        batches,
        stats,
        scratch,
        max_origin_bytes: _,
    } = sink;
    let s = &mut scratch.metrics;
    s.metadata.clear();

    let (mut name, mut description, mut unit) = ("", None, "");
    let mut data: Option<(u32, &[u8])> = None;
    let mut replaced = 0;
    let mut c = Cur::new(body);
    while let Some((f, w)) = c.next_field()? {
        match f {
            1 => name = utf8(c.expect_len(w).at("name")?).at("name")?,
            2 => {
                description = optional_str(c.expect_len(w).at("description")?).at("description")?
            }
            3 => unit = utf8(c.expect_len(w).at("unit")?).at("unit")?,
            12 => push_prefixed(&mut s.metadata, c.expect_len(w).at("metadata")?),
            // The data fields form a oneof: the last one on the wire wins.
            GAUGE | SUM | HISTOGRAM | EXPONENTIAL | SUMMARY => {
                if let Some((_, old)) = data.replace((f, c.expect_len(w).at("data")?)) {
                    replaced += count_points(old);
                }
            }
            _ => c.skip(w)?,
        }
    }
    for _ in 0..replaced {
        stats.reject(<MetricBatchBuilder as crate::decode::Table>::NOUN, REPLACED);
    }
    let Some((kind, data)) = data else {
        return Ok(());
    };
    let (temporality, monotonic) = data_header(kind, data).at("data")?;
    let temporality_checked = kind != GAUGE && kind != SUMMARY;

    let metric_refusal = resource.too_big.or(scope.too_big).or(if name.is_empty() {
        Some(EMPTY_NAME)
    } else if name.len() > MAX_NAME_BYTES {
        Some(NAME_TOO_LONG)
    } else if unit.len() > MAX_NAME_BYTES {
        Some(UNIT_TOO_LONG)
    } else if !temporality_checked || temporality == 1 || temporality == 2 {
        None
    } else if temporality == 0 {
        Some(UNSPECIFIED)
    } else {
        Some(BAD_TEMPORALITY)
    });

    let mut resource_prefix = 0;
    if metric_refusal.is_none() {
        let resource_digest;
        (resource_digest, resource_prefix) = resource_digest_of(resource, s)?;
        let scope_digest = scope_digest(scope, s)?;
        let out = &mut s.prefix;
        out.clear();
        put_item(out, &resource_digest.to_be_bytes());
        put_item(out, &scope_digest.to_be_bytes());
        put_item(out, name.as_bytes());
        put_item(out, unit.as_bytes());
        let temporality = if temporality_checked {
            temporality as u8
        } else {
            0
        };
        out.extend_from_slice(&[kind as u8, temporality, u8::from(monotonic)]);
    }

    let mut c = Cur::new(data);
    while let Some((f, w)) = c.next_field()? {
        if f != 1 {
            c.skip(w)?;
            continue;
        }
        let dp = c.expect_len(w).at("data_points")?;
        let p = read_point(kind, dp, s).at("data_points")?;
        if let Some(why) = metric_refusal.or_else(|| point_refusal(kind, &p, s)) {
            stats.reject(<MetricBatchBuilder as crate::decode::Table>::NOUN, why);
            continue;
        }

        let series_id = series_id(s, dp, resource_prefix);

        let keys = OriginKeys::combine(
            &current_keys(builder, &mut resource.keys, &resource.origin),
            &current_keys(builder, &mut scope.keys, &scope.origin),
        );
        let exp = kind == EXPONENTIAL;
        builder.append_record(
            &MetricRecord {
                name,
                unit,
                description,
                metadata: (!s.metadata.is_empty()).then_some(&s.metadata[..]),
                kind: kind as u8,
                temporality: if temporality_checked {
                    temporality as u8
                } else {
                    0
                },
                monotonic,
                attrs: &s.attrs,
                series_id,
                time_ns: p.time as i64,
                start_ns: p.start as i64,
                flags: p.flags,
                int_value: p.int,
                double_value: p.double,
                count: (kind >= HISTOGRAM).then_some(p.count),
                sum: p.sum,
                min: p.min,
                max: p.max,
                bounds: (kind == HISTOGRAM).then_some(&s.bounds[..]),
                bucket_counts: (kind == HISTOGRAM).then_some(&s.bucket_counts[..]),
                scale: exp.then_some(p.scale),
                zero_count: exp.then_some(p.zero_count),
                zero_threshold: exp.then_some(p.zero_threshold),
                positive_offset: exp.then_some(p.positive_offset),
                negative_offset: exp.then_some(p.negative_offset),
                positive_counts: exp.then_some(&s.positive[..]),
                negative_counts: exp.then_some(&s.negative[..]),
                quantiles: (kind == SUMMARY).then_some(&s.quantiles[..]),
                quantile_values: (kind == SUMMARY).then_some(&s.quantile_values[..]),
                exemplars: (!s.exemplars.is_empty()).then_some(&s.exemplars[..]),
            },
            &keys,
        );
        stats.rows += 1;
        if builder.is_full() {
            stats.bytes_copied += builder.value_bytes() as u64;
            batches.push(builder.finish());
        }
    }
    Ok(())
}

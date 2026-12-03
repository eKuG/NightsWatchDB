//! The metrics decoder against the reference protobuf types, packed and
//! unpacked fields, the oneof rule, damaged input, rejections, and the rows it
//! keeps byte for byte.

mod common;
#[path = "common/metrics_wire.rs"]
mod mw;

use common::*;
use mw::*;
use nwdb_core::{BatchLimits, Error, MetricColumns};
use nwdb_otlp::{MetricDecoder, RECORD_TAG_OTLP_METRICS, write_exemplar_members, write_exemplars};
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::InstrumentationScope;
use opentelemetry_proto::tonic::metrics::v1::{
    Exemplar, ExponentialHistogramDataPoint, HistogramDataPoint, Metric, NumberDataPoint,
    ResourceMetrics, ScopeMetrics, SummaryDataPoint, exemplar,
    exponential_histogram_data_point::Buckets, metric::Data, number_data_point,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use rand::Rng;
use rand::rngs::StdRng;

const CASES: u64 = 150;

fn decoder() -> MetricDecoder {
    MetricDecoder::new(BatchLimits::DEFAULT)
}

fn rows(req: &[u8]) -> Vec<Row> {
    rows_of(&decoder().decode(req).unwrap())
}

// ---- random requests ----

fn rand_time(rng: &mut StdRng) -> u64 {
    match rng.random_range(0..40) {
        0 => 0,
        1 => u64::MAX - rng.random_range(0..4),
        _ => T0 + rng.random_range(0..1_000_000_000),
    }
}

fn rand_start(rng: &mut StdRng) -> u64 {
    match rng.random_range(0..30) {
        0 => 1 << 63,
        1..=10 => 0,
        _ => T0 - rng.random_range(0..1_000_000_000),
    }
}

fn rand_f64(rng: &mut StdRng) -> f64 {
    match rng.random_range(0..8) {
        0 => f64::NAN,
        1 => f64::INFINITY,
        2 => -0.0,
        3 => 1e300,
        _ => rng.random_range(-1e6..1e6),
    }
}

fn rand_exemplars(rng: &mut StdRng) -> Vec<Exemplar> {
    (0..rng.random_range(0..3))
        .map(|_| Exemplar {
            filtered_attributes: rand_attrs(rng),
            time_unix_nano: rng.random(),
            span_id: (0..rng.random_range(0..9)).map(|_| rng.random()).collect(),
            trace_id: (0..rng.random_range(0..17)).map(|_| rng.random()).collect(),
            value: match rng.random_range(0..3) {
                0 => None,
                1 => Some(exemplar::Value::AsInt(rng.random())),
                _ => Some(exemplar::Value::AsDouble(rand_f64(rng))),
            },
        })
        .collect()
}

fn rand_number_point(rng: &mut StdRng) -> NumberDataPoint {
    NumberDataPoint {
        attributes: rand_attrs(rng),
        start_time_unix_nano: rand_start(rng),
        time_unix_nano: rand_time(rng),
        exemplars: rand_exemplars(rng),
        flags: if rng.random_bool(0.3) {
            rng.random_range(0..4)
        } else {
            0
        },
        value: match rng.random_range(0..10) {
            0 => None,
            1..=5 => Some(number_data_point::Value::AsInt(rng.random())),
            _ => Some(number_data_point::Value::AsDouble(rand_f64(rng))),
        },
    }
}

fn rand_hist_point(rng: &mut StdRng) -> HistogramDataPoint {
    let mut bounds: Vec<f64> = (0..rng.random_range(0..5))
        .map(|i| f64::from(i) * 10.0 + rng.random_range(0.0..9.0))
        .collect();
    match rng.random_range(0..12) {
        0 if !bounds.is_empty() => bounds[0] = f64::NAN,
        1 if bounds.len() > 1 => bounds[1] = bounds[0],
        2 if !bounds.is_empty() => bounds[0] = f64::INFINITY,
        _ => {}
    }
    let mut n = bounds.len() + 1;
    match rng.random_range(0..10) {
        0 => n += 1,
        1 => n = n.saturating_sub(1),
        2 => {
            bounds.clear();
            n = 0;
        }
        _ => {}
    }
    HistogramDataPoint {
        attributes: rand_attrs(rng),
        start_time_unix_nano: rand_start(rng),
        time_unix_nano: rand_time(rng),
        count: rng.random(),
        sum: rng.random_bool(0.7).then(|| rand_f64(rng)),
        bucket_counts: (0..n).map(|_| rng.random()).collect(),
        explicit_bounds: bounds,
        exemplars: rand_exemplars(rng),
        flags: rng.random_range(0..2),
        min: rng.random_bool(0.5).then(|| rand_f64(rng)),
        max: rng.random_bool(0.5).then(|| rand_f64(rng)),
    }
}

fn rand_buckets(rng: &mut StdRng) -> Option<Buckets> {
    rng.random_bool(0.8).then(|| Buckets {
        offset: match rng.random_range(0..6) {
            0 => i32::MAX - 1,
            1 => i32::MIN,
            _ => rng.random_range(-50..50),
        },
        bucket_counts: (0..rng.random_range(0..5)).map(|_| rng.random()).collect(),
    })
}

fn rand_exp_point(rng: &mut StdRng) -> ExponentialHistogramDataPoint {
    ExponentialHistogramDataPoint {
        attributes: rand_attrs(rng),
        start_time_unix_nano: rand_start(rng),
        time_unix_nano: rand_time(rng),
        count: rng.random(),
        sum: rng.random_bool(0.7).then(|| rand_f64(rng)),
        scale: rng.random_range(-12..23),
        zero_count: rng.random(),
        positive: rand_buckets(rng),
        negative: rand_buckets(rng),
        flags: rng.random_range(0..2),
        exemplars: rand_exemplars(rng),
        min: rng.random_bool(0.5).then(|| rand_f64(rng)),
        max: rng.random_bool(0.5).then(|| rand_f64(rng)),
        zero_threshold: {
            // Mostly a threshold the decoder keeps; sometimes any of them.
            let t = rand_f64(rng);
            if t.is_finite() && rng.random_bool(0.8) {
                t.abs()
            } else {
                t
            }
        },
    }
}

fn rand_summary_point(rng: &mut StdRng) -> SummaryDataPoint {
    summary_point(
        rand_time(rng),
        &(0..rng.random_range(0..4))
            .map(|_| (rand_f64(rng), rand_f64(rng)))
            .collect::<Vec<_>>(),
    )
    .tap(|p| {
        p.attributes = rand_attrs(rng);
        p.start_time_unix_nano = rand_start(rng);
        p.count = rng.random();
        p.flags = rng.random_range(0..2);
    })
}

trait Tap: Sized {
    fn tap(mut self, f: impl FnOnce(&mut Self)) -> Self {
        f(&mut self);
        self
    }
}
impl<T> Tap for T {}

fn rand_name(rng: &mut StdRng) -> String {
    if rng.random_range(0..25) == 0 {
        "n".repeat(1025)
    } else {
        rand_string(rng)
    }
}

fn rand_metric(rng: &mut StdRng) -> Metric {
    let n = rng.random_range(0..4);
    let temporality = [0, 1, 2, 2, 1, 3][rng.random_range(0..6)];
    let data = match rng.random_range(0..7) {
        0 => None,
        1 => Some(Data::Gauge(
            opentelemetry_proto::tonic::metrics::v1::Gauge {
                data_points: (0..n).map(|_| rand_number_point(rng)).collect(),
            },
        )),
        2 => Some(Data::Sum(opentelemetry_proto::tonic::metrics::v1::Sum {
            data_points: (0..n).map(|_| rand_number_point(rng)).collect(),
            aggregation_temporality: temporality,
            is_monotonic: rng.random(),
        })),
        3 | 4 => Some(Data::Histogram(
            opentelemetry_proto::tonic::metrics::v1::Histogram {
                data_points: (0..n).map(|_| rand_hist_point(rng)).collect(),
                aggregation_temporality: temporality,
            },
        )),
        5 => Some(Data::ExponentialHistogram(
            opentelemetry_proto::tonic::metrics::v1::ExponentialHistogram {
                data_points: (0..n).map(|_| rand_exp_point(rng)).collect(),
                aggregation_temporality: temporality,
            },
        )),
        _ => Some(Data::Summary(
            opentelemetry_proto::tonic::metrics::v1::Summary {
                data_points: (0..n).map(|_| rand_summary_point(rng)).collect(),
            },
        )),
    };
    Metric {
        name: rand_name(rng),
        description: rand_string(rng),
        unit: if rng.random_range(0..30) == 0 {
            "u".repeat(1025)
        } else {
            rand_string(rng)
        },
        metadata: if rng.random_bool(0.2) {
            rand_attrs(rng)
        } else {
            Vec::new()
        },
        data,
    }
}

fn rand_request(rng: &mut StdRng) -> ExportMetricsServiceRequest {
    request(
        (0..rng.random_range(0..4))
            .map(|_| ResourceMetrics {
                resource: match rng.random_range(0..5) {
                    0 => None,
                    1 => Some(Resource::default()),
                    _ => Some(rand_resource(rng)),
                },
                scope_metrics: (0..rng.random_range(0..4))
                    .map(|_| ScopeMetrics {
                        scope: match rng.random_range(0..4) {
                            0 => None,
                            1 => Some(InstrumentationScope::default()),
                            _ => Some(InstrumentationScope {
                                name: rand_string(rng),
                                version: rand_string(rng),
                                attributes: rand_attrs(rng),
                                dropped_attributes_count: rng.random_range(0..2),
                            }),
                        },
                        metrics: (0..rng.random_range(0..5))
                            .map(|_| rand_metric(rng))
                            .collect(),
                        schema_url: rand_string(rng),
                    })
                    .collect(),
                schema_url: rand_string(rng),
            })
            .collect(),
    )
}

/// How many points a request sends.
fn points_sent(req: &ExportMetricsServiceRequest) -> u64 {
    let mut n = 0;
    for m in req
        .resource_metrics
        .iter()
        .flat_map(|r| &r.scope_metrics)
        .flat_map(|s| &s.metrics)
    {
        n += match &m.data {
            None => 0,
            Some(Data::Gauge(g)) => g.data_points.len(),
            Some(Data::Sum(s)) => s.data_points.len(),
            Some(Data::Histogram(h)) => h.data_points.len(),
            Some(Data::ExponentialHistogram(e)) => e.data_points.len(),
            Some(Data::Summary(s)) => s.data_points.len(),
        } as u64;
    }
    n
}

// ---- what the decoder must make of a request, from the reference types ----

/// Proto3 leaves out a plain double that is zero, and -0.0 is zero, so a
/// sender using the reference types never sends it.
fn p3(v: f64) -> f64 {
    if v == 0.0 { 0.0 } else { v }
}

fn bits_of(v: &[f64]) -> Vec<u64> {
    v.iter().map(|f| p3(*f).to_bits()).collect()
}

fn exemplars_column(ex: &[Exemplar]) -> Option<Vec<u8>> {
    (!ex.is_empty()).then(|| prefixed(&ex.iter().map(|e| e.encode_to_vec()).collect::<Vec<_>>()))
}

/// The rows a request must give, and the reasons of the points it must refuse.
fn expected(req: &ExportMetricsServiceRequest) -> (Vec<Row>, Vec<&'static str>) {
    let (mut out, mut refused) = (Vec::new(), Vec::new());
    for rm in &req.resource_metrics {
        for sm in &rm.scope_metrics {
            let service = rm.resource.as_ref().and_then(|r| {
                r.attributes
                    .iter()
                    .rev()
                    .find(|kv| kv.key == "service.name")
                    .and_then(|kv| match kv.value.as_ref().and_then(|v| v.value.as_ref()) {
                        Some(opentelemetry_proto::tonic::common::v1::any_value::Value::StringValue(s)) => {
                            Some(s.as_bytes().to_vec())
                        }
                        _ => None,
                    })
            });
            let ne = |s: &str| (!s.is_empty()).then(|| s.as_bytes().to_vec());
            let origin = [
                rm.resource.as_ref().map(|r| r.encode_to_vec()),
                service,
                ne(&rm.schema_url),
                sm.scope.as_ref().map(|s| s.encode_to_vec()),
                sm.scope.as_ref().and_then(|s| ne(&s.name)),
                sm.scope.as_ref().and_then(|s| ne(&s.version)),
                ne(&sm.schema_url),
            ];
            for m in &sm.metrics {
                let Some(data) = &m.data else { continue };
                let (kind, temporality, monotonic, checked) = match data {
                    Data::Gauge(_) => (5u8, 0, false, false),
                    Data::Sum(s) => (7, s.aggregation_temporality, s.is_monotonic, true),
                    Data::Histogram(h) => (9, h.aggregation_temporality, false, true),
                    Data::ExponentialHistogram(e) => (10, e.aggregation_temporality, false, true),
                    Data::Summary(_) => (11, 0, false, false),
                };
                let metric_reason = if m.name.is_empty() {
                    Some("the metric name is empty")
                } else if m.name.len() > 1024 {
                    Some("the metric name is over 1,024 bytes")
                } else if m.unit.len() > 1024 {
                    Some("the metric unit is over 1,024 bytes")
                } else if checked && temporality == 0 {
                    Some("aggregation_temporality is unspecified")
                } else if checked && temporality != 1 && temporality != 2 {
                    Some("aggregation_temporality is neither delta nor cumulative")
                } else {
                    None
                };
                let base = |attrs: &[opentelemetry_proto::tonic::common::v1::KeyValue],
                            time: u64,
                            start: u64,
                            flags: u32| Row {
                    name: m.name.clone(),
                    unit: m.unit.clone(),
                    description: (!m.description.is_empty()).then(|| m.description.clone()),
                    metadata: prefixed_kvs(&m.metadata),
                    kind,
                    temporality: temporality as u8 * u8::from(checked),
                    monotonic,
                    attrs: prefixed_kvs(attrs).unwrap_or_default(),
                    series_id: reference_series_id(&Identity {
                        resource: &rm.resource,
                        scope: &sm.scope,
                        name: &m.name,
                        unit: &m.unit,
                        kind,
                        temporality: temporality as u8 * u8::from(checked),
                        monotonic,
                        attrs,
                    }),
                    time: time as i64,
                    start: start as i64,
                    flags,
                    origin: origin.clone(),
                    ..Row::default()
                };
                let time_reason = |time: u64, start: u64| {
                    if time == 0 {
                        Some("time_unix_nano is zero")
                    } else if time > i64::MAX as u64 {
                        Some("its time is past the year 2262")
                    } else if start > i64::MAX as u64 {
                        Some("its start_time_unix_nano is past the year 2262")
                    } else {
                        None
                    }
                };
                let mut push =
                    |reason: Option<&'static str>, row: Row| match metric_reason.or(reason) {
                        Some(why) => refused.push(why),
                        None => out.push(row),
                    };
                match data {
                    Data::Gauge(g) => {
                        for p in &g.data_points {
                            number(p, &base, &time_reason, &mut push);
                        }
                    }
                    Data::Sum(s) => {
                        for p in &s.data_points {
                            number(p, &base, &time_reason, &mut push);
                        }
                    }
                    Data::Histogram(h) => {
                        for p in &h.data_points {
                            let n = p.bucket_counts.len();
                            let b = &p.explicit_bounds;
                            let reason = time_reason(p.time_unix_nano, p.start_time_unix_nano).or(
                                if n != b.len() + 1 && !(n == 0 && b.is_empty()) {
                                    Some("bucket_counts is not one longer than explicit_bounds")
                                } else if b.iter().any(|x| !x.is_finite()) {
                                    Some("explicit_bounds holds a value that is not finite")
                                } else if b.windows(2).any(|w| w[0] >= w[1]) {
                                    Some("explicit_bounds are not strictly increasing")
                                } else {
                                    None
                                },
                            );
                            push(
                                reason,
                                Row {
                                    count: Some(p.count),
                                    sum: p.sum.map(bits),
                                    min: p.min.map(bits),
                                    max: p.max.map(bits),
                                    bounds: Some(bits_of(b)),
                                    bucket_counts: Some(p.bucket_counts.clone()),
                                    exemplars: exemplars_column(&p.exemplars),
                                    ..base(
                                        &p.attributes,
                                        p.time_unix_nano,
                                        p.start_time_unix_nano,
                                        p.flags,
                                    )
                                },
                            );
                        }
                    }
                    Data::ExponentialHistogram(e) => {
                        for p in &e.data_points {
                            let pos = p.positive.clone().unwrap_or_default();
                            let neg = p.negative.clone().unwrap_or_default();
                            let over = |b: &Buckets| {
                                i64::from(b.offset) + b.bucket_counts.len() as i64
                                    > i64::from(i32::MAX)
                            };
                            let reason = time_reason(p.time_unix_nano, p.start_time_unix_nano).or(
                                if !(-10..=20).contains(&p.scale) {
                                    Some("the scale is outside -10 to 20")
                                } else if over(&pos) || over(&neg) {
                                    Some("a bucket offset plus its length does not fit in 32 bits")
                                } else if !(p.zero_threshold >= 0.0 && p.zero_threshold.is_finite())
                                {
                                    Some("zero_threshold is negative or not finite")
                                } else {
                                    None
                                },
                            );
                            push(
                                reason,
                                Row {
                                    count: Some(p.count),
                                    sum: p.sum.map(bits),
                                    min: p.min.map(bits),
                                    max: p.max.map(bits),
                                    scale: Some(p.scale),
                                    zero_count: Some(p.zero_count),
                                    zero_threshold: Some(p3(p.zero_threshold).to_bits()),
                                    positive_offset: Some(pos.offset),
                                    negative_offset: Some(neg.offset),
                                    positive_counts: Some(pos.bucket_counts.clone()),
                                    negative_counts: Some(neg.bucket_counts.clone()),
                                    exemplars: exemplars_column(&p.exemplars),
                                    ..base(
                                        &p.attributes,
                                        p.time_unix_nano,
                                        p.start_time_unix_nano,
                                        p.flags,
                                    )
                                },
                            );
                        }
                    }
                    Data::Summary(s) => {
                        for p in &s.data_points {
                            let q: Vec<f64> =
                                p.quantile_values.iter().map(|v| v.quantile).collect();
                            let v: Vec<f64> = p.quantile_values.iter().map(|v| v.value).collect();
                            push(
                                time_reason(p.time_unix_nano, p.start_time_unix_nano),
                                Row {
                                    count: Some(p.count),
                                    sum: Some(p3(p.sum).to_bits()),
                                    quantiles: Some(bits_of(&q)),
                                    quantile_values: Some(bits_of(&v)),
                                    ..base(
                                        &p.attributes,
                                        p.time_unix_nano,
                                        p.start_time_unix_nano,
                                        p.flags,
                                    )
                                },
                            );
                        }
                    }
                }
            }
        }
    }
    (out, refused)
}

type BaseRow<'a> =
    dyn Fn(&[opentelemetry_proto::tonic::common::v1::KeyValue], u64, u64, u32) -> Row + 'a;

fn number(
    p: &NumberDataPoint,
    base: &BaseRow<'_>,
    time_reason: &dyn Fn(u64, u64) -> Option<&'static str>,
    push: &mut dyn FnMut(Option<&'static str>, Row),
) {
    let reason = time_reason(p.time_unix_nano, p.start_time_unix_nano).or(
        if p.value.is_none() && p.flags & 1 == 0 {
            Some("the point has no value and not the no-recorded-value flag")
        } else {
            None
        },
    );
    let (int, double) = match p.value {
        Some(number_data_point::Value::AsInt(i)) => (Some(i), None),
        Some(number_data_point::Value::AsDouble(d)) => (None, Some(d.to_bits())),
        None => (None, None),
    };
    push(
        reason,
        Row {
            int,
            double,
            exemplars: exemplars_column(&p.exemplars),
            ..base(
                &p.attributes,
                p.time_unix_nano,
                p.start_time_unix_nano,
                p.flags,
            )
        },
    );
}

#[test]
fn decodes_like_the_reference_types_on_random_requests() {
    let mut seen_kinds = std::collections::HashSet::new();
    for seed in 0..CASES {
        let mut rng = rng(seed);
        let req = rand_request(&mut rng);
        let bytes = req.encode_to_vec();
        let (batches, stats) = decoder().decode_with_stats(&bytes).unwrap();
        let (want, refused) = expected(&req);
        let got = rows_of(&batches);
        seen_kinds.extend(got.iter().map(|r| r.kind));
        assert_eq!(got.len(), want.len(), "seed {seed}");
        for (i, (g, w)) in got.iter().zip(&want).enumerate() {
            assert_eq!(g, w, "seed {seed}, row {i}");
        }
        assert_eq!(
            (stats.rows, stats.rejected),
            (want.len() as u64, refused.len() as u64)
        );
        if let Some(first) = refused.first() {
            let reason = stats.rejected_reason.as_deref().unwrap();
            assert!(
                reason.ends_with(first),
                "seed {seed}: {reason:?} vs {first:?}"
            );
        } else {
            assert!(stats.rejected_reason.is_none());
        }
        assert_eq!(stats.resources, req.resource_metrics.len() as u64);
    }
    assert_eq!(seen_kinds.len(), 5, "every kind of point was generated");
}

// ---- hand-built wire bytes ----

fn zigzag(v: i32) -> u64 {
    u64::from(((v << 1) ^ (v >> 31)) as u32)
}

fn le(vals: &[u64]) -> Vec<u8> {
    vals.iter().flat_map(|v| v.to_le_bytes()).collect()
}

fn varints(vals: &[u64]) -> Vec<u8> {
    vals.iter().flat_map(|v| varint(*v)).collect()
}

/// A request holding one metric given as bytes.
fn raw_request(metric: &[u8]) -> Vec<u8> {
    ld(1, &ld(2, &ld(2, metric)))
}

#[derive(Clone, Copy)]
enum Packing {
    Packed,
    Unpacked,
    Split,
}

/// A repeated field of fixed 64-bit elements.
fn fixed_list(field: u32, vals: &[u64], how: Packing) -> Vec<u8> {
    match how {
        Packing::Packed => ld(field, &le(vals)),
        Packing::Unpacked => vals.iter().flat_map(|v| f64f(field, *v)).collect(),
        Packing::Split => {
            let (a, b) = vals.split_at(vals.len() / 2);
            let (c, d) = b.split_at(b.len() / 2);
            [
                ld(field, &le(a)),
                c.iter().flat_map(|v| f64f(field, *v)).collect(),
                vf(77, 1),
                ld(field, &le(d)),
            ]
            .concat()
        }
    }
}

fn varint_list(field: u32, vals: &[u64], how: Packing) -> Vec<u8> {
    match how {
        Packing::Packed => ld(field, &varints(vals)),
        Packing::Unpacked => vals.iter().flat_map(|v| vf(field, *v)).collect(),
        Packing::Split => {
            let (a, b) = vals.split_at(vals.len() / 2);
            [
                ld(field, &varints(a)),
                b.iter().flat_map(|v| vf(field, *v)).collect(),
            ]
            .concat()
        }
    }
}

fn hist_metric(how: Packing) -> Vec<u8> {
    let bounds: Vec<u64> = [1.0f64, 2.5, 10.0, 99.0]
        .iter()
        .map(|b| b.to_bits())
        .collect();
    let point = [
        f64f(3, T0),
        f64f(4, 21),
        fixed_list(6, &[1, 2, 3, u64::MAX, 7], how),
        fixed_list(7, &bounds, how),
    ]
    .concat();
    [ld(1, b"h"), ld(9, &[ld(1, &point), vf(2, 1)].concat())].concat()
}

fn exp_metric(how: Packing) -> Vec<u8> {
    let counts = [0, 0, 5, 300, 1 << 40, 0, 1];
    let point = [
        f64f(3, T0),
        f64f(4, 5),
        vf(6, zigzag(-3)),
        ld(
            8,
            &[vf(1, zigzag(-7)), varint_list(2, &counts, how)].concat(),
        ),
        ld(
            9,
            &[vf(1, zigzag(2)), varint_list(2, &[4, 4], how)].concat(),
        ),
    ]
    .concat();
    [ld(1, b"e"), ld(10, &[ld(1, &point), vf(2, 2)].concat())].concat()
}

#[test]
fn packed_and_unpacked_repeated_fields_decode_the_same() {
    for make in [hist_metric as fn(Packing) -> Vec<u8>, exp_metric] {
        let packed = rows(&raw_request(&make(Packing::Packed)));
        assert_eq!(packed.len(), 1);
        for how in [Packing::Unpacked, Packing::Split] {
            assert_eq!(rows(&raw_request(&make(how))), packed);
        }
    }
    let h = &rows(&raw_request(&hist_metric(Packing::Unpacked)))[0];
    assert_eq!(h.bucket_counts, Some(vec![1, 2, 3, u64::MAX, 7]));
    assert_eq!(
        h.bounds,
        Some(vec![
            1.0f64.to_bits(),
            2.5f64.to_bits(),
            10.0f64.to_bits(),
            99.0f64.to_bits()
        ])
    );
    let e = &rows(&raw_request(&exp_metric(Packing::Unpacked)))[0];
    assert_eq!(e.positive_counts, Some(vec![0, 0, 5, 300, 1 << 40, 0, 1]));
    assert_eq!(
        (e.positive_offset, e.negative_offset, e.scale),
        (Some(-7), Some(2), Some(-3))
    );
    // The reference types give the same rows as the packed bytes.
    let reference = one(
        None,
        None,
        vec![hist(
            "h",
            DELTA,
            vec![
                hist_point(T0, &[1.0, 2.5, 10.0, 99.0], &[1, 2, 3, u64::MAX, 7]).tap(|p| {
                    p.count = 21;
                    p.sum = None;
                }),
            ],
        )],
    );
    let r = &rows(&reference.encode_to_vec())[0];
    assert_eq!(r.series_id, h.series_id);
    assert_eq!(r.bucket_counts, h.bucket_counts);
}

#[test]
fn a_packed_run_that_is_cut_inside_an_element_is_corrupt() {
    let bad = [f64f(3, T0), ld(6, &[1, 2, 3])].concat();
    let metric = [ld(1, b"h"), ld(9, &ld(1, &bad))].concat();
    assert!(matches!(
        decoder().decode(&raw_request(&metric)),
        Err(Error::Corrupt(_))
    ));
}

fn gauge_point(time: u64, v: u64) -> Vec<u8> {
    [f64f(3, time), f64f(6, v)].concat()
}

#[test]
fn the_last_data_field_of_a_metric_wins() {
    let gauge = ld(5, &ld(1, &gauge_point(T0, 1)));
    let sum = ld(
        7,
        &[ld(1, &gauge_point(T0 + 1, 2)), vf(2, 2), vf(3, 1)].concat(),
    );
    let sum2 = ld(
        7,
        &[
            ld(1, &gauge_point(T0 + 1, 2)),
            ld(1, &gauge_point(T0 + 2, 3)),
            vf(2, 1),
        ]
        .concat(),
    );
    let name = ld(1, b"m");
    let go = |parts: &[&[u8]]| rows(&raw_request(&[&[name.as_slice()], parts].concat().concat()));

    let r = go(&[&gauge, &sum]);
    assert_eq!(r.len(), 1);
    assert_eq!(
        (r[0].kind, r[0].temporality, r[0].monotonic, r[0].int),
        (7, 2, true, Some(2))
    );
    let r = go(&[&sum, &gauge]);
    assert_eq!(r.len(), 1);
    assert_eq!((r[0].kind, r[0].temporality, r[0].int), (5, 0, Some(1)));
    let r = go(&[&gauge, &sum, &gauge]);
    assert_eq!((r.len(), r[0].kind), (1, 5));
    // A name after the data and unknown fields between do not matter.
    let r = go(&[&sum, &unknowns(), &gauge, &ld(1, b"later")]);
    assert_eq!((r.len(), r[0].kind, r[0].name.as_str()), (1, 5, "later"));
    // The same field twice: the last message replaces the first.
    let r = go(&[&sum, &sum2]);
    assert_eq!(r.len(), 2);
    assert_eq!((r[0].kind, r[0].temporality, r[0].monotonic), (7, 1, false));
    // In a point, the last of as_int and as_double wins.
    let both = [f64f(3, T0), f64f(6, 4), f64f(4, 2.5f64.to_bits())].concat();
    let r = go(&[&ld(5, &ld(1, &both))]);
    assert_eq!((r[0].int, r[0].double), (None, Some(2.5f64.to_bits())));
    let both = [f64f(3, T0), f64f(4, 2.5f64.to_bits()), f64f(6, 4)].concat();
    let r = go(&[&ld(5, &ld(1, &both))]);
    assert_eq!((r[0].int, r[0].double), (Some(4), None));
}

/// Points in a data field that a later data field of the metric replaces are
/// counted as rejected, with their own reason, so rows plus rejected is the
/// number of points sent. A repeated `Buckets` message holds no points of
/// its own: it replaces the buckets of one point and changes no count.
#[test]
fn points_of_a_replaced_data_field_are_counted_as_rejected() {
    let gauge3 = ld(
        5,
        &[
            ld(1, &gauge_point(T0, 1)),
            ld(1, &gauge_point(T0 + 1, 2)),
            ld(1, &gauge_point(T0 + 2, 3)),
        ]
        .concat(),
    );
    let sum2 = ld(
        7,
        &[
            ld(1, &gauge_point(T0, 1)),
            ld(1, &gauge_point(T0 + 1, 2)),
            vf(2, 1),
        ]
        .concat(),
    );
    let last = ld(5, &ld(1, &gauge_point(T0 + 9, 9)));
    let name = ld(1, b"m");
    let go = |parts: &[&[u8]]| {
        let metric = [name.as_slice(), &parts.concat()].concat();
        let (b, s) = decoder().decode_with_stats(&raw_request(&metric)).unwrap();
        assert_eq!(rows_of(&b).len() as u64, s.rows);
        (s.rows, s.rejected, s.rejected_reason)
    };
    // Five points are sent, one is stored.
    let (rows, rejected, why) = go(&[&gauge3, &sum2, &last]);
    assert_eq!((rows, rejected), (1, 5));
    assert!(
        why.unwrap().ends_with("replaced the field holding it"),
        "the reason names the replacement"
    );
    // Nothing is replaced when there is one data field.
    assert_eq!(go(&[&gauge3]).0, 3);
    assert_eq!(go(&[&gauge3]).1, 0);
    // The same field twice: the first message's points are the replaced ones.
    let (rows, rejected, _) = go(&[&gauge3, &gauge3]);
    assert_eq!((rows, rejected), (3, 3));

    // Two `Buckets` messages in one point: one point, the last buckets.
    let bucket = |offset: u64, counts: &[u8]| ld(8, &[vf(1, offset), ld(2, counts)].concat());
    let point = [f64f(3, T0), bucket(2, &[1, 2]), bucket(4, &[3])].concat();
    let metric = [ld(1, b"e"), ld(10, &[ld(1, &point), vf(2, 1)].concat())].concat();
    let (b, s) = decoder().decode_with_stats(&raw_request(&metric)).unwrap();
    assert_eq!((s.rows, s.rejected), (1, 0));
    assert_eq!(rows_of(&b)[0].positive_counts, Some(vec![3]));
}

// ---- damaged input ----

fn check_never_panics(input: &[u8]) {
    let plain = decoder().decode(input);
    let with = decoder().decode_with_stats(input);
    match (plain, with) {
        (Ok(a), Ok((b, s))) => {
            assert_eq!(a, b);
            assert_eq!(rows_of(&a).len() as u64, s.rows);
        }
        (Err(Error::Corrupt(a)), Err(Error::Corrupt(b))) => assert_eq!(a, b),
        other => panic!("decode and decode_with_stats disagree: {other:?}"),
    }
}

fn sample_requests() -> Vec<Vec<u8>> {
    let mut out = vec![
        one(
            Some(res(vec![sattr("service.name", "s")])),
            Some(scope("sc", "1", vec![sattr("a", "b")])),
            vec![
                gauge(
                    "g",
                    vec![int_point(T0, 1).tap(|p| p.exemplars = vec![exemplar_of(1, 1.0)])],
                ),
                sum("s", CUMULATIVE, true, vec![double_point(T0, 2.0)]),
                hist("h", DELTA, vec![hist_point(T0, &[1.0, 2.0], &[1, 2, 3])]),
                exp("e", DELTA, vec![exp_point(T0, 2, -1, &[1, 0, 2])]),
                summary("q", vec![summary_point(T0, &[(0.5, 1.0), (1.0, 3.0)])]),
            ],
        )
        .encode_to_vec(),
        raw_request(&hist_metric(Packing::Split)),
        raw_request(&exp_metric(Packing::Unpacked)),
    ];
    let mut seed = 100;
    while out.len() < 8 {
        let req = rand_request(&mut rng(seed)).encode_to_vec();
        seed += 1;
        if (50..1500).contains(&req.len()) {
            out.push(req);
        }
    }
    out
}

#[test]
fn truncation_at_every_length_and_flipped_bits_never_panic() {
    for req in sample_requests() {
        for n in 0..=req.len() {
            check_never_panics(&req[..n]);
        }
        for bit in 0..req.len() * 8 {
            let mut v = req.clone();
            v[bit / 8] ^= 1 << (bit % 8);
            check_never_panics(&v);
        }
    }
    let mut rng = rng(77);
    for _ in 0..3_000 {
        let v: Vec<u8> = (0..rng.random_range(0..100))
            .map(|_| rng.random())
            .collect();
        check_never_panics(&v);
        check_never_panics(&ld(1, &ld(2, &ld(2, &v))));
        check_never_panics(&raw_request(&ld(9, &ld(1, &v))));
        check_never_panics(&raw_request(&ld(10, &ld(1, &v))));
    }
}

// ---- rejections ----

fn stats_of(req: &ExportMetricsServiceRequest) -> (u64, u64, Option<String>) {
    let (b, s) = decoder().decode_with_stats(&req.encode_to_vec()).unwrap();
    assert_eq!(rows_of(&b).len() as u64, s.rows);
    (s.rows, s.rejected, s.rejected_reason)
}

#[test]
fn every_rejection_reason_is_counted_and_named() {
    let good = || gauge("ok", vec![int_point(T0, 1)]);
    let at = |m: Vec<Metric>| one(None, None, m);
    let cases: Vec<(&str, Metric, &str)> = vec![
        (
            "no time",
            gauge("g", vec![int_point(0, 1)]),
            "time_unix_nano is zero",
        ),
        (
            "late time",
            gauge("g", vec![int_point(1 << 63, 1)]),
            "its time is past the year 2262",
        ),
        (
            "late start",
            gauge(
                "g",
                vec![int_point(T0, 1).tap(|p| p.start_time_unix_nano = 1 << 63)],
            ),
            "its start_time_unix_nano is past the year 2262",
        ),
        (
            "no value",
            gauge(
                "g",
                vec![NumberDataPoint {
                    time_unix_nano: T0,
                    ..Default::default()
                }],
            ),
            "the point has no value and not the no-recorded-value flag",
        ),
        (
            "empty name",
            gauge("", vec![int_point(T0, 1)]),
            "the metric name is empty",
        ),
        (
            "long name",
            gauge(&"n".repeat(1025), vec![int_point(T0, 1)]),
            "the metric name is over 1,024 bytes",
        ),
        (
            "long unit",
            gauge("g", vec![int_point(T0, 1)]).tap(|m| m.unit = "u".repeat(1025)),
            "the metric unit is over 1,024 bytes",
        ),
        (
            "sum unspecified",
            sum("s", 0, true, vec![int_point(T0, 1)]),
            "aggregation_temporality is unspecified",
        ),
        (
            "hist unspecified",
            hist("h", 0, vec![hist_point(T0, &[], &[])]),
            "aggregation_temporality is unspecified",
        ),
        (
            "exp unspecified",
            exp("e", 0, vec![exp_point(T0, 0, 0, &[])]),
            "aggregation_temporality is unspecified",
        ),
        (
            "sum temporality 3",
            sum("s", 3, true, vec![int_point(T0, 1)]),
            "neither delta nor cumulative",
        ),
        (
            "counts short",
            hist("h", DELTA, vec![hist_point(T0, &[1.0, 2.0], &[1, 2])]),
            "bucket_counts is not one longer than explicit_bounds",
        ),
        (
            "bounds without counts",
            hist("h", DELTA, vec![hist_point(T0, &[1.0], &[])]),
            "bucket_counts is not one longer than explicit_bounds",
        ),
        (
            "bounds equal",
            hist("h", DELTA, vec![hist_point(T0, &[1.0, 1.0], &[1, 2, 3])]),
            "explicit_bounds are not strictly increasing",
        ),
        (
            "bounds decrease",
            hist("h", DELTA, vec![hist_point(T0, &[2.0, 1.0], &[1, 2, 3])]),
            "explicit_bounds are not strictly increasing",
        ),
        (
            "bound NaN",
            hist("h", DELTA, vec![hist_point(T0, &[f64::NAN], &[1, 2])]),
            "explicit_bounds holds a value that is not finite",
        ),
        (
            "bound +Inf",
            hist(
                "h",
                DELTA,
                vec![hist_point(T0, &[1.0, f64::INFINITY], &[1, 2, 3])],
            ),
            "explicit_bounds holds a value that is not finite",
        ),
        (
            "bound -Inf",
            hist(
                "h",
                DELTA,
                vec![hist_point(T0, &[f64::NEG_INFINITY, 1.0], &[1, 2, 3])],
            ),
            "explicit_bounds holds a value that is not finite",
        ),
        (
            "scale high",
            exp("e", DELTA, vec![exp_point(T0, 21, 0, &[1])]),
            "the scale is outside -10 to 20",
        ),
        (
            "scale low",
            exp("e", DELTA, vec![exp_point(T0, -11, 0, &[1])]),
            "the scale is outside -10 to 20",
        ),
        (
            "positive offset overflow",
            exp("e", DELTA, vec![exp_point(T0, 0, i32::MAX, &[1])]),
            "a bucket offset plus its length does not fit in 32 bits",
        ),
        (
            "negative offset overflow",
            exp(
                "e",
                DELTA,
                vec![exp_point(T0, 0, 0, &[1]).tap(|p| {
                    p.negative = Some(Buckets {
                        offset: i32::MAX - 1,
                        bucket_counts: vec![1, 1],
                    })
                })],
            ),
            "a bucket offset plus its length does not fit in 32 bits",
        ),
    ];
    let mut cases = cases;
    for (what, t) in [
        ("threshold NaN", f64::NAN),
        ("threshold +Inf", f64::INFINITY),
        ("threshold -Inf", f64::NEG_INFINITY),
        ("threshold negative", -1e-9),
    ] {
        cases.push((
            what,
            exp(
                "e",
                DELTA,
                vec![exp_point(T0, 0, 0, &[1]).tap(|p| p.zero_threshold = t)],
            ),
            "zero_threshold is negative or not finite",
        ));
    }
    for (what, bad, reason) in cases {
        let points = points_sent(&at(vec![bad.clone()]));
        let (rows, rejected, why) = stats_of(&at(vec![good(), bad.clone()]));
        assert_eq!((rows, rejected), (1, points), "{what}");
        let why = why.unwrap_or_default();
        assert!(
            why.starts_with("data point 2 of the request: "),
            "{what}: {why}"
        );
        assert!(why.ends_with(reason), "{what}: {why}");
        // The bad point alone is not an error.
        let (rows, rejected, _) = stats_of(&at(vec![bad]));
        assert_eq!((rows, rejected), (0, points), "{what}");
    }

    // Accepted edges.
    let kept = at(vec![
        gauge(
            "g",
            vec![NumberDataPoint {
                time_unix_nano: T0,
                flags: 1,
                ..Default::default()
            }],
        ),
        hist("h", DELTA, vec![hist_point(T0, &[], &[])]),
        hist(
            "h",
            DELTA,
            vec![hist_point(T0, &[f64::MIN, f64::MAX], &[1, 2, 3])],
        ),
        exp(
            "e",
            DELTA,
            vec![
                exp_point(T0, 20, 0, &[1]),
                exp_point(T0 + 1, -10, i32::MAX - 1, &[1]),
            ],
        ),
        gauge(&"n".repeat(1024), vec![int_point(T0, 1)]).tap(|m| m.unit = "u".repeat(1024)),
        sum("s", CUMULATIVE, false, vec![int_point(i64::MAX as u64, 1)]),
    ]);
    assert_eq!(stats_of(&kept).1, 0);
    assert_eq!(stats_of(&kept).0, 7);
    // Zero, minus zero and a huge threshold are kept.
    let kept = at(vec![exp(
        "e",
        DELTA,
        [0.0, -0.0, f64::MAX]
            .map(|t| exp_point(T0, 0, 0, &[1]).tap(|p| p.zero_threshold = t))
            .to_vec(),
    )]);
    assert_eq!(stats_of(&kept).0, 3);
    assert_eq!(stats_of(&kept).1, 0);

    // A resource or scope over the origin limit rejects all its points.
    let big = one(
        Some(res(vec![sattr("k", &"v".repeat(100))])),
        None,
        vec![gauge("g", vec![int_point(T0, 1), int_point(T0 + 1, 2)])],
    );
    let (b, s) = MetricDecoder::new(BatchLimits::DEFAULT)
        .with_max_origin_bytes(50)
        .decode_with_stats(&big.encode_to_vec())
        .unwrap();
    assert!(b.is_empty());
    assert_eq!(s.rejected, 2);
    assert!(
        s.rejected_reason
            .unwrap()
            .ends_with("its resource or resource schema URL is over the size limit")
    );
    let big = one(
        None,
        Some(scope("s", "", vec![sattr("k", &"v".repeat(100))])),
        vec![gauge("g", vec![int_point(T0, 1)])],
    );
    let (_, s) = MetricDecoder::new(BatchLimits::DEFAULT)
        .with_max_origin_bytes(50)
        .decode_with_stats(&big.encode_to_vec())
        .unwrap();
    assert!(
        s.rejected_reason
            .unwrap()
            .ends_with("its scope or scope schema URL is over the size limit")
    );

    // A metric with no data field stores and rejects nothing.
    let empty = at(vec![Metric {
        name: "n".into(),
        ..Default::default()
    }]);
    assert_eq!(stats_of(&empty), (0, 0, None));
}

#[test]
fn the_tag_is_three() {
    assert_eq!(RECORD_TAG_OTLP_METRICS, 3);
}

#[test]
fn decode_equals_decode_with_stats() {
    for seed in 0..CASES {
        let bytes = rand_request(&mut rng(seed)).encode_to_vec();
        let plain = decoder().decode(&bytes).unwrap();
        let (with, _) = decoder().decode_with_stats(&bytes).unwrap();
        assert_eq!(plain, with, "seed {seed}");
        let mut flipped = bytes.clone();
        if !flipped.is_empty() {
            let at = seed as usize * 7 % flipped.len();
            flipped[at] ^= 0x5a;
        }
        check_never_panics(&flipped);
        // Through the trait the engine uses on replay.
        let by_trait = nwdb_core::RecordDecoder::decode(&decoder(), &bytes).unwrap();
        assert_eq!(plain, by_trait);
    }
}

#[test]
fn rows_plus_rejected_equals_points_sent() {
    let small = BatchLimits {
        max_rows: 3,
        max_bytes: 1 << 20,
    };
    for seed in 0..CASES {
        let req = rand_request(&mut rng(seed));
        let bytes = req.encode_to_vec();
        let sent = points_sent(&req);
        for (d, rows_cap) in [
            (decoder(), usize::MAX),
            (MetricDecoder::new(small), 3),
            (decoder().with_max_origin_bytes(40), usize::MAX),
        ] {
            let (batches, s) = d.decode_with_stats(&bytes).unwrap();
            assert_eq!(s.rows + s.rejected, sent, "seed {seed}");
            let in_batches: usize = batches.iter().map(|b| b.num_rows()).sum();
            assert_eq!(in_batches as u64, s.rows);
            assert!(batches.iter().all(|b| b.num_rows() <= rows_cap));
            assert_eq!(s.rejected == 0, s.rejected_reason.is_none());
            for b in &batches {
                MetricColumns::try_new(b).unwrap();
            }
        }
    }
}

// ---- exemplars and quantiles, byte for byte ----

#[test]
fn exemplars_and_summary_quantiles_are_kept_byte_for_byte() {
    let odd_exemplar = [
        f64f(2, 5),
        f64f(3, f64::NAN.to_bits() ^ 1),
        ld(4, &[1; 8]),
        ld(5, &[2; 16]),
        ld(7, &kv_bytes(b"k", &ld(1, b"v"))),
        unknowns(),
    ]
    .concat();
    let hostile: Vec<Vec<u8>> = vec![
        odd_exemplar,
        Vec::new(),
        vec![0xff, 0xff, 0xff],
        ld(7, &[0x0a, 0xff]),
        f64f(6, i64::MIN as u64),
        vf(2, 5),
        [ld(5, &[9; 3]), ld(4, &[0xc3, 0x28])].concat(),
    ];
    let point = |field: u32, time: u64| {
        [
            f64f(3, time),
            f64f(6, 1),
            hostile.iter().flat_map(|e| ld(field, e)).collect(),
        ]
        .concat()
    };
    let metric = [ld(1, b"g"), ld(5, &ld(1, &point(5, T0)))].concat();
    let got = &rows(&raw_request(&metric))[0];
    assert_eq!(
        got.exemplars.as_deref(),
        Some(prefixed(&hostile).as_slice())
    );

    // The same exemplars on a histogram and an exponential histogram point.
    let hp = [f64f(3, T0), hostile.iter().flat_map(|e| ld(8, e)).collect()].concat();
    let ep = [
        f64f(3, T0),
        hostile.iter().flat_map(|e| ld(11, e)).collect(),
    ]
    .concat();
    let metric = [
        ld(1, b"h"),
        ld(9, &[ld(1, &hp), vf(2, 1)].concat()),
        ld(1, b"h"),
    ]
    .concat();
    assert_eq!(
        rows(&raw_request(&metric))[0].exemplars.as_deref(),
        Some(prefixed(&hostile).as_slice())
    );
    let metric = [ld(1, b"e"), ld(10, &[ld(1, &ep), vf(2, 1)].concat())].concat();
    assert_eq!(
        rows(&raw_request(&metric))[0].exemplars.as_deref(),
        Some(prefixed(&hostile).as_slice())
    );

    // The renderer always writes JSON, whatever the bytes.
    let column = got.exemplars.clone().unwrap();
    let mut out = Vec::new();
    write_exemplars(&mut out, &column).unwrap();
    let json: serde_json::Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(json.as_array().unwrap().len(), hostile.len());
    assert_eq!(json[0]["time"], 5);
    assert_eq!(json[0]["trace_id"], "02".repeat(16));
    assert_eq!(json[0]["span_id"], "01".repeat(8));
    assert_eq!(json[0]["attributes"]["k"], "v");
    assert_eq!(json[4]["value"], i64::MIN);
    for cut in 0..column.len() {
        let mut out = Vec::new();
        write_exemplars(&mut out, &column[..cut]).unwrap();
        serde_json::from_slice::<serde_json::Value>(&out).unwrap();
    }
    let mut out = Vec::new();
    write_exemplars(
        &mut out,
        &prefixed(&[
            exemplar_of(3, 2.5).encode_to_vec(),
            exemplar_of(4, f64::NAN).encode_to_vec(),
        ]),
    )
    .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(
        (&json[0]["value"], &json[1]["value"]),
        (&serde_json::json!(2.5), &serde_json::json!("NaN"))
    );

    // Infinities are strings, a missing value is left out, and the members
    // are the same text without the braces.
    for (d, s) in [(f64::INFINITY, "+Inf"), (f64::NEG_INFINITY, "-Inf")] {
        let mut out = Vec::new();
        write_exemplar_members(&mut out, &exemplar_of(3, d).encode_to_vec()).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains(&format!("\"value\":\"{s}\"")), "{text}");
    }
    let mut out = Vec::new();
    write_exemplar_members(&mut out, &[]).unwrap();
    assert_eq!(out, br#""time":0,"attributes":{}"#);
    let mut out = Vec::new();
    write_exemplar_members(&mut out, &[0x11]).unwrap();
    assert!(out.starts_with(br#""$unparsed":""#));

    // Summary quantiles: every bit pattern comes back.
    let pairs = [
        (0.0, f64::NAN),
        (f64::from_bits(1), f64::from_bits(2)),
        (0.5, f64::INFINITY),
        (f64::NEG_INFINITY, f64::from_bits(0x7ff8_0000_0000_0001)),
        (1.0, f64::MAX),
    ];
    let req = one(
        None,
        None,
        vec![summary("q", vec![summary_point(T0, &pairs)])],
    );
    let r = &rows(&req.encode_to_vec())[0];
    assert_eq!(
        r.quantiles,
        Some(pairs.iter().map(|p| p.0.to_bits()).collect())
    );
    assert_eq!(
        r.quantile_values,
        Some(pairs.iter().map(|p| p.1.to_bits()).collect())
    );
    assert_eq!((r.count, r.sum), (Some(3), Some(4.5f64.to_bits())));
    assert_eq!(r.exemplars, None);
    // A summary with no quantiles keeps an empty list; a missing sum is 0.
    let raw = [ld(1, b"q"), ld(11, &ld(1, &f64f(3, T0)))].concat();
    let r = &rows(&raw_request(&raw))[0];
    assert_eq!((r.quantiles.clone(), r.sum), (Some(vec![]), Some(0)));
}

// ---- speed ----

/// Prints how many number points a second one core decodes; no assertion,
/// the figure is only rough.
#[test]
fn decode_speed_of_a_number_heavy_request() {
    let points: Vec<NumberDataPoint> = (0..50_000u64)
        .map(|i| {
            double_point(T0 + i, i as f64 * 0.5).tap(|p| {
                p.start_time_unix_nano = T0 - 1;
                p.attributes = vec![
                    sattr("host", &format!("h{}", i % 50)),
                    sattr("cpu", "3"),
                    sattr("state", "user"),
                ];
            })
        })
        .collect();
    let bytes = one(
        Some(res(vec![
            sattr("service.name", "bench"),
            sattr("host.name", "h"),
        ])),
        Some(scope("s", "1", vec![])),
        vec![sum("system.cpu.time", CUMULATIVE, true, points)],
    )
    .encode_to_vec();
    let d = decoder();
    let start = std::time::Instant::now();
    let mut n = 0;
    while start.elapsed().as_secs_f64() < 3.0 {
        let (_, s) = d.decode_with_stats(&bytes).unwrap();
        n += s.rows;
    }
    let rate = n as f64 / start.elapsed().as_secs_f64();
    eprintln!(
        "decoded {rate:.0} number points a second ({} bytes a point, one core, unoptimised test build)",
        bytes.len() / 50_000
    );
    assert!(rate > 1.0);
}

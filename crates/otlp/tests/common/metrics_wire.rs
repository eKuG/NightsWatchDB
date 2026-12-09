//! Shared by the metrics tests: requests built from the reference types, an
//! owned form of a decoded row, and a second implementation of the series id
//! written from the README, so the decoder is checked against something other
//! than itself.
#![allow(dead_code)]

use super::common::{kv, split_prefixed};
use arrow_array::RecordBatch;
use nwdb_core::{MetricColumns, MetricRecord, Origin};
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{InstrumentationScope, KeyValue, any_value::Value};
use opentelemetry_proto::tonic::metrics::v1::{
    Exemplar, ExponentialHistogram, ExponentialHistogramDataPoint, Gauge, Histogram,
    HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum, Summary,
    SummaryDataPoint, exemplar, exponential_histogram_data_point::Buckets, metric::Data,
    number_data_point, summary_data_point::ValueAtQuantile,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;

pub const DELTA: i32 = 1;
pub const CUMULATIVE: i32 = 2;
pub const T0: u64 = 1_700_000_000_000_000_000;

pub fn bits(v: f64) -> u64 {
    v.to_bits()
}

pub fn request(rms: Vec<ResourceMetrics>) -> ExportMetricsServiceRequest {
    ExportMetricsServiceRequest {
        resource_metrics: rms,
    }
}

pub fn one(
    resource: Option<Resource>,
    scope: Option<InstrumentationScope>,
    metrics: Vec<Metric>,
) -> ExportMetricsServiceRequest {
    request(vec![ResourceMetrics {
        resource,
        scope_metrics: vec![ScopeMetrics {
            scope,
            metrics,
            schema_url: String::new(),
        }],
        schema_url: String::new(),
    }])
}

pub fn metric(name: &str, data: Data) -> Metric {
    Metric {
        name: name.to_string(),
        data: Some(data),
        ..Default::default()
    }
}

pub fn gauge(name: &str, points: Vec<NumberDataPoint>) -> Metric {
    metric(
        name,
        Data::Gauge(Gauge {
            data_points: points,
        }),
    )
}

pub fn sum(name: &str, temporality: i32, monotonic: bool, points: Vec<NumberDataPoint>) -> Metric {
    metric(
        name,
        Data::Sum(Sum {
            data_points: points,
            aggregation_temporality: temporality,
            is_monotonic: monotonic,
        }),
    )
}

pub fn hist(name: &str, temporality: i32, points: Vec<HistogramDataPoint>) -> Metric {
    metric(
        name,
        Data::Histogram(Histogram {
            data_points: points,
            aggregation_temporality: temporality,
        }),
    )
}

pub fn exp(name: &str, temporality: i32, points: Vec<ExponentialHistogramDataPoint>) -> Metric {
    metric(
        name,
        Data::ExponentialHistogram(ExponentialHistogram {
            data_points: points,
            aggregation_temporality: temporality,
        }),
    )
}

pub fn summary(name: &str, points: Vec<SummaryDataPoint>) -> Metric {
    metric(
        name,
        Data::Summary(Summary {
            data_points: points,
        }),
    )
}

pub fn int_point(time: u64, v: i64) -> NumberDataPoint {
    NumberDataPoint {
        time_unix_nano: time,
        value: Some(number_data_point::Value::AsInt(v)),
        ..Default::default()
    }
}

pub fn double_point(time: u64, v: f64) -> NumberDataPoint {
    NumberDataPoint {
        time_unix_nano: time,
        value: Some(number_data_point::Value::AsDouble(v)),
        ..Default::default()
    }
}

pub fn hist_point(time: u64, bounds: &[f64], counts: &[u64]) -> HistogramDataPoint {
    HistogramDataPoint {
        time_unix_nano: time,
        count: counts.iter().fold(0u64, |a, b| a.wrapping_add(*b)),
        sum: Some(1.5),
        bucket_counts: counts.to_vec(),
        explicit_bounds: bounds.to_vec(),
        ..Default::default()
    }
}

pub fn exp_point(
    time: u64,
    scale: i32,
    offset: i32,
    counts: &[u64],
) -> ExponentialHistogramDataPoint {
    ExponentialHistogramDataPoint {
        time_unix_nano: time,
        scale,
        count: counts.iter().fold(0u64, |a, b| a.wrapping_add(*b)),
        positive: Some(Buckets {
            offset,
            bucket_counts: counts.to_vec(),
        }),
        ..Default::default()
    }
}

pub fn summary_point(time: u64, quantiles: &[(f64, f64)]) -> SummaryDataPoint {
    SummaryDataPoint {
        time_unix_nano: time,
        count: 3,
        sum: 4.5,
        quantile_values: quantiles
            .iter()
            .map(|(quantile, value)| ValueAtQuantile {
                quantile: *quantile,
                value: *value,
            })
            .collect(),
        ..Default::default()
    }
}

pub fn exemplar_of(trace: u8, v: f64) -> Exemplar {
    Exemplar {
        filtered_attributes: vec![kv("k", Value::StringValue("v".into()))],
        time_unix_nano: T0 + 5,
        span_id: vec![trace; 8],
        trace_id: vec![trace; 16],
        value: Some(exemplar::Value::AsDouble(v)),
    }
}

pub fn res(attrs: Vec<KeyValue>) -> Resource {
    Resource {
        attributes: attrs,
        ..Default::default()
    }
}

pub fn scope(name: &str, version: &str, attrs: Vec<KeyValue>) -> InstrumentationScope {
    InstrumentationScope {
        name: name.to_string(),
        version: version.to_string(),
        attributes: attrs,
        ..Default::default()
    }
}

pub fn sattr(k: &str, v: &str) -> KeyValue {
    kv(k, Value::StringValue(v.to_string()))
}

// ---- decoded rows ----

/// A decoded row in owned form. Floats are kept as bits so NaN compares.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Row {
    pub name: String,
    pub unit: String,
    pub description: Option<String>,
    pub metadata: Option<Vec<u8>>,
    pub kind: u8,
    pub temporality: u8,
    pub monotonic: bool,
    pub attrs: Vec<u8>,
    pub series_id: [u8; 16],
    pub time: i64,
    pub start: i64,
    pub flags: u32,
    pub int: Option<i64>,
    pub double: Option<u64>,
    pub count: Option<u64>,
    pub sum: Option<u64>,
    pub min: Option<u64>,
    pub max: Option<u64>,
    pub bounds: Option<Vec<u64>>,
    pub bucket_counts: Option<Vec<u64>>,
    pub scale: Option<i32>,
    pub zero_count: Option<u64>,
    pub zero_threshold: Option<u64>,
    pub positive_offset: Option<i32>,
    pub negative_offset: Option<i32>,
    pub positive_counts: Option<Vec<u64>>,
    pub negative_counts: Option<Vec<u64>>,
    pub quantiles: Option<Vec<u64>>,
    pub quantile_values: Option<Vec<u64>>,
    pub exemplars: Option<Vec<u8>>,
    /// resource, service name, resource schema url, scope, scope name, scope
    /// version, scope schema url
    pub origin: [Option<Vec<u8>>; 7],
}

fn fbits(v: Option<&[f64]>) -> Option<Vec<u64>> {
    v.map(|v| v.iter().map(|f| f.to_bits()).collect())
}

pub fn row_of(r: &MetricRecord<'_>, o: &Origin<'_>) -> Row {
    Row {
        name: r.name.to_string(),
        unit: r.unit.to_string(),
        description: r.description.map(str::to_string),
        metadata: r.metadata.map(<[u8]>::to_vec),
        kind: r.kind,
        temporality: r.temporality,
        monotonic: r.monotonic,
        attrs: r.attrs.to_vec(),
        series_id: r.series_id,
        time: r.time_ns,
        start: r.start_ns,
        flags: r.flags,
        int: r.int_value,
        double: r.double_value.map(bits),
        count: r.count,
        sum: r.sum.map(bits),
        min: r.min.map(bits),
        max: r.max.map(bits),
        bounds: fbits(r.bounds),
        bucket_counts: r.bucket_counts.map(<[u64]>::to_vec),
        scale: r.scale,
        zero_count: r.zero_count,
        zero_threshold: r.zero_threshold.map(bits),
        positive_offset: r.positive_offset,
        negative_offset: r.negative_offset,
        positive_counts: r.positive_counts.map(<[u64]>::to_vec),
        negative_counts: r.negative_counts.map(<[u64]>::to_vec),
        quantiles: fbits(r.quantiles),
        quantile_values: fbits(r.quantile_values),
        exemplars: r.exemplars.map(<[u8]>::to_vec),
        origin: [
            o.resource.map(<[u8]>::to_vec),
            o.service_name.map(|s| s.as_bytes().to_vec()),
            o.resource_schema_url.map(|s| s.as_bytes().to_vec()),
            o.scope.map(<[u8]>::to_vec),
            o.scope_name.map(|s| s.as_bytes().to_vec()),
            o.scope_version.map(|s| s.as_bytes().to_vec()),
            o.scope_schema_url.map(|s| s.as_bytes().to_vec()),
        ],
    }
}

pub fn rows_of(batches: &[RecordBatch]) -> Vec<Row> {
    let mut out = Vec::new();
    for b in batches {
        let cols = MetricColumns::try_new(b).expect("metric schema");
        for i in 0..cols.len() {
            out.push(row_of(&cols.record(i), &cols.origin(i)));
        }
    }
    out
}

// ---- the series id, written again from the README ----

fn item(out: &mut Vec<u8>, b: &[u8]) {
    out.extend((b.len() as u32).to_le_bytes());
    out.extend(b);
}

fn sorted(kvs: &[KeyValue]) -> Vec<u8> {
    // An empty key or an unset value takes no part in the identity.
    let mut v: Vec<Vec<u8>> = kvs
        .iter()
        .filter(|k| !k.key.is_empty() && k.value.as_ref().is_some_and(|v| v.value.is_some()))
        .map(|k| k.encode_to_vec())
        .collect();
    v.sort();
    let mut out = (v.len() as u32).to_le_bytes().to_vec();
    for b in &v {
        item(&mut out, b);
    }
    out
}

fn xxh(b: &[u8]) -> u128 {
    twox_hash::XxHash3_128::oneshot(b)
}

pub struct Identity<'a> {
    pub resource: &'a Option<Resource>,
    pub scope: &'a Option<InstrumentationScope>,
    pub name: &'a str,
    pub unit: &'a str,
    pub kind: u8,
    pub temporality: u8,
    pub monotonic: bool,
    pub attrs: &'a [KeyValue],
}

pub fn reference_series_id(i: &Identity<'_>) -> [u8; 16] {
    let resource_attrs = sorted(i.resource.as_ref().map_or(&[], |r| &r.attributes));
    let resource = xxh(&resource_attrs);
    let prefix = (twox_hash::XxHash3_64::oneshot(&resource_attrs) >> 32) as u32;
    let mut sc = Vec::new();
    let s = i.scope.as_ref();
    item(&mut sc, s.map_or("", |s| &s.name).as_bytes());
    item(&mut sc, s.map_or("", |s| &s.version).as_bytes());
    sc.extend(sorted(s.map_or(&[], |s| &s.attributes)));
    let scope = xxh(&sc);
    let mut c = Vec::new();
    item(&mut c, &resource.to_be_bytes());
    item(&mut c, &scope.to_be_bytes());
    item(&mut c, i.name.as_bytes());
    item(&mut c, i.unit.as_bytes());
    c.extend([i.kind, i.temporality, u8::from(i.monotonic)]);
    c.extend(sorted(i.attrs));
    let whole = xxh(&c).to_be_bytes();
    let mut id = [0u8; 16];
    id[..4].copy_from_slice(&prefix.to_be_bytes());
    id[4..].copy_from_slice(&whole[..12]);
    id
}

/// The ids of the rows of a request with one metric of one point, in order.
pub fn ids_of(batches: &[RecordBatch]) -> Vec<[u8; 16]> {
    rows_of(batches).iter().map(|r| r.series_id).collect()
}

pub fn hex(id: &[u8; 16]) -> String {
    id.iter().map(|b| format!("{b:02x}")).collect()
}

pub fn prefixed_kvs(kvs: &[KeyValue]) -> Option<Vec<u8>> {
    if kvs.is_empty() {
        return None;
    }
    let mut out = Vec::new();
    for k in kvs {
        let b = k.encode_to_vec();
        super::common::varint(b.len() as u64)
            .iter()
            .for_each(|x| out.push(*x));
        out.extend(b);
    }
    Some(out)
}

pub fn unprefix(b: &[u8]) -> Vec<&[u8]> {
    split_prefixed(b)
}

//! Streams produced by the reference implementation, decoded and compared byte
//! for byte with what the reference consumer returned.
//!
//! Two differences are expected and handled here, not hidden, and the cases
//! that need each are pinned by name below:
//! - the reference consumer keeps one row for a repeated attribute key and this
//!   decoder keeps them all, so such cases are compared after keeping the last
//!   row of each key and ordering attributes by key;
//! - the reference consumer's order of keys inside nested maps is random and
//!   the expected files have them sorted, so nested maps are sorted before
//!   comparing when the bytes differ.

use std::fs;
use std::path::{Path, PathBuf};

use nwdb_core::BatchLimits;
use nwdb_otap::{Limits, Signal, Stream};
use nwdb_otlp::MetricDecoder;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
use opentelemetry_proto::tonic::metrics::v1::{Exemplar, metric::Data};
use prost::Message;

/// Normalizes OTLP bytes; the flag also dedups and orders attribute lists.
type Normalize = fn(&[u8], bool) -> Vec<u8>;

fn dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

fn sort_value(v: &mut AnyValue) {
    match &mut v.value {
        Some(Value::KvlistValue(l)) => {
            for kv in &mut l.values {
                if let Some(v) = &mut kv.value {
                    sort_value(v);
                }
            }
            l.values.sort_by(|a, b| a.key.cmp(&b.key));
        }
        Some(Value::ArrayValue(a)) => a.values.iter_mut().for_each(sort_value),
        _ => {}
    }
}

fn norm(attrs: &mut Vec<KeyValue>, dedup: bool) {
    if dedup {
        let all = std::mem::take(attrs);
        for (i, kv) in all.iter().enumerate() {
            if !all[i + 1..].iter().any(|o| o.key == kv.key) {
                attrs.push(kv.clone());
            }
        }
    }
    for kv in attrs.iter_mut() {
        if let Some(v) = &mut kv.value {
            sort_value(v);
        }
    }
    if dedup {
        attrs.sort_by(|a, b| a.key.cmp(&b.key));
    }
}

fn norm_traces(b: &[u8], dedup: bool) -> Vec<u8> {
    let mut r = ExportTraceServiceRequest::decode(b).expect("valid OTLP");
    for rs in &mut r.resource_spans {
        if let Some(res) = &mut rs.resource {
            norm(&mut res.attributes, dedup);
        }
        for ss in &mut rs.scope_spans {
            if let Some(s) = &mut ss.scope {
                norm(&mut s.attributes, dedup);
            }
            for sp in &mut ss.spans {
                norm(&mut sp.attributes, dedup);
                sp.events
                    .iter_mut()
                    .for_each(|e| norm(&mut e.attributes, dedup));
                sp.links
                    .iter_mut()
                    .for_each(|e| norm(&mut e.attributes, dedup));
            }
        }
    }
    r.encode_to_vec()
}

fn norm_logs(b: &[u8], dedup: bool) -> Vec<u8> {
    let mut r = ExportLogsServiceRequest::decode(b).expect("valid OTLP");
    for rl in &mut r.resource_logs {
        if let Some(res) = &mut rl.resource {
            norm(&mut res.attributes, dedup);
        }
        for sl in &mut rl.scope_logs {
            if let Some(s) = &mut sl.scope {
                norm(&mut s.attributes, dedup);
            }
            for lr in &mut sl.log_records {
                norm(&mut lr.attributes, dedup);
                if let Some(v) = &mut lr.body {
                    sort_value(v);
                }
            }
        }
    }
    r.encode_to_vec()
}

fn norm_exemplars(ex: &mut [Exemplar], dedup: bool) {
    ex.iter_mut()
        .for_each(|e| norm(&mut e.filtered_attributes, dedup));
}

fn norm_metrics(b: &[u8], dedup: bool) -> Vec<u8> {
    let mut r = ExportMetricsServiceRequest::decode(b).expect("valid OTLP");
    for rm in &mut r.resource_metrics {
        if let Some(res) = &mut rm.resource {
            norm(&mut res.attributes, dedup);
        }
        for sm in &mut rm.scope_metrics {
            if let Some(s) = &mut sm.scope {
                norm(&mut s.attributes, dedup);
            }
            for m in &mut sm.metrics {
                norm(&mut m.metadata, dedup);
                match &mut m.data {
                    Some(Data::Gauge(g)) => g.data_points.iter_mut().for_each(|p| {
                        norm(&mut p.attributes, dedup);
                        norm_exemplars(&mut p.exemplars, dedup);
                    }),
                    Some(Data::Sum(s)) => s.data_points.iter_mut().for_each(|p| {
                        norm(&mut p.attributes, dedup);
                        norm_exemplars(&mut p.exemplars, dedup);
                    }),
                    Some(Data::Histogram(h)) => h.data_points.iter_mut().for_each(|p| {
                        norm(&mut p.attributes, dedup);
                        norm_exemplars(&mut p.exemplars, dedup);
                    }),
                    Some(Data::ExponentialHistogram(h)) => h.data_points.iter_mut().for_each(|p| {
                        norm(&mut p.attributes, dedup);
                        norm_exemplars(&mut p.exemplars, dedup);
                    }),
                    Some(Data::Summary(s)) => s
                        .data_points
                        .iter_mut()
                        .for_each(|p| norm(&mut p.attributes, dedup)),
                    None => {}
                }
            }
        }
    }
    r.encode_to_vec()
}

fn messages(stream: &[u8]) -> Vec<&[u8]> {
    let mut out = Vec::new();
    let mut rest = stream;
    while !rest.is_empty() {
        let n = u32::from_le_bytes(rest[..4].try_into().unwrap()) as usize;
        out.push(&rest[4..4 + n]);
        rest = &rest[4 + n..];
    }
    out
}

/// Cases whose output differs from the reference consumer's bytes only in
/// the order of the keys of nested maps (the reference's order is random).
const MAP_ORDER: &[&str] = &[
    "logs-basic/0",
    "logs-compression-none/0",
    "metrics-compression-none/0",
    "metrics-gauge-sum/0",
    "traces-basic/0",
    "traces-compression-none/0",
    "traces-compression-zstd/0",
];

/// Cases that repeat an attribute key, which the reference consumer folds to
/// the last row and this decoder keeps. They differ in more than that, as map
/// order and attribute order, so they are compared after both are normalized.
const DUPLICATE_KEYS: &[&str] = &[
    "logs-edge-attributes/0",
    "metrics-edge-attributes/0",
    "traces-edge-attributes/0",
];

/// Messages in which the workspace's metric decoder rejects points, from the
/// reference output as much as from this crate's: the metric has no name, a
/// histogram or sum has no aggregation temporality, or a time is 2^63 or more.
/// All are in the inputs.
const REJECTED_BY_THE_STORE: &[&str] = &[
    "metrics-edge-attributes/0",
    "metrics-exemplars-flags-metadata/0",
    "metrics-exp-histogram/0",
    "metrics-histogram/0",
    "min-metrics-time-past-i64/0",
];

#[test]
fn every_case_matches_the_reference_output() {
    let mut cases = 0;
    let (mut map_order, mut duplicate_keys) = (Vec::new(), Vec::new());
    let mut rejected = Vec::new();
    let decoder = MetricDecoder::new(BatchLimits::default());
    let mut names: Vec<_> = fs::read_dir(dir())
        .unwrap()
        .map(|e| e.unwrap())
        .filter(|e| e.path().is_dir())
        .collect();
    names.sort_by_key(|e| e.file_name());
    for e in names {
        let case = e.file_name().to_string_lossy().into_owned();
        let p = e.path();
        let meta = fs::read_to_string(p.join("case.json")).unwrap();
        let (signal, norm): (_, Normalize) = if meta.contains("\"signal\": \"traces\"") {
            (Signal::Traces, norm_traces)
        } else if meta.contains("\"signal\": \"logs\"") {
            (Signal::Logs, norm_logs)
        } else if meta.contains("\"signal\": \"metrics\"") {
            (Signal::Metrics, norm_metrics)
        } else {
            panic!("{case}: unknown signal");
        };
        cases += 1;
        let stream = fs::read(p.join("stream.bin")).unwrap();
        let mut s = Stream::new(signal, Limits::default());
        for (n, m) in messages(&stream).into_iter().enumerate() {
            let expected = fs::read(p.join(format!("expected-{n}.otlp"))).unwrap();
            let measured = s.measure(m).unwrap();
            let batch = s
                .decode(m)
                .unwrap_or_else(|e| panic!("{case} message {n}: {e}"));
            let otlp_len = batch.otlp_len();
            let got: Vec<Vec<u8>> = batch
                .requests(usize::MAX)
                .map(|r| r.and_then(|r| r.build()))
                .collect::<Result<_, _>>()
                .unwrap_or_else(|e| panic!("{case} message {n}: {e}"));
            assert!(got.len() <= 1, "{case} message {n}: one request expected");
            let got = got.into_iter().next().unwrap_or_default();
            assert_eq!(got.len() as u64, otlp_len, "{case} message {n}: otlp_len");
            assert!(
                measured > 0 || expected.is_empty(),
                "{case} message {n}: measure"
            );
            let name = format!("{case}/{n}");
            if got != expected {
                if norm(&got, false) == norm(&expected, false) {
                    map_order.push(name.clone());
                } else {
                    assert_eq!(
                        norm(&got, true),
                        norm(&expected, true),
                        "{case} message {n}: differs beyond the known differences"
                    );
                    duplicate_keys.push(name.clone());
                }
            }
            if signal == Signal::Metrics {
                // The workspace's own decoder stores and rejects the same
                // points from both.
                let a = decoder.decode_with_stats(&got).unwrap().1;
                let b = decoder.decode_with_stats(&expected).unwrap().1;
                assert_eq!((a.rows, a.rejected), (b.rows, b.rejected), "{name}: stats");
                if a.rejected > 0 {
                    rejected.push(name.clone());
                }
            }
        }
    }
    assert_eq!(cases, 40);
    assert_eq!(map_order, MAP_ORDER);
    assert_eq!(duplicate_keys, DUPLICATE_KEYS);
    assert_eq!(rejected, REJECTED_BY_THE_STORE);
}

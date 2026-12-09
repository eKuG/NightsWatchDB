//! Streams produced by the reference implementation, decoded and compared byte
//! for byte with what the reference consumer returned.
//!
//! Two differences are expected and handled here, not hidden:
//! - the reference consumer keeps one row for a repeated attribute key and this
//!   decoder keeps them all, so such cases are compared after keeping the last
//!   row of each key and ordering attributes by key;
//! - the reference consumer's order of keys inside nested maps is random and
//!   the expected files have them sorted, so nested maps are sorted before
//!   comparing when the bytes differ.

use std::fs;
use std::path::{Path, PathBuf};

use nwdb_otap::{Limits, Signal, Stream};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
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

#[test]
fn every_traces_and_logs_case_matches_the_reference_output() {
    let mut cases = 0;
    let mut normalized = Vec::new();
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
        } else {
            continue;
        };
        cases += 1;
        let dup = case.ends_with("edge-attributes");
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
                .collect::<Result<_, _>>()
                .unwrap_or_else(|e| panic!("{case} message {n}: {e}"));
            assert!(got.len() <= 1, "{case} message {n}: one request expected");
            let got = got.into_iter().next().unwrap_or_default();
            assert_eq!(got.len() as u64, otlp_len, "{case} message {n}: otlp_len");
            assert!(
                measured > 0 || expected.is_empty(),
                "{case} message {n}: measure"
            );
            if got != expected {
                assert_eq!(
                    norm(&got, dup),
                    norm(&expected, dup),
                    "{case} message {n}: differs beyond the known differences"
                );
                normalized.push(format!("{case}/{n}"));
            }
        }
    }
    assert!(cases >= 20, "found {cases} cases");
    // Only the cases with nested maps (key order) or repeated keys may differ
    // byte for byte.
    assert_eq!(
        normalized,
        [
            "logs-basic/0",
            "logs-compression-none/0",
            "logs-edge-attributes/0",
            "traces-basic/0",
            "traces-compression-none/0",
            "traces-compression-zstd/0",
            "traces-edge-attributes/0",
        ]
    );
}

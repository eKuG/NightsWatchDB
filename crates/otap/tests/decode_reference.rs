//! Agreement with the reference implementation on streams the fixtures do not
//! have, and the promises of `requests` on every stream at hand.
//!
//! `tests/corpus/` (not committed) holds streams written by the generator's
//! random mode (`go run . -random ../corpus <n> <first seed>` in `tests/gen`),
//! in the layout of the fixtures, plus `refused-<n>.txt` where the reference
//! consumer refused a message. The comparison allows exactly the differences
//! the crate states: nested map entries keep their wire order (the expected
//! files have them sorted). The generator cannot write a repeated attribute
//! key, so that difference does not arise.

use std::fs;
use std::path::{Path, PathBuf};

use nwdb_otap::{Batch, Error, Plan, Signal, Stream};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
use opentelemetry_proto::tonic::metrics::v1::{Metric, metric::Data};
use prost::Message;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests")
}

/// The requests of `target`, built.
fn built(b: Batch, target: usize) -> impl Iterator<Item = Result<Vec<u8>, Error>> {
    b.requests(target).map(|r| r.and_then(|r| r.build()))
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

/// The stream directories under `tests/<dir>`, sorted, with their signal.
fn cases(dir: &str) -> Vec<(String, PathBuf, Signal)> {
    let Ok(rd) = fs::read_dir(root().join(dir)) else {
        return Vec::new();
    };
    let mut out: Vec<_> = rd
        .map(|e| e.unwrap().path())
        .filter(|p| p.is_dir())
        .map(|p| {
            let meta = fs::read_to_string(p.join("case.json")).unwrap();
            let signal = if meta.contains("\"signal\": \"traces\"") {
                Signal::Traces
            } else if meta.contains("\"signal\": \"logs\"") {
                Signal::Logs
            } else {
                Signal::Metrics
            };
            let name = p.file_name().unwrap().to_string_lossy().into_owned();
            (name, p, signal)
        })
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

// ---- the one allowed difference: order of nested map entries ----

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

fn norm_attrs(attrs: &mut [KeyValue]) {
    for kv in attrs {
        if let Some(v) = &mut kv.value {
            sort_value(v);
        }
    }
}

fn norm_metric(m: &mut Metric) {
    norm_attrs(&mut m.metadata);
    match &mut m.data {
        Some(Data::Gauge(g)) => g.data_points.iter_mut().for_each(|p| {
            norm_attrs(&mut p.attributes);
            p.exemplars
                .iter_mut()
                .for_each(|e| norm_attrs(&mut e.filtered_attributes));
        }),
        Some(Data::Sum(s)) => s.data_points.iter_mut().for_each(|p| {
            norm_attrs(&mut p.attributes);
            p.exemplars
                .iter_mut()
                .for_each(|e| norm_attrs(&mut e.filtered_attributes));
        }),
        Some(Data::Histogram(h)) => h.data_points.iter_mut().for_each(|p| {
            norm_attrs(&mut p.attributes);
            p.exemplars
                .iter_mut()
                .for_each(|e| norm_attrs(&mut e.filtered_attributes));
        }),
        Some(Data::ExponentialHistogram(h)) => h.data_points.iter_mut().for_each(|p| {
            norm_attrs(&mut p.attributes);
            p.exemplars
                .iter_mut()
                .for_each(|e| norm_attrs(&mut e.filtered_attributes));
        }),
        Some(Data::Summary(s)) => s
            .data_points
            .iter_mut()
            .for_each(|p| norm_attrs(&mut p.attributes)),
        None => {}
    }
}

/// The request with nested maps sorted, as readable text.
fn normalized(signal: Signal, b: &[u8]) -> String {
    match signal {
        Signal::Traces => {
            let mut r = ExportTraceServiceRequest::decode(b).expect("valid OTLP");
            for rs in &mut r.resource_spans {
                if let Some(res) = &mut rs.resource {
                    norm_attrs(&mut res.attributes);
                }
                for ss in &mut rs.scope_spans {
                    if let Some(s) = &mut ss.scope {
                        norm_attrs(&mut s.attributes);
                    }
                    for sp in &mut ss.spans {
                        norm_attrs(&mut sp.attributes);
                        sp.events
                            .iter_mut()
                            .for_each(|e| norm_attrs(&mut e.attributes));
                        sp.links
                            .iter_mut()
                            .for_each(|e| norm_attrs(&mut e.attributes));
                    }
                }
            }
            format!("{r:#?}")
        }
        Signal::Logs => {
            let mut r = ExportLogsServiceRequest::decode(b).expect("valid OTLP");
            for rl in &mut r.resource_logs {
                if let Some(res) = &mut rl.resource {
                    norm_attrs(&mut res.attributes);
                }
                for sl in &mut rl.scope_logs {
                    if let Some(s) = &mut sl.scope {
                        norm_attrs(&mut s.attributes);
                    }
                    for lr in &mut sl.log_records {
                        norm_attrs(&mut lr.attributes);
                        if let Some(v) = &mut lr.body {
                            sort_value(v);
                        }
                    }
                }
            }
            format!("{r:#?}")
        }
        Signal::Metrics => {
            let mut r = ExportMetricsServiceRequest::decode(b).expect("valid OTLP");
            for rm in &mut r.resource_metrics {
                if let Some(res) = &mut rm.resource {
                    norm_attrs(&mut res.attributes);
                }
                for sm in &mut rm.scope_metrics {
                    if let Some(s) = &mut sm.scope {
                        norm_attrs(&mut s.attributes);
                    }
                    sm.metrics.iter_mut().for_each(norm_metric);
                }
            }
            format!("{r:#?}")
        }
    }
}

/// The first differing line of two texts, with a little context.
fn first_difference(got: &str, want: &str) -> String {
    let (g, w): (Vec<_>, Vec<_>) = (got.lines().collect(), want.lines().collect());
    let at = g
        .iter()
        .zip(&w)
        .position(|(a, b)| a != b)
        .unwrap_or(g.len().min(w.len()));
    let lo = at.saturating_sub(40);
    let show = |v: &[&str]| v[lo.min(v.len())..(at + 30).min(v.len())].join("\n");
    format!(
        "line {at}\n--- decoded\n{}\n--- reference\n{}",
        show(&g),
        show(&w)
    )
}

/// What one message of a stream gave, compared with the reference.
enum Outcome {
    Same,
    Differs(String),
    Refused(String),
}

/// Decodes a reference stream message by message and compares each with the
/// reference consumer's output. Messages the reference refused end the stream.
fn check_stream(dir: &Path, signal: Signal) -> Vec<(usize, Outcome)> {
    let stream = fs::read(dir.join("stream.bin")).unwrap();
    let mut s = Stream::new(signal, nwdb_otap::Limits::default());
    let mut out = Vec::new();
    for (n, m) in messages(&stream).into_iter().enumerate() {
        let Ok(expected) = fs::read(dir.join(format!("expected-{n}.otlp"))) else {
            // The reference refused this message; anything but a panic is fine.
            let _ = s.decode(m).map(|b| built(b, usize::MAX).count());
            break;
        };
        let decoded = s.decode(m).and_then(|b| {
            let len = b.otlp_len();
            let all = built(b, usize::MAX).collect::<Result<Vec<_>, _>>()?;
            Ok((len, all))
        });
        let (len, all) = match decoded {
            Ok(v) => v,
            Err(e) => {
                out.push((n, Outcome::Refused(e.to_string())));
                break;
            }
        };
        assert!(all.len() <= 1, "{dir:?} message {n}: one request expected");
        let got = all.into_iter().next().unwrap_or_default();
        assert_eq!(got.len() as u64, len, "{dir:?} message {n}: otlp_len");
        if got == expected {
            out.push((n, Outcome::Same));
            continue;
        }
        let (g, w) = (normalized(signal, &got), normalized(signal, &expected));
        if g == w {
            out.push((n, Outcome::Same));
        } else {
            out.push((n, Outcome::Differs(first_difference(&g, &w))));
        }
    }
    out
}

#[test]
fn random_reference_streams_decode_as_the_reference_consumer_reads_them() {
    let all = cases("corpus");
    if all.is_empty() {
        eprintln!(
            "tests/corpus is not there, so nothing is compared; tests/gen/README.md says how to make it"
        );
        return;
    }
    let (mut streams, mut msgs) = (0, 0);
    let mut problems = Vec::new();
    for (name, dir, signal) in &all {
        streams += 1;
        for (n, o) in check_stream(dir, *signal) {
            msgs += 1;
            match o {
                Outcome::Same => {}
                Outcome::Differs(d) => problems.push(format!("{name} message {n} differs: {d}")),
                Outcome::Refused(e) => problems.push(format!(
                    "{name} message {n} refused, the reference accepts: {e}"
                )),
            }
        }
    }
    eprintln!(
        "{streams} streams, {msgs} messages compared, {} differ",
        problems.len()
    );
    // One example of each kind: the error, or the field where the first
    // difference is.
    let mut kinds: Vec<(String, usize, String)> = Vec::new();
    for p in &problems {
        let kind = match p.split_once(" differs: ") {
            Some((_, d)) => d
                .lines()
                .nth(2)
                .unwrap_or("")
                .trim()
                .split(':')
                .next()
                .unwrap_or("")
                .to_string(),
            None => p.split_once(" refused").map_or("", |x| x.1).to_string(),
        };
        match kinds.iter_mut().find(|k| k.0 == kind) {
            Some(k) => k.1 += 1,
            None => kinds.push((kind, 1, p.clone())),
        }
    }
    for (kind, n, example) in &kinds {
        eprintln!("== {n} x {kind}\n{example}\n");
    }
    assert!(problems.is_empty(), "{} messages differ", problems.len());
}

// ---- splitting ----

/// Every item of a request with the resource and scope it is under, as bytes:
/// spans, log records, or (metric header, data point) pairs.
fn items(signal: Signal, b: &[u8]) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    let mut put = |parts: &[&[u8]]| {
        let mut v = Vec::new();
        for p in parts {
            v.extend((p.len() as u64).to_le_bytes());
            v.extend_from_slice(p);
        }
        out.push(v);
    };
    match signal {
        Signal::Traces => {
            for rs in ExportTraceServiceRequest::decode(b).unwrap().resource_spans {
                let res = rs
                    .resource
                    .as_ref()
                    .map(Message::encode_to_vec)
                    .unwrap_or_default();
                for ss in rs.scope_spans {
                    let sc = ss
                        .scope
                        .as_ref()
                        .map(Message::encode_to_vec)
                        .unwrap_or_default();
                    for sp in ss.spans {
                        put(&[
                            &res,
                            rs.schema_url.as_bytes(),
                            &sc,
                            ss.schema_url.as_bytes(),
                            &sp.encode_to_vec(),
                        ]);
                    }
                }
            }
        }
        Signal::Logs => {
            for rl in ExportLogsServiceRequest::decode(b).unwrap().resource_logs {
                let res = rl
                    .resource
                    .as_ref()
                    .map(Message::encode_to_vec)
                    .unwrap_or_default();
                for sl in rl.scope_logs {
                    let sc = sl
                        .scope
                        .as_ref()
                        .map(Message::encode_to_vec)
                        .unwrap_or_default();
                    for lr in sl.log_records {
                        put(&[
                            &res,
                            rl.schema_url.as_bytes(),
                            &sc,
                            sl.schema_url.as_bytes(),
                            &lr.encode_to_vec(),
                        ]);
                    }
                }
            }
        }
        Signal::Metrics => {
            for rm in ExportMetricsServiceRequest::decode(b)
                .unwrap()
                .resource_metrics
            {
                let res = rm
                    .resource
                    .as_ref()
                    .map(Message::encode_to_vec)
                    .unwrap_or_default();
                for sm in rm.scope_metrics {
                    let sc = sm
                        .scope
                        .as_ref()
                        .map(Message::encode_to_vec)
                        .unwrap_or_default();
                    for m in sm.metrics {
                        let mut head = m.clone();
                        let points: Vec<Vec<u8>> = match &mut head.data {
                            Some(Data::Gauge(g)) => std::mem::take(&mut g.data_points)
                                .iter()
                                .map(Message::encode_to_vec)
                                .collect(),
                            Some(Data::Sum(g)) => std::mem::take(&mut g.data_points)
                                .iter()
                                .map(Message::encode_to_vec)
                                .collect(),
                            Some(Data::Histogram(g)) => std::mem::take(&mut g.data_points)
                                .iter()
                                .map(Message::encode_to_vec)
                                .collect(),
                            Some(Data::ExponentialHistogram(g)) => {
                                std::mem::take(&mut g.data_points)
                                    .iter()
                                    .map(Message::encode_to_vec)
                                    .collect()
                            }
                            Some(Data::Summary(g)) => std::mem::take(&mut g.data_points)
                                .iter()
                                .map(Message::encode_to_vec)
                                .collect(),
                            None => Vec::new(),
                        };
                        let head = head.encode_to_vec();
                        let base = [
                            &res[..],
                            rm.schema_url.as_bytes(),
                            &sc,
                            sm.schema_url.as_bytes(),
                        ];
                        if points.is_empty() {
                            put(&[base[0], base[1], base[2], base[3], &head, b"none"]);
                        }
                        for p in points {
                            put(&[base[0], base[1], base[2], base[3], &head, &p]);
                        }
                    }
                }
            }
        }
    }
    out
}

/// Root rows (or metric points) of one request, to tell a request that may
/// pass the target (one piece) from one that may not.
fn pieces(signal: Signal, b: &[u8]) -> usize {
    match signal {
        Signal::Traces => ExportTraceServiceRequest::decode(b)
            .unwrap()
            .resource_spans
            .iter()
            .flat_map(|r| &r.scope_spans)
            .map(|s| s.spans.len())
            .sum(),
        Signal::Logs => ExportLogsServiceRequest::decode(b)
            .unwrap()
            .resource_logs
            .iter()
            .flat_map(|r| &r.scope_logs)
            .map(|s| s.log_records.len())
            .sum(),
        Signal::Metrics => ExportMetricsServiceRequest::decode(b)
            .unwrap()
            .resource_metrics
            .iter()
            .flat_map(|r| &r.scope_metrics)
            .flat_map(|s| &s.metrics)
            .map(|m| match &m.data {
                Some(Data::Gauge(g)) => g.data_points.len().max(1),
                Some(Data::Sum(g)) => g.data_points.len().max(1),
                Some(Data::Histogram(g)) => g.data_points.len().max(1),
                Some(Data::ExponentialHistogram(g)) => g.data_points.len().max(1),
                Some(Data::Summary(g)) => g.data_points.len().max(1),
                None => 1,
            })
            .sum(),
    }
}

/// Every message of a stream as the requests of `target`, or `None` where the
/// stream stops decoding.
fn split(stream: &[u8], signal: Signal, target: usize) -> Vec<Option<Vec<Vec<u8>>>> {
    let mut s = Stream::new(signal, nwdb_otap::Limits::default());
    let mut out = Vec::new();
    for m in messages(stream) {
        match s.decode(m) {
            Ok(b) => out.push(built(b, target).collect::<Result<Vec<_>, _>>().ok()),
            Err(_) => break,
        }
    }
    out
}

#[test]
fn split_requests_hold_every_item_once_and_stay_under_the_target() {
    let mut all = cases("fixtures");
    all.extend(cases("corpus"));
    let targets = [
        1usize,
        2,
        7,
        40,
        100,
        150,
        256,
        333,
        512,
        1000,
        4096,
        1 << 16,
    ];
    let mut problems = Vec::new();
    let mut checked = 0;
    for (name, dir, signal) in &all {
        let stream = fs::read(dir.join("stream.bin")).unwrap();
        let whole = split(&stream, *signal, usize::MAX);
        for t in targets {
            let parts = split(&stream, *signal, t);
            for (n, (w, p)) in whole.iter().zip(&parts).enumerate() {
                let (Some(w), Some(p)) = (w, p) else {
                    if w.is_some() {
                        problems.push(format!("{name}/{n} target {t}: requests fail"));
                    }
                    continue;
                };
                checked += 1;
                let mut want: Vec<_> = w.iter().flat_map(|r| items(*signal, r)).collect();
                let mut got: Vec<_> = p.iter().flat_map(|r| items(*signal, r)).collect();
                want.sort();
                got.sort();
                if want != got {
                    problems.push(format!(
                        "{name}/{n} target {t}: {} items unsplit, {} split",
                        want.len(),
                        got.len()
                    ));
                }
                for r in p {
                    if r.len() > t && pieces(*signal, r) > 1 {
                        problems.push(format!(
                            "{name}/{n} target {t}: a request of {} pieces has {} bytes",
                            pieces(*signal, r),
                            r.len()
                        ));
                        break;
                    }
                }
            }
        }
    }
    eprintln!(
        "{checked} split messages checked, {} problems",
        problems.len()
    );
    for p in problems.iter().take(12) {
        eprintln!("{p}");
    }
    assert!(problems.is_empty());
}

#[test]
fn the_plan_is_what_the_requests_are() {
    let mut all = cases("fixtures");
    all.extend(cases("corpus"));
    let mut checked = 0;
    for (name, dir, signal) in &all {
        let stream = fs::read(dir.join("stream.bin")).unwrap();
        for t in [1usize, 100, 1000, 1 << 16, usize::MAX] {
            let mut s = Stream::new(*signal, nwdb_otap::Limits::default());
            for (n, m) in messages(&stream).into_iter().enumerate() {
                let Ok(b) = s.decode(m) else { break };
                let plan = b.plan(t);
                let mut got = Plan::default();
                for r in b.requests(t) {
                    let r = r.unwrap();
                    let len = r.len();
                    let bytes = r.build().unwrap();
                    assert_eq!(bytes.len() as u64, len, "{name}/{n} target {t}: len");
                    assert_eq!(bytes.capacity(), bytes.len(), "{name}/{n} target {t}");
                    got.requests += 1;
                    got.total_bytes += len;
                    got.largest = got.largest.max(len);
                }
                assert_eq!(plan, got, "{name}/{n} target {t}");
                checked += 1;
            }
        }
    }
    eprintln!("{checked} plans checked against their requests");
    assert!(checked > 0);
}

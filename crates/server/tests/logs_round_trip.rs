//! Random log records, odd values included, sent through the gRPC door and
//! read back through `GET /api/v1/logs`: every field the listing shows is
//! what was sent, as the README maps it, from the buffer and from a part.

mod common;
mod logs_common;

use logs_common::{export, get, logs};
use nwdb_server::{Server, ServerOptions};
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList, any_value::Value as V,
};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::path::Path;
use std::time::Duration;

fn opts(dir: &Path) -> ServerOptions {
    let mut o = common::opts(dir);
    o.engine.flush_interval = Duration::from_secs(3600);
    o.engine.compaction.enabled = false;
    o
}

/// xorshift64*: deterministic, no dependency.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn pick<T: Clone>(&mut self, items: &[T]) -> T {
        items[self.below(items.len() as u64) as usize].clone()
    }
}

const STRINGS: &[&str] = &[
    "",
    "ERROR",
    "a \"quoted\" word",
    "back\\slash",
    "nul \u{0} and \u{1f}",
    "line\u{2028}separator",
    "caf\u{e9}",
    "\u{1f600}",
    "tab\tnew\nline",
];

fn any(v: V) -> AnyValue {
    AnyValue { value: Some(v) }
}

fn rand_any(r: &mut Rng, depth: u32) -> AnyValue {
    let kinds = if depth >= 3 { 7 } else { 9 };
    match r.below(kinds) {
        0 => AnyValue { value: None },
        1 => any(V::StringValue(r.pick(STRINGS).to_owned())),
        2 => any(V::BoolValue(r.below(2) == 1)),
        3 => any(V::IntValue(r.pick(&[0, -1, 7, i64::MIN, i64::MAX]))),
        4 => any(V::DoubleValue(r.pick(&[
            0.0,
            -0.0,
            1.5,
            -2.25e-300,
            1e308,
            f64::MIN_POSITIVE,
            5e-324,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ]))),
        5 | 6 => any(V::BytesValue(
            (0..r.below(7)).map(|_| r.next() as u8).collect(),
        )),
        7 => any(V::ArrayValue(ArrayValue {
            values: (0..r.below(4)).map(|_| rand_any(r, depth + 1)).collect(),
        })),
        _ => any(V::KvlistValue(KeyValueList {
            values: (0..r.below(4)).map(|_| rand_kv(r, depth + 1)).collect(),
        })),
    }
}

fn rand_kv(r: &mut Rng, depth: u32) -> KeyValue {
    KeyValue {
        key: r.pick(&["k", "k", "x.y", "", "\"q\"", "\u{e9}"]).to_owned(),
        value: if r.below(5) == 0 {
            None
        } else {
            Some(rand_any(r, depth))
        },
        ..Default::default()
    }
}

/// The JSON the README gives for an `AnyValue`.
fn json_of(v: &AnyValue) -> Value {
    match &v.value {
        None => Value::Null,
        Some(V::StringValue(s)) => json!(s),
        Some(V::BoolValue(b)) => json!(b),
        Some(V::IntValue(i)) => json!(i),
        Some(V::DoubleValue(d)) => serde_json::Number::from_f64(*d).map_or_else(
            || {
                json!(if d.is_nan() {
                    "NaN"
                } else if *d > 0.0 {
                    "Infinity"
                } else {
                    "-Infinity"
                })
            },
            Value::Number,
        ),
        Some(V::BytesValue(b)) => json!(base64(b)),
        Some(V::ArrayValue(a)) => Value::Array(a.values.iter().map(json_of).collect()),
        Some(V::KvlistValue(l)) => object_of(&l.values),
        Some(other) => panic!("not generated: {other:?}"),
    }
}

/// An object of key-values; a key given twice keeps its last value, as a
/// JSON parser keeps it.
fn object_of(kvs: &[KeyValue]) -> Value {
    let mut m = Map::new();
    for kv in kvs {
        m.insert(
            kv.key.clone(),
            kv.value.as_ref().map_or(Value::Null, json_of),
        );
    }
    Value::Object(m)
}

fn base64(b: &[u8]) -> String {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for g in b.chunks(3) {
        let v = g.iter().fold(0u32, |v, x| v << 8 | u32::from(*x)) << (8 * (3 - g.len()));
        for i in 0..4 {
            out.push(if i <= g.len() {
                char::from(A[(v >> (18 - 6 * i) & 63) as usize])
            } else {
                '='
            });
        }
    }
    out
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn rand_id(r: &mut Rng, len: usize) -> Vec<u8> {
    match r.below(3) {
        0 => Vec::new(),
        1 => vec![0; len],
        _ => (0..len).map(|_| r.next() as u8 | 1).collect(),
    }
}

fn rand_time(r: &mut Rng) -> u64 {
    let windows = [
        1_000u64,
        1_700_000_000_000_000_000,
        4_000_000_000_000_000_000,
    ];
    r.pick(&windows) + r.below(50)
}

/// A record, and the JSON the listing must show for it, without `key`.
fn rand_record(r: &mut Rng, i: i64, origin: &Map<String, Value>) -> (LogRecord, Value) {
    let (time, observed) = match r.below(3) {
        0 => (rand_time(r), 0),
        1 => (0, rand_time(r)),
        _ => (rand_time(r), rand_time(r)),
    };
    let mut attributes = vec![KeyValue {
        key: "i".into(),
        value: Some(any(V::IntValue(i))),
        ..Default::default()
    }];
    attributes.extend((0..r.below(4)).map(|_| rand_kv(r, 0)));
    let rec = LogRecord {
        time_unix_nano: time,
        observed_time_unix_nano: observed,
        severity_number: r.pick(&[0, 1, 9, 24, 25, -1, i32::MIN, i32::MAX]),
        severity_text: r.pick(STRINGS).to_owned(),
        body: match r.below(4) {
            0 => None,
            _ => Some(rand_any(r, 0)),
        },
        attributes,
        dropped_attributes_count: r.pick(&[0, 1, u32::MAX]),
        flags: r.pick(&[0, 1, 0x100, u32::MAX]),
        trace_id: rand_id(r, 16),
        span_id: rand_id(r, 8),
        event_name: r.pick(STRINGS).to_owned(),
    };
    let mut m = Map::new();
    m.insert(
        "time_ns".into(),
        json!(if time != 0 { time } else { observed }),
    );
    m.insert("time_unix_nano".into(), json!(time));
    m.insert("observed_time_unix_nano".into(), json!(observed));
    m.insert("severity_number".into(), json!(rec.severity_number));
    if !rec.severity_text.is_empty() {
        m.insert("severity_text".into(), json!(rec.severity_text));
    }
    if let Some(b) = &rec.body {
        m.insert("body".into(), json_of(b));
    }
    for (name, id) in [("trace_id", &rec.trace_id), ("span_id", &rec.span_id)] {
        if id.iter().any(|b| *b != 0) {
            m.insert(name.into(), json!(hex(id)));
        }
    }
    if !rec.event_name.is_empty() {
        m.insert("event_name".into(), json!(rec.event_name));
    }
    if rec.flags != 0 {
        m.insert("flags".into(), json!(rec.flags));
    }
    if rec.dropped_attributes_count != 0 {
        m.insert(
            "dropped_attributes_count".into(),
            json!(rec.dropped_attributes_count),
        );
    }
    m.extend(origin.clone());
    m.insert("attributes".into(), object_of(&rec.attributes));
    (rec, Value::Object(m))
}

/// A resource with its scope and records, and what the listing shows of the
/// origin.
fn rand_resource_logs(r: &mut Rng, next: &mut i64) -> (ResourceLogs, Vec<(i64, Value)>) {
    let mut origin = Map::new();
    let resource = match r.below(3) {
        0 => None,
        _ => {
            let mut attributes: Vec<KeyValue> = (0..r.below(3)).map(|_| rand_kv(r, 0)).collect();
            let service = r.pick(&[None, Some("checkout"), Some("a \"svc\"\u{1}")]);
            if let Some(s) = service {
                attributes.push(KeyValue {
                    key: "service.name".into(),
                    value: Some(any(V::StringValue(s.into()))),
                    ..Default::default()
                });
                origin.insert("service_name".into(), json!(s));
            }
            let dropped = r.pick(&[0, 5]);
            origin.insert("resource".into(), object_of(&attributes));
            if dropped != 0 {
                origin.insert("resource_dropped_attributes_count".into(), json!(dropped));
            }
            Some(Resource {
                attributes,
                dropped_attributes_count: dropped,
                ..Default::default()
            })
        }
    };
    let scope = match r.below(3) {
        0 => None,
        _ => {
            let name = r.pick(STRINGS).to_owned();
            let version = r.pick(&["", "1.2"]).to_owned();
            let attributes: Vec<KeyValue> = (0..r.below(3)).map(|_| rand_kv(r, 0)).collect();
            let dropped = r.pick(&[0, 4]);
            if !name.is_empty() {
                origin.insert("scope_name".into(), json!(name));
            }
            if !version.is_empty() {
                origin.insert("scope_version".into(), json!(version));
            }
            if !attributes.is_empty() {
                origin.insert("scope_attributes".into(), object_of(&attributes));
            }
            if dropped != 0 {
                origin.insert("scope_dropped_attributes_count".into(), json!(dropped));
            }
            Some(InstrumentationScope {
                name,
                version,
                attributes,
                dropped_attributes_count: dropped,
            })
        }
    };
    let schema_url = r.pick(&["", "https://r.example/1"]).to_owned();
    let scope_schema_url = r.pick(&["", "https://s.example/\"1\""]).to_owned();
    if !schema_url.is_empty() {
        origin.insert("resource_schema_url".into(), json!(schema_url));
    }
    if !scope_schema_url.is_empty() {
        origin.insert("scope_schema_url".into(), json!(scope_schema_url));
    }
    let mut records = Vec::new();
    let mut want = Vec::new();
    for _ in 0..1 + r.below(12) {
        let (rec, w) = rand_record(r, *next, &origin);
        records.push(rec);
        want.push((*next, w));
        *next += 1;
    }
    let rl = ResourceLogs {
        resource,
        schema_url,
        scope_logs: vec![ScopeLogs {
            scope,
            log_records: records,
            schema_url: scope_schema_url,
        }],
    };
    (rl, want)
}

/// Equal, except that two floats may differ in the last bit: serde_json
/// without `float_roundtrip` (the client here) parses some floats one bit
/// off, which is not the server's doing.
fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) if x.is_f64() || y.is_f64() => {
            let (x, y) = (x.as_f64().unwrap(), y.as_f64().unwrap());
            x == y || ((x - y) / y).abs() < 1e-15
        }
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(x, y)| same(x, y))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len() && x.iter().all(|(k, v)| y.get(k).is_some_and(|w| same(v, w)))
        }
        _ => a == b,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn random_records_are_listed_as_they_were_sent() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let mut r = Rng(0x9e37_79b9_7f4a_7c15);
    let mut next = 0i64;
    let mut want = HashMap::new();
    for round in 0..60 {
        let (rl, w) = rand_resource_logs(&mut r, &mut next);
        export(server.otlp_grpc_addr(), vec![rl]).await;
        want.extend(w);
        if round == 30 {
            logs_common::flush(&server).await;
        }
    }
    let target = format!("/api/v1/logs?from=0&to={}&limit=1000", i64::MAX);
    let resp = get(&server, &target).await;
    server.shutdown().await.unwrap();
    let listed = logs(&resp);
    assert!(resp.json().get("next").is_none());
    assert_eq!(listed.len(), want.len(), "every record is listed once");

    let mut wrong = Vec::new();
    for mut got in listed {
        let i = got["attributes"]["i"].as_i64().unwrap();
        let key = got.as_object_mut().unwrap().remove("key").unwrap();
        let w = &want[&i];
        let time = w["time_ns"].as_u64().unwrap();
        assert!(
            key.as_str().unwrap().starts_with(&format!("{time}.")),
            "{key}"
        );
        if !same(&got, w) {
            wrong.push(format!("record {i}:\n  got  {got}\n  want {w}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} of {} records differ:\n{}",
        wrong.len(),
        want.len(),
        wrong[..wrong.len().min(5)].join("\n")
    );
}

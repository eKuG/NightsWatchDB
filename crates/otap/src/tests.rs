//! Streams built with the Arrow IPC writer (and by hand where the writer
//! cannot produce a variant), decoded, and compared with the OTLP they mean.

use std::sync::Arc;

use arrow_array::types::UInt8Type;
use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, DictionaryArray, DurationNanosecondArray,
    FixedSizeBinaryArray, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
    StructArray, TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array,
};
use arrow_ipc::CompressionType;
use arrow_ipc::writer::{DictionaryHandling, IpcWriteOptions, StreamWriter};
use arrow_schema::{Field, Schema};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList, any_value::Value,
};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{
    ResourceSpans, ScopeSpans, Span, Status, span::Event, span::Link,
};
use prost::Message;

use super::*;
use crate::tables::ty;

/// The requests of `target`, built.
fn built(b: Batch, target: usize) -> impl Iterator<Item = Result<Vec<u8>, Error>> {
    b.requests(target).map(|r| r.and_then(Request::build))
}

/// The bytes the IPC buffers of a message declare once decompressed, as
/// [`Limits::max_ipc_bytes`] counts them.
fn ipc_bytes(s: &Stream, m: &[u8]) -> u64 {
    s.declared(&wire::parse(m, 32).unwrap()).unwrap().ipc
}

// ---- building streams ----

fn fld(name: &str, a: &ArrayRef) -> Field {
    Field::new(name, a.data_type().clone(), true)
}

fn plain(name: &str, a: &ArrayRef) -> Field {
    fld(name, a).with_metadata([("encoding".to_string(), "plain".to_string())])
}

fn cols(c: &[(&str, ArrayRef)]) -> Vec<(Field, ArrayRef)> {
    c.iter().map(|(n, a)| (fld(n, a), a.clone())).collect()
}

fn strct(c: Vec<(Field, ArrayRef)>) -> ArrayRef {
    Arc::new(StructArray::from(
        c.into_iter()
            .map(|(f, a)| (Arc::new(f), a))
            .collect::<Vec<_>>(),
    ))
}

fn rb(c: Vec<(Field, ArrayRef)>) -> RecordBatch {
    let schema = Schema::new(c.iter().map(|c| c.0.clone()).collect::<Vec<_>>());
    RecordBatch::try_new(Arc::new(schema), c.into_iter().map(|c| c.1).collect()).unwrap()
}

fn u16s(v: &[u16]) -> ArrayRef {
    Arc::new(UInt16Array::from(v.to_vec()))
}
fn u32s(v: &[u32]) -> ArrayRef {
    Arc::new(UInt32Array::from(v.to_vec()))
}
fn u8s(v: &[u8]) -> ArrayRef {
    Arc::new(UInt8Array::from(v.to_vec()))
}
fn i32s(v: &[i32]) -> ArrayRef {
    Arc::new(Int32Array::from(v.to_vec()))
}
fn i64s(v: &[Option<i64>]) -> ArrayRef {
    Arc::new(Int64Array::from(v.to_vec()))
}
fn f64s(v: &[Option<f64>]) -> ArrayRef {
    Arc::new(Float64Array::from(v.to_vec()))
}
fn bools(v: &[Option<bool>]) -> ArrayRef {
    Arc::new(BooleanArray::from(v.to_vec()))
}
fn strs(v: &[Option<&str>]) -> ArrayRef {
    Arc::new(StringArray::from(v.to_vec()))
}
fn bins(v: &[Option<&[u8]>]) -> ArrayRef {
    Arc::new(BinaryArray::from(v.to_vec()))
}
fn ts(v: &[i64], zone: Option<&str>) -> ArrayRef {
    Arc::new(TimestampNanosecondArray::from(v.to_vec()).with_timezone_opt(zone.map(String::from)))
}
fn fixed(v: &[&[u8]]) -> ArrayRef {
    Arc::new(FixedSizeBinaryArray::try_from_iter(v.iter().copied()).unwrap())
}

/// A string column through a dictionary of `vals`.
fn dict(vals: &[&str], keys: &[Option<u8>]) -> ArrayRef {
    Arc::new(
        DictionaryArray::<UInt8Type>::try_new(
            UInt8Array::from(keys.to_vec()),
            Arc::new(StringArray::from(vals.to_vec())),
        )
        .unwrap(),
    )
}

/// The IPC stream of one payload type.
struct Tx {
    ty: i32,
    id: String,
    delta: bool,
    zstd: bool,
    w: Option<StreamWriter<Vec<u8>>>,
}

type Sent = (i32, String, Vec<u8>);

impl Tx {
    fn new(ty: i32, id: &str) -> Self {
        Self {
            ty,
            id: id.to_string(),
            delta: true,
            zstd: false,
            w: None,
        }
    }

    fn zstd(mut self, on: bool) -> Self {
        self.zstd = on;
        self
    }

    fn replacing(mut self) -> Self {
        self.delta = false;
        self
    }

    /// The bytes of the next payload: the schema first, then dictionaries and the batch.
    fn send(&mut self, b: &RecordBatch) -> Sent {
        if self.w.is_none() {
            let mut o = IpcWriteOptions::default();
            if self.zstd {
                o = o.try_with_compression(Some(CompressionType::ZSTD)).unwrap();
            }
            if self.delta {
                o = o.with_dictionary_handling(DictionaryHandling::Delta);
            }
            self.w = Some(
                StreamWriter::try_new_with_options(Vec::new(), b.schema().as_ref(), o).unwrap(),
            );
        }
        let w = self.w.as_mut().unwrap();
        w.write(b).unwrap();
        (self.ty, self.id.clone(), std::mem::take(w.get_mut()))
    }
}

fn varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn ld(out: &mut Vec<u8>, field: u8, b: &[u8]) {
    out.push(field << 3 | 2);
    varint(out, b.len() as u64);
    out.extend_from_slice(b);
}

/// A `BatchArrowRecords` with a `headers` field the decoder must ignore.
fn msg(batch_id: u64, ps: &[Sent]) -> Vec<u8> {
    let mut m = vec![1 << 3];
    varint(&mut m, batch_id);
    for (t, id, rec) in ps {
        let mut p = Vec::new();
        ld(&mut p, 1, id.as_bytes());
        p.push(2 << 3);
        varint(&mut p, *t as u64);
        ld(&mut p, 3, rec);
        ld(&mut m, 2, &p);
    }
    ld(&mut m, 3, b"ignored headers");
    m
}

fn out_logs(b: Batch) -> ExportLogsServiceRequest {
    let all: Vec<_> = built(b, usize::MAX).map(Result::unwrap).collect();
    assert!(all.len() <= 1);
    ExportLogsServiceRequest::decode(all.first().map_or(&[][..], |v| v)).unwrap()
}

fn out_traces(b: Batch) -> ExportTraceServiceRequest {
    let all: Vec<_> = built(b, usize::MAX).map(Result::unwrap).collect();
    assert!(all.len() <= 1);
    ExportTraceServiceRequest::decode(all.first().map_or(&[][..], |v| v)).unwrap()
}

fn kv(k: &str, v: Value) -> KeyValue {
    KeyValue {
        key: k.into(),
        value: Some(AnyValue { value: Some(v) }),
        key_strindex: 0,
    }
}
fn sv(s: &str) -> Value {
    Value::StringValue(s.into())
}
fn any(v: Value) -> Option<AnyValue> {
    Some(AnyValue { value: Some(v) })
}

// ---- a logs message with every table ----

struct Variant {
    dict: bool,
    zstd: bool,
    zone: Option<&'static str>,
}

/// Three log records over two resources, with attributes at every level.
fn logs_message(v: &Variant) -> (Vec<u8>, ExportLogsServiceRequest) {
    let body_str = if v.dict {
        dict(&["a"], &[Some(0), None, None])
    } else {
        strs(&[Some("a"), None, None])
    };
    let root = rb(vec![
        (fld("id", &u16s(&[0, 1, 1])), u16s(&[0, 1, 1])),
        {
            let a = strct(cols(&[
                ("id", u16s(&[0, 0, 1])),
                ("schema_url", strs(&[Some("u1"), Some("u1"), Some("u2")])),
            ]));
            (fld("resource", &a), a)
        },
        {
            let a = strct(cols(&[
                ("id", u16s(&[0, 0, 0])),
                ("name", strs(&[Some("s"), Some("s"), Some("s")])),
            ]));
            (fld("scope", &a), a)
        },
        {
            let a = ts(&[100, 200, 300], v.zone);
            (fld("time_unix_nano", &a), a)
        },
        (fld("severity_number", &i32s(&[1, 2, 3])), i32s(&[1, 2, 3])),
        {
            let a = strct(cols(&[
                ("type", u8s(&[1, 2, 3])),
                ("str", body_str),
                ("int", i64s(&[None, Some(7), None])),
                ("double", f64s(&[None, None, Some(2.5)])),
            ]));
            (fld("body", &a), a)
        },
    ]);
    let res_attrs = rb(cols(&[
        ("parent_id", u16s(&[0, 0])),
        ("key", strs(&[Some("a"), Some("b")])),
        ("type", u8s(&[1, 2])),
        ("str", strs(&[Some("x"), None])),
        ("int", i64s(&[None, Some(5)])),
    ]));
    // The second row repeats the first, so its parent id is a delta of 1.
    let log_attrs = rb(cols(&[
        ("parent_id", u16s(&[0, 1, 2])),
        ("key", strs(&[Some("k"), Some("k"), Some("k2")])),
        ("type", u8s(&[1, 1, 4])),
        ("str", strs(&[Some("v"), Some("v"), None])),
        ("bool", bools(&[None, None, Some(true)])),
    ]));
    let m = msg(
        7,
        &[
            Tx::new(ty::LOGS, "1").zstd(v.zstd).send(&root),
            Tx::new(ty::RESOURCE_ATTRS, "1")
                .zstd(v.zstd)
                .send(&res_attrs),
            Tx::new(ty::LOG_ATTRS, "1").zstd(v.zstd).send(&log_attrs),
        ],
    );
    let rec = |t: u64, sev: i32, body: Value, attrs: Vec<KeyValue>| LogRecord {
        time_unix_nano: t,
        severity_number: sev,
        body: any(body),
        attributes: attrs,
        ..Default::default()
    };
    let scope = || {
        Some(InstrumentationScope {
            name: "s".into(),
            ..Default::default()
        })
    };
    let want = ExportLogsServiceRequest {
        resource_logs: vec![
            ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![kv("a", sv("x")), kv("b", Value::IntValue(5))],
                    ..Default::default()
                }),
                scope_logs: vec![ScopeLogs {
                    scope: scope(),
                    log_records: vec![
                        rec(100, 1, sv("a"), vec![kv("k", sv("v"))]),
                        rec(200, 2, Value::IntValue(7), vec![kv("k", sv("v"))]),
                    ],
                    schema_url: String::new(),
                }],
                schema_url: "u1".into(),
            },
            ResourceLogs {
                resource: Some(Resource::default()),
                scope_logs: vec![ScopeLogs {
                    scope: scope(),
                    log_records: vec![rec(
                        300,
                        3,
                        Value::DoubleValue(2.5),
                        vec![kv("k2", Value::BoolValue(true))],
                    )],
                    schema_url: String::new(),
                }],
                schema_url: "u2".into(),
            },
        ],
    };
    (m, want)
}

fn variants() -> Vec<Variant> {
    let mut v = Vec::new();
    for dict in [false, true] {
        for zstd in [false, true] {
            for zone in [None, Some("UTC"), Some("+00:00"), Some("")] {
                v.push(Variant { dict, zstd, zone });
            }
        }
    }
    v
}

fn logs_stream() -> Stream {
    Stream::new(Signal::Logs, Limits::default())
}

#[test]
fn logs_decode_for_every_column_variant() {
    for v in variants() {
        let (m, want) = logs_message(&v);
        let b = logs_stream().decode(&m).unwrap();
        assert_eq!((b.batch_id(), b.rows()), (7, 3));
        let n = b.otlp_len();
        let mut all = Vec::new();
        for r in built(b, usize::MAX) {
            all.push(r.unwrap());
        }
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].len() as u64, n);
        assert_eq!(
            ExportLogsServiceRequest::decode(&*all[0]).unwrap(),
            want,
            "dict {} zstd {} zone {:?}",
            v.dict,
            v.zstd,
            v.zone
        );
    }
}

#[test]
fn plain_ids_are_taken_as_they_are() {
    // Plain resource and root ids: absolute values, not running sums.
    let root = rb(vec![
        (plain("id", &u16s(&[5, 2])), u16s(&[5, 2])),
        {
            let a = strct(vec![(plain("id", &u16s(&[9, 3])), u16s(&[9, 3]))]);
            (fld("resource", &a), a)
        },
        (fld("severity_number", &i32s(&[1, 2])), i32s(&[1, 2])),
    ]);
    let attrs = rb(vec![
        (plain("parent_id", &u16s(&[3, 9])), u16s(&[3, 9])),
        (fld("key", &strs(&[])), strs(&[Some("k"), Some("k")])),
        (fld("type", &u8s(&[1])), u8s(&[1, 1])),
        (fld("str", &strs(&[])), strs(&[Some("v3"), Some("v9")])),
    ]);
    let attrs_log = rb(vec![
        (plain("parent_id", &u16s(&[2, 5])), u16s(&[2, 5])),
        (fld("key", &strs(&[])), strs(&[Some("l"), Some("l")])),
        (fld("type", &u8s(&[1])), u8s(&[1, 1])),
        (fld("str", &strs(&[])), strs(&[Some("a"), Some("b")])),
    ]);
    let m = msg(
        1,
        &[
            Tx::new(ty::LOGS, "1").send(&root),
            Tx::new(ty::RESOURCE_ATTRS, "1").send(&attrs),
            Tx::new(ty::LOG_ATTRS, "1").send(&attrs_log),
        ],
    );
    let got = out_logs(logs_stream().decode(&m).unwrap());
    let l = |r: &ResourceLogs| r.scope_logs[0].log_records[0].attributes[0].clone();
    assert_eq!(got.resource_logs.len(), 2);
    assert_eq!(l(&got.resource_logs[0]), kv("l", sv("b")));
    assert_eq!(l(&got.resource_logs[1]), kv("l", sv("a")));
    let r = |i: usize| got.resource_logs[i].resource.clone().unwrap().attributes;
    assert_eq!(r(0), vec![kv("k", sv("v9"))]);
    assert_eq!(r(1), vec![kv("k", sv("v3"))]);
}

// ---- attribute value kinds ----

fn attr_kinds_message(cbor_map: &[u8], cbor_slice: &[u8]) -> Vec<u8> {
    let root = rb(cols(&[("id", u16s(&[0])), ("severity_number", i32s(&[1]))]));
    let n = 8;
    let attrs = rb(cols(&[
        ("parent_id", u16s(&vec![0; n])),
        (
            "key",
            strs(&[
                Some("e"),
                Some("s"),
                Some("i"),
                Some("d"),
                Some("b"),
                Some("m"),
                Some("l"),
                Some("y"),
            ]),
        ),
        ("type", u8s(&[0, 1, 2, 3, 4, 5, 6, 7])),
        (
            "str",
            strs(&[None, Some("txt"), None, None, None, None, None, None]),
        ),
        (
            "int",
            i64s(&[None, None, Some(-3), None, None, None, None, None]),
        ),
        (
            "double",
            f64s(&[None, None, None, Some(1.5), None, None, None, None]),
        ),
        (
            "bool",
            bools(&[None, None, None, None, Some(false), None, None, None]),
        ),
        (
            "bytes",
            bins(&[None, None, None, None, None, None, None, Some(&[1, 2])]),
        ),
        (
            "ser",
            bins(&[
                None,
                None,
                None,
                None,
                None,
                Some(cbor_map),
                Some(cbor_slice),
                None,
            ]),
        ),
    ]));
    msg(
        1,
        &[
            Tx::new(ty::LOGS, "1").send(&root),
            Tx::new(ty::LOG_ATTRS, "1").send(&attrs),
        ],
    )
}

fn pair(k: &str, v: Value) -> KeyValue {
    kv(k, v)
}

#[test]
fn every_attribute_kind_including_nested_cbor() {
    // {"a": 1, "b": [true, "x", null], "": 2.5}, indefinite length.
    let map = [
        0xbf, 0x61, b'a', 0x01, 0x61, b'b', 0x9f, 0xf5, 0x61, b'x', 0xf6, 0xff, 0x60, 0xfb, 0x40,
        0x04, 0, 0, 0, 0, 0, 0, 0xff,
    ];
    // [1, [2], {}, h'0102'] with a definite array.
    let slice = [0x84, 0x01, 0x81, 0x02, 0xa0, 0x42, 1, 2];
    let m = attr_kinds_message(&map, &slice);
    let got = out_logs(logs_stream().decode(&m).unwrap());
    let attrs = &got.resource_logs[0].scope_logs[0].log_records[0].attributes;
    let nested = Value::KvlistValue(KeyValueList {
        values: vec![
            pair("a", Value::IntValue(1)),
            pair(
                "b",
                Value::ArrayValue(ArrayValue {
                    values: vec![
                        AnyValue {
                            value: Some(Value::BoolValue(true)),
                        },
                        AnyValue {
                            value: Some(sv("x")),
                        },
                        AnyValue { value: None },
                    ],
                }),
            ),
            pair("", Value::DoubleValue(2.5)),
        ],
    });
    let list = Value::ArrayValue(ArrayValue {
        values: vec![
            AnyValue {
                value: Some(Value::IntValue(1)),
            },
            AnyValue {
                value: Some(Value::ArrayValue(ArrayValue {
                    values: vec![AnyValue {
                        value: Some(Value::IntValue(2)),
                    }],
                })),
            },
            AnyValue {
                value: Some(Value::KvlistValue(KeyValueList { values: vec![] })),
            },
            AnyValue {
                value: Some(Value::BytesValue(vec![1, 2])),
            },
        ],
    });
    let want = vec![
        KeyValue {
            key: "e".into(),
            value: Some(AnyValue { value: None }),
            key_strindex: 0,
        },
        kv("s", sv("txt")),
        kv("i", Value::IntValue(-3)),
        kv("d", Value::DoubleValue(1.5)),
        kv("b", Value::BoolValue(false)),
        kv("m", nested),
        kv("l", list),
        kv("y", Value::BytesValue(vec![1, 2])),
    ];
    assert_eq!(*attrs, want);
}

#[test]
fn attribute_bytes_follow_the_reference_marshaller() {
    // Highest field number first, falsy values written, and only an empty
    // value is the bare `12 00`.
    let root = rb(cols(&[("id", u16s(&[0])), ("severity_number", i32s(&[0]))]));
    let attrs = rb(cols(&[
        ("parent_id", u16s(&[0, 0, 0])),
        ("key", strs(&[Some("k"), Some("k"), Some("k")])),
        ("type", u8s(&[1, 2, 0])),
        ("str", strs(&[Some(""), None, None])),
        ("int", i64s(&[None, Some(0), None])),
    ]));
    let m = msg(
        1,
        &[
            Tx::new(ty::LOGS, "1").send(&root),
            Tx::new(ty::LOG_ATTRS, "1").send(&attrs),
        ],
    );
    let b = logs_stream().decode(&m).unwrap();
    let bytes = built(b, usize::MAX).next().unwrap().unwrap();
    let find = |needle: &[u8]| bytes.windows(needle.len()).any(|w| w == needle);
    assert!(find(&[
        0x32, 0x07, 0x12, 0x02, 0x0a, 0x00, 0x0a, 0x01, b'k'
    ]));
    assert!(find(&[
        0x32, 0x07, 0x12, 0x02, 0x18, 0x00, 0x0a, 0x01, b'k'
    ]));
    assert!(find(&[0x32, 0x05, 0x12, 0x00, 0x0a, 0x01, b'k']));
}

// ---- streams: dictionaries across messages ----

/// A logs message whose body strings come from a dictionary of `vals`; the
/// rows use the last value.
fn dict_message(tx: &mut Tx, vals: &[&str], batch: u64) -> Vec<u8> {
    let last = vals.len() as u8 - 1;
    let body = strct(cols(&[
        ("type", u8s(&[1, 1])),
        ("str", dict(vals, &[Some(last), Some(0)])),
    ]));
    let root = rb(vec![
        (fld("id", &u16s(&[0])), u16s(&[0, 1])),
        (fld("body", &body), body),
    ]);
    msg(batch, &[tx.send(&root)])
}

/// The record bytes `dict_message` would send, without the message around them.
fn dict_message_record(tx: &mut Tx, vals: &[&str]) -> Vec<u8> {
    let last = vals.len() as u8 - 1;
    let body = strct(cols(&[
        ("type", u8s(&[1, 1])),
        ("str", dict(vals, &[Some(last), Some(0)])),
    ]));
    let root = rb(vec![
        (fld("id", &u16s(&[0])), u16s(&[0, 1])),
        (fld("body", &body), body),
    ]);
    tx.send(&root).2
}

fn bodies(b: Batch) -> Vec<String> {
    out_logs(b).resource_logs[0].scope_logs[0]
        .log_records
        .iter()
        .map(|r| match r.body.clone().unwrap().value {
            Some(Value::StringValue(s)) => s,
            other => panic!("{other:?}"),
        })
        .collect()
}

#[test]
fn delta_dictionaries_append_chunks_and_never_copy_earlier_ones() {
    let mut s = logs_stream();
    let mut tx = Tx::new(ty::LOGS, "1");
    let all = ["v0", "v1", "v2", "v3"];
    let mut before: Vec<ArrayRef> = Vec::new();
    for n in 1..=4 {
        let m = dict_message(&mut tx, &all[..n], n as u64);
        assert_eq!(bodies(s.decode(&m).unwrap()), [all[n - 1], "v0"]);
        let now = s.ipc().chunks(ty::LOGS, 0);
        assert_eq!(now.len(), n);
        for (a, b) in before.iter().zip(&now) {
            assert!(Arc::ptr_eq(a, b), "an earlier chunk was replaced");
        }
        before = now;
    }
    assert!(s.ipc().dictionary_bytes() > 0);
}

#[test]
fn replacement_dictionaries_drop_the_old_chunks() {
    let mut s = logs_stream();
    let mut tx = Tx::new(ty::LOGS, "1");
    let m = dict_message(&mut tx, &["a", "b", "c"], 1);
    s.decode(&m).unwrap();
    let big = s.ipc().dictionary_bytes();
    // Not an extension of the old values, so the writer replaces them.
    let m = dict_message(&mut tx, &["z"], 2);
    assert_eq!(bodies(s.decode(&m).unwrap()), ["z", "z"]);
    assert_eq!(s.ipc().chunks(ty::LOGS, 0).len(), 1);
    assert!(s.ipc().dictionary_bytes() < big);
    // A writer that always replaces.
    let mut s = logs_stream();
    let mut tx = Tx::new(ty::LOGS, "1").replacing();
    for n in 1..=3 {
        let m = dict_message(&mut tx, &["a", "b", "c"][..n], n as u64);
        s.decode(&m).unwrap();
        assert_eq!(s.ipc().chunks(ty::LOGS, 0).len(), 1);
    }
}

#[test]
fn a_new_schema_id_starts_the_payload_type_again() {
    let mut s = logs_stream();
    let mut tx = Tx::new(ty::LOGS, "1");
    s.decode(&dict_message(&mut tx, &["a", "b"], 1)).unwrap();
    assert!(s.ipc().dictionary_bytes() > 0);
    // Same type, new schema id, and a schema without a dictionary.
    let root = rb(vec![(fld("id", &u16s(&[0])), u16s(&[0])), {
        let a = strct(cols(&[("type", u8s(&[1])), ("str", strs(&[Some("n")]))]));
        (fld("body", &a), a)
    }]);
    let m = msg(2, &[Tx::new(ty::LOGS, "2").send(&root)]);
    assert_eq!(bodies(s.decode(&m).unwrap()), ["n"]);
    assert_eq!(s.ipc().dictionary_bytes(), 0);
    // Back to the first schema id: a stream that starts again, with its schema.
    let m = dict_message(&mut Tx::new(ty::LOGS, "1"), &["q"], 3);
    assert_eq!(bodies(s.decode(&m).unwrap()), ["q", "q"]);
}

#[test]
fn a_batch_without_the_next_schema_is_invalid() {
    let mut tx = Tx::new(ty::LOGS, "1");
    let _first = dict_message(&mut tx, &["a"], 1);
    let second = dict_message(&mut tx, &["a", "b"], 2);
    // The second message continues a stream the decoder never saw.
    assert_eq!(kind(logs_stream().decode(&second)), ErrorKind::Invalid);
}

// ---- traces with every payload type ----

fn spans_message(zstd: bool) -> (Vec<u8>, ExportTraceServiceRequest) {
    let t1: &[u8] = &[1; 16];
    let t2: &[u8] = &[2; 16];
    let s1: &[u8] = &[1; 8];
    let s2: &[u8] = &[2; 8];
    let z8: &[u8] = &[0; 8];
    let root = rb(vec![
        (fld("id", &u16s(&[0])), u16s(&[0, 1])),
        {
            let a = strct(cols(&[("id", u16s(&[0, 0]))]));
            (fld("resource", &a), a)
        },
        {
            let a = strct(cols(&[("id", u16s(&[0, 0]))]));
            (fld("scope", &a), a)
        },
        {
            let a = ts(&[1000, 2000], None);
            (fld("start_time_unix_nano", &a), a)
        },
        {
            let a: ArrayRef = Arc::new(DurationNanosecondArray::from(vec![50, 70]));
            (fld("duration_time_unix_nano", &a), a)
        },
        (fld("trace_id", &fixed(&[t1])), fixed(&[t1, t2])),
        (fld("span_id", &fixed(&[s1])), fixed(&[s1, s2])),
        (fld("parent_span_id", &fixed(&[s1])), fixed(&[z8, s1])),
        (fld("name", &strs(&[])), strs(&[Some("one"), Some("two")])),
        (fld("kind", &i32s(&[1])), i32s(&[2, 3])),
        {
            let a = strct(cols(&[
                ("code", i32s(&[0, 2])),
                ("status_message", strs(&[None, Some("bad")])),
            ]));
            (fld("status", &a), a)
        },
    ]);
    let res_attrs = rb(cols(&[
        ("parent_id", u16s(&[0])),
        ("key", strs(&[Some("r")])),
        ("type", u8s(&[1])),
        ("str", strs(&[Some("rv")])),
    ]));
    let scope_attrs = rb(cols(&[
        ("parent_id", u16s(&[0])),
        ("key", strs(&[Some("sc")])),
        ("type", u8s(&[2])),
        ("int", i64s(&[Some(4)])),
    ]));
    let attrs = |parent: &[u32], key: &'static str, v: &[&'static str]| {
        let n = parent.len();
        rb(cols(&[
            ("parent_id", u32s(parent)),
            ("key", strs(&vec![Some(key); n])),
            ("type", u8s(&vec![1; n])),
            ("str", strs(&v.iter().map(|s| Some(*s)).collect::<Vec<_>>())),
        ]))
    };
    // Parent ids are a quasi-delta: a row that repeats its predecessor's key,
    // type and value is stored as the difference.
    let span_attrs = attrs(&[0, 1], "sa", &["x", "y"]);
    // Events: name "a" for span 0, "a" again for span 1 (delta 1), then "b".
    let events = rb(cols(&[
        ("id", u32s(&[0, 1, 1])),
        ("parent_id", u16s(&[0, 1, 1])),
        ("time_unix_nano", ts(&[10, 20, 30], None)),
        ("name", strs(&[Some("a"), Some("a"), Some("b")])),
        ("dropped_attributes_count", u32s(&[0, 0, 3])),
    ]));
    let event_attrs = attrs(&[2], "ea", &["ev"]);
    let links = rb(cols(&[
        ("id", u32s(&[0])),
        ("parent_id", u16s(&[1])),
        ("trace_id", fixed(&[t2])),
        ("span_id", fixed(&[s2])),
        ("trace_state", strs(&[Some("ts=1")])),
        ("flags", u32s(&[9])),
    ]));
    let link_attrs = attrs(&[0], "la", &["lv"]);
    let m = msg(
        3,
        &[
            Tx::new(ty::SPANS, "1").zstd(zstd).send(&root),
            Tx::new(ty::RESOURCE_ATTRS, "1").zstd(zstd).send(&res_attrs),
            Tx::new(ty::SCOPE_ATTRS, "1").zstd(zstd).send(&scope_attrs),
            Tx::new(ty::SPAN_ATTRS, "1").zstd(zstd).send(&span_attrs),
            Tx::new(ty::SPAN_EVENTS, "1").zstd(zstd).send(&events),
            Tx::new(ty::SPAN_EVENT_ATTRS, "1")
                .zstd(zstd)
                .send(&event_attrs),
            Tx::new(ty::SPAN_LINKS, "1").zstd(zstd).send(&links),
            Tx::new(ty::SPAN_LINK_ATTRS, "1")
                .zstd(zstd)
                .send(&link_attrs),
        ],
    );
    let ev = |t: u64, n: &str, attrs: Vec<KeyValue>, d: u32| Event {
        time_unix_nano: t,
        name: n.into(),
        attributes: attrs,
        dropped_attributes_count: d,
    };
    let span =
        |tid: &[u8], sid: &[u8], parent: &[u8], name: &str, kind: i32, start: u64, dur: u64| Span {
            trace_id: tid.to_vec(),
            span_id: sid.to_vec(),
            parent_span_id: parent.to_vec(),
            name: name.into(),
            kind,
            start_time_unix_nano: start,
            end_time_unix_nano: start + dur,
            status: Some(Status::default()),
            ..Default::default()
        };
    let mut a = span(t1, s1, &[], "one", 2, 1000, 50);
    a.attributes = vec![kv("sa", sv("x"))];
    a.events = vec![ev(10, "a", vec![], 0)];
    let mut b = span(t2, s2, s1, "two", 3, 2000, 70);
    b.attributes = vec![kv("sa", sv("y"))];
    b.events = vec![
        ev(20, "a", vec![], 0),
        ev(30, "b", vec![kv("ea", sv("ev"))], 3),
    ];
    b.links = vec![Link {
        trace_id: t2.to_vec(),
        span_id: s2.to_vec(),
        trace_state: "ts=1".into(),
        attributes: vec![kv("la", sv("lv"))],
        dropped_attributes_count: 0,
        flags: 9,
    }];
    b.status = Some(Status {
        message: "bad".into(),
        code: 2,
    });
    let want = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![kv("r", sv("rv"))],
                ..Default::default()
            }),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    attributes: vec![kv("sc", Value::IntValue(4))],
                    ..Default::default()
                }),
                spans: vec![a, b],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    (m, want)
}

fn traces_stream() -> Stream {
    Stream::new(Signal::Traces, Limits::default())
}

#[test]
fn traces_decode_with_every_payload_type() {
    for zstd in [false, true] {
        let (m, want) = spans_message(zstd);
        let b = traces_stream().decode(&m).unwrap();
        assert_eq!(b.rows(), 2);
        assert_eq!(out_traces(b), want);
    }
}

// ---- measure, otlp_len and splitting ----

#[test]
fn measure_otlp_len_and_requests_agree() {
    let (m, _) = spans_message(true);
    let s = traces_stream();
    let declared = s.measure(&m).unwrap();
    assert!(declared > 0);
    let b = traces_stream().decode(&m).unwrap();
    let total = b.otlp_len();
    let one: Vec<_> = built(b, usize::MAX).map(Result::unwrap).collect();
    assert_eq!(one.len(), 1);
    assert_eq!(one[0].len() as u64, total);

    // Splitting: every request is a valid export request, holds whole rows,
    // stays under the target unless it is a single row, and together they hold
    // every row.
    for target in [0usize, 1, 100, 150, 200, 1000] {
        let b = traces_stream().decode(&m).unwrap();
        let reqs: Vec<_> = built(b, target).map(Result::unwrap).collect();
        let mut spans = 0;
        for r in &reqs {
            let d = ExportTraceServiceRequest::decode(&**r).unwrap();
            let n: usize = d
                .resource_spans
                .iter()
                .flat_map(|r| &r.scope_spans)
                .map(|s| s.spans.len())
                .sum();
            assert!(n >= 1);
            assert!(r.len() <= target || n == 1, "target {target}");
            spans += n;
        }
        assert_eq!(spans, 2);
    }
}

#[test]
fn rows_of_a_split_batch_keep_their_order() {
    let (m, want) = logs_message(&Variant {
        dict: false,
        zstd: false,
        zone: None,
    });
    let b = logs_stream().decode(&m).unwrap();
    let mut times = Vec::new();
    for r in built(b, 1) {
        let d = ExportLogsServiceRequest::decode(&*r.unwrap()).unwrap();
        for rl in &d.resource_logs {
            for sl in &rl.scope_logs {
                times.extend(sl.log_records.iter().map(|r| r.time_unix_nano));
            }
        }
    }
    assert_eq!(times, [100, 200, 300]);
    let _ = want;
}

#[test]
fn an_empty_batch_has_no_requests() {
    // No root payload.
    let (m, _) = logs_message(&Variant {
        dict: false,
        zstd: false,
        zone: None,
    });
    let mut s = logs_stream();
    let _ = s.measure(&m).unwrap();
    let only_attrs = {
        let a = rb(cols(&[
            ("parent_id", u16s(&[0])),
            ("key", strs(&[Some("k")])),
            ("type", u8s(&[1])),
            ("str", strs(&[Some("v")])),
        ]));
        msg(5, &[Tx::new(ty::LOG_ATTRS, "1").send(&a)])
    };
    let b = s.decode(&only_attrs).unwrap();
    assert_eq!((b.batch_id(), b.rows(), b.otlp_len()), (5, 0, 0));
    assert_eq!(built(b, 10).count(), 0);
    // A root with zero rows is the same.
    let root = rb(vec![(fld("id", &u16s(&[])), u16s(&[]))]);
    let b = logs_stream()
        .decode(&msg(6, &[Tx::new(ty::LOGS, "1").send(&root)]))
        .unwrap();
    assert_eq!((b.rows(), b.otlp_len()), (0, 0));
    assert_eq!(built(b, 10).count(), 0);
    // And a message with no payloads.
    let b = logs_stream().decode(&msg(8, &[])).unwrap();
    assert_eq!((b.batch_id(), b.rows()), (8, 0));
}

// ---- refused input ----

fn kind<T: std::fmt::Debug>(r: Result<T, Error>) -> ErrorKind {
    r.unwrap_err().kind()
}

#[test]
fn wrong_duplicate_and_unknown_payload_types_are_invalid() {
    let (m, _) = logs_message(&Variant {
        dict: false,
        zstd: false,
        zone: None,
    });
    assert_eq!(kind(traces_stream().decode(&m)), ErrorKind::Invalid);
    let root = rb(cols(&[("id", u16s(&[0]))]));
    let a = Tx::new(ty::LOGS, "1").send(&root);
    let dup = msg(1, &[a.clone(), a.clone()]);
    assert_eq!(kind(logs_stream().decode(&dup)), ErrorKind::Invalid);
    for t in [0, 3, 10, 26, 46, 999, -1] {
        let mut x = a.clone();
        x.0 = t;
        assert_eq!(
            kind(logs_stream().decode(&msg(1, &[x]))),
            ErrorKind::Invalid,
            "{t}"
        );
    }
}

#[test]
fn a_failed_stream_stays_failed() {
    let mut s = logs_stream();
    assert!(s.decode(&[0xff, 0xff]).is_err());
    let (m, _) = logs_message(&Variant {
        dict: false,
        zstd: false,
        zone: None,
    });
    assert!(s.decode(&m).is_err());
    assert!(s.measure(&m).is_err());
}

#[test]
fn unknown_flat_columns_are_ignored_and_unknown_nested_ones_are_not() {
    let mk = |extra: (Field, ArrayRef)| {
        let root = rb(vec![
            (fld("id", &u16s(&[0])), u16s(&[0])),
            (fld("severity_number", &i32s(&[4])), i32s(&[4])),
            extra,
        ]);
        msg(1, &[Tx::new(ty::LOGS, "1").send(&root)])
    };
    let flat = (fld("zzz", &strs(&[])), strs(&[Some("q")]));
    let b = logs_stream().decode(&mk(flat)).unwrap();
    assert_eq!(b.rows(), 1);
    let nested = strct(cols(&[("a", u8s(&[1]))]));
    let nested = (fld("zzz", &nested), nested);
    assert_eq!(kind(logs_stream().decode(&mk(nested))), ErrorKind::Invalid);
}

#[test]
fn wrong_types_and_ranges_are_invalid() {
    let one = |c: Vec<(Field, ArrayRef)>| {
        let root = rb(c);
        msg(1, &[Tx::new(ty::LOGS, "1").send(&root)])
    };
    // A known column with a type the model does not allow.
    let m = one(vec![(
        fld("severity_number", &strs(&[])),
        strs(&[Some("x")]),
    )]);
    assert_eq!(kind(logs_stream().decode(&m)), ErrorKind::Invalid);
    // A zone that is not UTC.
    let m = one(vec![(
        fld("time_unix_nano", &ts(&[1], Some("Europe/Paris"))),
        ts(&[1], Some("Europe/Paris")),
    )]);
    assert_eq!(kind(logs_stream().decode(&m)), ErrorKind::Invalid);
    // A time before the epoch is the time 2^64 - 1, bit for bit, as the
    // reference reads it.
    let m = one(vec![(
        fld("time_unix_nano", &ts(&[-1], None)),
        ts(&[-1], None),
    )]);
    let logs = out_logs(logs_stream().decode(&m).unwrap());
    assert_eq!(
        logs.resource_logs[0].scope_logs[0].log_records[0].time_unix_nano,
        u64::MAX
    );
    // Two rows with the same id.
    let m = one(vec![(plain("id", &u16s(&[1, 1])), u16s(&[1, 1]))]);
    assert_eq!(kind(logs_stream().decode(&m)), ErrorKind::Invalid);
    // An encoding the column does not allow.
    let bad =
        fld("id", &u16s(&[1])).with_metadata([("encoding".to_string(), "quasidelta".to_string())]);
    let m = one(vec![(bad, u16s(&[1]))]);
    assert_eq!(kind(logs_stream().decode(&m)), ErrorKind::Invalid);
    // A value type above 7.
    let root = rb(cols(&[("id", u16s(&[0]))]));
    let attrs = rb(cols(&[
        ("parent_id", u16s(&[0])),
        ("key", strs(&[Some("k")])),
        ("type", u8s(&[8])),
    ]));
    let m = msg(
        1,
        &[
            Tx::new(ty::LOGS, "1").send(&root),
            Tx::new(ty::LOG_ATTRS, "1").send(&attrs),
        ],
    );
    assert_eq!(kind(logs_stream().decode(&m)), ErrorKind::Invalid);
    // A map value with no serialized form, and with bytes after the value.
    for ser in [None, Some(&[0xa0u8, 0x00][..]), Some(&[0xc0u8, 0x01][..])] {
        let attrs = rb(cols(&[
            ("parent_id", u16s(&[0])),
            ("key", strs(&[Some("k")])),
            ("type", u8s(&[5])),
            ("ser", bins(&[ser])),
        ]));
        let m = msg(
            1,
            &[
                Tx::new(ty::LOGS, "1").send(&root),
                Tx::new(ty::LOG_ATTRS, "1").send(&attrs),
            ],
        );
        assert_eq!(kind(logs_stream().decode(&m)), ErrorKind::Invalid);
    }
}

/// The encapsulated messages of an IPC stream, each with its framing.
fn frames(mut b: &[u8]) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let before = b;
        if ipc::next_frame(&mut b).unwrap().is_none() {
            break;
        }
        out.push(before[..before.len() - b.len()].to_vec());
    }
    out
}

#[test]
fn a_dictionary_key_past_its_values_is_invalid() {
    let mut a = Tx::new(ty::LOGS, "1");
    let mut b = Tx::new(ty::LOGS, "1");
    let small = frames(&dict_message_record(&mut a, &["x"]));
    let large = frames(&dict_message_record(&mut b, &["x", "y", "z"]));
    // The schema and the one-value dictionary of one stream, then a record
    // batch whose keys need three values.
    let mut rec = small[0].clone();
    rec.extend_from_slice(&small[1]);
    rec.extend_from_slice(&large[2]);
    let m = msg(1, &[(ty::LOGS, "1".to_string(), rec)]);
    assert_eq!(kind(logs_stream().decode(&m)), ErrorKind::Invalid);
    // The same record batch with its own dictionary is fine.
    let ok = msg(1, &[(ty::LOGS, "1".to_string(), large.concat())]);
    assert!(logs_stream().decode(&ok).is_ok());
}

// ---- limits ----

/// The smallest value in `0..=hi` for which `ok` holds (`ok` is monotone).
fn threshold(hi: u64, ok: impl Fn(u64) -> bool) -> u64 {
    assert!(ok(hi), "the limit never accepts");
    let (mut lo, mut hi) = (0, hi);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if ok(mid) {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    lo
}

/// Checks that exactly `at` passes the bound and `at - 1` is refused as too large.
fn bound(at: u64, set: impl Fn(&mut Limits, u64), m: &[u8]) {
    let run = |n: u64| {
        let mut l = Limits::default();
        set(&mut l, n);
        Stream::new(Signal::Logs, l).decode(m).map(|_| ())
    };
    assert!(run(at).is_ok(), "{at} should pass");
    assert_eq!(
        run(at - 1).unwrap_err().kind(),
        ErrorKind::TooLarge,
        "{} should fail",
        at - 1
    );
}

fn plain_logs() -> Vec<u8> {
    logs_message(&Variant {
        dict: true,
        zstd: false,
        zone: None,
    })
    .0
}

#[test]
fn counted_bounds_pass_at_the_bound_and_fail_one_over() {
    let m = plain_logs();
    bound(3, |l, n| l.max_payloads = n as usize, &m);
    bound(3, |l, n| l.max_root_rows = n, &m);
    // The log attributes table has the most child rows.
    bound(3, |l, n| l.max_child_rows = n, &m);
}

#[test]
fn byte_bounds_pass_at_the_bound_and_fail_one_over() {
    let m = plain_logs();
    let declared = ipc_bytes(&logs_stream(), &m);
    bound(declared, |l, n| l.max_ipc_bytes = n, &m);
    // measure refuses what the limit refuses, before decoding.
    let l = Limits {
        max_ipc_bytes: declared - 1,
        ..Limits::default()
    };
    assert_eq!(
        kind(Stream::new(Signal::Logs, l).measure(&m)),
        ErrorKind::TooLarge
    );

    let mut s = logs_stream();
    s.decode(&m).unwrap();
    let held = s.ipc().dictionary_bytes();
    assert!(held > 0);
    bound(held, |l, n| l.max_dictionary_bytes = n, &m);

    // The largest schema of the message.
    let ok = |n: u64| {
        let l = Limits {
            max_schema_bytes: n,
            ..Limits::default()
        };
        Stream::new(Signal::Logs, l).decode(&m).is_ok()
    };
    let t = threshold(1 << 20, ok);
    assert!(t > 0);
    bound(t, |l, n| l.max_schema_bytes = n, &m);
}

#[test]
fn the_row_bound_is_the_largest_row() {
    let m = plain_logs();
    let ok = |n: u64| {
        let l = Limits {
            max_row_bytes: n,
            ..Limits::default()
        };
        Stream::new(Signal::Logs, l).decode(&m).is_ok()
    };
    let t = threshold(1 << 20, ok);
    assert!(t > 0);
    bound(t, |l, n| l.max_row_bytes = n, &m);
}

#[test]
fn chunk_bound_counts_a_replacement_and_its_deltas() {
    let run = |limit: usize, messages: usize| {
        let l = Limits {
            max_dictionary_chunks: limit,
            ..Limits::default()
        };
        let mut s = Stream::new(Signal::Logs, l);
        let mut tx = Tx::new(ty::LOGS, "1");
        let all = ["a", "b", "c", "d", "e"];
        let mut last = Ok(());
        for n in 1..=messages {
            last = s
                .decode(&dict_message(&mut tx, &all[..n], n as u64))
                .map(|_| ());
            if last.is_err() {
                break;
            }
        }
        last
    };
    assert!(run(5, 5).is_ok());
    assert_eq!(run(4, 5).unwrap_err().kind(), ErrorKind::TooLarge);
}

fn nested_slices(depth: usize) -> Vec<u8> {
    let mut v = vec![0x81; depth - 1];
    v.push(0x80);
    v
}

fn with_ser(ser: &[u8]) -> Vec<u8> {
    let root = rb(cols(&[("id", u16s(&[0]))]));
    let attrs = rb(cols(&[
        ("parent_id", u16s(&[0])),
        ("key", strs(&[Some("k")])),
        ("type", u8s(&[6])),
        ("ser", bins(&[Some(ser)])),
    ]));
    msg(
        1,
        &[
            Tx::new(ty::LOGS, "1").send(&root),
            Tx::new(ty::LOG_ATTRS, "1").send(&attrs),
        ],
    )
}

#[test]
fn cbor_bounds_pass_at_the_bound_and_fail_one_over() {
    let d = Limits::default();
    assert_eq!(d.max_cbor_depth, 32);
    let deep = |n: usize| {
        logs_stream()
            .decode(&with_ser(&nested_slices(n)))
            .map(|_| ())
    };
    assert!(deep(32).is_ok());
    assert_eq!(deep(33).unwrap_err().kind(), ErrorKind::TooLarge);

    // An array of 100 000 values is fine and 100 001 are too many, counting
    // the array itself.
    let flat = |n: usize| {
        let mut v = vec![0x9f];
        v.extend(std::iter::repeat_n(0x01, n));
        v.push(0xff);
        logs_stream().decode(&with_ser(&v)).map(|_| ())
    };
    assert!(flat(99_999).is_ok());
    assert_eq!(flat(100_000).unwrap_err().kind(), ErrorKind::TooLarge);
}

#[test]
fn a_cbor_container_cannot_claim_more_than_the_input_holds() {
    // A definite array of 4 billion values in 5 bytes.
    let ser = [0x9a, 0xff, 0xff, 0xff, 0xff];
    assert_eq!(
        kind(logs_stream().decode(&with_ser(&ser))),
        ErrorKind::Invalid
    );
}

#[test]
fn shared_resources_are_in_the_plan_before_anything_is_built() {
    // Rows alternate between two resources, so each row opens a group that
    // carries the resource and its large attribute again.
    let n = 40usize;
    let ids: Vec<u16> = (0..n).map(|i| (i % 2) as u16).collect();
    let root = rb(vec![
        (
            plain("id", &u16s(&[])),
            u16s(&(0..n as u16).collect::<Vec<_>>()),
        ),
        {
            let a = strct(vec![(plain("id", &u16s(&[])), u16s(&ids))]);
            (fld("resource", &a), a)
        },
    ]);
    let big = "x".repeat(1000);
    let attrs = rb(cols(&[
        ("parent_id", u16s(&[0])),
        ("key", strs(&[Some("k")])),
        ("type", u8s(&[1])),
        ("str", strs(&[Some(&big)])),
    ]));
    let m = msg(
        1,
        &[
            Tx::new(ty::LOGS, "1").send(&root),
            Tx::new(ty::RESOURCE_ATTRS, "1").send(&attrs),
        ],
    );
    let b = logs_stream().decode(&m).unwrap();
    let p = b.plan(usize::MAX);
    assert_eq!(p.requests, 1);
    assert!(p.total_bytes > 20 * 1000);
    let all: Vec<_> = built(b, usize::MAX).map(Result::unwrap).collect();
    assert_eq!(all[0].len() as u64, p.total_bytes);
}

#[test]
fn a_schema_over_its_limit_is_refused_before_it_is_converted() {
    let m = plain_logs();
    let l = Limits {
        max_schema_bytes: 100,
        ..Limits::default()
    };
    let s = || Stream::new(Signal::Logs, l.clone());
    assert_eq!(kind(s().measure(&m)), ErrorKind::TooLarge);
    assert_eq!(kind(s().decode(&m)), ErrorKind::TooLarge);
}

#[test]
fn the_default_schema_limit_is_far_above_every_reference_schema() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let mut largest = 0;
    for e in std::fs::read_dir(dir).unwrap() {
        let Ok(stream) = std::fs::read(e.unwrap().path().join("stream.bin")) else {
            continue;
        };
        let mut rest = &stream[..];
        while !rest.is_empty() {
            let n = u32::from_le_bytes(rest[..4].try_into().unwrap()) as usize;
            for p in wire::parse(&rest[4..4 + n], 64).unwrap().payloads {
                let mut r = p.record;
                while let Some(f) = ipc::next_frame(&mut r).unwrap() {
                    if let Some(fb) = f.msg.header_as_schema() {
                        largest = largest.max(schema::cost(&fb));
                    }
                }
            }
            rest = &rest[4 + n..];
        }
    }
    eprintln!("the largest schema of the fixtures holds {largest} bytes as counted");
    assert!(largest > 0 && 100 * largest < Limits::default().max_schema_bytes);
}

// ---- what the reference reads ----

/// Logs with ids `ids` and two attribute rows with parent ids `parents`, each
/// with `cols` for the value; the parent ids are quasi-delta coded. Returns
/// the number of attributes of each log record, in row order.
fn attributes_per_record(
    ids: &[u16],
    parents: &[u16],
    t: u8,
    cols: &[(&str, ArrayRef)],
) -> Vec<usize> {
    let root = rb(vec![(fld("id", &u16s(&[])), u16s(ids))]);
    let mut c = vec![
        (fld("parent_id", &u16s(&[])), u16s(parents)),
        (fld("key", &strs(&[])), strs(&[Some("k"), Some("k")])),
        (fld("type", &u8s(&[])), u8s(&[t, t])),
    ];
    c.extend(cols.iter().map(|(n, a)| (fld(n, a), a.clone())));
    let m = msg(
        1,
        &[
            Tx::new(ty::LOGS, "1").send(&root),
            Tx::new(ty::LOG_ATTRS, "1").send(&rb(c)),
        ],
    );
    let logs = out_logs(logs_stream().decode(&m).unwrap());
    logs.resource_logs[0].scope_logs[0]
        .log_records
        .iter()
        .map(|r| r.attributes.len())
        .collect()
}

#[test]
fn a_null_value_equals_a_null_and_the_zero_of_its_kind() {
    // The second row stores a difference of 0: when its key, type and value
    // equal the first row's it has the same parent, log record 1; otherwise
    // the 0 is a parent id of its own, log record 0.
    let none: Option<&[u8]> = None;
    let cases = vec![
        (1, vec![("str", strs(&[None, None]))], true),
        (1, vec![("str", strs(&[None, Some("")]))], true),
        (1, vec![], true),
        (1, vec![("str", strs(&[None, Some("x")]))], false),
        (2, vec![("int", i64s(&[None, None]))], true),
        (2, vec![("int", i64s(&[None, Some(0)]))], true),
        (2, vec![], true),
        (2, vec![("int", i64s(&[None, Some(1)]))], false),
        (3, vec![("double", f64s(&[None, None]))], true),
        (3, vec![("double", f64s(&[Some(0.0), None]))], true),
        (3, vec![], true),
        (
            3,
            vec![("double", f64s(&[Some(f64::NAN), Some(f64::NAN)]))],
            false,
        ),
        (4, vec![("bool", bools(&[None, None]))], true),
        (4, vec![("bool", bools(&[None, Some(false)]))], true),
        (4, vec![], true),
        (4, vec![("bool", bools(&[None, Some(true)]))], false),
        (7, vec![("bytes", bins(&[none, none]))], true),
        (7, vec![("bytes", bins(&[Some(&[][..]), none]))], true),
        (7, vec![], true),
        (7, vec![("bytes", bins(&[none, Some(&[0][..])]))], false),
        // Maps, slices and empty values never continue a run.
        (0, vec![], false),
    ];
    for (t, cols, same) in cases {
        let want = if same { vec![0, 2] } else { vec![1, 1] };
        let what = format!(
            "type {t}, {:?}",
            cols.iter().map(|c| c.0).collect::<Vec<_>>()
        );
        assert_eq!(
            attributes_per_record(&[0, 1], &[1, 0], t, &cols),
            want,
            "{what}"
        );
    }
}

#[test]
fn sixteen_bit_ids_and_parent_ids_wrap_at_sixteen_bits() {
    // Log ids 1 and 1 + 65535, which wraps to 0; attribute parents 65535 and
    // 65535 + 2, which wraps to 1: the second attribute is on the first log
    // record, the first is on none.
    let cols = [("str", strs(&[Some("v"), Some("v")]))];
    assert_eq!(
        attributes_per_record(&[1, 65535], &[65535, 2], 1, &cols),
        [1, 0]
    );
}

// ---- hostile bytes ----

#[test]
fn every_truncation_is_an_error_or_valid_output() {
    let (m, _) = spans_message(true);
    for cut in 0..m.len() {
        let mut s = traces_stream();
        if let Ok(b) = s.decode(&m[..cut]) {
            for r in built(b, 100) {
                let _ = r;
            }
        }
        let _ = traces_stream().measure(&m[..cut]);
    }
    let (m, _) = logs_message(&Variant {
        dict: true,
        zstd: true,
        zone: None,
    });
    for cut in 0..m.len() {
        if let Ok(b) = logs_stream().decode(&m[..cut]) {
            for r in built(b, 100) {
                let _ = r;
            }
        }
    }
}

#[test]
fn every_flipped_byte_is_an_error_or_valid_output() {
    let msgs = [
        spans_message(false).0,
        spans_message(true).0,
        logs_message(&Variant {
            dict: true,
            zstd: false,
            zone: None,
        })
        .0,
        attr_kinds_message(&[0xbf, 0x61, b'a', 0x01, 0xff], &[0x9f, 0x01, 0xff]),
    ];
    // One thread per message and mask: the cases are independent.
    std::thread::scope(|sc| {
        for (k, m) in msgs.iter().enumerate() {
            let signal = if k < 2 { Signal::Traces } else { Signal::Logs };
            for mask in [0xffu8, 0x01, 0x80] {
                sc.spawn(move || {
                    for at in 0..m.len() {
                        let mut x = m.clone();
                        x[at] ^= mask;
                        if let Ok(b) = Stream::new(signal, Limits::default()).decode(&x) {
                            for r in built(b, 100) {
                                let _ = r;
                            }
                        }
                    }
                });
            }
        }
    });
}

#[test]
fn hostile_ipc_framing_is_invalid() {
    let root = rb(cols(&[("id", u16s(&[0]))]));
    let (t, id, good) = Tx::new(ty::LOGS, "1").send(&root);
    let with = |rec: Vec<u8>| msg(1, &[(t, id.clone(), rec)]);
    // Bytes after the end-of-stream marker.
    let mut x = good.clone();
    x.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0]);
    assert!(logs_stream().decode(&with(x)).is_ok());
    let mut x = good.clone();
    x.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0, 1]);
    assert_eq!(kind(logs_stream().decode(&with(x))), ErrorKind::Invalid);
    // A metadata length that runs past the payload.
    let mut x = good.clone();
    x[4] = 0xff;
    assert!(logs_stream().decode(&with(x)).is_err());
    // A negative metadata length.
    let x = vec![0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff];
    assert_eq!(kind(logs_stream().decode(&with(x))), ErrorKind::Invalid);
    // A payload with no messages.
    assert_eq!(
        kind(logs_stream().decode(&with(vec![]))),
        ErrorKind::Invalid
    );
    // Not a protobuf message at all.
    assert_eq!(
        kind(logs_stream().decode(&[0x0a, 0xff, 0xff])),
        ErrorKind::Invalid
    );
}

mod metrics;

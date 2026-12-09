//! The series id: what it ignores, what it depends on, and its frozen values.

mod common;
#[path = "common/metrics_wire.rs"]
mod mw;

use common::*;
use mw::*;
use nwdb_core::BatchLimits;
use nwdb_otlp::MetricDecoder;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, KeyValue, KeyValueList, any_value::Value,
};
use opentelemetry_proto::tonic::metrics::v1::{ResourceMetrics, ScopeMetrics};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use std::collections::HashSet;

/// One metric of one point, with every part of the identity (and some that
/// are not) as a field.
#[derive(Clone)]
struct Spec {
    res_attrs: Vec<KeyValue>,
    scope_name: String,
    scope_version: String,
    scope_attrs: Vec<KeyValue>,
    name: String,
    unit: String,
    /// g, s, h, e or q
    kind: char,
    temporality: i32,
    monotonic: bool,
    attrs: Vec<KeyValue>,
    description: String,
    metadata: Vec<KeyValue>,
    res_schema: String,
    scope_schema: String,
    res_dropped: u32,
    scope_dropped: u32,
    time: u64,
    start: u64,
    value: i64,
    exemplar: bool,
}

fn base() -> Spec {
    Spec {
        res_attrs: vec![sattr("service.name", "svc"), sattr("host", "h1")],
        scope_name: "lib".into(),
        scope_version: "1.2".into(),
        scope_attrs: vec![sattr("s1", "a"), sattr("s2", "b")],
        name: "requests".into(),
        unit: "1".into(),
        kind: 's',
        temporality: CUMULATIVE,
        monotonic: true,
        attrs: vec![sattr("route", "/a"), sattr("code", "200")],
        description: "d".into(),
        metadata: vec![],
        res_schema: String::new(),
        scope_schema: String::new(),
        res_dropped: 0,
        scope_dropped: 0,
        time: T0,
        start: T0 - 10,
        value: 1,
        exemplar: false,
    }
}

fn build(s: &Spec) -> ExportMetricsServiceRequest {
    let t = s.time;
    let mut m = match s.kind {
        'g' => gauge(&s.name, vec![int_point(t, s.value)]),
        's' => sum(
            &s.name,
            s.temporality,
            s.monotonic,
            vec![int_point(t, s.value)],
        ),
        'h' => hist(&s.name, s.temporality, vec![hist_point(t, &[1.0], &[1, 2])]),
        'e' => exp(&s.name, s.temporality, vec![exp_point(t, 0, 0, &[1, 2])]),
        _ => summary(&s.name, vec![summary_point(t, &[(0.5, 1.0)])]),
    };
    m.unit = s.unit.clone();
    m.description = s.description.clone();
    m.metadata = s.metadata.clone();
    use opentelemetry_proto::tonic::metrics::v1::metric::Data;
    match m.data.as_mut().unwrap() {
        Data::Gauge(g) => {
            let p = &mut g.data_points[0];
            p.attributes = s.attrs.clone();
            p.start_time_unix_nano = s.start;
            if s.exemplar {
                p.exemplars = vec![exemplar_of(1, 1.0)];
            }
        }
        Data::Sum(g) => {
            let p = &mut g.data_points[0];
            p.attributes = s.attrs.clone();
            p.start_time_unix_nano = s.start;
            if s.exemplar {
                p.exemplars = vec![exemplar_of(1, 1.0)];
            }
        }
        Data::Histogram(g) => {
            g.data_points[0].attributes = s.attrs.clone();
            g.data_points[0].start_time_unix_nano = s.start;
        }
        Data::ExponentialHistogram(g) => {
            g.data_points[0].attributes = s.attrs.clone();
            g.data_points[0].start_time_unix_nano = s.start;
        }
        Data::Summary(g) => {
            g.data_points[0].attributes = s.attrs.clone();
            g.data_points[0].start_time_unix_nano = s.start;
        }
    }
    request(vec![ResourceMetrics {
        resource: Some(Resource {
            attributes: s.res_attrs.clone(),
            dropped_attributes_count: s.res_dropped,
            ..Default::default()
        }),
        scope_metrics: vec![ScopeMetrics {
            scope: Some(
                opentelemetry_proto::tonic::common::v1::InstrumentationScope {
                    name: s.scope_name.clone(),
                    version: s.scope_version.clone(),
                    attributes: s.scope_attrs.clone(),
                    dropped_attributes_count: s.scope_dropped,
                },
            ),
            metrics: vec![m],
            schema_url: s.scope_schema.clone(),
        }],
        schema_url: s.res_schema.clone(),
    }])
}

fn id(req: &ExportMetricsServiceRequest) -> [u8; 16] {
    let (batches, s) = MetricDecoder::new(BatchLimits::DEFAULT)
        .decode_with_stats(&req.encode_to_vec())
        .unwrap();
    assert_eq!((s.rows, s.rejected), (1, 0));
    ids_of(&batches)[0]
}

fn id_of(s: &Spec) -> [u8; 16] {
    id(&build(s))
}

fn with(f: impl FnOnce(&mut Spec)) -> Spec {
    let mut s = base();
    f(&mut s);
    s
}

#[test]
fn series_id_ignores_attribute_order_description_and_schema_urls() {
    let want = id_of(&base());
    let same: Vec<(&str, Spec)> = vec![
        ("point attribute order", with(|s| s.attrs.reverse())),
        ("resource attribute order", with(|s| s.res_attrs.reverse())),
        ("scope attribute order", with(|s| s.scope_attrs.reverse())),
        ("description", with(|s| s.description = "another".into())),
        ("no description", with(|s| s.description.clear())),
        ("metadata", with(|s| s.metadata = vec![sattr("m", "x")])),
        (
            "resource schema url",
            with(|s| s.res_schema = "https://a/1".into()),
        ),
        (
            "scope schema url",
            with(|s| s.scope_schema = "https://b/2".into()),
        ),
        ("resource dropped count", with(|s| s.res_dropped = 9)),
        ("scope dropped count", with(|s| s.scope_dropped = 9)),
        ("time", with(|s| s.time += 60_000_000_000)),
        ("start time", with(|s| s.start = 0)),
        ("value", with(|s| s.value = -7)),
        ("exemplars", with(|s| s.exemplar = true)),
    ];
    for (what, s) in same {
        assert_eq!(id_of(&s), want, "{what} must not change the id");
    }
    // A summary, histogram and exponential histogram ignore the same things.
    for kind in ['h', 'e', 'q'] {
        let k = with(|s| s.kind = kind);
        let want = id_of(&k);
        let mut v = k.clone();
        v.attrs.reverse();
        v.description = "x".into();
        v.time += 1;
        assert_eq!(id_of(&v), want, "{kind}");
    }
    // A resource with no attributes is the same as no resource, and the same
    // for a scope with only a name.
    let mut a = base();
    a.res_attrs.clear();
    let req = build(&a);
    let mut none = req.clone();
    none.resource_metrics[0].resource = None;
    assert_eq!(id(&req), id(&none));

    // The same resource in two messages, and the same metric twice in a
    // message, give one id each time.
    let one = build(&base());
    let mut two = one.clone();
    two.resource_metrics.push(one.resource_metrics[0].clone());
    let (batches, _) = MetricDecoder::new(BatchLimits::DEFAULT)
        .decode_with_stats(&two.encode_to_vec())
        .unwrap();
    let ids = ids_of(&batches);
    assert_eq!(ids, vec![want, want]);
    // The id does not depend on the batch it lands in.
    let (batches, _) = MetricDecoder::new(BatchLimits {
        max_rows: 1,
        max_bytes: 1 << 20,
    })
    .decode_with_stats(&two.encode_to_vec())
    .unwrap();
    assert_eq!(batches.len(), 2);
    assert_eq!(ids_of(&batches), vec![want, want]);
}

#[test]
fn series_id_changes_with_each_identity_part() {
    let other_kinds = |c: char| with(|s| s.kind = c);
    let varied: Vec<(&str, Spec)> = vec![
        ("base", base()),
        (
            "resource value",
            with(|s| s.res_attrs[1] = sattr("host", "h2")),
        ),
        (
            "resource key",
            with(|s| s.res_attrs[1] = sattr("hostname", "h1")),
        ),
        (
            "resource attribute added",
            with(|s| s.res_attrs.push(sattr("z", "1"))),
        ),
        (
            "resource attribute removed",
            with(|s| drop(s.res_attrs.pop())),
        ),
        (
            "resource attribute repeated",
            with(|s| s.res_attrs.push(sattr("host", "h1"))),
        ),
        ("scope name", with(|s| s.scope_name = "lib2".into())),
        ("scope version", with(|s| s.scope_version = "1.3".into())),
        ("scope version removed", with(|s| s.scope_version.clear())),
        (
            "scope attribute value",
            with(|s| s.scope_attrs[0] = sattr("s1", "c")),
        ),
        (
            "scope attribute added",
            with(|s| s.scope_attrs.push(sattr("s3", "c"))),
        ),
        (
            "scope attribute removed",
            with(|s| drop(s.scope_attrs.pop())),
        ),
        ("name", with(|s| s.name = "request".into())),
        ("unit", with(|s| s.unit = "ms".into())),
        ("unit removed", with(|s| s.unit.clear())),
        ("gauge", other_kinds('g')),
        ("histogram", other_kinds('h')),
        ("exponential histogram", other_kinds('e')),
        ("summary", other_kinds('q')),
        ("delta", with(|s| s.temporality = DELTA)),
        ("not monotonic", with(|s| s.monotonic = false)),
        ("point value", with(|s| s.attrs[0] = sattr("route", "/b"))),
        ("point key", with(|s| s.attrs[0] = sattr("path", "/a"))),
        (
            "point attribute added",
            with(|s| s.attrs.push(sattr("z", "1"))),
        ),
        ("point attribute removed", with(|s| drop(s.attrs.pop()))),
        (
            "point attribute repeated",
            with(|s| s.attrs.push(sattr("code", "200"))),
        ),
        ("no point attributes", with(|s| s.attrs.clear())),
        (
            "point value type",
            with(|s| s.attrs[1] = kv("code", Value::IntValue(200))),
        ),
        (
            "same attribute at the resource",
            with(|s| {
                let a = s.attrs.pop().unwrap();
                s.res_attrs.push(a);
            }),
        ),
        (
            "same attribute at the scope",
            with(|s| {
                let a = s.attrs.pop().unwrap();
                s.scope_attrs.push(a);
            }),
        ),
        // Lengths keep neighbours apart.
        (
            "name and unit run together",
            with(|s| {
                s.name = "requests1".into();
                s.unit.clear();
            }),
        ),
        (
            "scope name and version run together",
            with(|s| {
                s.scope_name = "lib1".into();
                s.scope_version = ".2".into();
            }),
        ),
        (
            "attribute split in two",
            with(|s| {
                s.attrs = vec![sattr("route", "/a"), sattr("code", "20"), sattr("0", "")];
            }),
        ),
    ];
    let mut seen = HashSet::new();
    for (what, s) in &varied {
        assert!(
            seen.insert(id_of(s)),
            "{what}: the id equals another variation's"
        );
    }
    // A gauge has no temporality and no monotonic flag on the wire, so the
    // two never reach the id.
    let g = with(|s| s.kind = 'g');
    let g2 = with(|s| {
        s.kind = 'g';
        s.temporality = DELTA;
        s.monotonic = false;
    });
    assert_eq!(id_of(&g), id_of(&g2));
    // An int value and a double of one series are one series.
    let mut d = build(&base());
    if let Some(opentelemetry_proto::tonic::metrics::v1::metric::Data::Sum(s)) =
        d.resource_metrics[0].scope_metrics[0].metrics[0]
            .data
            .as_mut()
    {
        s.data_points[0].value =
            Some(opentelemetry_proto::tonic::metrics::v1::number_data_point::Value::AsDouble(0.5));
    }
    assert_eq!(id(&d), id_of(&base()));
}

fn nested_attrs() -> Vec<KeyValue> {
    vec![
        kv("i", Value::IntValue(-5)),
        kv("b", Value::BoolValue(true)),
        kv("d", Value::DoubleValue(2.5)),
        kv("y", Value::BytesValue(vec![0, 255, 1])),
        kv(
            "arr",
            Value::ArrayValue(ArrayValue {
                values: vec![
                    AnyValue {
                        value: Some(Value::StringValue("x".into())),
                    },
                    AnyValue {
                        value: Some(Value::IntValue(1)),
                    },
                ],
            }),
        ),
        kv(
            "map",
            Value::KvlistValue(KeyValueList {
                values: vec![sattr("k", "v")],
            }),
        ),
        KeyValue {
            key: "none".into(),
            value: None,
            ..Default::default()
        },
    ]
}

/// The golden requests, in an order that never changes: add to the end.
fn golden_requests() -> Vec<(&'static str, ExportMetricsServiceRequest)> {
    let full = base();
    let mut order = base();
    order.attrs.reverse();
    let typed = with(|s| s.attrs = nested_attrs());
    vec![
        (
            "minimal gauge",
            one(None, None, vec![gauge("g", vec![int_point(T0, 1)])]),
        ),
        ("full cumulative monotonic sum", build(&full)),
        ("the same sum, attributes reversed", build(&order)),
        (
            "delta sum, not monotonic",
            build(&with(|s| {
                s.temporality = DELTA;
                s.monotonic = false;
            })),
        ),
        ("histogram", build(&with(|s| s.kind = 'h'))),
        ("exponential histogram", build(&with(|s| s.kind = 'e'))),
        ("summary", build(&with(|s| s.kind = 'q'))),
        (
            "gauge with unit",
            build(&with(|s| {
                s.kind = 'g';
                s.unit = "By".into();
            })),
        ),
        ("attributes of every value type", build(&typed)),
        (
            "no resource attributes, scope name only",
            build(&with(|s| {
                s.res_attrs.clear();
                s.scope_version.clear();
                s.scope_attrs.clear();
                s.attrs.clear();
            })),
        ),
        (
            "non-ASCII names",
            build(&with(|s| {
                s.name = "h\u{e9}llo.\u{65e5}\u{672c}".into();
                s.scope_name = "\u{1f680}".into();
            })),
        ),
    ]
}

/// Frozen: changing any of these splits every stored series in two. (The
/// series of every value type has an attribute with no value, which no longer
/// takes part in the identity: the only value that moved.)
const GOLDEN: [&str; 11] = [
    "48b2c9263ab24a7f39ca5d0d5cf2f4bd",
    "e6e8b38fa4bd80bb551168b3df57bbc2",
    "e6e8b38fa4bd80bb551168b3df57bbc2",
    "e6e8b38f549b42e0b235a18efbc91750",
    "e6e8b38fa1737dd9a3793c897b86f9b6",
    "e6e8b38f9bd435387a872d8e40a1bc38",
    "e6e8b38f56743c1c06c54f4cc7e384a1",
    "e6e8b38fa37eade112287f7ba01c32bf",
    "e6e8b38f0a5403020ab44a2bdd540285",
    "48b2c926abd6889b8f88260b31a9d82f",
    "e6e8b38fb78fa10094ef8ebea086cb5f",
];

#[test]
fn series_id_of_a_fixed_request_is_golden() {
    let requests = golden_requests();
    assert_eq!(requests.len(), GOLDEN.len());
    let got: Vec<String> = requests.iter().map(|(_, r)| hex(&id(r))).collect();
    for ((what, _), g) in requests.iter().zip(&got) {
        eprintln!("golden {what}: {g}");
    }
    assert_eq!(got[1], got[2], "attribute order");
    for (i, ((what, _), want)) in requests.iter().zip(GOLDEN).enumerate() {
        assert_eq!(got[i], want, "{what}");
    }
}

#[test]
fn series_ids_of_one_resource_share_their_first_four_bytes_and_another_resource_differs() {
    let want = id_of(&base());
    let same_resource: Vec<Spec> = vec![
        with(|s| s.name = "other".into()),
        with(|s| s.unit = "ms".into()),
        with(|s| s.kind = 'h'),
        with(|s| s.kind = 'g'),
        with(|s| s.temporality = DELTA),
        with(|s| s.scope_name = "lib2".into()),
        with(|s| s.scope_attrs.clear()),
        with(|s| s.attrs.push(sattr("z", "1"))),
        with(|s| s.attrs.clear()),
        with(|s| s.res_attrs.reverse()),
        with(|s| s.res_schema = "https://a/1".into()),
        with(|s| s.res_dropped = 3),
    ];
    for s in &same_resource {
        assert_eq!(id_of(s)[..4], want[..4]);
    }
    // Series of one resource differ after the prefix, and a resource of
    // another attribute set has another prefix.
    assert_ne!(id_of(&same_resource[0])[4..], want[4..]);
    let mut prefixes = HashSet::new();
    for i in 0..200 {
        let s = with(|s| s.res_attrs[1] = sattr("host", &format!("h{i}")));
        assert!(prefixes.insert(id_of(&s)[..4].to_vec()), "host h{i}");
    }
    let none = with(|s| s.res_attrs.clear());
    assert_ne!(id_of(&none)[..4], want[..4]);
    // Ids compare bytewise: one resource's series are adjacent.
    let mut ids: Vec<[u8; 16]> = Vec::new();
    for i in 0..3 {
        for host in ["a", "b", "c"] {
            ids.push(id_of(&with(|s| {
                s.res_attrs[1] = sattr("host", host);
                s.name = format!("m{i}");
            })));
        }
    }
    ids.sort();
    let hosts: Vec<&[u8]> = ids.iter().map(|i| &i[..4]).collect();
    assert!(hosts.chunks(3).all(|c| c.iter().all(|p| *p == c[0])));
}

#[test]
fn two_series_differing_only_in_resource_differ_in_the_last_twelve_bytes_too() {
    let a = id_of(&base());
    let b = id_of(&with(|s| s.res_attrs[1] = sattr("host", "h2")));
    assert_ne!(a[..4], b[..4]);
    assert_ne!(a[4..], b[4..]);
    // No two of many resources share the last twelve bytes, with the same
    // everything else.
    let mut tails = HashSet::new();
    for i in 0..500 {
        let s = with(|s| s.res_attrs[1] = sattr("host", &format!("h{i}")));
        assert!(tails.insert(id_of(&s)[4..].to_vec()));
    }
}

//! Metrics streams built with the Arrow IPC writer: every payload type, every
//! column variant, splitting, bounds and hostile bytes.

use super::*;
use arrow_array::types::{Float64Type, UInt64Type};
use arrow_array::{
    Array, DictionaryArray, ListArray, StructArray, UInt8Array, UInt32Array, UInt64Array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Fields};
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::metrics::v1::{
    AggregationTemporality, Exemplar, ExponentialHistogram, ExponentialHistogramDataPoint, Gauge,
    Histogram, HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum,
    Summary, SummaryDataPoint, exemplar, exponential_histogram_data_point::Buckets, metric,
    number_data_point, summary_data_point::ValueAtQuantile,
};

// ---- arrays ----

fn dictify(a: ArrayRef) -> ArrayRef {
    let keys = UInt8Array::from(
        (0..a.len())
            .map(|i| a.is_valid(i).then_some(i as u8))
            .collect::<Vec<_>>(),
    );
    Arc::new(DictionaryArray::<UInt8Type>::try_new(keys, a).unwrap())
}

fn maybe(a: ArrayRef, on: bool) -> ArrayRef {
    if on { dictify(a) } else { a }
}

fn tsn(v: &[Option<i64>]) -> ArrayRef {
    Arc::new(TimestampNanosecondArray::from(v.to_vec()))
}

fn opt_u32(v: &[Option<u32>]) -> ArrayRef {
    Arc::new(UInt32Array::from(v.to_vec()))
}

fn opt_u64(v: &[Option<u64>]) -> ArrayRef {
    Arc::new(UInt64Array::from(v.to_vec()))
}

fn opt_i32(v: &[Option<i32>]) -> ArrayRef {
    Arc::new(Int32Array::from(v.to_vec()))
}

fn opt_fixed(v: &[Option<&[u8]>], width: i32) -> ArrayRef {
    Arc::new(
        FixedSizeBinaryArray::try_from_sparse_iter_with_size(v.iter().copied(), width).unwrap(),
    )
}

fn list<T: arrow_array::ArrowPrimitiveType>(v: Vec<Option<Vec<Option<T::Native>>>>) -> ArrayRef {
    Arc::new(ListArray::from_iter_primitive::<T, _, _>(v))
}

fn strct_n(c: Vec<(Field, ArrayRef)>, valid: &[bool]) -> ArrayRef {
    let (f, a): (Vec<_>, Vec<_>) = c.into_iter().unzip();
    Arc::new(StructArray::new(
        Fields::from(f),
        a,
        Some(NullBuffer::from(valid.to_vec())),
    ))
}

// ---- tables ----

/// How a message is written.
#[derive(Clone, Copy, Debug)]
struct MV {
    /// Dictionary-encode every column the model lets through a dictionary.
    dict: bool,
    zstd: bool,
    /// Ids as `plain` instead of the default delta and quasi-delta codings.
    plain: bool,
}

/// The payloads of a message: their types and tables.
type Tables = Vec<(i32, RecordBatch)>;

fn delta(abs: &[u32]) -> Vec<u32> {
    let mut prev = 0;
    abs.iter()
        .map(|&a| {
            let d = a - prev;
            prev = a;
            d
        })
        .collect()
}

impl MV {
    /// An id column: running sums by default, the ids themselves when plain.
    fn id16(self, name: &str, abs: &[u32]) -> (Field, ArrayRef) {
        let v = if self.plain { abs.to_vec() } else { delta(abs) };
        let a = u16s(&v.iter().map(|&x| x as u16).collect::<Vec<_>>());
        (self.meta(name, &a), a)
    }

    fn id32(self, name: &str, abs: &[u32]) -> (Field, ArrayRef) {
        let v = if self.plain { abs.to_vec() } else { delta(abs) };
        let a = u32s(&v);
        (self.meta(name, &a), a)
    }

    fn meta(self, name: &str, a: &ArrayRef) -> Field {
        if self.plain {
            plain(name, a)
        } else {
            fld(name, a)
        }
    }
}

/// Attribute rows: parent id, key, and a string or an integer value.
type Attr<'a> = (u32, &'a str, Option<&'a str>, Option<i64>);

/// An attribute table. Parent ids are quasi-delta unless plain: a row that
/// repeats the key and value of the one before stores the difference.
fn attr_table(rows: &[Attr<'_>], wide: bool, v: MV) -> RecordBatch {
    let stored: Vec<u32> = rows
        .iter()
        .enumerate()
        .map(|(i, r)| {
            let same =
                i > 0 && rows[i - 1].1 == r.1 && rows[i - 1].2 == r.2 && rows[i - 1].3 == r.3;
            if v.plain || !same {
                r.0
            } else {
                r.0 - rows[i - 1].0
            }
        })
        .collect();
    let parent: ArrayRef = if wide {
        u32s(&stored)
    } else {
        u16s(&stored.iter().map(|&x| x as u16).collect::<Vec<_>>())
    };
    let key = maybe(
        strs(&rows.iter().map(|r| Some(r.1)).collect::<Vec<_>>()),
        v.dict,
    );
    let ty: Vec<u8> = rows
        .iter()
        .map(|r| if r.2.is_some() { 1 } else { 2 })
        .collect();
    rb(vec![
        (v.meta("parent_id", &parent), parent),
        (fld("key", &key), key),
        (fld("type", &u8s(&ty)), u8s(&ty)),
        {
            let a = maybe(strs(&rows.iter().map(|r| r.2).collect::<Vec<_>>()), v.dict);
            (fld("str", &a), a)
        },
        {
            let a = i64s(&rows.iter().map(|r| r.3).collect::<Vec<_>>());
            (fld("int", &a), a)
        },
    ])
}

fn col(name: &str, a: ArrayRef) -> (Field, ArrayRef) {
    (fld(name, &a), a)
}

fn kvs(rows: &[(&str, Option<&str>, Option<i64>)]) -> Vec<KeyValue> {
    rows.iter()
        .map(|(k, s, i)| match (s, i) {
            (Some(s), _) => kv(k, sv(s)),
            (_, Some(i)) => kv(k, Value::IntValue(*i)),
            _ => unreachable!(),
        })
        .collect()
}

fn ex(
    time: u64,
    value: Option<exemplar::Value>,
    ids: Option<(u8, u8)>,
    attrs: Vec<KeyValue>,
) -> Exemplar {
    Exemplar {
        filtered_attributes: attrs,
        time_unix_nano: time,
        span_id: ids.map_or(vec![], |(s, _)| vec![s; 8]),
        trace_id: ids.map_or(vec![], |(_, t)| vec![t; 16]),
        value,
    }
}

fn num(
    start: u64,
    time: u64,
    value: Option<number_data_point::Value>,
    flags: u32,
    attributes: Vec<KeyValue>,
    exemplars: Vec<Exemplar>,
) -> NumberDataPoint {
    NumberDataPoint {
        attributes,
        start_time_unix_nano: start,
        time_unix_nano: time,
        exemplars,
        flags,
        value,
    }
}

/// Six metrics over two resources and two scopes, with every kind of data
/// point, exemplar and attribute table, and the OTLP they mean.
fn metrics_tables(v: MV) -> (Tables, ExportMetricsServiceRequest) {
    let d = v.dict;
    let ids6 = [0, 1, 2, 3, 4, 5];
    let root = rb(vec![
        v.id16("id", &ids6),
        {
            let a = strct_n(
                vec![
                    v.id16("id", &[0, 0, 0, 1, 1, 1]),
                    col(
                        "schema_url",
                        maybe(
                            strs(&[Some("ru"), Some("ru"), Some("ru"), None, None, None]),
                            d,
                        ),
                    ),
                ],
                &[true; 6],
            );
            (fld("resource", &a), a)
        },
        {
            let a = strct_n(
                vec![
                    v.id16("id", &[0, 0, 1, 1, 1, 1]),
                    col(
                        "name",
                        maybe(
                            strs(&[
                                Some("s0"),
                                Some("s0"),
                                Some("s1"),
                                Some("s1"),
                                Some("s1"),
                                Some("s1"),
                            ]),
                            d,
                        ),
                    ),
                    col(
                        "version",
                        maybe(strs(&[Some("1"), Some("1"), None, None, None, None]), d),
                    ),
                ],
                &[true; 6],
            );
            (fld("scope", &a), a)
        },
        col(
            "schema_url",
            maybe(
                strs(&[None, None, Some("su"), Some("su"), Some("su"), Some("su")]),
                d,
            ),
        ),
        col("metric_type", u8s(&[1, 2, 3, 4, 5, 0])),
        col(
            "name",
            maybe(
                strs(&[
                    Some("g"),
                    Some("s"),
                    Some("h"),
                    Some("e"),
                    Some("q"),
                    Some("empty"),
                ]),
                d,
            ),
        ),
        col(
            "description",
            maybe(strs(&[Some("dg"), None, None, None, None, None]), d),
        ),
        col(
            "unit",
            maybe(strs(&[Some("1"), Some("ms"), None, None, None, None]), d),
        ),
        col(
            "aggregation_temporality",
            maybe(opt_i32(&[None, Some(2), Some(1), Some(2), None, None]), d),
        ),
        col(
            "is_monotonic",
            bools(&[None, Some(true), None, None, None, None]),
        ),
    ]);

    let res_attrs = attr_table(
        &[
            (0, "service", Some("a"), None),
            (1, "service", Some("b"), None),
        ],
        false,
        v,
    );
    let scope_attrs = attr_table(&[(0, "sa", None, Some(1))], false, v);
    let meta_attrs = attr_table(
        &[
            (0, "m", Some("v"), None),
            (1, "m", Some("v"), None),
            (5, "m", Some("v"), None),
        ],
        false,
        v,
    );

    // Number points: two for the gauge, two for the sum.
    let number = rb(vec![
        v.id32("id", &[0, 1, 2, 3]),
        v.id16("parent_id", &[0, 0, 1, 1]),
        col(
            "start_time_unix_nano",
            tsn(&[Some(10), None, Some(30), Some(40)]),
        ),
        col(
            "time_unix_nano",
            tsn(&[Some(11), Some(12), Some(13), Some(14)]),
        ),
        col("int_value", maybe(i64s(&[Some(5), None, Some(7), None]), d)),
        col("double_value", f64s(&[None, Some(2.5), Some(1.0), None])),
        col("flags", maybe(opt_u32(&[None, Some(1), Some(0), None]), d)),
    ]);
    let number_attrs = attr_table(
        &[
            (0, "k", Some("v"), None),
            (1, "k", Some("v"), None),
            (2, "a", None, Some(5)),
        ],
        true,
        v,
    );
    // The second exemplar repeats the first one's value, so it stores a delta.
    let ex_parent: Vec<u32> = if v.plain {
        vec![1, 3, 3, 3]
    } else {
        vec![1, 2, 3, 3]
    };
    let s1: &[u8] = &[1; 8];
    let t1: &[u8] = &[1; 16];
    let s3: &[u8] = &[3; 8];
    let t3: &[u8] = &[3; 16];
    let number_ex = rb(vec![
        v.id32("id", &[0, 1, 2, 3]),
        col("parent_id", u32s(&ex_parent)).with_meta(v),
        col(
            "time_unix_nano",
            tsn(&[Some(100), Some(101), Some(102), Some(103)]),
        ),
        col(
            "int_value",
            maybe(i64s(&[Some(1), Some(1), Some(9), None]), d),
        ),
        col("double_value", f64s(&[None, None, None, Some(1.5)])),
        col(
            "span_id",
            maybe(opt_fixed(&[Some(s1), None, Some(s3), None], 8), d),
        ),
        col(
            "trace_id",
            maybe(opt_fixed(&[Some(t1), None, Some(t3), None], 16), d),
        ),
    ]);
    let number_ex_attrs = attr_table(
        &[(0, "e", Some("x"), None), (2, "f", None, Some(3))],
        true,
        v,
    );

    // Histogram points.
    let hist = rb(vec![
        v.id32("id", &[0, 1]),
        v.id16("parent_id", &[2, 2]),
        col("start_time_unix_nano", tsn(&[Some(20), Some(21)])),
        col("time_unix_nano", tsn(&[Some(22), Some(23)])),
        col("count", opt_u64(&[Some(3), None])),
        col("sum", f64s(&[Some(1.5), None])),
        col(
            "bucket_counts",
            list::<UInt64Type>(vec![Some(vec![Some(1), None, Some(2)]), None]),
        ),
        col(
            "explicit_bounds",
            list::<Float64Type>(vec![Some(vec![Some(1.0), Some(2.0)]), Some(vec![])]),
        ),
        col("flags", maybe(opt_u32(&[None, Some(1)]), d)),
        col("min", f64s(&[Some(0.5), None])),
        col("max", f64s(&[Some(9.0), None])),
    ]);
    let hist_attrs = attr_table(&[(1, "h", Some("y"), None)], true, v);
    let hist_ex = rb(vec![
        v.id32("id", &[0]),
        col("parent_id", u32s(&[0])).with_meta(v),
        col("time_unix_nano", tsn(&[Some(200)])),
        col("double_value", f64s(&[Some(2.5)])),
    ]);
    let hist_ex_attrs = attr_table(&[(0, "hx", Some("z"), None)], true, v);

    // An exponential histogram point.
    let exp = rb(vec![
        v.id32("id", &[0]),
        v.id16("parent_id", &[3]),
        col("start_time_unix_nano", tsn(&[Some(30)])),
        col("time_unix_nano", tsn(&[Some(31)])),
        col("count", opt_u64(&[Some(4)])),
        col("sum", f64s(&[Some(2.0)])),
        col("scale", maybe(opt_i32(&[Some(-2)]), d)),
        col("zero_count", opt_u64(&[Some(1)])),
        {
            let a = strct_n(
                vec![
                    col("offset", opt_i32(&[Some(-3)])),
                    col(
                        "bucket_counts",
                        list::<UInt64Type>(vec![Some(vec![Some(1), Some(2)])]),
                    ),
                ],
                &[true],
            );
            (fld("positive", &a), a)
        },
        {
            let a = strct_n(
                vec![
                    col("offset", opt_i32(&[None])),
                    col("bucket_counts", list::<UInt64Type>(vec![None])),
                ],
                &[false],
            );
            (fld("negative", &a), a)
        },
        col("flags", maybe(opt_u32(&[Some(0)]), d)),
        col("min", f64s(&[Some(0.1)])),
        col("max", f64s(&[Some(8.0)])),
        col("zero_threshold", f64s(&[Some(0.25)])),
    ]);
    let exp_attrs = attr_table(&[(0, "x", None, Some(1))], true, v);
    let exp_ex = rb(vec![
        v.id32("id", &[0]),
        col("parent_id", u32s(&[0])).with_meta(v),
        col("time_unix_nano", tsn(&[Some(300)])),
        col("int_value", maybe(i64s(&[Some(4)]), d)),
    ]);
    let exp_ex_attrs = attr_table(&[(0, "ex", Some("p"), None)], true, v);

    // A summary point with a null quantile entry.
    let summary = rb(vec![
        v.id32("id", &[0]),
        v.id16("parent_id", &[4]),
        col("start_time_unix_nano", tsn(&[Some(40)])),
        col("time_unix_nano", tsn(&[Some(41)])),
        col("count", opt_u64(&[Some(5)])),
        col("sum", f64s(&[Some(3.5)])),
        {
            let items = StructArray::new(
                Fields::from(vec![
                    Field::new("quantile", DataType::Float64, true),
                    Field::new("value", DataType::Float64, true),
                ]),
                vec![
                    f64s(&[Some(0.5), None, Some(1.0)]),
                    f64s(&[Some(10.0), None, Some(0.0)]),
                ],
                Some(NullBuffer::from(vec![true, false, true])),
            );
            let a: ArrayRef = Arc::new(ListArray::new(
                Arc::new(Field::new("item", items.data_type().clone(), true)),
                OffsetBuffer::from_lengths([3]),
                Arc::new(items),
                None,
            ));
            (fld("quantile", &a), a)
        },
        col("flags", maybe(opt_u32(&[None]), d)),
    ]);
    let summary_attrs = attr_table(&[(0, "q", Some("w"), None)], true, v);

    let tables: Tables = vec![
        (ty::METRICS, root),
        (ty::RESOURCE_ATTRS, res_attrs),
        (ty::SCOPE_ATTRS, scope_attrs),
        (ty::METRIC_ATTRS, meta_attrs),
        (ty::NUMBER_POINTS, number),
        (ty::NUMBER_POINT_ATTRS, number_attrs),
        (ty::NUMBER_EXEMPLARS, number_ex),
        (ty::NUMBER_EXEMPLAR_ATTRS, number_ex_attrs),
        (ty::HISTOGRAM_POINTS, hist),
        (ty::HISTOGRAM_POINT_ATTRS, hist_attrs),
        (ty::HISTOGRAM_EXEMPLARS, hist_ex),
        (ty::HISTOGRAM_EXEMPLAR_ATTRS, hist_ex_attrs),
        (ty::EXP_HISTOGRAM_POINTS, exp),
        (ty::EXP_HISTOGRAM_POINT_ATTRS, exp_attrs),
        (ty::EXP_HISTOGRAM_EXEMPLARS, exp_ex),
        (ty::EXP_HISTOGRAM_EXEMPLAR_ATTRS, exp_ex_attrs),
        (ty::SUMMARY_POINTS, summary),
        (ty::SUMMARY_POINT_ATTRS, summary_attrs),
    ];

    let meta = || kvs(&[("m", Some("v"), None)]);
    let int = |i| Some(number_data_point::Value::AsInt(i));
    let metrics = |list: Vec<Metric>| list;
    let _ = metrics;
    let m0 = Metric {
        name: "g".into(),
        description: "dg".into(),
        unit: "1".into(),
        metadata: meta(),
        data: Some(metric::Data::Gauge(Gauge {
            data_points: vec![
                num(10, 11, int(5), 0, kvs(&[("k", Some("v"), None)]), vec![]),
                num(
                    0,
                    12,
                    Some(number_data_point::Value::AsDouble(2.5)),
                    1,
                    kvs(&[("k", Some("v"), None)]),
                    vec![ex(
                        100,
                        Some(exemplar::Value::AsInt(1)),
                        Some((1, 1)),
                        kvs(&[("e", Some("x"), None)]),
                    )],
                ),
            ],
        })),
    };
    let m1 = Metric {
        name: "s".into(),
        unit: "ms".into(),
        metadata: meta(),
        data: Some(metric::Data::Sum(Sum {
            data_points: vec![
                num(30, 13, int(7), 0, kvs(&[("a", None, Some(5))]), vec![]),
                num(
                    40,
                    14,
                    None,
                    0,
                    vec![],
                    vec![
                        ex(101, Some(exemplar::Value::AsInt(1)), None, vec![]),
                        ex(
                            102,
                            Some(exemplar::Value::AsInt(9)),
                            Some((3, 3)),
                            kvs(&[("f", None, Some(3))]),
                        ),
                        ex(103, Some(exemplar::Value::AsDouble(1.5)), None, vec![]),
                    ],
                ),
            ],
            aggregation_temporality: AggregationTemporality::Cumulative as i32,
            is_monotonic: true,
        })),
        ..Default::default()
    };
    let m2 = Metric {
        name: "h".into(),
        data: Some(metric::Data::Histogram(Histogram {
            data_points: vec![
                HistogramDataPoint {
                    start_time_unix_nano: 20,
                    time_unix_nano: 22,
                    count: 3,
                    sum: Some(1.5),
                    bucket_counts: vec![1, 0, 2],
                    explicit_bounds: vec![1.0, 2.0],
                    exemplars: vec![ex(
                        200,
                        Some(exemplar::Value::AsDouble(2.5)),
                        None,
                        kvs(&[("hx", Some("z"), None)]),
                    )],
                    min: Some(0.5),
                    max: Some(9.0),
                    ..Default::default()
                },
                HistogramDataPoint {
                    attributes: kvs(&[("h", Some("y"), None)]),
                    start_time_unix_nano: 21,
                    time_unix_nano: 23,
                    flags: 1,
                    ..Default::default()
                },
            ],
            aggregation_temporality: AggregationTemporality::Delta as i32,
        })),
        ..Default::default()
    };
    let m3 = Metric {
        name: "e".into(),
        data: Some(metric::Data::ExponentialHistogram(ExponentialHistogram {
            data_points: vec![ExponentialHistogramDataPoint {
                attributes: kvs(&[("x", None, Some(1))]),
                start_time_unix_nano: 30,
                time_unix_nano: 31,
                count: 4,
                sum: Some(2.0),
                scale: -2,
                zero_count: 1,
                positive: Some(Buckets {
                    offset: -3,
                    bucket_counts: vec![1, 2],
                }),
                negative: Some(Buckets::default()),
                exemplars: vec![ex(
                    300,
                    Some(exemplar::Value::AsInt(4)),
                    None,
                    kvs(&[("ex", Some("p"), None)]),
                )],
                min: Some(0.1),
                max: Some(8.0),
                zero_threshold: 0.25,
                ..Default::default()
            }],
            aggregation_temporality: AggregationTemporality::Cumulative as i32,
        })),
        ..Default::default()
    };
    let m4 = Metric {
        name: "q".into(),
        data: Some(metric::Data::Summary(Summary {
            data_points: vec![SummaryDataPoint {
                attributes: kvs(&[("q", Some("w"), None)]),
                start_time_unix_nano: 40,
                time_unix_nano: 41,
                count: 5,
                sum: 3.5,
                quantile_values: vec![
                    ValueAtQuantile {
                        quantile: 0.5,
                        value: 10.0,
                    },
                    ValueAtQuantile::default(),
                    ValueAtQuantile {
                        quantile: 1.0,
                        value: 0.0,
                    },
                ],
                flags: 0,
            }],
        })),
        ..Default::default()
    };
    let m5 = Metric {
        name: "empty".into(),
        metadata: meta(),
        ..Default::default()
    };
    let scope = |name: &str, version: &str, attrs: Vec<KeyValue>| {
        Some(InstrumentationScope {
            name: name.into(),
            version: version.into(),
            attributes: attrs,
            ..Default::default()
        })
    };
    let want = ExportMetricsServiceRequest {
        resource_metrics: vec![
            ResourceMetrics {
                resource: Some(Resource {
                    attributes: kvs(&[("service", Some("a"), None)]),
                    ..Default::default()
                }),
                scope_metrics: vec![
                    ScopeMetrics {
                        scope: scope("s0", "1", kvs(&[("sa", None, Some(1))])),
                        metrics: vec![m0, m1],
                        schema_url: String::new(),
                    },
                    ScopeMetrics {
                        scope: scope("s1", "", vec![]),
                        metrics: vec![m2],
                        schema_url: "su".into(),
                    },
                ],
                schema_url: "ru".into(),
            },
            ResourceMetrics {
                resource: Some(Resource {
                    attributes: kvs(&[("service", Some("b"), None)]),
                    ..Default::default()
                }),
                scope_metrics: vec![ScopeMetrics {
                    scope: scope("s1", "", vec![]),
                    metrics: vec![m3, m4, m5],
                    schema_url: "su".into(),
                }],
                schema_url: String::new(),
            },
        ],
    };
    (tables, want)
}

/// The id column of an exemplar table carries the `plain` marker when ids are plain.
trait WithMeta {
    fn with_meta(self, v: MV) -> Self;
}

impl WithMeta for (Field, ArrayRef) {
    fn with_meta(self, v: MV) -> Self {
        (v.meta(self.0.name(), &self.1), self.1)
    }
}

/// The message of the tables, one payload each, in the order given.
fn send(tables: &Tables, zstd: bool) -> Vec<u8> {
    let sent: Vec<Sent> = tables
        .iter()
        .map(|(t, b)| Tx::new(*t, "1").zstd(zstd).send(b))
        .collect();
    msg(3, &sent)
}

fn metrics_stream() -> Stream {
    Stream::new(Signal::Metrics, Limits::default())
}

/// The requests of a batch decoded back, and their raw bytes.
fn requests_of(b: Batch, target: usize) -> Vec<Vec<u8>> {
    built(b, target).map(Result::unwrap).collect()
}

fn out_metrics(b: Batch) -> ExportMetricsServiceRequest {
    let all = requests_of(b, usize::MAX);
    assert!(all.len() <= 1);
    ExportMetricsServiceRequest::decode(all.first().map_or(&[][..], |v| v)).unwrap()
}

fn all_variants() -> Vec<MV> {
    let mut out = Vec::new();
    for dict in [false, true] {
        for zstd in [false, true] {
            for plain in [false, true] {
                out.push(MV { dict, zstd, plain });
            }
        }
    }
    out
}

#[test]
fn metrics_decode_for_every_column_variant() {
    for v in all_variants() {
        let (tables, want) = metrics_tables(v);
        let m = send(&tables, v.zstd);
        let s = metrics_stream();
        assert!(s.measure(&m).unwrap() > 0, "{v:?}");
        let b = metrics_stream().decode(&m).unwrap();
        assert_eq!(b.rows(), 6, "{v:?}");
        let len = b.otlp_len();
        let one = requests_of(b, usize::MAX);
        assert_eq!(one.len(), 1);
        assert_eq!(one[0].len() as u64, len, "{v:?}: otlp_len");
        assert_eq!(
            ExportMetricsServiceRequest::decode(&*one[0]).unwrap(),
            want,
            "{v:?}"
        );
    }
}

// ---- small messages ----

const V: MV = MV {
    dict: false,
    zstd: false,
    plain: false,
};

fn root_of(kinds: &[u8]) -> RecordBatch {
    let ids: Vec<u32> = (0..kinds.len() as u32).collect();
    rb(vec![
        V.id16("id", &ids),
        col("metric_type", u8s(kinds)),
        col(
            "name",
            strs(&kinds.iter().map(|_| Some("m")).collect::<Vec<_>>()),
        ),
    ])
}

/// One gauge with `n` integer points, the value of a point being its index.
fn gauge_message(n: usize, zstd: bool) -> Vec<u8> {
    let ids: Vec<u32> = (0..n as u32).collect();
    let points = rb(vec![
        V.id32("id", &ids),
        V.id16("parent_id", &vec![0; n]),
        col(
            "time_unix_nano",
            tsn(&(0..n as i64).map(|i| Some(1000 + i)).collect::<Vec<_>>()),
        ),
        col(
            "int_value",
            i64s(&(0..n as i64).map(Some).collect::<Vec<_>>()),
        ),
    ]);
    send(
        &vec![(ty::METRICS, root_of(&[1])), (ty::NUMBER_POINTS, points)],
        zstd,
    )
}

fn mdec(m: &[u8], l: Limits) -> Result<Batch, Error> {
    Stream::new(Signal::Metrics, l).decode(m)
}

fn points_of(r: &[u8]) -> Vec<(u64, i64)> {
    let d = ExportMetricsServiceRequest::decode(r).unwrap();
    let mut out = Vec::new();
    for m in d
        .resource_metrics
        .iter()
        .flat_map(|r| &r.scope_metrics)
        .flat_map(|s| &s.metrics)
    {
        assert_eq!(m.name, "m", "the header is repeated");
        let Some(metric::Data::Gauge(g)) = &m.data else {
            panic!("not a gauge")
        };
        assert!(!g.data_points.is_empty());
        for p in &g.data_points {
            let Some(number_data_point::Value::AsInt(i)) = p.value else {
                panic!("no value")
            };
            out.push((p.time_unix_nano, i));
        }
    }
    out
}

#[test]
fn a_metric_splits_between_points_and_repeats_its_header() {
    let m = gauge_message(40, false);
    let total = mdec(&m, Limits::default()).unwrap().otlp_len();
    let whole = requests_of(mdec(&m, Limits::default()).unwrap(), usize::MAX);
    assert_eq!(whole.len(), 1);
    // With an unbounded target the bytes are exactly otlp_len.
    assert_eq!(whole[0].len() as u64, total);
    let want: Vec<(u64, i64)> = (0..40).map(|i| (1000 + i as u64, i)).collect();
    assert_eq!(points_of(&whole[0]), want);

    let mut most = 0;
    for target in (0..=total as usize + 8).step_by(3) {
        let b = mdec(&m, Limits::default()).unwrap();
        assert_eq!(b.rows(), 1);
        let reqs = requests_of(b, target);
        let mut got = Vec::new();
        for r in &reqs {
            let p = points_of(r);
            assert!(r.len() <= target || p.len() == 1, "target {target}");
            got.extend(p);
        }
        assert_eq!(got, want, "target {target}");
        most = most.max(reqs.len());
    }
    // Small targets split to one point a request.
    assert_eq!(most, 40);
}

#[test]
fn a_metric_that_fits_a_request_alone_is_not_split() {
    let points = rb(vec![
        V.id32("id", &[0, 1, 2, 3]),
        V.id16("parent_id", &[0, 0, 1, 1]),
        col("time_unix_nano", tsn(&[Some(1), Some(2), Some(3), Some(4)])),
        col("int_value", i64s(&[Some(0), Some(1), Some(2), Some(3)])),
    ]);
    let two = send(
        &vec![(ty::METRICS, root_of(&[1, 1])), (ty::NUMBER_POINTS, points)],
        false,
    );
    let b = mdec(&two, Limits::default()).unwrap();
    assert_eq!(b.rows(), 2);
    let one_req = requests_of(mdec(&two, Limits::default()).unwrap(), usize::MAX)[0].len();
    // A target that fits one metric but not both gives two requests of two points.
    let reqs = requests_of(b, one_req - 1);
    assert_eq!(reqs.len(), 2);
    for r in &reqs {
        assert_eq!(points_of(r).len(), 2);
    }
}

#[test]
fn a_point_with_a_very_long_list_decodes_and_is_bounded_by_the_ipc_limit() {
    let n = 200_000usize;
    let counts: Vec<Option<u64>> = (0..n as u64).map(Some).collect();
    let points = rb(vec![
        V.id32("id", &[0]),
        V.id16("parent_id", &[0]),
        col("bucket_counts", list::<UInt64Type>(vec![Some(counts)])),
    ]);
    let m = send(
        &vec![(ty::METRICS, root_of(&[3])), (ty::HISTOGRAM_POINTS, points)],
        false,
    );
    let b = mdec(&m, Limits::default()).unwrap();
    let total = b.otlp_len();
    let req = requests_of(b, usize::MAX);
    assert_eq!(req[0].len() as u64, total);
    let d = ExportMetricsServiceRequest::decode(&*req[0]).unwrap();
    let Some(metric::Data::Histogram(h)) = &d.resource_metrics[0].scope_metrics[0].metrics[0].data
    else {
        panic!("not a histogram")
    };
    assert_eq!(h.data_points[0].bucket_counts.len(), n);
    assert_eq!(h.data_points[0].bucket_counts[n - 1], n as u64 - 1);

    let declared = ipc_bytes(&metrics_stream(), &m);
    metrics_bound(declared, |l, n| l.max_ipc_bytes = n, &m);
    // The row bound covers the list.
    let t = threshold(1 << 24, |n| {
        mdec(
            &m,
            Limits {
                max_row_bytes: n,
                ..Limits::default()
            },
        )
        .is_ok()
    });
    assert!(t >= (n * 2) as u64);
    metrics_bound(t, |l, n| l.max_row_bytes = n, &m);
}

#[test]
fn thirty_two_bit_ids_and_parent_ids_wrap_at_thirty_two_bits() {
    // Point ids u32::MAX and u32::MAX + 2, which wraps to 1; attribute
    // parents the same: each point has one attribute.
    let wrap = [u32::MAX, 2];
    let points = rb(vec![
        (fld("id", &u32s(&[])), u32s(&wrap)),
        V.id16("parent_id", &[0, 0]),
        col("time_unix_nano", tsn(&[Some(1), Some(2)])),
        col("int_value", i64s(&[Some(0), Some(1)])),
    ]);
    let attrs = rb(vec![
        (fld("parent_id", &u32s(&[])), u32s(&wrap)),
        col("key", strs(&[Some("k"), Some("k")])),
        col("type", u8s(&[1, 1])),
        col("str", strs(&[Some("v"), Some("v")])),
    ]);
    let m = send(
        &vec![
            (ty::METRICS, root_of(&[1])),
            (ty::NUMBER_POINTS, points),
            (ty::NUMBER_POINT_ATTRS, attrs),
        ],
        false,
    );
    let d = out_metrics(mdec(&m, Limits::default()).unwrap());
    let Some(metric::Data::Gauge(g)) = &d.resource_metrics[0].scope_metrics[0].metrics[0].data
    else {
        panic!("not a gauge")
    };
    let n: Vec<_> = g.data_points.iter().map(|p| p.attributes.len()).collect();
    assert_eq!(n, [1, 1]);
}

// ---- bounds ----

fn metrics_bound(at: u64, set: impl Fn(&mut Limits, u64), m: &[u8]) {
    let run = |n: u64| {
        let mut l = Limits::default();
        set(&mut l, n);
        mdec(m, l).map(|_| ())
    };
    assert!(run(at).is_ok(), "{at} should pass");
    assert_eq!(
        run(at - 1).unwrap_err().kind(),
        ErrorKind::TooLarge,
        "{}",
        at - 1
    );
}

#[test]
fn metrics_bounds_pass_at_the_bound_and_fail_one_over() {
    let v = MV {
        dict: true,
        zstd: false,
        plain: false,
    };
    let m = send(&metrics_tables(v).0, false);
    metrics_bound(18, |l, n| l.max_payloads = n as usize, &m);
    metrics_bound(6, |l, n| l.max_root_rows = n, &m);
    let declared = ipc_bytes(&metrics_stream(), &m);
    metrics_bound(declared, |l, n| l.max_ipc_bytes = n, &m);
    let mut s = Stream::new(Signal::Metrics, Limits::default());
    s.decode(&m).unwrap();
    let held = s.ipc().dictionary_bytes();
    metrics_bound(held, |l, n| l.max_dictionary_bytes = n, &m);
    // Dictionary chunks and CBOR depth and elements run through
    // signal-independent code (ipc.rs and the attribute values) that the logs
    // tests already cover at the bound.
}

#[test]
fn the_child_row_bound_applies_to_every_metrics_table() {
    let (tables, _) = metrics_tables(V);
    for (t, b) in tables.iter().skip(1) {
        let only: Tables = vec![(ty::METRICS, tables[0].1.clone()), (*t, b.clone())];
        let m = send(&only, false);
        metrics_bound(b.num_rows() as u64, |l, n| l.max_child_rows = n, &m);
    }
}

#[test]
fn the_row_bound_is_one_data_point_with_its_attributes_and_exemplars() {
    let m = send(&metrics_tables(V).0, false);
    let t = threshold(1 << 20, |n| {
        mdec(
            &m,
            Limits {
                max_row_bytes: n,
                ..Limits::default()
            },
        )
        .is_ok()
    });
    assert!(t > 0);
    metrics_bound(t, |l, n| l.max_row_bytes = n, &m);
    // The largest point is the second sum point, with three exemplars.
    let d = out_metrics(mdec(&m, Limits::default()).unwrap());
    let Some(metric::Data::Sum(s)) = &d.resource_metrics[0].scope_metrics[0].metrics[1].data else {
        panic!("not a sum")
    };
    assert!(t as usize >= s.data_points[1].encoded_len());
}

// ---- hostile input ----

#[test]
fn unknown_metric_types_and_payload_types_are_invalid() {
    for bad in [6u8, 7, 255] {
        let m = send(&vec![(ty::METRICS, root_of(&[1, bad]))], false);
        assert_eq!(
            kind(mdec(&m, Limits::default())),
            ErrorKind::Invalid,
            "{bad}"
        );
    }
    // Multivariate metrics and payload types of other signals.
    for t in [25, ty::LOGS, 99] {
        let m = send(
            &vec![(ty::METRICS, root_of(&[1])), (t, root_of(&[1]))],
            false,
        );
        assert_eq!(kind(mdec(&m, Limits::default())), ErrorKind::Invalid, "{t}");
    }
    // Every legal kind, with no data at all.
    let m = send(&vec![(ty::METRICS, root_of(&[0, 1, 2, 3, 4, 5]))], false);
    assert_eq!(mdec(&m, Limits::default()).unwrap().rows(), 6);
}

#[test]
fn points_exemplars_and_attributes_that_point_at_nothing_are_ignored() {
    let points = rb(vec![
        V.id32("id", &[0, 1]),
        // The second point belongs to metric 7, which does not exist.
        V.id16("parent_id", &[0, 7]),
        col("time_unix_nano", tsn(&[Some(1), Some(2)])),
        col("int_value", i64s(&[Some(5), Some(6)])),
    ]);
    let attrs = attr_table(
        &[(0, "k", Some("v"), None), (9, "gone", Some("v"), None)],
        true,
        V,
    );
    let ex = rb(vec![
        V.id32("id", &[0, 1]),
        col("parent_id", u32s(&[0, 5])).with_meta(V),
        col("time_unix_nano", tsn(&[Some(7), Some(8)])),
        col("int_value", i64s(&[Some(1), Some(2)])),
    ]);
    let ex_attrs = attr_table(
        &[(0, "e", Some("v"), None), (4, "gone", Some("v"), None)],
        true,
        V,
    );
    let m = send(
        &vec![
            (ty::METRICS, root_of(&[1])),
            (ty::NUMBER_POINTS, points),
            (ty::NUMBER_POINT_ATTRS, attrs),
            (ty::NUMBER_EXEMPLARS, ex),
            (ty::NUMBER_EXEMPLAR_ATTRS, ex_attrs),
        ],
        false,
    );
    let d = out_metrics(mdec(&m, Limits::default()).unwrap());
    let Some(metric::Data::Gauge(g)) = &d.resource_metrics[0].scope_metrics[0].metrics[0].data
    else {
        panic!("not a gauge")
    };
    assert_eq!(g.data_points.len(), 1);
    let p = &g.data_points[0];
    assert_eq!(p.attributes.len(), 1);
    assert_eq!(p.exemplars.len(), 1);
    assert_eq!(p.exemplars[0].filtered_attributes.len(), 1);
}

#[test]
fn every_metrics_truncation_is_an_error_or_valid_output() {
    let zstd = MV {
        dict: true,
        zstd: true,
        plain: false,
    };
    for v in [zstd, V] {
        let m = send(&metrics_tables(v).0, v.zstd);
        for cut in 0..m.len() {
            if let Ok(b) = mdec(&m[..cut], Limits::default()) {
                for r in built(b, 100) {
                    let _ = r;
                }
            }
            let _ = Stream::new(Signal::Metrics, Limits::default()).measure(&m[..cut]);
        }
    }
}

#[test]
fn every_flipped_metrics_byte_is_an_error_or_valid_output() {
    let dict = MV {
        dict: true,
        zstd: false,
        plain: false,
    };
    let zstd = MV {
        dict: false,
        zstd: true,
        plain: true,
    };
    // One thread per message and mask: the cases are independent.
    std::thread::scope(|sc| {
        for v in [dict, zstd] {
            let m = send(&metrics_tables(v).0, v.zstd);
            for mask in [0xffu8, 0x01] {
                let m = m.clone();
                sc.spawn(move || {
                    for at in 0..m.len() {
                        let mut x = m.clone();
                        x[at] ^= mask;
                        if let Ok(b) = mdec(&x, Limits::default()) {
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

// ---- a compressed buffer that lies about its size ----

/// The message with the length prefix of every zstd buffer set to `declared`.
fn lie(m: &[u8], declared: i64) -> Vec<u8> {
    const MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];
    let mut x = m.to_vec();
    let mut n = 0;
    for i in 8..x.len().saturating_sub(4) {
        if x[i..i + 4] == MAGIC {
            x[i - 8..i].copy_from_slice(&declared.to_le_bytes());
            n += 1;
        }
    }
    assert!(n > 0, "no compressed buffer found");
    x
}

#[test]
fn a_length_prefix_that_declares_too_much_is_refused_before_any_allocation() {
    // A table of repeated zeros compresses far below its size, so the writer
    // really stores it as a zstd frame (small buffers are stored as they are).
    let zeros = |t: i32| {
        let b = rb(vec![col("time_unix_nano", tsn(&vec![Some(0); 5000]))]);
        send(&vec![(t, b)], true)
    };
    let messages = [
        (Signal::Logs, zeros(ty::LOGS)),
        (Signal::Traces, zeros(ty::SPANS)),
        (Signal::Metrics, zeros(ty::METRICS)),
    ];
    for (signal, m) in messages {
        // Far more than max_ipc_bytes: 1 TiB. Nothing of that size could be
        // allocated on a machine this runs on, so a refusal means the prefix
        // was compared with the limit before any buffer was sized. measure
        // never decompresses, so it cannot have allocated either.
        let big = lie(&m, 1 << 40);
        let s = || Stream::new(signal, Limits::default());
        assert_eq!(kind(s().measure(&big)), ErrorKind::TooLarge, "{signal:?}");
        assert_eq!(kind(s().decode(&big)), ErrorKind::TooLarge, "{signal:?}");

        // Within the limit but far more than the frame holds: 64 MiB for
        // frames of a few dozen bytes. A zstd frame cannot expand more than
        // 32768 times, so this is refused from the sizes alone, before any
        // decompression. The limit is raised so that it is not what refuses.
        let l = Limits {
            max_ipc_bytes: u64::MAX,
            ..Limits::default()
        };
        let lied = lie(&m, 64 << 20);
        assert_eq!(
            kind(Stream::new(signal, l.clone()).measure(&lied)),
            ErrorKind::Invalid,
            "{signal:?}"
        );
        assert_eq!(
            kind(Stream::new(signal, l).decode(&lied)),
            ErrorKind::Invalid,
            "{signal:?}"
        );
    }
}

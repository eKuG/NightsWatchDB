//! The data set most tests read: duplicates, a trace split across parts, rows in parts, in the buffer being
//! flushed and in the active buffer, annotations that were replaced and deleted, and the model of what
//! should be visible, kept beside it.

use std::collections::BTreeMap;

use nwdb_engine::Annotation;

use super::values::{self as v, string};
use super::world::*;

pub fn id(byte: u8) -> u128 {
    u128::from_be_bytes([byte; 16])
}

pub fn hex(t: u128) -> String {
    format!("{t:032x}")
}

pub const T1: u8 = 0xa1;
pub const T2: u8 = 0xb2;
pub const T3: u8 = 0xc3;
pub const T4: u8 = 0xd4;
pub const TRACES: [u8; 4] = [T1, T2, T3, T4];

/// A metric point far from the others, in another window of two hours.
pub const FAR: i64 = 3 * nwdb_core::METRIC_WINDOW_NS + 5;

/// What the engine must show once everything is in: the first copy of each span, every log record, the
/// first copy of each point and the annotations that were not replaced or deleted.
#[derive(Default)]
pub struct Model {
    pub spans: Vec<Sp>,
    pub logs: Vec<Lg>,
    pub points: Vec<Pt>,
    /// (trace, span, name, source) to value, the last write wins and a delete removes.
    pub annotations: BTreeMap<(u128, Option<u64>, String, String), Annotation>,
}

impl Model {
    /// The spans shown: the first copy of each `(trace, span)`.
    pub fn unique_spans(&self) -> Vec<&Sp> {
        let mut seen = std::collections::BTreeSet::new();
        self.spans
            .iter()
            .filter(|s| seen.insert((s.trace, s.span)))
            .collect()
    }

    /// The points shown: the first copy of each `(series, time)`.
    pub fn unique_points(&self) -> Vec<&Pt> {
        let mut seen = std::collections::BTreeSet::new();
        self.points
            .iter()
            .filter(|p| seen.insert((p.series, p.time)))
            .collect()
    }

    pub fn unique_series(&self) -> Vec<&Pt> {
        let mut seen = std::collections::BTreeSet::new();
        self.points
            .iter()
            .filter(|p| seen.insert(p.series))
            .collect()
    }
}

pub fn res_a() -> Vec<u8> {
    v::resource(&[("service.name", string("svc")), ("host", string("a"))], 0)
}

pub fn res_b() -> Vec<u8> {
    v::resource(&[("service.name", string("svc-b")), ("n", v::int(2))], 2)
}

pub fn scope() -> Vec<u8> {
    v::scope("lib", "1.2", &[("s.k", v::boolean(true))])
}

/// Attributes of every shape the renderer writes: a string, an integer, a double, a boolean, bytes, an
/// array, a nested list, a repeated key and a long string.
pub fn rich_attrs(i: i64) -> Vec<u8> {
    v::attrs(&[
        ("http.method", string("GET")),
        ("http.status_code", v::int(200 + i)),
        ("ratio", v::double(0.25)),
        ("ok", v::boolean(true)),
        ("raw", v::bytes(&[1, 2, 3, 255])),
        (
            "tags",
            v::array(&[string("a"), v::int(1), v::boolean(false)]),
        ),
        (
            "nested",
            v::list(&[("deep", string("x")), ("n", v::int(-5))]),
        ),
        ("dup", string("first")),
        ("dup", string("last")),
        ("long", string(&"z".repeat(100))),
    ])
}

pub fn span(trace: u8, span: u64, start: i64) -> Sp {
    let mut s = Sp::new(id(trace), span, start);
    s.attrs = rich_attrs(span as i64);
    s.events = Some(v::events(&[(
        start as u64 + 1,
        "ev",
        vec![("k", string("v"))],
    )]));
    s.links = Some(v::links(&[([7; 16], [8; 8], "st")]));
    s.resource = Some(if span.is_multiple_of(2) {
        res_a()
    } else {
        res_b()
    });
    s.scope = Some(scope());
    s
}

pub fn log(time: i64) -> Lg {
    let mut l = Lg::new(time);
    l.attrs = rich_attrs(1);
    l.resource = Some(res_a());
    l.scope = Some(scope());
    l
}

pub fn point(name: &str, series: u8, time: i64, value: i64) -> Pt {
    let mut p = Pt::gauge(name, series, time, value);
    p.attrs = v::attrs(&[
        ("host", string(&format!("h{series}"))),
        ("n", v::int(i64::from(series))),
    ]);
    p.metadata = Some(v::attrs(&[("m.k", string("m.v"))]));
    p.resource = Some(res_a());
    p.scope = Some(scope());
    p
}

fn note(m: &mut Model, a: &Annotation) {
    let key = (
        u128::from_be_bytes(a.trace_id.0),
        a.span_id.map(span_num),
        a.name.clone(),
        a.source.clone(),
    );
    if a.delete {
        m.annotations.remove(&key);
    } else {
        m.annotations.insert(key, a.clone());
    }
}

fn ann(
    trace: u8,
    span: Option<u64>,
    name: &str,
    source: &str,
    value: f64,
    time: i64,
) -> Annotation {
    Annotation {
        time_ns: time,
        ..score(id(trace), span, name, source, value)
    }
}

/// Fills the database. Returns with the last flush still held (the buffer being flushed is visible) when
/// `frozen`, else with everything flushed except the last group, which is in the active buffer.
pub fn rich(w: &mut World) -> Model {
    let mut m = Model::default();
    let e = w.engine.clone();

    // First flush: parts.
    let mut spans = vec![
        span(T1, 1, 10_000),
        span(T1, 2, 10_100),
        span(T1, 3, 10_200),
        span(T2, 1, 30_000),
        span(T2, 2, 30_100),
    ];
    spans[2].model = Some("m-a".into());
    spans[2].input = Some(100);
    spans[2].output = Some(10);
    spans[3].model = Some("m-b".into());
    spans[3].input = Some(200);
    spans[3].output = Some(20);
    spans[4].service = None;
    spans[1].service = Some("svc-b".into());
    ingest_spans(&e, &spans);
    m.spans.extend(spans);

    let mut logs = vec![log(1_000), log(1_001), log(2_000), log(3_000), log(4_000)];
    logs[0].trace = Some(id(T1));
    logs[0].span = Some(1);
    logs[0].body = Some(string("hello"));
    logs[1].trace = Some(id(T1));
    logs[2].sent = 0;
    logs[2].observed = 2_000;
    logs[3].observed = 0;
    logs[3].body = Some(v::list(&[("k", string("v")), ("n", v::int(3))]));
    logs[4].body = None;
    ingest_logs(&e, &logs);
    m.logs.extend(logs);

    let mut pts = vec![
        point("m.cpu", 1, 100, 1),
        point("m.cpu", 1, 200, 2),
        point("m.cpu", 1, 300, 3),
        point("m.cpu", 2, 100, 10),
        point("m.cpu", 2, 200, 20),
        point("m.cpu", 9, FAR, 5),
    ];
    let mut hist = point("m.lat", 3, 150, 0);
    hist.kind = super::common::HISTOGRAM;
    hist.temporality = 2;
    hist.int = None;
    hist.count = Some(6);
    hist.bounds = Some(vec![0.5, 1.0]);
    hist.buckets = Some(vec![1, 2, 3]);
    hist.start = 50;
    hist.exemplars = Some(v::exemplars(&[(149, 0.75, [5; 16], [6; 8])]));
    pts.push(hist);
    let mut ctr = point("m.reqs", 4, 200, 7);
    ctr.kind = super::common::SUM;
    ctr.temporality = 2;
    ctr.monotonic = true;
    ctr.start = 50;
    pts.push(ctr);
    ingest_points(&e, &pts);
    m.points.extend(pts);

    let items = vec![
        ann(T1, None, "quality", "eval", 0.9, 11),
        ann(T1, Some(2), "tone", "eval", 0.4, 12),
        ann(T2, None, "q", "human", 1.0, 13),
    ];
    for a in &items {
        note(&mut m, a);
    }
    annotate(&e, items);
    w.flush();

    // Second flush: a second part of a window, a copy of a span of another part, a replaced and a
    // deleted annotation.
    let mut spans = vec![span(T1, 4, 10_300), span(T2, 1, 30_000)];
    spans[1].name = "dup-b".into();
    spans[1].input = Some(999);
    spans[1].model = Some("m-b".into());
    ingest_spans(&e, &spans);
    m.spans.extend(spans);
    let logs = vec![log(5_000), log(6_000)];
    ingest_logs(&e, &logs);
    m.logs.extend(logs);
    let mut pts = vec![point("m.cpu", 1, 200, 22), point("m.cpu", 1, 400, 4)];
    pts[0].int = Some(22);
    ingest_points(&e, &pts);
    m.points.extend(pts);
    let items = vec![
        Annotation {
            time_ns: 14,
            ..nwdb_delete(id(T1), None, "quality", "eval")
        },
        ann(T1, Some(2), "tone", "eval", 0.7, 15),
    ];
    for a in &items {
        note(&mut m, a);
    }
    annotate(&e, items);
    w.flush();

    // The group that is in the buffer being flushed.
    let mut spans = vec![
        span(T3, 1, 50_000),
        span(T3, 2, 50_100),
        span(T1, 2, 10_100),
    ];
    spans[0].model = Some("m-a".into());
    spans[0].input = Some(5);
    spans[0].output = Some(6);
    spans[1].model = Some("m-b".into());
    spans[1].input = Some(7);
    spans[2].name = "dup-c".into();
    spans[2].input = Some(1_000);
    spans[2].model = Some("m-a".into());
    ingest_spans(&e, &spans);
    m.spans.extend(spans);
    let mut logs = vec![log(1_000), log(7_000), log(8_000)];
    logs[0].trace = Some(id(T1));
    logs[0].span = Some(1);
    logs[0].body = Some(string("hello"));
    ingest_logs(&e, &logs);
    m.logs.extend(logs);
    let mut pts = vec![
        point("m.cpu", 1, 500, 5),
        point("m.cpu", 1, 200, 222),
        point("m.reqs", 4, 300, 9),
    ];
    pts[2].kind = super::common::SUM;
    pts[2].temporality = 2;
    pts[2].monotonic = true;
    pts[2].start = 50;
    ingest_points(&e, &pts);
    m.points.extend(pts);
    let mut c = ann(T3, None, "q", "model", 0.1, 16);
    c.label = Some("good".into());
    c.comment = Some("a comment".into());
    let items = vec![c, ann(T3, Some(1), "len", "model", 12.0, 17)];
    for a in &items {
        note(&mut m, a);
    }
    annotate(&e, items);
    w.freeze();

    // The active buffer.
    let mut spans = vec![
        span(T4, 1, 70_000),
        span(T3, 1, 50_000),
        span(T1, 5, 10_400),
    ];
    spans[0].model = Some("m-a".into());
    spans[0].input = Some(11);
    spans[1].name = "dup-d".into();
    spans[1].input = Some(2_000);
    ingest_spans(&e, &spans);
    m.spans.extend(spans);
    let logs = vec![log(9_000), log(10_000)];
    ingest_logs(&e, &logs);
    m.logs.extend(logs);
    let mut pts = vec![point("m.cpu", 2, 600, 60), point("m.cpu", 2, 650, 0)];
    pts[1].flags = 1;
    pts[1].int = None;
    ingest_points(&e, &pts);
    m.points.extend(pts);
    let items = vec![
        nwdb_delete(id(T2), None, "q", "human"),
        ann(T4, None, "q", "eval", 0.3, 18),
    ];
    for a in &items {
        note(&mut m, a);
    }
    annotate(&e, items);
    m
}

fn nwdb_delete(trace: u128, span: Option<u64>, name: &str, source: &str) -> Annotation {
    super::common::delete(trace, span, name, source)
}

fn span_num(s: nwdb_core::SpanId) -> u64 {
    u64::from_be_bytes(s.0)
}

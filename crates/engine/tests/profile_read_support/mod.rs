//! A model of profile samples for the tests of the profile reads: plain
//! structs with stacks of frames, the buffer batches that hold them, and a
//! flame graph and a list of types worked out from the structs alone. A test
//! file includes `common` as well.
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use arrow_array::RecordBatch;
use nwdb_core::{
    BatchLimits, Frame, Link, Origin, ProfileBatchBuilder, ProfileRecord, ProfileRow,
    RecordDecoder, Result, SpanId, TraceId, normalise_address,
};
use nwdb_engine::{
    Engine, EngineOptions, FlameGraph, FlameQuery, ProfileLimits, ProfileType, ProfileTypesQuery,
    ScanLimits,
};

use super::common::decoders;

/// The log tag of the test profile encoding.
pub const PROFILE_TAG: u8 = 7;

/// One frame.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct F {
    pub function: String,
    pub system: String,
    pub file: String,
    pub line: i64,
    pub inlined: bool,
    /// File name of the mapping, or empty for no mapping.
    pub mapping: String,
    /// `kind:id`, or an id of the gnu kind.
    pub build_id: String,
    /// Offset in the mapping; the raw address is `load + offset`.
    pub offset: u64,
    pub load: u64,
    pub frame_type: String,
}

/// A frame with only a function name.
pub fn f(name: &str) -> F {
    F {
        function: name.to_string(),
        ..F::default()
    }
}

/// A frame with only an address in a mapping.
pub fn place(mapping: &str, offset: u64, load: u64) -> F {
    F {
        mapping: mapping.to_string(),
        offset,
        load,
        ..F::default()
    }
}

/// One sample. An empty `service` is a resource without a service name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S {
    pub service: String,
    pub ty: String,
    pub unit: String,
    pub period_type: String,
    pub period_unit: String,
    pub period: i64,
    pub time: i64,
    pub start: i64,
    pub value: i64,
    pub values: Vec<i64>,
    pub timestamps: Vec<i64>,
    /// 0 for none.
    pub trace: u8,
    pub span: u8,
    /// Leaf first.
    pub stack: Vec<F>,
    pub attrs: Vec<u8>,
}

/// A CPU sample of service `api` with one value.
pub fn s(time: i64, value: i64, stack: Vec<F>) -> S {
    S {
        service: "api".into(),
        ty: "cpu".into(),
        unit: "nanoseconds".into(),
        period_type: "cpu".into(),
        period_unit: "nanoseconds".into(),
        period: 10,
        time,
        start: time,
        value,
        values: vec![value],
        timestamps: Vec::new(),
        trace: 0,
        span: 0,
        stack,
        attrs: Vec::new(),
    }
}

pub fn trace_id(n: u8) -> TraceId {
    TraceId([n; 16])
}

pub fn span_id(n: u8) -> SpanId {
    SpanId([n; 8])
}

fn field(out: &mut Vec<u8>, number: u8, bytes: &[u8]) {
    out.push(number << 3 | 2);
    let mut n = bytes.len();
    while n >= 0x80 {
        out.push(n as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
    out.extend_from_slice(bytes);
}

/// The canonical attribute bytes of one string attribute, or nothing.
pub fn attribute(key: &str, value: &str) -> Vec<u8> {
    if value.is_empty() {
        return Vec::new();
    }
    let mut any = Vec::new();
    field(&mut any, 1, value.as_bytes());
    let mut kv = Vec::new();
    field(&mut kv, 1, key.as_bytes());
    field(&mut kv, 2, &any);
    // Field 0 is only the varint length prefix.
    let mut out = Vec::new();
    field(&mut out, 0, &kv);
    out.remove(0);
    out
}

impl F {
    pub fn address(&self) -> u64 {
        if self.mapping.is_empty() {
            self.load + self.offset
        } else {
            self.offset
        }
    }

    /// The build id as the scan shows it.
    pub fn shown_build_id(&self) -> String {
        match self.build_id.split_once(':') {
            _ if self.build_id.is_empty() => String::new(),
            Some(_) => self.build_id.clone(),
            None => format!("gnu:{}", self.build_id),
        }
    }

    fn encode(&self) -> Vec<u8> {
        let (kind, id) = self
            .build_id
            .split_once(':')
            .unwrap_or(("gnu", &self.build_id));
        let mapping_attrs = attribute(&format!("process.executable.build_id.{kind}"), id);
        let location_attrs = attribute("profile.frame.type", &self.frame_type);
        let raw = self.load + self.offset;
        let limit = if self.load == 0 {
            0
        } else {
            self.load + (1 << 30)
        };
        let mapped = !self.mapping.is_empty();
        let (address, normalised) = if self.load == 0 && mapped {
            (self.offset, false)
        } else {
            normalise_address(raw, self.load, limit, 0, mapped)
        };
        let mut out = Vec::new();
        Frame {
            function_name: &self.function,
            system_name: &self.system,
            file_name: &self.file,
            line: self.line,
            inlined: self.inlined,
            mapping_file_name: &self.mapping,
            mapping_attrs: &mapping_attrs,
            address_is_normalised: normalised,
            address,
            location_attrs: &location_attrs,
            raw_address: raw,
            memory_start: self.load,
            memory_limit: limit,
            ..Frame::default()
        }
        .encode(&mut out);
        out
    }

    /// The text of the node, by the rule of the design.
    pub fn label(&self) -> String {
        if !self.function.is_empty() {
            self.function.clone()
        } else if !self.system.is_empty() {
            self.system.clone()
        } else if !self.mapping.is_empty() {
            let base = self.mapping.rsplit('/').next().unwrap();
            format!("{base}+0x{:x}", self.offset)
        } else if !self.frame_type.is_empty() {
            format!("[{}]", self.frame_type)
        } else {
            "[unknown]".into()
        }
    }

    /// What tells two nodes under one parent apart.
    pub fn key(&self) -> (u8, String) {
        if !self.function.is_empty() || !self.system.is_empty() {
            (0, self.label())
        } else if !self.mapping.is_empty() {
            (
                1,
                format!("{}|{}|{}", self.mapping, self.build_id, self.offset),
            )
        } else if !self.frame_type.is_empty() {
            (2, self.frame_type.clone())
        } else {
            (3, String::new())
        }
    }
}

/// The buffer batch of `rows`.
pub fn batch(rows: &[S]) -> RecordBatch {
    let mut b = ProfileBatchBuilder::new(BatchLimits::DEFAULT);
    for r in rows {
        let origin = b.intern_origin(&Origin {
            service_name: (!r.service.is_empty()).then_some(r.service.as_str()),
            ..Origin::default()
        });
        let frames: Vec<_> = r
            .stack
            .iter()
            .map(|f| b.intern_frame(&f.encode()).expect("a frame").0)
            .collect();
        let stack = b.intern_stack(&frames);
        let mut record = Vec::new();
        ProfileRecord {
            profile_id: (r.trace > 0).then_some([r.trace; 16]),
            profile_start_ns: r.start,
            duration_ns: r.time - r.start,
            sample_type: &r.ty,
            sample_unit: &r.unit,
            period_type: &r.period_type,
            period_unit: &r.period_unit,
            period: r.period,
            attrs: &[],
            dropped_attributes_count: 0,
        }
        .encode(&mut record);
        let profile = b.intern_profile(&record).expect("a record");
        let attrs = b.intern_attrs(&r.attrs);
        let link = b.intern_link(Link {
            trace_id: (r.trace > 0).then(|| trace_id(r.trace)),
            span_id: (r.span > 0).then(|| span_id(r.span)),
        });
        b.append(&ProfileRow {
            origin,
            profile,
            attrs,
            link,
            stack,
            time_ns: r.time,
            value: r.value,
            values: &r.values,
            timestamps: &r.timestamps,
        });
    }
    b.finish()
}

/// The rows of each record ingested, so that replay can build them again.
static RECORDS: Mutex<Vec<Vec<S>>> = Mutex::new(Vec::new());

struct Replay;

impl RecordDecoder for Replay {
    fn decode(&self, record: &[u8]) -> Result<Vec<RecordBatch>> {
        let n: usize = std::str::from_utf8(record).unwrap().parse().unwrap();
        Ok(vec![batch(&RECORDS.lock().unwrap()[n])])
    }
}

pub fn open_profiles(o: EngineOptions) -> Engine {
    let mut d = decoders();
    d.push((PROFILE_TAG, Arc::new(Replay)));
    Engine::open(o, d).expect("open")
}

/// Ingests samples as one record and waits for the acknowledgement.
pub fn put(e: &Engine, rows: &[S]) {
    let n = {
        let mut records = RECORDS.lock().unwrap();
        records.push(rows.to_vec());
        records.len() - 1
    };
    let (tx, rx) = mpsc::channel();
    e.ingest(
        PROFILE_TAG,
        n.to_string().into_bytes(),
        vec![batch(rows)],
        move |r| {
            let _ = tx.send(r);
        },
    )
    .expect("ingest");
    rx.recv_timeout(Duration::from_secs(60))
        .expect("callback")
        .expect("durable");
}

pub fn scan_limits(state_bytes: usize) -> ScanLimits {
    ScanLimits {
        stop: Arc::new(AtomicBool::new(false)),
        state_bytes,
    }
}

pub fn limits() -> ProfileLimits {
    ProfileLimits::new(scan_limits(256 << 20), None)
}

/// A query for the CPU samples of the whole range.
pub fn cpu() -> FlameQuery {
    FlameQuery {
        from_ns: 0,
        to_ns: 1_000_000,
        sample_type: "cpu".into(),
        ..FlameQuery::default()
    }
}

pub fn all_types() -> ProfileTypesQuery {
    ProfileTypesQuery {
        from_ns: 0,
        to_ns: 1_000_000,
        ..ProfileTypesQuery::default()
    }
}

pub fn flame(e: &Engine, q: &FlameQuery) -> FlameGraph {
    e.snapshot()
        .flamegraph(q, &limits())
        .expect("a flame graph")
}

pub fn types(e: &Engine, q: &ProfileTypesQuery) -> Vec<ProfileType> {
    e.snapshot().profile_types(q, &limits()).expect("types")
}

/// Whether the model selects the row for a time range and a trace.
fn in_range(r: &S, from: i64, to: i64, trace: Option<TraceId>) -> bool {
    let first = if trace.is_some() { r.start } else { r.time };
    r.time > from && first <= to
}

/// A node as (names from the root, total, self), sorted.
pub type Nodes = Vec<(Vec<String>, i64, i64)>;

/// The nodes of a reply by their paths, after checking the shape: the root
/// first, parents before children.
pub fn nodes(g: &FlameGraph) -> Nodes {
    let mut paths: Vec<Vec<String>> = Vec::new();
    let mut out = Vec::new();
    for (i, n) in g.nodes.iter().enumerate() {
        let path = if i == 0 {
            assert_eq!(n.parent, -1);
            Vec::new()
        } else {
            assert!((0..i as i32).contains(&n.parent), "a parent comes first");
            let mut p = paths[n.parent as usize].clone();
            p.push(g.names[n.name as usize].clone());
            p
        };
        out.push((path.clone(), n.total, n.self_value));
        paths.push(path);
    }
    out.sort();
    out
}

/// What a flame graph should say.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Flame {
    pub nodes: Nodes,
    pub total: i64,
    pub rows: u64,
    pub observations: u64,
    pub times: u64,
    pub duration: i64,
    pub negative_rows: u64,
    pub negative_total: i64,
}

pub fn got(g: &FlameGraph) -> Flame {
    Flame {
        nodes: nodes(g),
        total: g.total,
        rows: g.rows,
        observations: g.observations,
        times: g.profile_times,
        duration: g.largest_duration_ns,
        negative_rows: g.negative_rows,
        negative_total: g.negative_total,
    }
}

/// The labels and keys of the frames from the root to a node.
type Path = Vec<(String, (u8, String))>;

/// Service, type, unit, period type, period unit and period.
type Identity = (String, String, String, String, String, i64);

/// The flame graph of `rows` under `q`, by brute force and without folding.
pub fn model(rows: &[S], q: &FlameQuery) -> Flame {
    let mut tree: BTreeMap<Path, (i64, i64)> = BTreeMap::new();
    tree.insert(Vec::new(), (0, 0));
    let mut m = Flame::default();
    let mut times = BTreeSet::new();
    for r in rows {
        if r.ty != q.sample_type
            || q.service.as_ref().is_some_and(|v| *v != r.service)
            || q.unit.as_ref().is_some_and(|v| *v != r.unit)
            || q.period_type.as_ref().is_some_and(|v| *v != r.period_type)
            || q.period_unit.as_ref().is_some_and(|v| *v != r.period_unit)
            || q.period.is_some_and(|v| v != r.period)
            || !in_range(r, q.from_ns, q.to_ns, q.trace_id)
            || q.trace_id
                .is_some_and(|t| r.trace == 0 || t != trace_id(r.trace))
            || q.span_id
                .is_some_and(|t| r.span == 0 || t != span_id(r.span))
        {
            continue;
        }
        m.rows += 1;
        m.observations += if r.timestamps.is_empty() {
            r.values.len()
        } else {
            r.timestamps.len()
        } as u64;
        m.duration = m.duration.max(r.time - r.start);
        times.insert(r.time);
        if r.value < 0 {
            m.negative_rows += 1;
            m.negative_total += r.value;
            continue;
        }
        let path: Vec<_> = r.stack.iter().rev().map(|f| (f.label(), f.key())).collect();
        for n in 0..=path.len() {
            tree.entry(path[..n].to_vec()).or_default().0 += r.value;
        }
        tree.get_mut(&path).unwrap().1 += r.value;
    }
    m.times = times.len() as u64;
    m.total = tree[&Vec::new()].0;
    m.nodes = tree
        .into_iter()
        .map(|(p, (total, own))| (p.into_iter().map(|n| n.0).collect(), total, own))
        .collect();
    m.nodes.sort();
    m
}

/// One entry of the model's list of types.
pub type Type = (String, String, String, i64, u64, i64, i64, i64, Option<i64>);

/// The list of types of `rows`: service, type, unit, period, rows, first and
/// last time, largest duration and the sum of an additive type.
pub fn model_types(rows: &[S], q: &ProfileTypesQuery) -> Vec<Type> {
    let mut map: BTreeMap<Identity, Vec<&S>> = BTreeMap::new();
    for r in rows {
        if q.service.as_ref().is_some_and(|v| *v != r.service)
            || !in_range(r, q.from_ns, q.to_ns, q.trace_id)
            || q.trace_id
                .is_some_and(|t| r.trace == 0 || t != trace_id(r.trace))
            || q.span_id
                .is_some_and(|t| r.span == 0 || t != span_id(r.span))
        {
            continue;
        }
        let key = (
            r.service.clone(),
            r.ty.clone(),
            r.unit.clone(),
            r.period_type.clone(),
            r.period_unit.clone(),
            r.period,
        );
        map.entry(key).or_default().push(r);
    }
    map.into_iter()
        .map(|((service, ty, unit, _, _, period), rows)| {
            let additive = matches!(ty.as_str(), "cpu" | "samples");
            (
                service,
                ty,
                unit,
                period,
                rows.len() as u64,
                rows.iter().map(|r| r.time).min().unwrap(),
                rows.iter().map(|r| r.time).max().unwrap(),
                rows.iter().map(|r| r.time - r.start).max().unwrap(),
                additive.then(|| rows.iter().map(|r| r.value).sum()),
            )
        })
        .collect()
}

pub fn got_types(list: &[ProfileType]) -> Vec<Type> {
    list.iter()
        .map(|t| {
            assert_eq!(t.additive, t.sum.is_some());
            (
                t.service.as_deref().unwrap_or_default().to_string(),
                t.sample_type.to_string(),
                t.unit.to_string(),
                t.period,
                t.rows,
                t.first_ns,
                t.last_ns,
                t.largest_duration_ns,
                t.sum,
            )
        })
        .collect()
}

/// A mixed set of rows: two services, a CPU and a snapshot type, recursion,
/// inline chains, address-only frames, an empty stack, negative values and
/// links to spans. Times are `from + 0..n`.
pub fn mixed(from: i64, n: i64) -> Vec<S> {
    let inline = |name: &str, inlined| F {
        inlined,
        file: "a.rs".into(),
        line: 3,
        ..f(name)
    };
    let stacks: Vec<Vec<F>> = vec![
        vec![f("read"), f("main")],
        // A stack that was cut, with its marker.
        vec![f("leaf"), f("[truncated]"), f("main")],
        vec![
            F {
                build_id: "go:xyz".into(),
                ..place("/usr/bin/server", 0x80, 0x2000)
            },
            f("main"),
        ],
        vec![f("walk"), f("walk"), f("walk"), f("main")],
        vec![inline("hash", true), inline("insert", false), f("main")],
        vec![place("/usr/lib/libc.so", 0x10, 0x1000), f("main")],
        vec![place("/usr/lib/libc.so", 0x10, 0x9000), f("main")],
        vec![
            F {
                file: "b.rs".into(),
                ..f("read")
            },
            f("main"),
        ],
        vec![
            F {
                frame_type: "kernel".into(),
                ..F::default()
            },
            F::default(),
        ],
        Vec::new(),
    ];
    (0..n)
        .map(|k| {
            let mut r = s(
                from + k,
                k % 7 + 1,
                stacks[k as usize % stacks.len()].clone(),
            );
            r.service = ["api", "worker"][(k / 3) as usize % 2].into();
            r.start = r.time - k % 5;
            r.trace = (k % 4) as u8;
            r.span = (k % 3) as u8;
            if k % 11 == 0 {
                r.value = -r.value;
                r.values = vec![r.value];
            }
            if k % 13 == 0 {
                r.timestamps = vec![r.time, r.time];
                r.values = Vec::new();
                r.value = 2;
            }
            if k % 9 == 0 {
                r.ty = "inuse_space".into();
                r.unit = "bytes".into();
            }
            r
        })
        .collect()
}

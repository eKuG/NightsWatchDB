//! The entity graph of a range of traces, derived from span rows.
//!
//! [`Graph`] takes one whole trace at a time ([`Graph::add_trace`]) and keeps
//! only entities and edges, under [`GraphLimits`]. The rules that turn the
//! spans of one trace into entities and edges are in the README of this
//! crate (section Graph). Nothing here does IO, reads a clock or keeps global
//! state; the same spans in any order, added in any order of traces, give the
//! same [`Graph::finish`]. Each trace must be added once, whole: a trace added
//! twice counts twice.

mod ident;
mod rules;

use arrow_array::types::Int32Type;
use arrow_array::{
    Array, DictionaryArray, FixedSizeBinaryArray, Int32Array, Int64Array, LargeBinaryArray,
    RecordBatch, StringArray, UInt64Array,
};
use ident::ParsedResource;
use nwdb_core::{Error, Result, SpanId, TraceId, col};
use rules::{Acc, Local, NONE};
use std::collections::HashMap;
use std::sync::Arc;
use twox_hash::XxHash3_128;

/// The span columns the graph reads; the binary passes them to the engine.
pub const GRAPH_COLUMNS: [&str; 15] = [
    col::SPAN_ID,
    col::PARENT_SPAN_ID,
    col::KIND,
    col::STATUS_CODE,
    col::START_NS,
    col::END_NS,
    col::SERVICE_NAME,
    col::RESOURCE,
    col::OPERATION,
    col::PROVIDER,
    col::REQUEST_MODEL,
    col::AGENT_NAME,
    col::TOOL_NAME,
    col::ATTRS,
    col::ARRIVAL,
];

/// One span as the rules see it, borrowed from the batches of one trace.
#[derive(Clone, Copy, Debug, Default)]
pub struct GraphSpan<'a> {
    /// The span id.
    pub span_id: SpanId,
    /// The parent span id; `None` for a root.
    pub parent: Option<SpanId>,
    /// OTLP `SpanKind`; 0 is read as INTERNAL.
    pub kind: i32,
    /// `status_code == 2`.
    pub error: bool,
    /// Start time in nanoseconds.
    pub start_ns: i64,
    /// End time in nanoseconds.
    pub end_ns: i64,
    /// The `service.name` column; read only when the resource has none.
    pub service: Option<&'a str>,
    /// The OTLP `Resource` message bytes.
    pub resource: Option<&'a [u8]>,
    /// `gen_ai.operation.name`.
    pub operation: Option<&'a str>,
    /// The provider column.
    pub provider: Option<&'a str>,
    /// `gen_ai.request.model`.
    pub request_model: Option<&'a str>,
    /// `gen_ai.agent.name`.
    pub agent_name: Option<&'a str>,
    /// `gen_ai.tool.name`.
    pub tool_name: Option<&'a str>,
    /// Length-prefixed `KeyValue` messages, as the `attrs` column stores them.
    pub attrs: Option<&'a [u8]>,
}

/// A string column that may be a dictionary column.
enum Strs<'a> {
    Plain(&'a StringArray),
    Dict(&'a Int32Array, &'a StringArray),
}

/// A binary column that may be a dictionary column.
enum Bins<'a> {
    Plain(&'a LargeBinaryArray),
    Dict(&'a Int32Array, &'a LargeBinaryArray),
}

impl<'a> Strs<'a> {
    fn get(&self, row: usize) -> Option<&'a str> {
        match self {
            Strs::Plain(a) => (a.is_valid(row)).then(|| a.value(row)),
            Strs::Dict(k, v) => {
                let k = usize::try_from(k.is_valid(row).then(|| k.value(row))?).ok()?;
                (k < v.len() && v.is_valid(k)).then(|| v.value(k))
            }
        }
    }
}

impl<'a> Bins<'a> {
    fn get(&self, row: usize) -> Option<&'a [u8]> {
        match self {
            Bins::Plain(a) => (a.is_valid(row)).then(|| a.value(row)),
            Bins::Dict(k, v) => {
                let k = usize::try_from(k.is_valid(row).then(|| k.value(row))?).ok()?;
                (k < v.len() && v.is_valid(k)).then(|| v.value(k))
            }
        }
    }
}

/// The columns of one batch, checked once.
struct Cols<'a> {
    span_id: &'a FixedSizeBinaryArray,
    parent: &'a FixedSizeBinaryArray,
    kind: &'a Int32Array,
    status: &'a Int32Array,
    start: &'a Int64Array,
    end: &'a Int64Array,
    service: Strs<'a>,
    resource: Bins<'a>,
    operation: &'a StringArray,
    provider: &'a StringArray,
    model: &'a StringArray,
    agent: &'a StringArray,
    tool: &'a StringArray,
    attrs: &'a LargeBinaryArray,
}

fn column<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T> {
    batch
        .column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref::<T>())
        .ok_or_else(|| {
            Error::corrupt(format!(
                "graph batch column `{name}` is missing or has the wrong type"
            ))
        })
}

fn strs<'a>(batch: &'a RecordBatch, name: &str) -> Result<Strs<'a>> {
    let c = batch
        .column_by_name(name)
        .ok_or_else(|| Error::corrupt(format!("graph batch column `{name}` is missing")))?;
    if let Some(d) = c.as_any().downcast_ref::<DictionaryArray<Int32Type>>() {
        if let Some(v) = d.values().as_any().downcast_ref::<StringArray>() {
            return Ok(Strs::Dict(d.keys(), v));
        }
    } else if let Some(a) = c.as_any().downcast_ref::<StringArray>() {
        return Ok(Strs::Plain(a));
    }
    Err(Error::corrupt(format!(
        "graph batch column `{name}` has the wrong type"
    )))
}

fn bins<'a>(batch: &'a RecordBatch, name: &str) -> Result<Bins<'a>> {
    let c = batch
        .column_by_name(name)
        .ok_or_else(|| Error::corrupt(format!("graph batch column `{name}` is missing")))?;
    if let Some(d) = c.as_any().downcast_ref::<DictionaryArray<Int32Type>>() {
        if let Some(v) = d.values().as_any().downcast_ref::<LargeBinaryArray>() {
            return Ok(Bins::Dict(d.keys(), v));
        }
    } else if let Some(a) = c.as_any().downcast_ref::<LargeBinaryArray>() {
        return Ok(Bins::Plain(a));
    }
    Err(Error::corrupt(format!(
        "graph batch column `{name}` has the wrong type"
    )))
}

impl<'a> Cols<'a> {
    fn new(b: &'a RecordBatch) -> Result<Self> {
        // The arrival column is not read by the rules; it must be there so
        // the batches are the projection the engine hands out.
        column::<UInt64Array>(b, col::ARRIVAL)?;
        Ok(Self {
            span_id: column(b, col::SPAN_ID)?,
            parent: column(b, col::PARENT_SPAN_ID)?,
            kind: column(b, col::KIND)?,
            status: column(b, col::STATUS_CODE)?,
            start: column(b, col::START_NS)?,
            end: column(b, col::END_NS)?,
            service: strs(b, col::SERVICE_NAME)?,
            resource: bins(b, col::RESOURCE)?,
            operation: column(b, col::OPERATION)?,
            provider: column(b, col::PROVIDER)?,
            model: column(b, col::REQUEST_MODEL)?,
            agent: column(b, col::AGENT_NAME)?,
            tool: column(b, col::TOOL_NAME)?,
            attrs: column(b, col::ATTRS)?,
        })
    }
}

fn opt(a: &StringArray, row: usize) -> Option<&str> {
    a.is_valid(row).then(|| a.value(row))
}

/// Fills `out` with the spans `rows` (batch, row) of `batches`, which hold
/// [`GRAPH_COLUMNS`] by name. A missing or mistyped column is
/// [`Error::Corrupt`]; a row outside its batch is
/// [`Error::InvalidArgument`].
pub fn graph_spans<'a>(
    batches: &'a [RecordBatch],
    rows: &[(u32, u32)],
    out: &mut Vec<GraphSpan<'a>>,
) -> Result<()> {
    let cols = batches.iter().map(Cols::new).collect::<Result<Vec<_>>>()?;
    out.reserve(rows.len());
    for &(b, r) in rows {
        let (c, r) = (
            cols.get(b as usize).ok_or_else(|| {
                Error::invalid_argument("graph row names a batch that is not there")
            })?,
            r as usize,
        );
        if r >= c.span_id.len() {
            return Err(Error::invalid_argument("graph row is outside its batch"));
        }
        let id = |a: &FixedSizeBinaryArray| {
            a.is_valid(r)
                .then(|| SpanId::from_slice(a.value(r)).ok())
                .flatten()
        };
        out.push(GraphSpan {
            span_id: id(c.span_id).unwrap_or_default(),
            parent: id(c.parent).filter(|p| !p.is_zero()),
            kind: if c.kind.is_valid(r) {
                c.kind.value(r)
            } else {
                0
            },
            error: c.status.is_valid(r) && c.status.value(r) == 2,
            start_ns: if c.start.is_valid(r) {
                c.start.value(r)
            } else {
                0
            },
            end_ns: if c.end.is_valid(r) { c.end.value(r) } else { 0 },
            service: c.service.get(r),
            resource: c.resource.get(r),
            operation: opt(c.operation, r),
            provider: opt(c.provider, r),
            request_model: opt(c.model, r),
            agent_name: opt(c.agent, r),
            tool_name: opt(c.tool, r),
            attrs: (c.attrs.is_valid(r)).then(|| c.attrs.value(r)),
        });
    }
    Ok(())
}

/// XXH3-128 over the type and the identity attributes (names and values as
/// text).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EntityId(pub u128);

/// The type of an edge.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum EdgeType {
    /// Service to service, database, model, external or remote agent.
    Calls,
    /// Service to messaging destination.
    Publishes,
    /// Messaging destination to service.
    Consumes,
    /// Service to the agent it runs.
    Runs,
    /// Agent to tool, or agent to model.
    Uses,
    /// Agent to agent.
    Invokes,
    /// Between entities of one resource.
    On,
}

/// One entity: a service, host, pod, database, model, agent, and so on.
#[derive(Clone, Debug)]
pub struct Entity {
    /// The id.
    pub id: EntityId,
    /// `service`, `host`, `k8s.pod`, and so on.
    pub kind: &'static str,
    /// The identity attributes, each value cut to 256 bytes.
    pub key: Vec<(&'static str, String)>,
    /// Cut to 256 bytes.
    pub name: String,
    /// True when the identity cannot merge distinct things (a uid, a DNS
    /// name, a service name); false for names that can repeat and for IP
    /// addresses.
    pub strong: bool,
    /// Earliest start of a span that showed it.
    pub first_ns: i64,
    /// Latest end of a span that showed it.
    pub last_ns: i64,
}

/// One edge of the graph, with its sums over all traces.
#[derive(Clone, Debug)]
pub struct Edge {
    /// The source entity.
    pub src: EntityId,
    /// The destination entity.
    pub dst: EntityId,
    /// The edge type.
    pub kind: EdgeType,
    /// Calls seen; 0 for `On`.
    pub calls: u64,
    /// Calls with status ERROR.
    pub errors: u64,
    /// Sum of call durations; a negative duration counts 0.
    pub duration_sum_ns: u64,
    /// Longest call duration.
    pub duration_max_ns: u64,
    /// At most three: traces with an error on the edge first, then the
    /// smallest ids.
    pub examples: Vec<TraceId>,
}

/// What the rules could not use, counted over all traces.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GraphCounts {
    /// A parent id that is not in the assembled trace.
    pub parent_missing: u64,
    /// A call or message span with no usable identity.
    pub unnamed_calls: u64,
    /// Attributes or resource bytes that did not parse.
    pub unreadable_attrs: u64,
}

/// Caps on what a [`Graph`] holds.
#[derive(Clone, Copy, Debug)]
pub struct GraphLimits {
    /// Most entities held.
    pub max_entities: usize,
    /// Most edges held.
    pub max_edges: usize,
}

/// Parsed resources kept at once; past this the cache is emptied (the answer
/// does not change, only the work).
const RESOURCE_CACHE_MAX: usize = 4096;
/// Example trace ids kept per edge, in each of the two classes.
const EXAMPLES: usize = 3;

#[derive(Default)]
struct EdgeState {
    acc: Acc,
    /// The smallest ids of traces with an error on the edge.
    failed: Vec<TraceId>,
    /// The smallest ids of the other traces.
    ok: Vec<TraceId>,
}

fn offer(ids: &mut Vec<TraceId>, t: TraceId) {
    if let Err(at) = ids.binary_search(&t) {
        ids.insert(at, t);
        ids.truncate(EXAMPLES);
    }
}

/// A parsed resource and whether its entities and `on` edges are in the graph.
struct CachedResource {
    parsed: Arc<ParsedResource>,
    merged: bool,
}

/// Work space of one trace, kept between traces so that a small trace does
/// not pay for allocating it.
#[derive(Default)]
struct Scratch {
    by_slice: HashMap<(usize, usize), u32>,
    by_hash: HashMap<(u128, usize), u32>,
    res: Vec<Arc<ParsedResource>>,
    keys: Vec<(u128, usize)>,
    times: Vec<(i64, i64)>,
    merged: Vec<bool>,
    slot: Vec<u32>,
    local: Local,
}

/// Accumulates whole traces; its memory is the entities and edges, capped,
/// and a cache of parsed resources.
pub struct Graph {
    limits: GraphLimits,
    entities: HashMap<EntityId, Entity>,
    edges: HashMap<rules::EdgeKey, EdgeState>,
    counts: GraphCounts,
    /// Parsed resources by the XXH3-128 and the length of their bytes. Two
    /// different byte strings of one length with one 128-bit hash would
    /// share a parse; the hash is not defended against that.
    resources: HashMap<(u128, usize), CachedResource>,
    scratch: Scratch,
}

impl Graph {
    /// An empty graph under `limits`.
    pub fn new(limits: GraphLimits) -> Self {
        Self {
            limits,
            entities: HashMap::new(),
            edges: HashMap::new(),
            counts: GraphCounts::default(),
            resources: HashMap::new(),
            scratch: Scratch::default(),
        }
    }

    /// Adds one whole trace: one copy of each span, in any order. Each trace
    /// must be added once, whole. Past a cap it fails with
    /// [`Error::InvalidArgument`] telling the caller to narrow the range. The
    /// graph is then spent: the sets only grow, so every later `add_trace`
    /// fails too, and the caller must drop the graph and not call
    /// [`Graph::finish`] on it (past the entity cap the failing trace has made
    /// its entities but not its edges; past the edge cap it has made both).
    ///
    /// The cap is passed exactly when the entities or the edges of all the
    /// traces added so far exceed it, so whether it is passed does not depend
    /// on the order of the traces.
    pub fn add_trace(&mut self, trace: TraceId, spans: &[GraphSpan<'_>]) -> Result<()> {
        let order = rules::canonical(spans);
        let sp: Vec<&GraphSpan<'_>> = order.iter().map(|&i| &spans[i]).collect();
        let mut sc = std::mem::take(&mut self.scratch);
        sc.by_slice.clear();
        sc.by_hash.clear();
        sc.res.clear();
        sc.keys.clear();
        sc.times.clear();
        sc.merged.clear();
        sc.slot.clear();
        sc.slot.resize(sp.len(), NONE);

        // Resources: the same slice of a batch is found without hashing; any
        // other is found by the hash of its bytes. One parse, one slot and
        // one count of unreadable bytes per distinct bytes in the trace.
        for (i, s) in sp.iter().enumerate() {
            let Some(bytes) = s.resource else { continue };
            let at = (bytes.as_ptr() as usize, bytes.len());
            let k = match sc.by_slice.get(&at) {
                Some(&k) => k,
                None => {
                    let key = (XxHash3_128::oneshot(bytes), bytes.len());
                    let k = match sc.by_hash.get(&key) {
                        Some(&k) => k,
                        None => {
                            if self.resources.len() >= RESOURCE_CACHE_MAX {
                                self.resources.clear();
                            }
                            let parsed = self
                                .resources
                                .entry(key)
                                .or_insert_with(|| CachedResource {
                                    parsed: Arc::new(ParsedResource::parse(bytes)),
                                    merged: false,
                                })
                                .parsed
                                .clone();
                            sc.local.counts.unreadable_attrs += u64::from(parsed.unreadable);
                            sc.res.push(parsed);
                            sc.keys.push(key);
                            sc.times.push((i64::MAX, i64::MIN));
                            let k = (sc.res.len() - 1) as u32;
                            sc.by_hash.insert(key, k);
                            k
                        }
                    };
                    sc.by_slice.insert(at, k);
                    k
                }
            };
            sc.slot[i] = k;
            let t = &mut sc.times[k as usize];
            t.0 = t.0.min(s.start_ns);
            t.1 = t.1.max(s.end_ns);
        }

        rules::derive(&sp, &sc.slot, &sc.res, &self.entities, &mut sc.local);
        // A resource merged before only has its times widened; a new one
        // makes its entities and `on` edges.
        for key in &sc.keys {
            let done = self.resources.get(key).is_some_and(|c| c.merged);
            sc.merged.push(done);
        }
        rules::resource_entities(&sc.res, &sc.times, &sc.merged, &mut sc.local);
        for (k, _) in sc.merged.iter().enumerate().filter(|(_, m)| **m) {
            let (start, end) = sc.times[k];
            for e in &sc.res[k].entities {
                if let Some(x) = self.entities.get_mut(&e.id) {
                    x.first_ns = x.first_ns.min(start);
                    x.last_ns = x.last_ns.max(end);
                }
            }
        }
        for key in &sc.keys {
            if let Some(c) = self.resources.get_mut(key) {
                c.merged = true;
            }
        }
        let r = self.commit(trace, &mut sc.local);
        self.scratch = sc;
        r
    }

    fn commit(&mut self, trace: TraceId, local: &mut Local) -> Result<()> {
        self.counts.parent_missing += local.counts.parent_missing;
        self.counts.unnamed_calls += local.counts.unnamed_calls;
        self.counts.unreadable_attrs += local.counts.unreadable_attrs;
        local.counts = GraphCounts::default();
        for (id, le) in local.ents.drain() {
            match self.entities.entry(id) {
                std::collections::hash_map::Entry::Occupied(mut o) => {
                    let e = o.get_mut();
                    e.first_ns = e.first_ns.min(le.first);
                    e.last_ns = e.last_ns.max(le.last);
                    if let Some(d) = le.desc
                        && d.name < e.name
                    {
                        e.name = d.name;
                    }
                }
                std::collections::hash_map::Entry::Vacant(v) => {
                    if let Some(mut e) = le.desc {
                        e.first_ns = le.first;
                        e.last_ns = le.last;
                        v.insert(e);
                    }
                }
            }
        }
        if self.entities.len() > self.limits.max_entities {
            local.edges.clear();
            return Err(narrow("entities", self.limits.max_entities));
        }
        for (key, acc) in local.edges.drain() {
            let s = self.edges.entry(key).or_default();
            s.acc.calls = s.acc.calls.saturating_add(acc.calls);
            s.acc.errors = s.acc.errors.saturating_add(acc.errors);
            s.acc.sum = s.acc.sum.saturating_add(acc.sum);
            s.acc.max = s.acc.max.max(acc.max);
            if key.2 != EdgeType::On {
                if acc.errors > 0 {
                    offer(&mut s.failed, trace);
                } else {
                    offer(&mut s.ok, trace);
                }
            }
        }
        if self.edges.len() > self.limits.max_edges {
            return Err(narrow("edges", self.limits.max_edges));
        }
        Ok(())
    }

    /// Entities by id, edges by (source, destination, type), and the
    /// counters.
    pub fn finish(self) -> (Vec<Entity>, Vec<Edge>, GraphCounts) {
        let mut entities: Vec<Entity> = self.entities.into_values().collect();
        entities.sort_by_key(|e| e.id);
        let mut edges: Vec<Edge> = self
            .edges
            .into_iter()
            .map(|((src, dst, kind), s)| {
                let mut examples = s.failed;
                for t in s.ok {
                    if examples.len() < EXAMPLES && !examples.contains(&t) {
                        examples.push(t);
                    }
                }
                Edge {
                    src,
                    dst,
                    kind,
                    calls: s.acc.calls,
                    errors: s.acc.errors,
                    duration_sum_ns: s.acc.sum,
                    duration_max_ns: s.acc.max,
                    examples,
                }
            })
            .collect();
        edges.sort_by_key(|e| (e.src, e.dst, e.kind));
        (entities, edges, self.counts)
    }
}

fn narrow(what: &str, cap: usize) -> Error {
    Error::invalid_argument(format!(
        "the graph holds more than {cap} {what}; narrow the range"
    ))
}

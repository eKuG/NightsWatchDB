//! `GET /api/v1/graph` and `GET /api/v1/entities`: the entity graph of the
//! traces that start in a range, derived on read. One query of the two runs at
//! a time; a second is refused at once. See the README, "Entity graph".

use super::{Api, ApiError, Params, Slot, json_bytes, short};
use axum::extract::{Extension, RawQuery, State};
use axum::http::StatusCode;
use axum::http::header::RETRY_AFTER;
use axum::response::{IntoResponse, Response};
use nwdb_core::Error;
use nwdb_engine::{Engine, ScanLimits, WholeLimits, WholeStats};
use nwdb_otlp::graph::{
    Edge, EdgeType, Entity, EntityId, GRAPH_COLUMNS, Graph, GraphCounts, GraphLimits, graph_spans,
};
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

const DEFAULT_LIMIT: usize = 1000;
const MAX_LIMIT: usize = 10_000;
const DEFAULT_DEPTH: usize = 2;
const MAX_DEPTH: usize = 4;
/// Entities and edges one answer may hold; past either the request fails.
const MAX_ENTITIES: usize = 100_000;
const MAX_EDGES: usize = 200_000;
/// Reads of a trace from a part other than the one that emits it, and of those
/// the ones from parts that are off the disk.
const MAX_SPLIT_READS: u64 = 20_000;
const MAX_EVICTED_READS: u64 = 1_000;
/// A trace with more spans is skipped and counted.
const MAX_TRACE_SPANS: u32 = 100_000;
/// State the walk may hold for the buffers and the trace in hand.
const STATE_BYTES: usize = 256 << 20;

/// What the server gives the graph routes.
pub(crate) struct GraphSettings {
    /// Most spans one query walks.
    pub max_spans: u64,
    /// How long one query may run.
    pub deadline: Duration,
    /// Tests only: while set, a query that holds the gate waits (until the
    /// flag is cleared or the deadline passes) before it walks.
    pub pause: Arc<AtomicBool>,
}

#[derive(Default)]
struct Counts {
    queries: AtomicU64,
    refused_busy: AtomicU64,
    cut_by_cap: AtomicU64,
    stopped_by_deadline: AtomicU64,
    spans_walked: AtomicU64,
}

/// The gate, the settings and the counters of the two routes.
pub(super) struct GraphState {
    gate: Arc<Semaphore>,
    settings: GraphSettings,
    counts: Counts,
}

impl GraphState {
    pub(super) fn new(settings: GraphSettings) -> Self {
        Self {
            gate: Arc::new(Semaphore::new(1)),
            settings,
            counts: Counts::default(),
        }
    }

    /// The fields `/api/v1/stats` adds.
    pub(super) fn fields(&self) -> [(&'static str, u64); 5] {
        let c = &self.counts;
        let get = |a: &AtomicU64| a.load(Ordering::Relaxed);
        [
            ("graph_queries", get(&c.queries)),
            ("graph_refused_busy", get(&c.refused_busy)),
            ("graph_cut_by_cap", get(&c.cut_by_cap)),
            ("graph_stopped_by_deadline", get(&c.stopped_by_deadline)),
            ("graph_spans_walked", get(&c.spans_walked)),
        ]
    }
}

pub(super) enum Fail {
    Api(ApiError),
    Busy,
}

impl From<ApiError> for Fail {
    fn from(e: ApiError) -> Self {
        Fail::Api(e)
    }
}

impl IntoResponse for Fail {
    fn into_response(self) -> Response {
        match self {
            Fail::Api(e) => e.into_response(),
            Fail::Busy => {
                let mut r = ApiError::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "another graph or entities query is running; try again in a moment",
                )
                .into_response();
                r.headers_mut().insert(RETRY_AFTER, "1".parse().unwrap());
                r
            }
        }
    }
}

/// What a walk found.
struct Walked {
    from_ns: i64,
    to_ns: i64,
    stats: WholeStats,
    entities: Vec<Entity>,
    edges: Vec<Edge>,
    counts: GraphCounts,
}

/// How the work on the blocking pool ended.
enum Outcome {
    Body(Vec<u8>),
    Refused(ApiError),
    Deadline,
    Failed(Error),
}

/// Aborts the deadline timer when the request is done or dropped.
struct Timer(JoinHandle<()>);

impl Drop for Timer {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn walk(
    engine: &Engine,
    st: &GraphState,
    from_ns: i64,
    to_ns: i64,
    stop: &Arc<AtomicBool>,
) -> nwdb_core::Result<Walked> {
    while st.settings.pause.load(Ordering::Relaxed) && !stop.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(5));
    }
    let limits = WholeLimits {
        scan: ScanLimits {
            stop: stop.clone(),
            state_bytes: STATE_BYTES,
        },
        max_spans: st.settings.max_spans,
        max_split_reads: MAX_SPLIT_READS,
        max_evicted_reads: MAX_EVICTED_READS,
        max_trace_spans: MAX_TRACE_SPANS,
    };
    let mut graph = Graph::new(GraphLimits {
        max_entities: MAX_ENTITIES,
        max_edges: MAX_EDGES,
    });
    let stats = engine
        .snapshot()
        .whole_traces(from_ns, to_ns, &GRAPH_COLUMNS, &limits, |t| {
            let mut spans = Vec::with_capacity(t.rows.len());
            graph_spans(t.batches, t.rows, &mut spans)?;
            graph.add_trace(t.trace_id, &spans)
        })?;
    let (entities, edges, counts) = graph.finish();
    Ok(Walked {
        from_ns,
        to_ns,
        stats,
        entities,
        edges,
        counts,
    })
}

/// Takes the gate, walks on the blocking pool under the deadline, and builds
/// the body there too, so the gate covers all the work.
async fn query(
    api: &Api,
    slot: Slot,
    from_ns: i64,
    to_ns: i64,
    build: impl FnOnce(Walked) -> Result<Vec<u8>, ApiError> + Send + 'static,
) -> Result<Response, Fail> {
    if from_ns >= to_ns {
        return Err(ApiError::bad("`from` must be before `to`").into());
    }
    let st = api.graph.clone();
    let Ok(permit) = st.gate.clone().try_acquire_owned() else {
        st.counts.refused_busy.fetch_add(1, Ordering::Relaxed);
        return Err(Fail::Busy);
    };
    st.counts.queries.fetch_add(1, Ordering::Relaxed);
    let stop = Arc::new(AtomicBool::new(false));
    let fired = Arc::new(AtomicBool::new(false));
    let _timer = Timer(tokio::spawn({
        let (stop, fired, after) = (stop.clone(), fired.clone(), st.settings.deadline);
        async move {
            tokio::time::sleep(after).await;
            fired.store(true, Ordering::SeqCst);
            stop.store(true, Ordering::SeqCst);
        }
    }));
    let outcome = api
        .run(slot, move |engine| {
            let _permit = permit;
            let counts = &st.counts;
            Ok(match walk(&engine, &st, from_ns, to_ns, &stop) {
                Ok(w) => {
                    counts
                        .spans_walked
                        .fetch_add(w.stats.spans, Ordering::Relaxed);
                    if w.stats.covered_from_ns > from_ns || w.stats.traces_over_cap > 0 {
                        counts.cut_by_cap.fetch_add(1, Ordering::Relaxed);
                    }
                    match build(w) {
                        Ok(body) => Outcome::Body(body),
                        Err(e) => Outcome::Refused(e),
                    }
                }
                Err(_) if fired.load(Ordering::SeqCst) => {
                    counts.stopped_by_deadline.fetch_add(1, Ordering::Relaxed);
                    Outcome::Deadline
                }
                Err(e) => {
                    if matches!(e, Error::InvalidArgument(_)) {
                        counts.cut_by_cap.fetch_add(1, Ordering::Relaxed);
                    }
                    Outcome::Failed(e)
                }
            })
        })
        .await?;
    match outcome {
        Outcome::Body(b) => Ok(json_bytes(StatusCode::OK, b)),
        Outcome::Refused(e) => Err(e.into()),
        Outcome::Deadline => Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            format!(
                "the query ran past {} s; narrow the range",
                api.graph.settings.deadline.as_secs_f64()
            ),
        )
        .into()),
        Outcome::Failed(e) => Err(api.error(&e).into()),
    }
}

fn hex(id: EntityId) -> String {
    format!("{:032x}", id.0)
}

fn type_name(t: EdgeType) -> &'static str {
    match t {
        EdgeType::Calls => "calls",
        EdgeType::Publishes => "publishes",
        EdgeType::Consumes => "consumes",
        EdgeType::Runs => "runs",
        EdgeType::Uses => "uses",
        EdgeType::Invokes => "invokes",
        EdgeType::On => "on",
    }
}

fn entity_json(e: &Entity) -> Value {
    let key: Map<String, Value> = e
        .key
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.as_str().into()))
        .collect();
    json!({
        "id": hex(e.id),
        "type": e.kind,
        "name": e.name,
        "key": key,
        "strong": e.strong,
        "first_ns": e.first_ns,
        "last_ns": e.last_ns,
    })
}

fn edge_json(e: &Edge) -> Value {
    let mut m = Map::new();
    m.insert("src".into(), hex(e.src).into());
    m.insert("dst".into(), hex(e.dst).into());
    m.insert("type".into(), type_name(e.kind).into());
    if e.kind != EdgeType::On {
        m.insert("calls".into(), e.calls.into());
        m.insert("errors".into(), e.errors.into());
        m.insert("duration_sum_ns".into(), e.duration_sum_ns.into());
        m.insert("duration_max_ns".into(), e.duration_max_ns.into());
        let ex: Vec<String> = e.examples.iter().map(|t| t.to_string()).collect();
        m.insert("examples".into(), ex.into());
    }
    Value::Object(m)
}

/// The fields every answer starts with, and the counters.
fn head(w: &Walked, truncated: bool) -> Map<String, Value> {
    let mut m = Map::new();
    m.insert("from_ns".into(), w.from_ns.into());
    m.insert("to_ns".into(), w.to_ns.into());
    m.insert("covered_from_ns".into(), w.stats.covered_from_ns.into());
    m.insert("complete".into(), (w.stats.traces_over_cap == 0).into());
    m.insert("truncated".into(), truncated.into());
    m
}

fn counts_json(w: &Walked) -> Value {
    let (s, c) = (&w.stats, &w.counts);
    json!({
        "traces": s.traces,
        "spans": s.spans,
        "split_traces": s.split_traces,
        "split_reads": s.split_reads,
        "evicted_reads": s.evicted_reads,
        "duplicates_dropped": s.duplicates_dropped,
        "parent_missing": c.parent_missing,
        "unnamed_calls": c.unnamed_calls,
        "unreadable_attrs": c.unreadable_attrs,
        "traces_over_cap": s.traces_over_cap,
        "spans_in_traces_over_cap": s.spans_in_traces_over_cap,
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Direction {
    Out,
    In,
    Both,
}

struct Root {
    id: EntityId,
    depth: usize,
    direction: Direction,
}

fn parse_root(p: &mut Params) -> Result<Option<Root>, ApiError> {
    let depth = p.take("depth");
    let direction = p.take("direction");
    let Some(root) = p.take("root") else {
        if depth.is_some() || direction.is_some() {
            return Err(ApiError::bad("`depth` and `direction` need `root`"));
        }
        return Ok(None);
    };
    if root.len() != 32 || !root.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(ApiError::bad("`root` must be 32 hexadecimal characters"));
    }
    let id = EntityId(u128::from_str_radix(&root, 16).expect("32 hex digits"));
    let depth = match depth {
        None => DEFAULT_DEPTH,
        Some(d) => d
            .parse::<usize>()
            .ok()
            .filter(|n| (1..=MAX_DEPTH).contains(n))
            .ok_or_else(|| ApiError::bad(format!("`depth` must be 1 to {MAX_DEPTH}")))?,
    };
    let direction = match direction.as_deref() {
        None | Some("both") => Direction::Both,
        Some("out") => Direction::Out,
        Some("in") => Direction::In,
        Some(d) => {
            return Err(ApiError::bad(format!(
                "`direction` must be out, in or both, not `{}`",
                short(d, 32)
            )));
        }
    };
    Ok(Some(Root {
        id,
        depth,
        direction,
    }))
}

/// The edges a breadth-first walk from the root follows, at most `depth`
/// steps, and the entities it reaches (the root first).
fn reach(root: &Root, edges: Vec<Edge>) -> (HashSet<EntityId>, Vec<Edge>) {
    let mut at: HashMap<EntityId, Vec<usize>> = HashMap::new();
    for (i, e) in edges.iter().enumerate() {
        if root.direction != Direction::In {
            at.entry(e.src).or_default().push(i);
        }
        if root.direction != Direction::Out {
            at.entry(e.dst).or_default().push(i);
        }
    }
    let mut seen = HashSet::from([root.id]);
    let mut taken = vec![false; edges.len()];
    let mut queue = VecDeque::from([(root.id, 0)]);
    while let Some((id, d)) = queue.pop_front() {
        if d == root.depth {
            continue;
        }
        for &i in at.get(&id).into_iter().flatten() {
            taken[i] = true;
            let e = &edges[i];
            let other = if e.src == id { e.dst } else { e.src };
            if seen.insert(other) {
                queue.push_back((other, d + 1));
            }
        }
    }
    let edges = edges
        .into_iter()
        .zip(taken)
        .filter_map(|(e, t)| t.then_some(e))
        .collect();
    (seen, edges)
}

pub(super) async fn graph(
    State(api): State<Api>,
    Extension(slot): Extension<Slot>,
    RawQuery(raw): RawQuery,
) -> Result<Response, Fail> {
    let mut p = Params::parse(raw)?;
    let (from_ns, to_ns) = p.range()?;
    let root = parse_root(&mut p)?;
    let limit = p.limit(DEFAULT_LIMIT, MAX_LIMIT)?;
    p.finish()?;
    query(&api, slot, from_ns, to_ns, move |mut w| {
        let mut edges = std::mem::take(&mut w.edges);
        let mut entities: HashMap<EntityId, &Entity> =
            w.entities.iter().map(|e| (e.id, e)).collect();
        let mut keep: Option<HashSet<EntityId>> = None;
        if let Some(root) = &root {
            if !entities.contains_key(&root.id) {
                return Err(ApiError::new(
                    StatusCode::NOT_FOUND,
                    "`root` is not an entity of the answer",
                ));
            }
            let (seen, taken) = reach(root, edges);
            edges = taken;
            keep = Some(seen);
        }
        // calls descending, then ids: a total order.
        edges.sort_by(|a, b| {
            b.calls
                .cmp(&a.calls)
                .then_with(|| (a.src, a.dst, a.kind).cmp(&(b.src, b.dst, b.kind)))
        });
        let truncated = edges.len() > limit;
        edges.truncate(limit);
        let named: HashSet<EntityId> = if truncated {
            // Only what the returned edges name, and the root.
            edges
                .iter()
                .flat_map(|e| [e.src, e.dst])
                .chain(root.as_ref().map(|r| r.id))
                .collect()
        } else {
            keep.unwrap_or_else(|| entities.keys().copied().collect())
        };
        entities.retain(|id, _| named.contains(id));
        let mut shown: Vec<&Entity> = entities.into_values().collect();
        shown.sort_by_key(|e| e.id);
        let mut body = head(&w, truncated);
        body.insert(
            "entities".into(),
            shown.into_iter().map(entity_json).collect(),
        );
        body.insert("edges".into(), edges.iter().map(edge_json).collect());
        body.insert("counts".into(), counts_json(&w));
        Ok(Value::Object(body).to_string().into_bytes())
    })
    .await
}

pub(super) async fn entities(
    State(api): State<Api>,
    Extension(slot): Extension<Slot>,
    RawQuery(raw): RawQuery,
) -> Result<Response, Fail> {
    let mut p = Params::parse(raw)?;
    let (from_ns, to_ns) = p.range()?;
    let kind = p.take("type");
    let q = p.take("q").map(|q| q.to_lowercase());
    let limit = p.limit(DEFAULT_LIMIT, MAX_LIMIT)?;
    p.finish()?;
    query(&api, slot, from_ns, to_ns, move |w| {
        let mut found: Vec<&Entity> = w
            .entities
            .iter()
            .filter(|e| kind.as_deref().is_none_or(|k| e.kind == k))
            .filter(|e| {
                q.as_deref()
                    .is_none_or(|q| e.name.to_lowercase().contains(q))
            })
            .collect();
        found.sort_by(|a, b| (a.kind, &a.name, a.id).cmp(&(b.kind, &b.name, b.id)));
        let truncated = found.len() > limit;
        found.truncate(limit);
        let mut body = head(&w, truncated);
        body.insert(
            "entities".into(),
            found.into_iter().map(entity_json).collect(),
        );
        body.insert("counts".into(), counts_json(&w));
        Ok(Value::Object(body).to_string().into_bytes())
    })
    .await
}

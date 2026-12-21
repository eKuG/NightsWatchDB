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
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{Semaphore, oneshot, watch};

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
/// State the walk may hold in all: 32 bytes for each buffered row, the plan,
/// and the trace in hand with the bytes of its rows.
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
    /// Turns true when the server shuts down; a walk in flight is stopped.
    pub shutdown: watch::Receiver<bool>,
    /// The gate: one graph or entities query at a time. The server keeps a
    /// handle to wait for the walk in flight when it shuts down.
    pub gate: Arc<Semaphore>,
}

#[derive(Default)]
struct Counts {
    queries: AtomicU64,
    refused_busy: AtomicU64,
    cut_by_cap: AtomicU64,
    stopped_by_deadline: AtomicU64,
    stopped_client_gone: AtomicU64,
    spans_walked: AtomicU64,
}

/// The gate, the settings and the counters of the two routes.
pub(super) struct GraphState {
    settings: GraphSettings,
    counts: Counts,
}

impl GraphState {
    pub(super) fn new(settings: GraphSettings) -> Self {
        Self {
            settings,
            counts: Counts::default(),
        }
    }

    /// The fields `/api/v1/stats` adds.
    pub(super) fn fields(&self) -> [(&'static str, u64); 6] {
        let c = &self.counts;
        let get = |a: &AtomicU64| a.load(Ordering::Relaxed);
        [
            ("graph_queries", get(&c.queries)),
            ("graph_refused_busy", get(&c.refused_busy)),
            ("graph_cut_by_cap", get(&c.cut_by_cap)),
            ("graph_stopped_by_deadline", get(&c.stopped_by_deadline)),
            ("graph_stopped_client_gone", get(&c.stopped_client_gone)),
            ("graph_spans_walked", get(&c.spans_walked)),
        ]
    }
}

pub(super) enum Fail {
    Api(ApiError),
    Busy,
    /// An error that goes away when the request is made again: a 503 that
    /// says when.
    Retry(ApiError),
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
            Fail::Busy => Fail::Retry(ApiError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "another graph or entities query is running; try again in a moment",
            ))
            .into_response(),
            Fail::Retry(e) => {
                let mut r = e.into_response();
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
    /// Stopped because the client left or the server shut down: nobody waits
    /// for the answer.
    Gone,
    /// Parts left the disk while the walk ran and its reads from the bucket
    /// would have passed the cap.
    PartsLeft(Error),
    Failed(Error),
}

/// Adds its count to the counter when it is dropped, so a walk that panics
/// still counts the spans it walked.
struct Tally<'a> {
    total: &'a AtomicU64,
    spans: u64,
}

impl Drop for Tally<'_> {
    fn drop(&mut self) {
        self.total.fetch_add(self.spans, Ordering::Relaxed);
    }
}

/// Whether `e` is the engine's error for parts that left the disk during the
/// walk.
fn parts_left(e: &Error) -> bool {
    matches!(e, Error::Unavailable(m) if m.starts_with(nwdb_engine::PARTS_LEFT))
}

/// Why a walk was told to stop, the first reason that came.
const RUNNING: u8 = 0;
const DEADLINE: u8 = 1;
const CLIENT_GONE: u8 = 2;
const SHUTDOWN: u8 = 3;

/// Sets the stop flag of a walk, with the reason, unless it is set already.
fn stop_for(stop: &AtomicBool, why: &AtomicU8, reason: u8) {
    let _ = why.compare_exchange(RUNNING, reason, Ordering::SeqCst, Ordering::SeqCst);
    stop.store(true, Ordering::SeqCst);
}

/// Dropped with the request: a client that left, or a server that dropped
/// the connection, stops the walk. After a walk that is over it does nothing.
struct ClientGone {
    stop: Arc<AtomicBool>,
    why: Arc<AtomicU8>,
}

impl Drop for ClientGone {
    fn drop(&mut self) {
        stop_for(&self.stop, &self.why, CLIENT_GONE);
    }
}

fn walk(
    engine: &Engine,
    st: &GraphState,
    from_ns: i64,
    to_ns: i64,
    stop: &Arc<AtomicBool>,
    walked: &mut u64,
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
            *walked += t.rows.len() as u64;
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
    let Ok(permit) = st.settings.gate.clone().try_acquire_owned() else {
        st.counts.refused_busy.fetch_add(1, Ordering::Relaxed);
        return Err(Fail::Busy);
    };
    st.counts.queries.fetch_add(1, Ordering::Relaxed);
    let stop = Arc::new(AtomicBool::new(false));
    let why = Arc::new(AtomicU8::new(RUNNING));
    // The deadline and the server's shutdown stop the walk from a task that
    // lives as long as the walk, not as long as the request: the walk goes on
    // on the blocking pool when the request is dropped.
    let (over, over_rx) = oneshot::channel::<()>();
    tokio::spawn({
        let (stop, why, after) = (stop.clone(), why.clone(), st.settings.deadline);
        let mut shutdown = st.settings.shutdown.clone();
        async move {
            tokio::select! {
                () = tokio::time::sleep(after) => stop_for(&stop, &why, DEADLINE),
                _ = shutdown.wait_for(|down| *down) => stop_for(&stop, &why, SHUTDOWN),
                _ = over_rx => {}
            }
        }
    });
    let _gone = ClientGone {
        stop: stop.clone(),
        why: why.clone(),
    };
    let outcome = api
        .run(slot, move |engine| {
            let (_permit, _over) = (permit, over);
            let counts = &st.counts;
            let mut tally = Tally {
                total: &counts.spans_walked,
                spans: 0,
            };
            let result = walk(&engine, &st, from_ns, to_ns, &stop, &mut tally.spans);
            Ok(match result {
                Ok(w) => {
                    if w.stats.covered_from_ns > from_ns || w.stats.traces_over_cap > 0 {
                        counts.cut_by_cap.fetch_add(1, Ordering::Relaxed);
                    }
                    match build(w) {
                        Ok(body) => Outcome::Body(body),
                        Err(e) => Outcome::Refused(e),
                    }
                }
                Err(e) if parts_left(&e) => {
                    counts.cut_by_cap.fetch_add(1, Ordering::Relaxed);
                    Outcome::PartsLeft(e)
                }
                Err(Error::Unavailable(_)) if stop.load(Ordering::SeqCst) => {
                    match why.load(Ordering::SeqCst) {
                        DEADLINE => {
                            counts.stopped_by_deadline.fetch_add(1, Ordering::Relaxed);
                            Outcome::Deadline
                        }
                        _ => {
                            counts.stopped_client_gone.fetch_add(1, Ordering::Relaxed);
                            Outcome::Gone
                        }
                    }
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
        Outcome::Gone => Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "the query was stopped because its client left or the server is shutting down",
        )
        .into()),
        Outcome::PartsLeft(e) => Err(Fail::Retry(api.error(&e))),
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
        // Entities with no edge at all, found before any edge is cut.
        let linked: HashSet<EntityId> = edges.iter().flat_map(|e| [e.src, e.dst]).collect();
        if let Some(root) = &root {
            if !entities.contains_key(&root.id) {
                return Err(ApiError::new(
                    StatusCode::NOT_FOUND,
                    "`root` is not an entity of the answer",
                ));
            }
            edges = reach(root, edges).1;
        }
        // calls descending, then ids: a total order.
        edges.sort_by(|a, b| {
            b.calls
                .cmp(&a.calls)
                .then_with(|| (a.src, a.dst, a.kind).cmp(&(b.src, b.dst, b.kind)))
        });
        let mut truncated = edges.len() > limit;
        edges.truncate(limit);
        // The entities the returned edges name, the root, and, without a
        // root, entities that have no edge, up to `limit` of them.
        let mut named: HashSet<EntityId> = edges
            .iter()
            .flat_map(|e| [e.src, e.dst])
            .chain(root.as_ref().map(|r| r.id))
            .collect();
        if root.is_none() {
            let mut alone: Vec<&Entity> = entities
                .values()
                .copied()
                .filter(|e| !linked.contains(&e.id))
                .collect();
            alone.sort_by(|a, b| (a.kind, &a.name, a.id).cmp(&(b.kind, &b.name, b.id)));
            truncated |= alone.len() > limit;
            named.extend(alone.into_iter().take(limit).map(|e| e.id));
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    /// The engine's error for parts that left the disk is recognised, and a
    /// 503 that says to try again carries `Retry-After`, as a busy gate does.
    #[test]
    fn parts_that_left_the_disk_are_a_503_with_retry_after() {
        let e = Error::unavailable(format!(
            "{}: more than 1000 reads from parts that are off the disk; try again",
            nwdb_engine::PARTS_LEFT
        ));
        assert!(parts_left(&e));
        assert!(!parts_left(&Error::unavailable("the scan was stopped")));
        assert!(!parts_left(&Error::invalid_argument(
            nwdb_engine::PARTS_LEFT
        )));
        let r = Fail::Retry(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            e.to_string(),
        ))
        .into_response();
        assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(r.headers().get(RETRY_AFTER).unwrap(), "1");
        let plain = Fail::Api(ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "x")).into_response();
        assert!(plain.headers().get(RETRY_AFTER).is_none());
        let busy = Fail::Busy.into_response();
        assert_eq!(busy.headers().get(RETRY_AFTER).unwrap(), "1");
    }
}

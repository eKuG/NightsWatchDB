//! `GET /api/v1/profiles/types` and `GET /api/v1/profiles/flamegraph`. Two of
//! these queries run at a time, both routes together; a third is refused at
//! once, as on the graph routes. See the README, "Profiles".

use super::graph::Fail;
use super::{Api, ApiError, Params, Slot, json_bytes};
use crate::{ProfileHook, ProfileStage};
use axum::extract::{Extension, RawQuery, State};
use axum::http::StatusCode;
use axum::response::Response;
use nwdb_core::{SpanId, TraceId};
use nwdb_engine::{
    FlameGraph, FlameNode, FlameQuery, PROFILE_DEFAULT_NODES, PROFILE_MAX_NODES, ProfileError,
    ProfileLimits, ProfileType, ProfileTypesQuery, ScanLimits, Snapshot,
};
use serde::{Serialize, Serializer};
use std::io;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, oneshot, watch};

/// Profile queries that run at once.
pub(crate) const PERMITS: usize = 2;
/// State one query may hold.
const STATE_BYTES: usize = 256 << 20;
/// The most bytes of one reply. What the walk holds for its result is within
/// [`STATE_BYTES`]; the engine does not say how much that is, so the text has
/// a limit of its own.
const REPLY_BYTES: usize = 64 << 20;
/// Bytes of reply written between two looks at the stop flag and the deadline.
const CHECK_EVERY: usize = 64 * 1024;

/// What the server gives the profile routes.
pub(crate) struct ProfileSettings {
    /// How long one query may run.
    pub deadline: Duration,
    /// Tests only.
    pub hook: Option<ProfileHook>,
    /// Turns true when the server shuts down; a walk in flight is stopped.
    pub shutdown: watch::Receiver<bool>,
    /// The gate. The server keeps a handle to wait for the walks in flight
    /// when it shuts down.
    pub gate: Arc<Semaphore>,
}

/// Stops the walk when the request is dropped: the client left, or the server
/// dropped the connection. After a walk that is over it does nothing.
struct ClientGone(Arc<AtomicBool>);

impl Drop for ClientGone {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Takes a permit and runs `walk` on the blocking pool, where the reply is
/// written too, so that the permit covers all the work.
async fn query<R: Serialize>(
    api: &Api,
    slot: Slot,
    walk: impl FnOnce(&Snapshot, &ProfileLimits) -> Result<R, ProfileError> + Send + 'static,
) -> Result<Response, Fail> {
    let st = api.profiles.clone();
    let Ok(permit) = st.gate.clone().try_acquire_owned() else {
        return Err(Fail::Retry(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "two profile queries are running; try again in a moment",
        )));
    };
    let stop = Arc::new(AtomicBool::new(false));
    // The server's shutdown stops the walk from a task that lives as long as
    // the walk, not as long as the request.
    let (over, over_rx) = oneshot::channel::<()>();
    tokio::spawn({
        let stop = stop.clone();
        let mut shutdown = st.shutdown.clone();
        async move {
            tokio::select! {
                _ = shutdown.wait_for(|down| *down) => stop.store(true, Ordering::SeqCst),
                _ = over_rx => {}
            }
        }
    });
    let _gone = ClientGone(stop.clone());
    let deadline = Instant::now() + st.deadline;
    let result = api
        .run(slot, move |engine| {
            let (_permit, _over) = (permit, over);
            let mut limits = ProfileLimits::new(
                ScanLimits {
                    stop: stop.clone(),
                    state_bytes: STATE_BYTES,
                },
                Some(deadline),
            );
            if let Some(hook) = st.hook.clone() {
                hook(ProfileStage::Start, &stop);
                // A chunk of one row, so that a test can act inside a walk.
                let stop = stop.clone();
                limits = limits.with_chunks(1, Arc::new(move || hook(ProfileStage::Chunk, &stop)));
            }
            Ok(walk(&engine.snapshot(), &limits).and_then(|reply| {
                if let Some(hook) = &st.hook {
                    hook(ProfileStage::Walked, &stop);
                }
                render(&reply, &limits, REPLY_BYTES)
            }))
        })
        .await?;
    match result {
        Ok(body) => Ok(json_bytes(StatusCode::OK, body)),
        Err(e) => Err(failed(api, e).into()),
    }
}

/// The reply to a query that has no answer. There is never a partial one.
fn failed(api: &Api, e: ProfileError) -> ApiError {
    let code = match &e {
        ProfileError::Read(e) => return api.error(e),
        ProfileError::Deadline => {
            return ApiError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                format!(
                    "the query ran past {} s; narrow the range",
                    api.profiles.deadline.as_secs_f64()
                ),
            );
        }
        ProfileError::Stopped => StatusCode::SERVICE_UNAVAILABLE,
        ProfileError::Choices { .. }
        | ProfileError::NotAdditive { .. }
        | ProfileError::SpanWithoutTrace
        | ProfileError::TotalTooLarge
        | ProfileError::StateLimit { .. } => StatusCode::BAD_REQUEST,
    };
    ApiError::new(code, e.to_string())
}

// ---- parameters ----

/// What both routes take.
struct Common {
    from_ns: i64,
    to_ns: i64,
    service: Option<String>,
    trace_id: Option<TraceId>,
    span_id: Option<SpanId>,
}

fn id<T: FromStr<Err = nwdb_core::Error>>(
    api: &Api,
    p: &mut Params,
    name: &str,
) -> Result<Option<T>, ApiError> {
    p.take(name)
        .map(|v| v.parse().map_err(|e| api.error(&e)))
        .transpose()
}

fn common(api: &Api, p: &mut Params) -> Result<Common, ApiError> {
    let ranged = ["from", "to"]
        .iter()
        .all(|n| p.0.iter().any(|(k, _)| k == n));
    let (from_ns, to_ns) = p.range()?;
    let service = p.take("service");
    let trace_id = id(api, p, "trace_id")?;
    let span_id = id(api, p, "span_id")?;
    if span_id.is_some() && trace_id.is_none() {
        return Err(ApiError::bad("`span_id` needs `trace_id`"));
    }
    if trace_id.is_some() && !ranged {
        return Err(ApiError::bad("`trace_id` needs `from` and `to`"));
    }
    if from_ns >= to_ns {
        return Err(ApiError::bad("`from` must be before `to`"));
    }
    Ok(Common {
        from_ns,
        to_ns,
        service,
        trace_id,
        span_id,
    })
}

// ---- writing the reply ----

/// Whether the query may go on: the engine makes the same test between the
/// chunks of its walk.
fn check(limits: &ProfileLimits) -> Result<(), ProfileError> {
    if limits.scan.stop.load(Ordering::SeqCst) {
        return Err(ProfileError::Stopped);
    }
    if limits.deadline.is_some_and(|d| Instant::now() >= d) {
        return Err(ProfileError::Deadline);
    }
    Ok(())
}

/// The text of a reply as it is written. It fails once the text would pass
/// `cap` bytes, and once the query is stopped or past its deadline.
struct Text<'a> {
    out: Vec<u8>,
    cap: usize,
    limits: &'a ProfileLimits,
    next_check: usize,
    failed: Option<ProfileError>,
}

impl Text<'_> {
    fn take(&mut self, bytes: &[u8]) -> Result<(), ProfileError> {
        let len = self.out.len() + bytes.len();
        if len > self.cap {
            return Err(ProfileError::StateLimit { limit: self.cap });
        }
        if len >= self.next_check {
            check(self.limits)?;
            self.next_check = len + CHECK_EVERY;
        }
        if len > self.out.capacity() {
            // Grown by hand, so that the buffer never passes the cap.
            let room = (self.out.capacity() * 2).clamp(len, self.cap);
            self.out.reserve_exact(room - self.out.len());
        }
        self.out.extend_from_slice(bytes);
        Ok(())
    }
}

impl io::Write for Text<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        match self.take(bytes) {
            Ok(()) => Ok(bytes.len()),
            Err(e) => {
                self.failed = Some(e);
                Err(io::Error::other("the reply was given up"))
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// `reply` as JSON of at most `cap` bytes, written from the values it borrows.
fn render(
    reply: &impl Serialize,
    limits: &ProfileLimits,
    cap: usize,
) -> Result<Vec<u8>, ProfileError> {
    check(limits)?;
    let mut text = Text {
        out: Vec::new(),
        cap,
        limits,
        next_check: CHECK_EVERY,
        failed: None,
    };
    match serde_json::to_writer(&mut text, reply) {
        Ok(()) => Ok(text.out),
        // Only the writer can fail: the reply holds numbers and text.
        Err(e) => Err(text
            .failed
            .take()
            .unwrap_or_else(|| ProfileError::Read(nwdb_core::Error::other(e)))),
    }
}

// ---- types ----

struct Types {
    from: i64,
    to: i64,
    types: Vec<ProfileType>,
}

/// One entry of the list, over the engine's.
#[derive(Serialize)]
struct Entry<'a> {
    service: Option<&'a str>,
    #[serde(rename = "type")]
    sample_type: &'a str,
    unit: &'a str,
    period_type: &'a str,
    period_unit: &'a str,
    period: i64,
    rows: u64,
    first_ns: i64,
    last_ns: i64,
    largest_duration_ns: i64,
    additive: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    sum: Option<i64>,
}

fn entries<S: Serializer>(types: &[ProfileType], s: S) -> Result<S::Ok, S::Error> {
    s.collect_seq(types.iter().map(|t| Entry {
        service: t.service.as_deref(),
        sample_type: &t.sample_type,
        unit: &t.unit,
        period_type: &t.period_type,
        period_unit: &t.period_unit,
        period: t.period,
        rows: t.rows,
        first_ns: t.first_ns,
        last_ns: t.last_ns,
        largest_duration_ns: t.largest_duration_ns,
        additive: t.additive,
        sum: t.sum,
    }))
}

impl Serialize for Types {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Body<'a> {
            from: i64,
            to: i64,
            #[serde(serialize_with = "entries")]
            types: &'a [ProfileType],
        }
        Body {
            from: self.from,
            to: self.to,
            types: &self.types,
        }
        .serialize(s)
    }
}

pub(super) async fn types(
    State(api): State<Api>,
    Extension(slot): Extension<Slot>,
    RawQuery(raw): RawQuery,
) -> Result<Response, Fail> {
    let mut p = Params::parse(raw)?;
    let c = common(&api, &mut p)?;
    p.finish()?;
    let q = ProfileTypesQuery {
        from_ns: c.from_ns,
        to_ns: c.to_ns,
        service: c.service,
        trace_id: c.trace_id,
        span_id: c.span_id,
    };
    query(&api, slot, move |snapshot, limits| {
        Ok(Types {
            from: q.from_ns,
            to: q.to_ns,
            types: snapshot.profile_types(&q, limits)?,
        })
    })
    .await
}

// ---- flame graph ----

struct Flame {
    graph: FlameGraph,
    /// Whether a span was asked for: only then is there a `trace_total`.
    span: bool,
}

/// A node is `[parent, name, total, self]`.
fn nodes<S: Serializer>(nodes: &[FlameNode], s: S) -> Result<S::Ok, S::Error> {
    s.collect_seq(
        nodes
            .iter()
            .map(|n| (n.parent, n.name, n.total, n.self_value)),
    )
}

impl Serialize for Flame {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Body<'a> {
            names: &'a [String],
            #[serde(serialize_with = "nodes")]
            nodes: &'a [FlameNode],
            total: i64,
            unit: Option<&'a str>,
            period_type: Option<&'a str>,
            period_unit: Option<&'a str>,
            period: Option<i64>,
            rows: u64,
            observations: u64,
            profile_times: u64,
            aggregation: &'a str,
            largest_duration_ns: i64,
            from: i64,
            to: i64,
            negative_rows: u64,
            negative_total: i64,
            #[serde(skip_serializing_if = "Option::is_none")]
            trace_total: Option<Option<i64>>,
        }
        let g = &self.graph;
        Body {
            names: &g.names,
            nodes: &g.nodes,
            total: g.total,
            unit: g.unit.as_deref(),
            period_type: g.period_type.as_deref(),
            period_unit: g.period_unit.as_deref(),
            period: g.period,
            rows: g.rows,
            observations: g.observations,
            profile_times: g.profile_times,
            aggregation: g.aggregation,
            largest_duration_ns: g.largest_duration_ns,
            from: g.from_ns,
            to: g.to_ns,
            negative_rows: g.negative_rows,
            negative_total: g.negative_total,
            trace_total: self.span.then_some(g.trace_total),
        }
        .serialize(s)
    }
}

pub(super) async fn flamegraph(
    State(api): State<Api>,
    Extension(slot): Extension<Slot>,
    RawQuery(raw): RawQuery,
) -> Result<Response, Fail> {
    let mut p = Params::parse(raw)?;
    let c = common(&api, &mut p)?;
    let Some(sample_type) = p.take("type") else {
        return Err(ApiError::bad("`type` is required").into());
    };
    let unit = p.take("unit");
    let period_type = p.take("period_type");
    let period_unit = p.take("period_unit");
    let period = p.int("period")?;
    let sum = match p.take("agg").as_deref() {
        None => false,
        Some("sum") => true,
        Some(_) => return Err(ApiError::bad("`agg` must be sum").into()),
    };
    let max_nodes = match p.take("max_nodes") {
        None => PROFILE_DEFAULT_NODES,
        Some(v) => v
            .parse::<usize>()
            .ok()
            .filter(|n| (1..=PROFILE_MAX_NODES).contains(n))
            .ok_or_else(|| {
                ApiError::bad(format!("`max_nodes` must be 1 to {PROFILE_MAX_NODES}"))
            })?,
    };
    p.finish()?;
    let q = FlameQuery {
        from_ns: c.from_ns,
        to_ns: c.to_ns,
        sample_type,
        unit,
        period_type,
        period_unit,
        period,
        service: c.service,
        trace_id: c.trace_id,
        span_id: c.span_id,
        sum,
        max_nodes: Some(max_nodes),
    };
    query(&api, slot, move |snapshot, limits| {
        Ok(Flame {
            graph: snapshot.flamegraph(&q, limits)?,
            span: q.span_id.is_some(),
        })
    })
    .await
}

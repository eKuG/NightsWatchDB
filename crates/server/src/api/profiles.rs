//! `GET /api/v1/profiles/types` and `GET /api/v1/profiles/flamegraph`. Two of
//! these queries run at a time, both routes together; a third is refused at
//! once, as on the graph routes. See the README, "Profiles".

use super::graph::Fail;
use super::{Api, ApiError, Params, Slot, json_bytes};
use crate::ProfileHook;
use axum::extract::{Extension, RawQuery, State};
use axum::http::StatusCode;
use axum::response::Response;
use nwdb_core::{SpanId, TraceId};
use nwdb_engine::{
    FlameGraph, FlameQuery, PROFILE_DEFAULT_NODES, PROFILE_MAX_NODES, ProfileError, ProfileLimits,
    ProfileType, ProfileTypesQuery, ScanLimits, Snapshot,
};
use serde_json::{Map, Value, json};
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, oneshot, watch};

/// Profile queries that run at once.
pub(crate) const PERMITS: usize = 2;
/// State one query may hold.
const STATE_BYTES: usize = 256 << 20;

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
/// built too, so that the permit covers all the work.
async fn query(
    api: &Api,
    slot: Slot,
    walk: impl FnOnce(&Snapshot, &ProfileLimits) -> Result<Vec<u8>, ProfileError> + Send + 'static,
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
            if let Some(hook) = &st.hook {
                hook(&stop);
            }
            let limits = ProfileLimits::new(
                ScanLimits {
                    stop,
                    state_bytes: STATE_BYTES,
                },
                Some(deadline),
            );
            Ok(walk(&engine.snapshot(), &limits))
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

// ---- types ----

fn type_json(t: ProfileType) -> Value {
    let mut m = Map::new();
    m.insert("service".into(), json!(t.service));
    m.insert("type".into(), t.sample_type.into());
    m.insert("unit".into(), t.unit.into());
    m.insert("period_type".into(), t.period_type.into());
    m.insert("period_unit".into(), t.period_unit.into());
    m.insert("period".into(), t.period.into());
    m.insert("rows".into(), t.rows.into());
    m.insert("first_ns".into(), t.first_ns.into());
    m.insert("last_ns".into(), t.last_ns.into());
    m.insert("largest_duration_ns".into(), t.largest_duration_ns.into());
    m.insert("additive".into(), t.additive.into());
    if let Some(sum) = t.sum {
        m.insert("sum".into(), sum.into());
    }
    Value::Object(m)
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
        let types: Vec<Value> = snapshot
            .profile_types(&q, limits)?
            .into_iter()
            .map(type_json)
            .collect();
        let body = json!({ "from": q.from_ns, "to": q.to_ns, "types": types });
        Ok(body.to_string().into_bytes())
    })
    .await
}

// ---- flame graph ----

/// The reply; `trace_total` is there only when a span was asked for.
fn flame_json(g: FlameGraph, span: bool) -> Vec<u8> {
    let nodes: Vec<Value> = g
        .nodes
        .iter()
        .map(|n| json!([n.parent, n.name, n.total, n.self_value]))
        .collect();
    let mut body = json!({
        "names": g.names,
        "nodes": nodes,
        "total": g.total,
        "unit": g.unit,
        "period_type": g.period_type,
        "period_unit": g.period_unit,
        "period": g.period,
        "rows": g.rows,
        "observations": g.observations,
        "profile_times": g.profile_times,
        "aggregation": g.aggregation,
        "largest_duration_ns": g.largest_duration_ns,
        "from": g.from_ns,
        "to": g.to_ns,
        "negative_rows": g.negative_rows,
        "negative_total": g.negative_total,
    });
    if span {
        body["trace_total"] = json!(g.trace_total);
    }
    body.to_string().into_bytes()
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
        let graph = snapshot.flamegraph(&q, limits)?;
        Ok(flame_json(graph, q.span_id.is_some()))
    })
    .await
}

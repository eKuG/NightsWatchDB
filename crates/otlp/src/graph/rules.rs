//! The rules that turn the spans of one trace into entities and edges.
//!
//! Everything works on the spans in one canonical order (by span id), as
//! indexes into plain vectors; no pass walks a list that grows with the
//! trace more than once per span.
//!
//! `attrs` is read only for the spans that need it: CLIENT, PRODUCER and
//! CONSUMER spans (their peer, database and messaging attributes) and the
//! outermost span of a tool chain (its transfer target). Reading it is the
//! cost that matters, so no other span has its attributes touched.

use super::ident::{self, ParsedResource, Peer, Spec};
use super::{EdgeType, Entity, EntityId, GraphCounts, GraphSpan};
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

pub(super) const NONE: u32 = u32::MAX;

const INTERNAL: u8 = 1;
const SERVER: u8 = 2;
const CLIENT: u8 = 3;
const PRODUCER: u8 = 4;
const CONSUMER: u8 = 5;

// What a span identifies, from the first rule that applies.
const ID_NONE: u8 = 0;
const ID_MESSAGING: u8 = 1;
const ID_DATABASE: u8 = 2;
const ID_MODEL: u8 = 3;
const ID_REMOTE_AGENT: u8 = 4;

pub(super) type EdgeKey = (EntityId, EntityId, EdgeType);

/// Sums for one edge.
#[derive(Clone, Copy, Default)]
pub(super) struct Acc {
    pub(super) calls: u64,
    pub(super) errors: u64,
    pub(super) sum: u64,
    pub(super) max: u64,
}

pub(super) struct LocalEnt {
    pub(super) first: i64,
    pub(super) last: i64,
    /// Set when the graph does not hold the entity yet, and always for the
    /// entities of a resource; of several the smallest name is kept.
    pub(super) desc: Option<Entity>,
}

/// What one trace saw, merged into the graph when the trace is done.
#[derive(Default)]
pub(super) struct Local {
    pub(super) ents: HashMap<EntityId, LocalEnt>,
    pub(super) edges: HashMap<EdgeKey, Acc>,
    pub(super) counts: GraphCounts,
}

/// Error and duration of the span an observation is taken from.
#[derive(Clone, Copy)]
struct St {
    err: bool,
    dur: u64,
}

impl Local {
    fn touch(
        &mut self,
        known: &HashMap<EntityId, Entity>,
        id: EntityId,
        start: i64,
        end: i64,
        build: impl FnOnce() -> Entity,
    ) {
        let e = self.ents.entry(id).or_insert_with(|| LocalEnt {
            first: start,
            last: end,
            desc: (!known.contains_key(&id)).then(build),
        });
        e.first = e.first.min(start);
        e.last = e.last.max(end);
    }

    /// Like `touch` for an entity that is shown by an attribute other than
    /// its identity: the description is always kept, the smallest name wins.
    fn touch_shown(&mut self, d: &Entity, start: i64, end: i64) {
        let e = self.ents.entry(d.id).or_insert_with(|| LocalEnt {
            first: start,
            last: end,
            desc: None,
        });
        e.first = e.first.min(start);
        e.last = e.last.max(end);
        match &mut e.desc {
            Some(x) => {
                if d.name < x.name {
                    x.name.clone_from(&d.name);
                }
            }
            None => e.desc = Some(d.clone()),
        }
    }

    fn ent(
        &mut self,
        known: &HashMap<EntityId, Entity>,
        spec: &Spec<'_>,
        s: i64,
        e: i64,
    ) -> EntityId {
        let id = spec.id();
        self.touch(known, id, s, e, || spec.entity());
        id
    }

    fn edge(&mut self, src: EntityId, dst: EntityId, kind: EdgeType, st: Option<St>) {
        let a = self.edges.entry((src, dst, kind)).or_default();
        if let Some(st) = st {
            a.calls = a.calls.saturating_add(1);
            a.errors = a.errors.saturating_add(u64::from(st.err));
            a.sum = a.sum.saturating_add(st.dur);
            a.max = a.max.max(st.dur);
        }
    }
}

/// The order of the spans of a trace: by span id, then by every field so
/// that two spans with one id sort the same whatever order they came in;
/// the first of each id is kept.
pub(super) fn canonical(spans: &[GraphSpan<'_>]) -> Vec<usize> {
    fn cmp(a: &GraphSpan<'_>, b: &GraphSpan<'_>) -> Ordering {
        (
            a.span_id, a.parent, a.kind, a.error, a.start_ns, a.end_ns, a.service,
        )
            .cmp(&(
                b.span_id, b.parent, b.kind, b.error, b.start_ns, b.end_ns, b.service,
            ))
            .then_with(|| {
                (a.resource, a.operation, a.provider, a.request_model).cmp(&(
                    b.resource,
                    b.operation,
                    b.provider,
                    b.request_model,
                ))
            })
            .then_with(|| {
                (a.agent_name, a.tool_name, a.attrs).cmp(&(b.agent_name, b.tool_name, b.attrs))
            })
    }
    let mut order: Vec<usize> = (0..spans.len()).collect();
    order.sort_by(|&a, &b| cmp(&spans[a], &spans[b]));
    order.dedup_by(|b, a| spans[*a].span_id == spans[*b].span_id);
    order
}

/// Makes the entities of each resource of the trace, and their `on` edges.
/// A resource flagged in `merged` was made by an earlier trace: the caller
/// only widens its times.
pub(super) fn resource_entities(
    res: &[Arc<ParsedResource>],
    times: &[(i64, i64)],
    merged: &[bool],
    out: &mut Local,
) {
    for (k, (r, &(start, end))) in res.iter().zip(times).enumerate() {
        if merged[k] {
            continue;
        }
        for e in &r.entities {
            out.touch_shown(e, start, end);
        }
        for &(s, d) in &r.on {
            out.edge(s, d, EdgeType::On, None);
        }
        if let (Some((ns, name)), Some(to)) = (&r.service, r.service_on) {
            let svc = ident::service(ns.as_deref(), name).id();
            out.edge(svc, to, EdgeType::On, None);
        }
    }
}

struct Svc<'s> {
    ns: Option<&'s str>,
    name: &'s str,
    id: EntityId,
    first: i64,
    last: i64,
}

struct Ag<'s> {
    svc: u32,
    name: &'s str,
    id: EntityId,
}

/// The in-process agent spans of one name, for the handoff and remote-agent
/// rules.
#[derive(Default)]
struct Named {
    /// Span indexes by (start, index).
    by_start: Vec<u32>,
    /// (preorder number, index), ascending.
    by_pre: Vec<(u32, u32)>,
}

fn present(s: Option<&str>) -> Option<&str> {
    s.filter(|s| !s.is_empty())
}

fn agent_spec<'s>(svcs: &[Svc<'s>], a: &Ag<'s>) -> Spec<'s> {
    let s = &svcs[a.svc as usize];
    ident::agent_in_process(s.ns, s.name, a.name)
}

/// The messaging rule for one span or call chain: `peer` holds its
/// identity, `kind` is the kind of the span that carries it, the stats and
/// times are those of the observed span.
#[allow(clippy::too_many_arguments)]
fn messaging(
    out: &mut Local,
    known: &HashMap<EntityId, Entity>,
    peer: &Peer<'_>,
    kind: u8,
    service: EntityId,
    st: St,
    start: i64,
    end: i64,
) {
    let dest = ident::destination(peer);
    let dest_id = dest.as_ref().map(|d| out.ent(known, d, start, end));
    let typ = peer.msg_type();
    if typ == Some("settle") {
        return;
    }
    let Some(dest) = dest_id else {
        out.counts.unnamed_calls += 1;
        return;
    };
    let publish = match typ {
        Some("create" | "send" | "publish") => true,
        Some("receive" | "process" | "deliver") => false,
        _ => match kind {
            PRODUCER => true,
            CONSUMER => false,
            _ => {
                out.counts.unnamed_calls += 1;
                return;
            }
        },
    };
    if publish {
        out.edge(service, dest, EdgeType::Publishes, Some(st));
    } else {
        out.edge(dest, service, EdgeType::Consumes, Some(st));
    }
}

fn parse_peer<'s>(s: &GraphSpan<'s>, out: &mut Local) -> Peer<'s> {
    match s.attrs.map(Peer::parse) {
        None => Peer::default(),
        Some(Some(p)) => p,
        Some(None) => {
            out.counts.unreadable_attrs += 1;
            Peer::default()
        }
    }
}

/// Derives the entities and edges of one trace. `sp` is the trace in
/// canonical order, one span per id; `slot` names each span's resource in
/// `res` (or `NONE`).
pub(super) fn derive<'s>(
    sp: &[&'s GraphSpan<'s>],
    slot: &[u32],
    res: &'s [Arc<ParsedResource>],
    known: &HashMap<EntityId, Entity>,
    out: &mut Local,
) {
    let n = sp.len();
    if n == 0 {
        return;
    }

    // Parent links. A parent that is not in the trace makes a root.
    let mut parent = vec![NONE; n];
    for (i, s) in sp.iter().enumerate() {
        if let Some(p) = s.parent {
            match sp.binary_search_by(|x| x.span_id.cmp(&p)) {
                Ok(j) => parent[i] = j as u32,
                Err(_) => out.counts.parent_missing += 1,
            }
        }
    }
    break_cycles(&mut parent);

    // Children (by index, so by span id) and a preorder with subtree sizes.
    let mut kid_at = vec![0u32; n + 1];
    for &p in &parent {
        if p != NONE {
            kid_at[p as usize + 1] += 1;
        }
    }
    for i in 0..n {
        kid_at[i + 1] += kid_at[i];
    }
    let mut kids = vec![0u32; kid_at[n] as usize];
    let mut fill = kid_at.clone();
    for (i, &p) in parent.iter().enumerate() {
        if p != NONE {
            kids[fill[p as usize] as usize] = i as u32;
            fill[p as usize] += 1;
        }
    }
    let kids_of = |i: usize| &kids[kid_at[i] as usize..kid_at[i + 1] as usize];
    let mut pre: Vec<u32> = Vec::with_capacity(n);
    let mut tin = vec![0u32; n];
    let mut depth = vec![0u32; n];
    let mut stack: Vec<u32> = (0..n as u32)
        .rev()
        .filter(|&i| parent[i as usize] == NONE)
        .collect();
    while let Some(i) = stack.pop() {
        tin[i as usize] = pre.len() as u32;
        pre.push(i);
        for &c in kids_of(i as usize).iter().rev() {
            depth[c as usize] = depth[i as usize] + 1;
            stack.push(c);
        }
    }
    let mut size = vec![1u32; n];
    for &i in pre.iter().rev() {
        let p = parent[i as usize];
        if p != NONE {
            size[p as usize] += size[i as usize];
        }
    }
    let tout: Vec<u32> = (0..n).map(|i| tin[i] + size[i]).collect();

    // Kind, error, duration, service.
    let kind: Vec<u8> = sp
        .iter()
        .map(|s| match s.kind {
            k @ 1..=5 => k as u8,
            _ => INTERNAL,
        })
        .collect();
    let st = |i: usize| St {
        err: sp[i].error,
        dur: sp[i].end_ns.saturating_sub(sp[i].start_ns).max(0) as u64,
    };
    let mut svcs: Vec<Svc<'s>> = Vec::new();
    let mut svc_ix: HashMap<(Option<&str>, &str), u32> = HashMap::new();
    let mut svc = vec![NONE; n];
    for i in 0..n {
        let r = (slot[i] != NONE).then(|| &*res[slot[i] as usize]);
        let (ns, name) = match r.and_then(|r| r.service.as_ref()) {
            Some((ns, name)) => (ns.as_deref(), Some(name.as_str())),
            None => (None, present(sp[i].service)),
        };
        let Some(name) = name else { continue };
        let k = *svc_ix.entry((ns, name)).or_insert_with(|| {
            svcs.push(Svc {
                ns,
                name,
                id: ident::service(ns, name).id(),
                first: i64::MAX,
                last: i64::MIN,
            });
            (svcs.len() - 1) as u32
        });
        svc[i] = k;
        let v = &mut svcs[k as usize];
        v.first = v.first.min(sp[i].start_ns);
        v.last = v.last.max(sp[i].end_ns);
    }

    // Peer attributes of the spans that carry them, and what each span
    // identifies.
    let mut peers: Vec<Option<Peer<'s>>> = (0..n).map(|_| None).collect();
    for i in 0..n {
        if svc[i] != NONE && matches!(kind[i], CLIENT | PRODUCER | CONSUMER) {
            peers[i] = Some(parse_peer(sp[i], out));
        }
    }
    let ident_of: Vec<u8> = (0..n)
        .map(|i| {
            if svc[i] == NONE {
                return ID_NONE;
            }
            if let Some(p) = &peers[i] {
                if p.msg_system().is_some() {
                    return ID_MESSAGING;
                }
                if p.db_system().is_some() {
                    return ID_DATABASE;
                }
            }
            let s = sp[i];
            let op = s.operation;
            if present(s.request_model).is_some()
                && op != Some("invoke_agent")
                && op != Some("execute_tool")
            {
                return ID_MODEL;
            }
            if kind[i] == CLIENT && op == Some("invoke_agent") && present(s.agent_name).is_some() {
                return ID_REMOTE_AGENT;
            }
            ID_NONE
        })
        .collect();

    // Agents: the in-process agent spans, and the agent context of each span.
    let is_inproc: Vec<bool> = (0..n)
        .map(|i| {
            svc[i] != NONE
                && sp[i].operation == Some("invoke_agent")
                && kind[i] != CLIENT
                && present(sp[i].agent_name).is_some()
        })
        .collect();
    let mut agents: Vec<Ag<'s>> = Vec::new();
    let mut agent_ix: HashMap<(u32, &str), u32> = HashMap::new();
    let mut agent = |svc: u32, name: &'s str, svcs: &[Svc<'s>]| -> u32 {
        *agent_ix.entry((svc, name)).or_insert_with(|| {
            let s = &svcs[svc as usize];
            agents.push(Ag {
                svc,
                name,
                id: ident::agent_in_process(s.ns, s.name, name).id(),
            });
            (agents.len() - 1) as u32
        })
    };
    // The agent context is memoised by preorder: parents come first. `ctx`
    // looks through every ancestor (the caller agent of an agent span and of a
    // handoff); `ctx_own` stops at a service boundary (the agent a model or a
    // tool belongs to).
    let mut inner = vec![NONE; n];
    let mut inner_own = vec![NONE; n];
    let mut ctx = vec![NONE; n];
    let mut ctx_own = vec![NONE; n];
    // Whether a SERVER `execute_tool` span is above, through spans of the
    // span's own service: the far side of a tool call.
    let mut far_side = vec![false; n];
    for &i in &pre {
        let i = i as usize;
        let p = parent[i];
        let me = is_inproc[i]
            .then(|| agent(svc[i], present(sp[i].agent_name).unwrap_or_default(), &svcs));
        inner[i] = match (me, p) {
            (Some(a), _) => a,
            (None, NONE) => NONE,
            (None, p) => inner[p as usize],
        };
        inner_own[i] = match (me, p) {
            (Some(a), _) => a,
            (None, p) if p != NONE && svc[p as usize] == svc[i] => inner_own[p as usize],
            _ => NONE,
        };
        // A remote `invoke_agent` call names its callee, not the caller.
        let own = if kind[i] == CLIENT && sp[i].operation == Some("invoke_agent") {
            None
        } else {
            present(sp[i].agent_name)
        };
        let named_own = match own {
            Some(name) if svc[i] != NONE => Some(agent(svc[i], name, &svcs)),
            _ => None,
        };
        ctx[i] = if inner[i] == NONE {
            named_own.unwrap_or(NONE)
        } else {
            inner[i]
        };
        // The span's own name stands in for an agent span only when no
        // in-process agent is above it in any service: a name that a called
        // service carries (propagated context) is not an agent of that service.
        ctx_own[i] = if inner_own[i] != NONE {
            inner_own[i]
        } else if inner[i] == NONE {
            named_own.unwrap_or(NONE)
        } else {
            NONE
        };
        far_side[i] = p != NONE
            && ((kind[p as usize] == SERVER && sp[p as usize].operation == Some("execute_tool"))
                || (svc[p as usize] == svc[i] && far_side[p as usize]));
    }
    let mut named: HashMap<&str, Named> = HashMap::new();
    let mut caller_of: HashSet<(&str, u32)> = HashSet::new();
    let agent_spans: Vec<usize> = (0..n).filter(|&i| is_inproc[i]).collect();
    for &i in &agent_spans {
        let name = present(sp[i].agent_name).unwrap_or_default();
        let nm = named.entry(name).or_default();
        nm.by_start.push(i as u32);
        nm.by_pre.push((tin[i], i as u32));
        let p = parent[i];
        if p != NONE && ctx[p as usize] != NONE {
            caller_of.insert((name, ctx[p as usize]));
        }
    }
    for nm in named.values_mut() {
        nm.by_start.sort_by_key(|&i| (sp[i as usize].start_ns, i));
        nm.by_pre.sort_unstable();
    }
    let touch_agent = |out: &mut Local, svcs: &[Svc<'s>], ag: &Ag<'s>, s: i64, e: i64| {
        out.touch(known, ag.id, s, e, || agent_spec(svcs, ag).entity());
    };

    // Call chains: maximal runs of CLIENT spans, PRODUCER spans and INTERNAL
    // spans with model identity, of one service.
    struct Chain {
        outer: u32,
        /// The first span with an identity, from the outermost inward.
        best: u32,
        /// The first span with a peer name, in the same order.
        named: u32,
    }
    let mut chains: Vec<Chain> = Vec::new();
    let mut chain_of = vec![NONE; n];
    // From the outermost inward: shallowest, then earliest, then id.
    let order_key = |j: usize| (depth[j], sp[j].start_ns, j);
    for &i in &pre {
        let i = i as usize;
        let member = match kind[i] {
            CLIENT | PRODUCER => true,
            INTERNAL => ident_of[i] == ID_MODEL,
            _ => false,
        };
        if !member || svc[i] == NONE {
            continue;
        }
        let p = parent[i];
        let c = if p != NONE && chain_of[p as usize] != NONE && svc[p as usize] == svc[i] {
            chain_of[p as usize]
        } else {
            chains.push(Chain {
                outer: i as u32,
                best: NONE,
                named: NONE,
            });
            (chains.len() - 1) as u32
        };
        chain_of[i] = c;
        let ch = &mut chains[c as usize];
        if ident_of[i] != ID_NONE && (ch.best == NONE || order_key(i) < order_key(ch.best as usize))
        {
            ch.best = i as u32;
        }
        if peers[i].as_ref().is_some_and(Peer::has_name)
            && (ch.named == NONE || order_key(i) < order_key(ch.named as usize))
        {
            ch.named = i as u32;
        }
    }
    // The services that answer each chain.
    let mut answers: Vec<(u32, u32)> = Vec::new();
    for i in 0..n {
        let p = parent[i];
        if p == NONE || svc[i] == NONE {
            continue;
        }
        let c = chain_of[p as usize];
        if c != NONE && chain_of[i] != c && (kind[i] == SERVER || svc[i] != svc[p as usize]) {
            answers.push((c, svc[i]));
        }
    }
    answers.sort_unstable();
    answers.dedup();

    let mut at = 0;
    for (ci, ch) in chains.iter().enumerate() {
        let end = at
            + answers[at..]
                .iter()
                .take_while(|a| a.0 == ci as u32)
                .count();
        let answered: Vec<u32> = answers[at..end].iter().map(|a| a.1).collect();
        at = end;
        let o = ch.outer as usize;
        let a = svc[o];
        let a_id = svcs[a as usize].id;
        let (os, oe) = (sp[o].start_ns, sp[o].end_ns);
        let stats = st(o);
        let others = |out: &mut Local, svcs: &[Svc<'s>], skip_self: bool| {
            for &b in &answered {
                if !(skip_self && b == a) {
                    out.edge(a_id, svcs[b as usize].id, EdgeType::Calls, Some(stats));
                }
            }
        };
        let m = ch.best as usize;
        let which = if ch.best == NONE {
            ID_NONE
        } else {
            ident_of[m]
        };
        match which {
            ID_MESSAGING => {
                if let Some(p) = &peers[m] {
                    messaging(out, known, p, kind[m], a_id, stats, os, oe);
                }
            }
            ID_DATABASE => {
                if let Some(d) = peers[m].as_ref().and_then(ident::database) {
                    let id = out.ent(known, &d, os, oe);
                    out.edge(a_id, id, EdgeType::Calls, Some(stats));
                }
                others(out, &svcs, true);
            }
            ID_MODEL => {
                let spec = ident::model(
                    sp[m].provider,
                    present(sp[m].request_model).unwrap_or_default(),
                );
                let id = out.ent(known, &spec, os, oe);
                if ctx_own[o] != NONE {
                    let ag = &agents[ctx_own[o] as usize];
                    touch_agent(out, &svcs, ag, os, oe);
                    out.edge(ag.id, id, EdgeType::Uses, Some(stats));
                } else {
                    out.edge(a_id, id, EdgeType::Calls, Some(stats));
                }
                others(out, &svcs, true);
            }
            ID_REMOTE_AGENT => {
                let name = present(sp[m].agent_name).unwrap_or_default();
                let in_process = named.get(name).is_some_and(|nm| {
                    let from = nm.by_pre.partition_point(|&(t, _)| t <= tin[o]);
                    nm.by_pre.get(from).is_some_and(|&(t, _)| t < tout[o])
                });
                if in_process {
                    others(out, &svcs, false);
                } else {
                    let addr = peers[m].as_ref().and_then(|p| p.address());
                    let spec = ident::agent_remote(addr, sp[m].provider, name);
                    let id = out.ent(known, &spec, os, oe);
                    if ctx[o] != NONE {
                        let ag = &agents[ctx[o] as usize];
                        touch_agent(out, &svcs, ag, os, oe);
                        out.edge(ag.id, id, EdgeType::Invokes, Some(stats));
                    } else {
                        out.edge(a_id, id, EdgeType::Calls, Some(stats));
                    }
                    others(out, &svcs, true);
                }
            }
            _ => {
                if !answered.is_empty() {
                    others(out, &svcs, false);
                } else if let Some(x) = (ch.named != NONE)
                    .then(|| peers[ch.named as usize].as_ref().and_then(ident::external))
                    .flatten()
                {
                    let id = out.ent(known, &x, os, oe);
                    out.edge(a_id, id, EdgeType::Calls, Some(stats));
                } else {
                    out.counts.unnamed_calls += 1;
                }
            }
        }
    }

    // A span of one service under a span of another that is not in a call
    // chain: one call per (parent span, child service), from the earliest
    // child. A SERVER child of a PRODUCER consumes the destination instead,
    // once per child span.
    let mut calls: Vec<(u32, u32, i64, u32)> = Vec::new();
    let mut consumes: Vec<(u32, u32, i64, u32)> = Vec::new();
    for i in 0..n {
        let p = parent[i];
        if p == NONE || svc[i] == NONE || svc[p as usize] == NONE || svc[i] == svc[p as usize] {
            continue;
        }
        let row = (p, svc[i], sp[i].start_ns, i as u32);
        if chain_of[p as usize] != NONE {
            // A chain member's children answer the chain.
            let best = chains[chain_of[p as usize] as usize].best;
            if kind[p as usize] == PRODUCER
                && kind[i] == SERVER
                && ident_of[p as usize] == ID_MESSAGING
                && best != NONE
                && ident_of[best as usize] == ID_MESSAGING
            {
                consumes.push(row);
            }
        } else if ident_of[i] != ID_MESSAGING {
            calls.push(row);
        }
    }
    for (rows, publish) in [(&mut calls, false), (&mut consumes, true)] {
        rows.sort_unstable();
        if !publish {
            // One call per (parent span, service); one `consumes` per span.
            rows.dedup_by_key(|r| (r.0, r.1));
        }
        for &(p, b, _, c) in rows.iter() {
            let (p, c) = (p as usize, c as usize);
            if publish {
                let Some(d) = peers[p].as_ref().and_then(ident::destination) else {
                    continue;
                };
                let id = out.ent(known, &d, sp[c].start_ns, sp[c].end_ns);
                out.edge(id, svcs[b as usize].id, EdgeType::Consumes, Some(st(c)));
            } else {
                out.edge(
                    svcs[svc[p] as usize].id,
                    svcs[b as usize].id,
                    EdgeType::Calls,
                    Some(st(c)),
                );
            }
        }
    }

    // Single spans: messaging by CONSUMER, models of spans that are not part
    // of a call chain.
    for i in 0..n {
        if svc[i] == NONE {
            continue;
        }
        match (kind[i], ident_of[i]) {
            (CONSUMER, ID_MESSAGING) => {
                if let Some(p) = &peers[i] {
                    let a = svcs[svc[i] as usize].id;
                    messaging(
                        out,
                        known,
                        p,
                        kind[i],
                        a,
                        st(i),
                        sp[i].start_ns,
                        sp[i].end_ns,
                    );
                }
            }
            (_, ID_MODEL) if chain_of[i] == NONE => {
                let spec = ident::model(
                    sp[i].provider,
                    present(sp[i].request_model).unwrap_or_default(),
                );
                out.ent(known, &spec, sp[i].start_ns, sp[i].end_ns);
            }
            _ => {}
        }
    }

    // In-process agents: `runs` and `invokes` by ancestry.
    for &i in &agent_spans {
        let g = &agents[inner[i] as usize];
        let (s, e) = (sp[i].start_ns, sp[i].end_ns);
        touch_agent(out, &svcs, g, s, e);
        out.edge(svcs[svc[i] as usize].id, g.id, EdgeType::Runs, Some(st(i)));
        let p = parent[i];
        if p != NONE && ctx[p as usize] != NONE && ctx[p as usize] != inner[i] {
            let caller = &agents[ctx[p as usize] as usize];
            touch_agent(out, &svcs, caller, s, e);
            out.edge(caller.id, g.id, EdgeType::Invokes, Some(st(i)));
        }
    }

    // Tool chains: maximal runs of `execute_tool` spans (INTERNAL or CLIENT)
    // of one service. The tool's name is the first one from the outermost
    // span inward.
    struct Tool {
        outer: usize,
        named: u32,
    }
    let mut tool_chain = vec![NONE; n];
    let mut tools: Vec<Tool> = Vec::new();
    for &i in &pre {
        let i = i as usize;
        if svc[i] == NONE
            || sp[i].operation != Some("execute_tool")
            || !matches!(kind[i], INTERNAL | CLIENT)
        {
            continue;
        }
        let p = parent[i];
        let c = if p != NONE && tool_chain[p as usize] != NONE && svc[p as usize] == svc[i] {
            tool_chain[p as usize]
        } else {
            tools.push(Tool {
                outer: i,
                named: NONE,
            });
            (tools.len() - 1) as u32
        };
        tool_chain[i] = c;
        let t = &mut tools[c as usize];
        if present(sp[i].tool_name).is_some()
            && (t.named == NONE || order_key(i) < order_key(t.named as usize))
        {
            t.named = i as u32;
        }
    }
    // The in-process agent spans in preorder, and the ones still open at the
    // tool being looked at, by name: the nearest ancestor agent of a handoff.
    let mut by_tin = agent_spans.clone();
    by_tin.sort_unstable_by_key(|&i| tin[i]);
    let mut next_agent = 0;
    let mut open: HashMap<&str, Vec<u32>> = HashMap::new();
    for tool in &tools {
        let o = tool.outer;
        if far_side[o] {
            continue;
        }
        let (s, e) = (sp[o].start_ns, sp[o].end_ns);
        let stats = st(o);
        let sv = &svcs[svc[o] as usize];
        if tool.named == NONE {
            out.counts.unnamed_calls += 1;
        } else {
            let name = present(sp[tool.named as usize].tool_name).unwrap_or_default();
            let id = out.ent(known, &ident::tool(sv.ns, sv.name, name), s, e);
            if ctx_own[o] != NONE {
                let ag = &agents[ctx_own[o] as usize];
                touch_agent(out, &svcs, ag, s, e);
                out.edge(ag.id, id, EdgeType::Uses, Some(stats));
            }
        }
        let g = ctx[o];
        if g == NONE {
            continue;
        }
        if peers[o].is_none() {
            peers[o] = Some(parse_peer(sp[o], out));
        }
        let Some(target) = peers[o].as_ref().and_then(|p| p.transfer()) else {
            continue;
        };
        let ag = &agents[g as usize];
        touch_agent(out, &svcs, ag, s, e);
        // The transfer rule, in order: (1) the caller's own name, (2) drawn
        // already by ancestry, (3) an ancestor of that name, (4) the agent
        // span of that name that starts next, (5) unresolved.
        if ag.name == target || caller_of.contains(&(target, g)) {
            continue;
        }
        while next_agent < by_tin.len() && tin[by_tin[next_agent]] < tin[o] {
            let j = by_tin[next_agent];
            open.entry(present(sp[j].agent_name).unwrap_or_default())
                .or_default()
                .push(j as u32);
            next_agent += 1;
        }
        let ancestor = open.get_mut(target).and_then(|v| {
            while v.last().is_some_and(|&j| tout[j as usize] <= tin[o]) {
                v.pop();
            }
            v.last().map(|&j| inner[j as usize])
        });
        let next = named.get(target).and_then(|nm| {
            let k = nm
                .by_start
                .partition_point(|&j| sp[j as usize].start_ns < s);
            nm.by_start.get(k).map(|&j| inner[j as usize])
        });
        // A handoff never draws an agent invoking itself.
        let found = ancestor.or(next);
        if found == Some(g) {
            continue;
        }
        let dst = match found {
            Some(a) => {
                let t = &agents[a as usize];
                touch_agent(out, &svcs, t, s, e);
                t.id
            }
            None => out.ent(known, &ident::agent_unresolved(target), s, e),
        };
        out.edge(ag.id, dst, EdgeType::Invokes, Some(stats));
    }

    for v in &svcs {
        out.touch(known, v.id, v.first, v.last, || {
            ident::service(v.ns, v.name).entity()
        });
    }
}

/// Breaks every cycle of parent links by making the span with the smallest
/// index (the smallest span id, since the spans are in id order) of the
/// cycle a root. A span that is its own parent is a cycle of one. The walk
/// settles each span once, so the cost is linear.
fn break_cycles(parent: &mut [u32]) {
    let mut state = vec![0u8; parent.len()]; // 0 new, 1 on this walk, 2 settled
    let mut path: Vec<u32> = Vec::new();
    for s in 0..parent.len() {
        if state[s] != 0 {
            continue;
        }
        path.clear();
        let mut cur = s as u32;
        loop {
            match state[cur as usize] {
                2 => break,
                1 => {
                    let at = path.iter().position(|&x| x == cur).unwrap_or(0);
                    if let Some(&m) = path[at..].iter().min() {
                        parent[m as usize] = NONE;
                    }
                    break;
                }
                _ => {}
            }
            state[cur as usize] = 1;
            path.push(cur);
            let p = parent[cur as usize];
            if p == NONE {
                break;
            }
            cur = p;
        }
        for &x in &path {
            state[x as usize] = 2;
        }
    }
}

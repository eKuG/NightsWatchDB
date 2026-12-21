//! More cases of the entity graph rules: agent names that a called service
//! carries, a consumer's transport, a tool chain with no name, the shown name
//! of a handoff to an agent of the same name, and the resource cache past its
//! size.

#![allow(dead_code)]

use nwdb_core::{SpanId, TraceId};
use nwdb_otlp::graph::{Edge, EdgeType, Entity, Graph, GraphCounts, GraphLimits, GraphSpan};

const INTERNAL: i32 = 1;
const SERVER: i32 = 2;
const CLIENT: i32 = 3;
const PRODUCER: i32 = 4;
const CONSUMER: i32 = 5;

// ---- a tiny encoder for the bytes the decoder stores ----

fn varint(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let b = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            out.push(b);
            return;
        }
        out.push(b | 0x80);
    }
}

fn len_field(num: u32, bytes: &[u8]) -> Vec<u8> {
    let mut o = Vec::new();
    varint(&mut o, (u64::from(num) << 3) | 2);
    varint(&mut o, bytes.len() as u64);
    o.extend_from_slice(bytes);
    o
}

fn key_value(key: &str, any_value: Vec<u8>) -> Vec<u8> {
    let mut o = len_field(1, key.as_bytes());
    o.extend(len_field(2, &any_value));
    o
}

fn s(key: &str, v: &str) -> Vec<u8> {
    key_value(key, len_field(1, v.as_bytes()))
}

fn attrs(kvs: &[Vec<u8>]) -> Vec<u8> {
    let mut o = Vec::new();
    for kv in kvs {
        varint(&mut o, kv.len() as u64);
        o.extend_from_slice(kv);
    }
    o
}

fn resource(kvs: &[Vec<u8>]) -> Vec<u8> {
    kvs.iter().flat_map(|kv| len_field(1, kv)).collect()
}

// ---- spans ----

#[derive(Clone, Default, Debug)]
struct Sp {
    id: u64,
    parent: u64,
    kind: i32,
    error: bool,
    start: i64,
    end: i64,
    res: Option<Vec<u8>>,
    service: Option<String>,
    op: Option<String>,
    provider: Option<String>,
    model: Option<String>,
    agent: Option<String>,
    tool: Option<String>,
    attrs: Option<Vec<u8>>,
}

fn span_id(n: u64) -> SpanId {
    SpanId(n.to_be_bytes())
}

/// A span of service `svc` (no namespace); `parent` 0 is a root.
fn sp(id: u64, parent: u64, kind: i32, svc: &str) -> Sp {
    Sp {
        id,
        parent,
        kind,
        start: 0,
        end: 100,
        res: Some(resource(&[s("service.name", svc)])),
        service: Some(svc.to_string()),
        ..Sp::default()
    }
}

impl Sp {
    fn t(mut self, start: i64, end: i64) -> Self {
        self.start = start;
        self.end = end;
        self
    }
    fn op(mut self, op: &str) -> Self {
        self.op = Some(op.to_string());
        self
    }
    fn model(mut self, provider: &str, model: &str) -> Self {
        self.provider = Some(provider.to_string());
        self.model = Some(model.to_string());
        self
    }
    fn agent(mut self, a: &str) -> Self {
        self.agent = Some(a.to_string());
        self
    }
    fn tool(mut self, t: &str) -> Self {
        self.tool = Some(t.to_string());
        self
    }
    fn a(mut self, kvs: &[Vec<u8>]) -> Self {
        self.attrs = Some(attrs(kvs));
        self
    }
    fn res(mut self, kvs: &[Vec<u8>]) -> Self {
        self.res = Some(resource(kvs));
        self
    }
    fn view(&self) -> GraphSpan<'_> {
        GraphSpan {
            span_id: span_id(self.id),
            parent: (self.parent != 0).then(|| span_id(self.parent)),
            kind: self.kind,
            error: self.error,
            start_ns: self.start,
            end_ns: self.end,
            service: self.service.as_deref(),
            resource: self.res.as_deref(),
            operation: self.op.as_deref(),
            provider: self.provider.as_deref(),
            request_model: self.model.as_deref(),
            agent_name: self.agent.as_deref(),
            tool_name: self.tool.as_deref(),
            attrs: self.attrs.as_deref(),
        }
    }
}

fn tid(n: u64) -> TraceId {
    let mut t = [0u8; 16];
    t[8..].copy_from_slice(&n.to_be_bytes());
    TraceId(t)
}

const BIG: GraphLimits = GraphLimits {
    max_entities: 10_000_000,
    max_edges: 10_000_000,
};

struct Out {
    ents: Vec<Entity>,
    edges: Vec<Edge>,
    counts: GraphCounts,
}

fn run_ids(traces: &[(u64, Vec<Sp>)]) -> Out {
    let mut g = Graph::new(BIG);
    for (n, t) in traces {
        let views: Vec<GraphSpan<'_>> = t.iter().map(Sp::view).collect();
        g.add_trace(tid(*n), &views).unwrap();
    }
    let (ents, edges, counts) = g.finish();
    Out {
        ents,
        edges,
        counts,
    }
}

fn one(spans: Vec<Sp>) -> Out {
    run_ids(&[(1, spans)])
}

fn label(e: &Entity) -> String {
    let find = |k: &str| e.key.iter().find(|(n, _)| *n == k).map(|(_, v)| v.clone());
    match e.kind {
        "database" => format!("database:{}", e.name),
        "agent" => match find("agent.scope") {
            Some(scope) => format!("agent:{}[{scope}]", e.name),
            None => format!(
                "agent:{}@{}",
                e.name,
                find("service.name").unwrap_or_default()
            ),
        },
        "tool" => format!(
            "tool:{}@{}",
            e.name,
            find("service.name").unwrap_or_default()
        ),
        k => format!("{k}:{}", e.name),
    }
}

impl Out {
    fn name(&self, id: nwdb_otlp::graph::EntityId) -> String {
        self.ents
            .iter()
            .find(|e| e.id == id)
            .map(label)
            .unwrap_or_else(|| panic!("an edge ends at an entity that does not exist"))
    }

    /// The edges that are not `on`, as `src Type dst calls=n`, sorted.
    fn lines(&self) -> Vec<String> {
        let mut v: Vec<String> = self
            .edges
            .iter()
            .filter(|e| e.kind != EdgeType::On)
            .map(|e| {
                format!(
                    "{} {:?} {} calls={}",
                    self.name(e.src),
                    e.kind,
                    self.name(e.dst),
                    e.calls
                )
            })
            .collect();
        v.sort();
        v
    }

    fn labels(&self) -> Vec<String> {
        let mut v: Vec<String> = self.ents.iter().map(label).collect();
        v.sort();
        v
    }

    fn digest(&self) -> String {
        format!("{:?}\n{:?}\n{:?}", self.ents, self.edges, self.counts)
    }
}

fn l(v: &[&str]) -> Vec<String> {
    let mut v: Vec<String> = v.iter().map(|s| s.to_string()).collect();
    v.sort();
    v
}

fn msg(kvs: &[(&str, &str)]) -> Vec<Vec<u8>> {
    kvs.iter().map(|(k, v)| s(k, v)).collect()
}

// ---- agent names carried into a called service ----

/// A plain service called by an agent keeps its own call to its model even
/// when its chat span carries the caller's agent name (a span processor that
/// copies propagated baggage into attributes does this). Today the name makes
/// an agent of that name in the called service, with a `uses` and no `runs`.
#[test]
fn propagated_agent_name_in_a_called_service_keeps_its_model_call() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, CLIENT, "a").a(&[s("server.address", "rag.example")]),
        sp(3, 2, SERVER, "rag"),
        sp(4, 3, CLIENT, "rag")
            .op("chat")
            .model("openai", "m-large")
            .agent("planner"),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "service:a Calls service:rag calls=1",
            "service:a Runs agent:planner@a calls=1",
            "service:rag Calls model:m-large calls=1",
        ])
    );
}

/// The same for a tool of the called service: no agent of the caller's name
/// appears in the called service, and the tool is an entity only.
#[test]
fn propagated_agent_name_on_a_tool_of_a_called_service_draws_no_use() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, CLIENT, "a").a(&[s("server.address", "tools.example")]),
        sp(3, 2, SERVER, "tools"),
        sp(4, 3, INTERNAL, "tools")
            .op("execute_tool")
            .tool("calc")
            .agent("planner"),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "service:a Calls service:tools calls=1",
            "service:a Runs agent:planner@a calls=1",
        ])
    );
    assert!(!out.labels().contains(&"agent:planner@tools".to_string()));
}

/// The agent context of a model call stops at the first span of another
/// service and does not resume above it: after a round trip through `b`, a
/// model call of `a` is a call of the service, not a use of `a`'s agent.
#[test]
fn agent_context_does_not_resume_after_a_round_trip_through_another_service() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, CLIENT, "a").a(&[s("server.address", "b.example")]),
        sp(3, 2, SERVER, "b"),
        sp(4, 3, CLIENT, "b").a(&[s("server.address", "a.example")]),
        sp(5, 4, SERVER, "a"),
        sp(6, 5, CLIENT, "a").op("chat").model("openai", "m-large"),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "service:a Calls model:m-large calls=1",
            "service:a Calls service:b calls=1",
            "service:a Runs agent:planner@a calls=1",
            "service:b Calls service:a calls=1",
        ])
    );
}

/// Step (1) of the transfer rule: a handoff from an agent of a called service
/// to a target of its own name in its own service is not drawn, and the agent
/// of the same name in the calling service is not the target.
#[test]
fn handoff_to_an_agent_of_the_same_name_in_another_service_draws_nothing() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a")
            .op("invoke_agent")
            .agent("triage")
            .t(0, 1000),
        sp(2, 1, CLIENT, "a")
            .t(10, 900)
            .a(&[s("server.address", "y.example")]),
        sp(3, 2, SERVER, "y").t(20, 800),
        sp(4, 3, INTERNAL, "y")
            .op("invoke_agent")
            .agent("triage")
            .t(30, 700),
        sp(5, 4, INTERNAL, "y")
            .op("execute_tool")
            .tool("transfer_to_triage")
            .t(40, 50)
            .a(&[s("gen_ai.transfer.target.name", "triage")]),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "agent:triage@a Invokes agent:triage@y calls=1",
            "agent:triage@y Uses tool:transfer_to_triage@y calls=1",
            "service:a Calls service:y calls=1",
            "service:a Runs agent:triage@a calls=1",
            "service:y Runs agent:triage@y calls=1",
        ])
    );
}

/// A same-name agent of another service is not "itself" for step (1), but the
/// handoff must not draw an agent invoking itself: the tool of `b` has the
/// caller agent `triage` of `a`, the target `triage` finds that same agent as
/// the nearest ancestor of the name, and nothing is drawn (no unresolved agent
/// either).
#[test]
fn handoff_target_of_the_callers_own_name_from_a_called_service_draws_nothing() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a")
            .op("invoke_agent")
            .agent("triage")
            .t(0, 1000),
        sp(2, 1, CLIENT, "a")
            .t(10, 900)
            .a(&[s("server.address", "b.example")]),
        sp(3, 2, SERVER, "b").t(20, 800),
        sp(4, 3, INTERNAL, "b")
            .op("execute_tool")
            .tool("transfer_to_triage")
            .t(40, 50)
            .a(&[s("gen_ai.transfer.target.name", "triage")]),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "service:a Calls service:b calls=1",
            "service:a Runs agent:triage@a calls=1",
        ])
    );
    assert!(!out.labels().iter().any(|x| x.contains("unresolved")));
}

/// The stated result of the rule: a same-name agent of the called service that
/// is a root of its own (not below the tool span) is not reached by a handoff from under the
/// caller of that name. Step (3) finds `planner` of `a`, which is the caller
/// agent, and the handoff stops there.
#[test]
fn handoff_does_not_reach_a_same_name_agent_of_the_called_service() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a")
            .op("invoke_agent")
            .agent("planner")
            .t(0, 1000),
        sp(2, 1, CLIENT, "a")
            .t(10, 900)
            .a(&[s("server.address", "b.example")]),
        sp(3, 2, SERVER, "b").t(20, 800),
        sp(4, 3, INTERNAL, "b")
            .op("execute_tool")
            .tool("transfer_to_planner")
            .t(40, 50)
            .a(&[s("gen_ai.transfer.target.name", "planner")]),
        sp(5, 0, INTERNAL, "b")
            .op("invoke_agent")
            .agent("planner")
            .t(60, 700),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "service:a Calls service:b calls=1",
            "service:a Runs agent:planner@a calls=1",
            "service:b Runs agent:planner@b calls=1",
        ])
    );
}

/// Step (1): a tool span that names its own agent (no agent span above it)
/// and hands off to that same name draws nothing, even when an agent span of
/// that name starts later in another service.
#[test]
fn handoff_to_the_own_name_of_a_named_tool_span_draws_nothing() {
    let out = one(vec![
        sp(1, 0, SERVER, "a").t(0, 1000),
        sp(2, 1, INTERNAL, "a")
            .op("execute_tool")
            .tool("transfer_to_planner")
            .agent("planner")
            .t(40, 50)
            .a(&[s("gen_ai.transfer.target.name", "planner")]),
        sp(3, 0, INTERNAL, "b")
            .op("invoke_agent")
            .agent("planner")
            .t(60, 700),
    ]);
    let lines = out.lines();
    assert!(lines.iter().all(|x| !x.contains("Invokes")), "{lines:?}");
}

/// An agent name on each step, with no `invoke_agent` span anywhere above, is
/// still the agent of a model call and of a tool in the span's own service.
#[test]
fn own_agent_name_without_an_agent_span_above_is_the_agent() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, CLIENT, "a")
            .op("chat")
            .model("openai", "m-large")
            .agent("planner"),
        sp(3, 1, INTERNAL, "a")
            .op("execute_tool")
            .tool("calc")
            .agent("planner"),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "agent:planner@a Uses model:m-large calls=1",
            "agent:planner@a Uses tool:calc@a calls=1",
        ])
    );
}

/// A tool chain below a SERVER `execute_tool` span is the far side of the
/// call even when spans of another operation sit between them.
#[test]
fn far_side_of_a_tool_call_is_seen_through_spans_of_its_service() {
    let out = one(vec![
        sp(1, 0, SERVER, "mcp").op("execute_tool").tool("get_price"),
        sp(2, 1, INTERNAL, "mcp"),
        sp(3, 2, INTERNAL, "mcp").op("execute_tool").tool("lookup"),
    ]);
    assert_eq!(out.lines(), Vec::<String>::new());
    assert!(!out.labels().contains(&"tool:lookup@mcp".to_string()));
}

/// A database chain with a producer span inside it gives the database call
/// and nothing from messaging: no `consumes` without a `publishes`.
#[test]
fn database_chain_with_a_producer_inside_gives_nothing_from_messaging() {
    let out = one(vec![
        sp(1, 0, CLIENT, "a").a(&msg(&[("db.system", "postgresql")])),
        sp(2, 1, PRODUCER, "a").a(&msg(&[
            ("messaging.system", "kafka"),
            ("messaging.destination.name", "orders"),
            ("messaging.operation.type", "send"),
        ])),
        sp(3, 2, SERVER, "b"),
    ]);
    let lines = out.lines();
    assert!(lines.iter().all(|x| !x.contains("Consumes")), "{lines:?}");
    assert!(
        lines
            .iter()
            .any(|x| x.starts_with("service:a Calls database"))
    );
}

// ---- transports and names ----

/// Known limit: a CONSUMER is never a member of a call chain, so the HTTP span
/// under a `receive` span is a call of its own and draws an `external`, while
/// the transport of a publish does not. The span kinds do not say whether a
/// consumer's client child is a call made while it processes a message or the
/// transport of its poll.
#[test]
fn known_limit_consumer_receive_with_http_client_child_draws_an_external() {
    let out = one(vec![
        sp(1, 0, CONSUMER, "worker").a(&msg(&[
            ("messaging.system", "aws_sqs"),
            ("messaging.destination.name", "orders"),
            ("messaging.operation.type", "receive"),
        ])),
        sp(2, 1, CLIENT, "worker").a(&[s("server.address", "sqs.eu-west-1.amazonaws.com")]),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "messaging.destination:orders Consumes service:worker calls=1",
            "service:worker Calls external:sqs.eu-west-1.amazonaws.com calls=1",
        ])
    );
}

/// A tool chain with no tool name is counted in `unnamed_calls`, and its
/// transfer target still draws the handoff; the README says such a chain
/// draws no edge.
#[test]
fn transfer_tool_without_a_tool_name_still_hands_off() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a")
            .op("invoke_agent")
            .agent("planner")
            .t(0, 1000),
        sp(2, 1, INTERNAL, "a")
            .op("execute_tool")
            .t(10, 20)
            .a(&[s("gen_ai.transfer.target.name", "billing")]),
        sp(3, 99, INTERNAL, "a")
            .op("invoke_agent")
            .agent("billing")
            .t(50, 900),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "agent:planner@a Invokes agent:billing@a calls=1",
            "service:a Runs agent:billing@a calls=1",
            "service:a Runs agent:planner@a calls=1",
        ])
    );
    assert_eq!(out.counts.unnamed_calls, 1);
}

// ---- the resource cache ----

/// More distinct resources than the cache holds: the cache is emptied, a
/// resource seen again is merged a second time, and the answer is the same in
/// either order of the traces, with one `on` edge per host and the times of
/// the first host covering both traces that carried it.
#[test]
fn resources_past_the_cache_size_give_one_answer_in_either_order() {
    let host = |k: u64| {
        vec![
            s("service.name", "a"),
            s("host.id", &format!("m{k}")),
            s("host.name", &format!("n{k}")),
        ]
    };
    let mut traces: Vec<(u64, Vec<Sp>)> = (0..5000u64)
        .map(|k| {
            (
                k + 1,
                vec![
                    sp(1, 0, SERVER, "a")
                        .res(&host(k))
                        .t(k as i64, k as i64 + 1),
                ],
            )
        })
        .collect();
    traces.push((
        9999,
        vec![sp(1, 0, SERVER, "a").res(&host(0)).t(100_000, 100_001)],
    ));
    let fwd = run_ids(&traces);
    traces.reverse();
    let back = run_ids(&traces);
    assert_eq!(fwd.digest(), back.digest());
    let on = fwd.edges.iter().filter(|e| e.kind == EdgeType::On).count();
    assert_eq!(on, 5000);
    let h0: Vec<&Entity> = fwd
        .ents
        .iter()
        .filter(|e| e.kind == "host" && e.name == "n0")
        .collect();
    assert_eq!(h0.len(), 1);
    assert_eq!((h0[0].first_ns, h0[0].last_ns), (0, 100_001));
}

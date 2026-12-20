//! The per-trace rules of the entity graph: one test for each row of the
//! rule tables, the robustness cases, and whole traces shaped like the
//! topology the load generator sends.

mod common;

use nwdb_core::{BatchLimits, Error, SpanId, TraceId};
use nwdb_otlp::TraceDecoder;
use nwdb_otlp::graph::{
    Edge, EdgeType, Entity, Graph, GraphCounts, GraphLimits, GraphSpan, graph_spans,
};
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
use prost::Message;
use rand::SeedableRng;
use rand::rngs::StdRng;
use rand::seq::SliceRandom;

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
    varint(&mut o, u64::from(num) << 3 | 2);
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

fn i(key: &str, v: i64) -> Vec<u8> {
    let mut a = Vec::new();
    varint(&mut a, 3 << 3);
    varint(&mut a, v as u64);
    key_value(key, a)
}

fn dbl(key: &str, v: f64) -> Vec<u8> {
    let mut a = Vec::new();
    varint(&mut a, 4 << 3 | 1);
    a.extend(v.to_bits().to_le_bytes());
    key_value(key, a)
}

fn boolean(key: &str, v: bool) -> Vec<u8> {
    let mut a = Vec::new();
    varint(&mut a, 2 << 3);
    varint(&mut a, u64::from(v));
    key_value(key, a)
}

/// The `attrs` column: each `KeyValue` preceded by its length.
fn attrs(kvs: &[Vec<u8>]) -> Vec<u8> {
    let mut o = Vec::new();
    for kv in kvs {
        varint(&mut o, kv.len() as u64);
        o.extend_from_slice(kv);
    }
    o
}

/// A `Resource` message: its attributes are field 1.
fn resource(kvs: &[Vec<u8>]) -> Vec<u8> {
    kvs.iter().flat_map(|kv| len_field(1, kv)).collect()
}

// ---- spans ----

#[derive(Clone, Default)]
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
    fn err(mut self) -> Self {
        self.error = true;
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
    fn provider(mut self, p: &str) -> Self {
        self.provider = Some(p.to_string());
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
    fn raw_attrs(mut self, b: &[u8]) -> Self {
        self.attrs = Some(b.to_vec());
        self
    }
    fn res(mut self, kvs: &[Vec<u8>]) -> Self {
        self.res = Some(resource(kvs));
        self
    }
    fn raw_res(mut self, b: &[u8]) -> Self {
        self.res = Some(b.to_vec());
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

fn tid(n: u8) -> TraceId {
    TraceId([n; 16])
}

const BIG: GraphLimits = GraphLimits {
    max_entities: 100_000,
    max_edges: 200_000,
};

struct Out {
    ents: Vec<Entity>,
    edges: Vec<Edge>,
    counts: GraphCounts,
}

fn run_with(limits: GraphLimits, traces: &[Vec<Sp>]) -> Result<Out, Error> {
    let mut g = Graph::new(limits);
    for (n, t) in traces.iter().enumerate() {
        let views: Vec<GraphSpan<'_>> = t.iter().map(Sp::view).collect();
        g.add_trace(tid(n as u8 + 1), &views)?;
    }
    let (ents, edges, counts) = g.finish();
    Ok(Out {
        ents,
        edges,
        counts,
    })
}

fn run(traces: &[Vec<Sp>]) -> Out {
    run_with(BIG, traces).unwrap()
}

fn one(spans: Vec<Sp>) -> Out {
    run(&[spans])
}

fn label(e: &Entity) -> String {
    let find = |k: &str| e.key.iter().find(|(n, _)| *n == k).map(|(_, v)| v.clone());
    match e.kind {
        "database" => format!("database:{}", find("db.system.name").unwrap()),
        "agent" => match find("agent.scope") {
            Some(scope) => format!("agent:{}[{scope}]", e.name),
            None => format!("agent:{}", e.name),
        },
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

    fn on(&self) -> Vec<String> {
        let mut v: Vec<String> = self
            .edges
            .iter()
            .filter(|e| e.kind == EdgeType::On)
            .map(|e| format!("{} -> {}", self.name(e.src), self.name(e.dst)))
            .collect();
        v.sort();
        v
    }

    fn ent(&self, label_: &str) -> &Entity {
        let all: Vec<&Entity> = self.ents.iter().filter(|e| label(e) == label_).collect();
        assert_eq!(all.len(), 1, "entity {label_} in {:?}", self.labels());
        all[0]
    }

    fn labels(&self) -> Vec<String> {
        let mut v: Vec<String> = self.ents.iter().map(label).collect();
        v.sort();
        v
    }

    fn has(&self, label_: &str) -> bool {
        self.ents.iter().any(|e| label(e) == label_)
    }

    fn edge(&self, src: &str, kind: EdgeType, dst: &str) -> &Edge {
        let hit: Vec<&Edge> = self
            .edges
            .iter()
            .filter(|e| e.kind == kind && self.name(e.src) == src && self.name(e.dst) == dst)
            .collect();
        assert_eq!(
            hit.len(),
            1,
            "edge {src} {kind:?} {dst} in {:?}",
            self.lines()
        );
        hit[0]
    }
}

fn l(v: &[&str]) -> Vec<String> {
    let mut v: Vec<String> = v.iter().map(|s| s.to_string()).collect();
    v.sort();
    v
}

// ---- call chains and calls ----

#[test]
fn client_server_pair_is_one_call_stats_from_client() {
    let o = one(vec![
        sp(1, 0, SERVER, "a").t(0, 1000),
        sp(2, 1, CLIENT, "a").t(100, 900).err(),
        sp(3, 2, SERVER, "b").t(150, 850),
    ]);
    assert_eq!(o.lines(), l(&["service:a Calls service:b calls=1"]));
    let e = o.edge("service:a", EdgeType::Calls, "service:b");
    assert_eq!(
        (e.errors, e.duration_sum_ns, e.duration_max_ns),
        (1, 800, 800)
    );
    assert_eq!(e.examples, vec![tid(1)]);
}

#[test]
fn internal_parent_other_service_one_call_per_child_service_stats_from_child() {
    let o = one(vec![
        sp(1, 0, INTERNAL, "a").t(0, 1000),
        sp(2, 1, SERVER, "b").t(200, 300),
        sp(3, 1, INTERNAL, "b").t(100, 400).err(),
        sp(4, 1, SERVER, "c").t(500, 600),
    ]);
    assert_eq!(
        o.lines(),
        l(&[
            "service:a Calls service:b calls=1",
            "service:a Calls service:c calls=1"
        ])
    );
    let e = o.edge("service:a", EdgeType::Calls, "service:b");
    // The earliest child, span 3: 300 ns long, failed.
    assert_eq!((e.errors, e.duration_sum_ns), (1, 300));
}

#[test]
fn same_start_children_take_the_smaller_span_id() {
    let o = one(vec![
        sp(1, 0, INTERNAL, "a"),
        sp(9, 1, SERVER, "b").t(10, 30),
        sp(5, 1, SERVER, "b").t(10, 90),
    ]);
    assert_eq!(
        o.edge("service:a", EdgeType::Calls, "service:b")
            .duration_sum_ns,
        80
    );
}

#[test]
fn self_call_is_a_self_loop_not_external() {
    let o = one(vec![
        sp(1, 0, SERVER, "inventory"),
        sp(2, 1, CLIENT, "inventory").a(&[
            s("server.address", "inventory.shop"),
            i("server.port", 8080),
        ]),
        sp(3, 2, SERVER, "inventory"),
    ]);
    assert_eq!(
        o.lines(),
        l(&["service:inventory Calls service:inventory calls=1"])
    );
    assert!(o.labels().iter().all(|x| !x.starts_with("external")));
}

#[test]
fn fan_out_one_client_two_servers_two_services() {
    let o = one(vec![
        sp(1, 0, CLIENT, "a").t(0, 500),
        sp(2, 1, SERVER, "b"),
        sp(3, 1, SERVER, "b"),
        sp(4, 1, SERVER, "c"),
    ]);
    assert_eq!(
        o.lines(),
        l(&[
            "service:a Calls service:b calls=1",
            "service:a Calls service:c calls=1"
        ])
    );
    assert_eq!(
        o.edge("service:a", EdgeType::Calls, "service:c")
            .duration_sum_ns,
        500
    );
}

#[test]
fn client_answered_by_internal_entry_of_other_service() {
    let o = one(vec![
        sp(1, 0, CLIENT, "a").a(&[s("server.address", "b.example")]),
        sp(2, 1, INTERNAL, "b"),
    ]);
    assert_eq!(o.lines(), l(&["service:a Calls service:b calls=1"]));
}

#[test]
fn clock_skew_server_starts_before_client() {
    let o = one(vec![
        sp(1, 0, CLIENT, "a").t(1000, 2000),
        sp(2, 1, SERVER, "b").t(500, 700),
    ]);
    assert_eq!(o.lines(), l(&["service:a Calls service:b calls=1"]));
    assert_eq!(
        o.edge("service:a", EdgeType::Calls, "service:b")
            .duration_sum_ns,
        1000
    );
}

#[test]
fn chain_http_under_db_client_is_one_database_call() {
    let o = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, CLIENT, "a").a(&[
            s("db.system.name", "elasticsearch"),
            s("server.address", "es.internal"),
            i("server.port", 9200),
        ]),
        sp(3, 2, CLIENT, "a").a(&[s("server.address", "es.internal"), i("server.port", 9200)]),
    ]);
    assert_eq!(
        o.lines(),
        l(&["service:a Calls database:elasticsearch calls=1"])
    );
    assert!(o.labels().iter().all(|x| !x.starts_with("external")));
}

#[test]
fn chain_http_under_chat_is_one_model_call_no_external() {
    let o = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, CLIENT, "a").op("chat").model("openai", "gpt-4o"),
        sp(3, 2, CLIENT, "a").a(&[s("server.address", "api.openai.com"), i("server.port", 443)]),
    ]);
    assert_eq!(o.lines(), l(&["service:a Calls model:gpt-4o calls=1"]));
}

#[test]
fn chain_mesh_sidecar_pair_is_one_service_call() {
    // app client -> sidecar client (same service) -> sidecar server -> app
    // server of the callee.
    let o = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, CLIENT, "a").a(&[s("server.address", "b.shop")]),
        sp(3, 2, CLIENT, "a").a(&[s("server.address", "10.0.0.7"), i("server.port", 15001)]),
        sp(4, 3, SERVER, "b"),
        sp(5, 4, SERVER, "b"),
    ]);
    assert_eq!(o.lines(), l(&["service:a Calls service:b calls=1"]));
}

#[test]
fn chain_identity_comes_from_the_outermost_span_that_has_one() {
    // The inner database span sits one level deeper than the model span.
    let o = one(vec![
        sp(1, 0, CLIENT, "a").op("chat").model("openai", "m"),
        sp(2, 1, CLIENT, "a").a(&[s("db.system.name", "redis")]),
    ]);
    assert_eq!(o.lines(), l(&["service:a Calls model:m calls=1"]));
}

#[test]
fn unanswered_client_names_external_by_peer_list() {
    let o = run(&[
        vec![sp(1, 0, CLIENT, "a").a(&[
            s("server.service.name", "payments"),
            s("server.address", "x.example"),
        ])],
        vec![sp(1, 0, CLIENT, "a").a(&[s("service.peer.name", "payments")])],
        vec![sp(1, 0, CLIENT, "a").a(&[s("peer.service", "payments")])],
        vec![sp(1, 0, CLIENT, "a").a(&[s("server.address", "x.example"), i("server.port", 443)])],
        vec![
            sp(1, 0, CLIENT, "a").a(&[s("net.peer.name", "X.example"), s("net.peer.port", "443")]),
        ],
        vec![sp(1, 0, CLIENT, "a").a(&[s("server.address", "x.example")])],
    ]);
    // The three names of one service are one external, whichever name is used;
    // the address with and without a port are two.
    assert_eq!(
        o.labels()
            .into_iter()
            .filter(|x| x.starts_with("external"))
            .collect::<Vec<_>>(),
        vec![
            "external:payments",
            "external:x.example",
            "external:x.example:443"
        ]
    );
    assert_eq!(
        o.edge("service:a", EdgeType::Calls, "external:payments")
            .calls,
        3
    );
    assert_eq!(
        o.edge("service:a", EdgeType::Calls, "external:x.example:443")
            .calls,
        2
    );
    assert!(o.ent("external:payments").strong);
}

#[test]
fn unanswered_client_with_no_peer_name_is_unnamed() {
    let o = one(vec![sp(1, 0, CLIENT, "a")]);
    assert_eq!(o.counts.unnamed_calls, 1);
    assert!(o.lines().is_empty());
}

#[test]
fn old_names_never_use_net_host_for_peer() {
    let o = one(vec![
        sp(1, 0, CLIENT, "a").a(&[s("net.host.name", "me"), i("net.host.port", 80)]),
    ]);
    assert_eq!(o.counts.unnamed_calls, 1);
    assert!(!o.labels().iter().any(|x| x.starts_with("external")));
}

#[test]
fn chain_database_answered_by_other_service_gives_both() {
    let o = one(vec![
        sp(1, 0, CLIENT, "a").a(&[s("db.system", "postgresql"), s("db.name", "orders")]),
        sp(2, 1, SERVER, "proxy"),
        sp(3, 1, SERVER, "a"),
    ]);
    assert_eq!(
        o.lines(),
        l(&[
            "service:a Calls database:postgresql calls=1",
            "service:a Calls service:proxy calls=1"
        ])
    );
}

#[test]
fn db_client_answered_by_same_service_server_keeps_database() {
    let o = one(vec![
        sp(1, 0, CLIENT, "a").a(&[s("db.system.name", "mysql")]),
        sp(2, 1, SERVER, "a"),
    ]);
    assert_eq!(o.lines(), l(&["service:a Calls database:mysql calls=1"]));
}

#[test]
fn database_identity_is_system_address_port_namespace() {
    let db = |addr: &str, port: i64, ns: &str| {
        sp(1, 0, CLIENT, "a").a(&[
            s("db.system.name", "postgresql"),
            s("server.address", addr),
            i("server.port", port),
            s("db.namespace", ns),
        ])
    };
    let o = run(&[
        vec![db("db1", 5432, "x")],
        vec![db("DB1", 5432, "x")],
        vec![db("db1", 5433, "x")],
        vec![db("db1", 5432, "y")],
    ]);
    assert_eq!(o.ents.iter().filter(|e| e.kind == "database").count(), 3);
    assert!(
        o.ents
            .iter()
            .filter(|e| e.kind == "database")
            .all(|e| e.strong)
    );
    let ip = one(vec![
        sp(1, 0, CLIENT, "a").a(&[s("db.system", "redis"), s("server.address", "10.1.2.3")]),
    ]);
    assert!(!ip.ent("database:redis").strong);
    let none = one(vec![sp(1, 0, CLIENT, "a").a(&[s("db.system", "redis")])]);
    assert!(!none.ent("database:redis").strong);
}

#[test]
fn chain_model_with_agent_uses_model_and_calls_other_service() {
    let o = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, CLIENT, "a").op("chat").model("openai", "gpt-4o"),
        sp(3, 2, SERVER, "gateway"),
    ]);
    assert_eq!(
        o.lines(),
        l(&[
            "service:a Calls service:gateway calls=1",
            "service:a Runs agent:planner calls=1",
            "agent:planner Uses model:gpt-4o calls=1",
        ])
    );
}

#[test]
fn uses_model_from_agent_no_second_calls_edge() {
    let o = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, CLIENT, "a").op("chat").model("openai", "gpt-4o"),
    ]);
    assert!(
        !o.lines()
            .iter()
            .any(|x| x.contains("service:a Calls model"))
    );
    assert_eq!(
        o.edge("agent:planner", EdgeType::Uses, "model:gpt-4o")
            .calls,
        1
    );
}

#[test]
fn model_without_agent_is_a_call_of_the_service() {
    let o = one(vec![
        sp(1, 0, CLIENT, "a").op("chat").model("openai", "gpt-4o"),
    ]);
    assert_eq!(o.lines(), l(&["service:a Calls model:gpt-4o calls=1"]));
    assert!(o.ent("model:gpt-4o").strong);
}

#[test]
fn model_identity_excludes_invoke_agent_and_execute_tool_spans() {
    let o = one(vec![
        sp(1, 0, INTERNAL, "a")
            .op("invoke_agent")
            .agent("p")
            .model("openai", "gpt-4o"),
        sp(2, 1, INTERNAL, "a")
            .op("execute_tool")
            .tool("t")
            .model("openai", "gpt-4o"),
    ]);
    assert!(!o.has("model:gpt-4o"));
}

#[test]
fn remote_agent_client_is_agent_not_external() {
    let o = one(vec![
        sp(1, 0, CLIENT, "a")
            .op("invoke_agent")
            .agent("summarizer")
            .a(&[
                s("server.address", "Agents.Example"),
                i("server.port", 8080),
            ]),
    ]);
    assert_eq!(
        o.lines(),
        l(&["service:a Calls agent:summarizer[remote] calls=1"])
    );
    assert!(!o.ent("agent:summarizer[remote]").strong);
    assert!(!o.labels().iter().any(|x| x.starts_with("external")));
}

#[test]
fn remote_agent_with_agent_context_is_invoked_by_the_agent() {
    let o = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, CLIENT, "a")
            .op("invoke_agent")
            .agent("summarizer")
            .a(&[s("server.address", "h")]),
        sp(3, 2, SERVER, "other"),
    ]);
    assert_eq!(
        o.lines(),
        l(&[
            "agent:planner Invokes agent:summarizer[remote] calls=1",
            "service:a Calls service:other calls=1",
            "service:a Runs agent:planner calls=1",
        ])
    );
}

#[test]
fn remote_agent_without_address_is_told_by_provider_and_name() {
    let a = |p: &str| {
        vec![
            sp(1, 0, CLIENT, "a")
                .op("invoke_agent")
                .agent("x")
                .provider(p),
        ]
    };
    let o = run(&[a("openai"), a("anthropic"), a("openai")]);
    assert_eq!(o.ents.iter().filter(|e| e.kind == "agent").count(), 2);
}

#[test]
fn remote_agent_answered_with_in_process_agent_below_draws_no_remote_entity() {
    let o = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, CLIENT, "a")
            .op("invoke_agent")
            .agent("summarizer")
            .a(&[s("server.address", "h")]),
        sp(3, 2, SERVER, "summ"),
        sp(4, 3, INTERNAL, "summ")
            .op("invoke_agent")
            .agent("summarizer"),
    ]);
    assert_eq!(
        o.lines(),
        l(&[
            "agent:planner Invokes agent:summarizer calls=1",
            "service:a Calls service:summ calls=1",
            "service:a Runs agent:planner calls=1",
            "service:summ Runs agent:summarizer calls=1",
        ])
    );
    assert!(!o.has("agent:summarizer[remote]"));
}

#[test]
fn remote_agent_answered_without_in_process_agent_keeps_both() {
    let o = one(vec![
        sp(1, 0, CLIENT, "a")
            .op("invoke_agent")
            .agent("x")
            .a(&[s("server.address", "h")]),
        sp(2, 1, SERVER, "far"),
    ]);
    assert_eq!(
        o.lines(),
        l(&[
            "service:a Calls agent:x[remote] calls=1",
            "service:a Calls service:far calls=1"
        ])
    );
}

// ---- messaging ----

fn msg(kvs: &[(&str, &str)]) -> Vec<Vec<u8>> {
    kvs.iter().map(|(k, v)| s(k, v)).collect()
}

#[test]
fn producer_send_client_and_receive_client_by_operation_type() {
    let o = one(vec![
        sp(1, 0, CLIENT, "a").a(&msg(&[
            ("messaging.system", "kafka"),
            ("messaging.destination.name", "t1"),
            ("messaging.operation.type", "send"),
        ])),
        sp(2, 0, CLIENT, "b").a(&msg(&[
            ("messaging.system.name", "kafka"),
            ("messaging.destination.name", "t1"),
            ("messaging.operation", "receive"),
        ])),
        sp(3, 0, CLIENT, "c").a(&msg(&[
            ("messaging.system", "kafka"),
            ("messaging.destination", "t1"),
            ("messaging.operation.type", "settle"),
        ])),
    ]);
    assert_eq!(
        o.lines(),
        l(&[
            "service:a Publishes messaging.destination:t1 calls=1",
            "messaging.destination:t1 Consumes service:b calls=1"
        ])
    );
    assert_eq!(o.counts.unnamed_calls, 0);
}

#[test]
fn messaging_type_wins_over_kind_and_kind_decides_without_a_type() {
    let o = one(vec![
        sp(1, 0, PRODUCER, "a").a(&msg(&[
            ("messaging.system", "k"),
            ("messaging.destination.name", "d1"),
            ("messaging.operation.type", "receive"),
        ])),
        sp(2, 0, PRODUCER, "b").a(&msg(&[
            ("messaging.system", "k"),
            ("messaging.destination.name", "d2"),
        ])),
        sp(3, 0, CONSUMER, "c").a(&msg(&[
            ("messaging.system", "k"),
            ("messaging.destination.name", "d3"),
        ])),
        sp(4, 0, PRODUCER, "e").a(&msg(&[
            ("messaging.system", "k"),
            ("messaging.destination.name", "d4"),
            ("messaging.operation.type", "create"),
        ])),
        sp(5, 0, CONSUMER, "f").a(&msg(&[
            ("messaging.system", "k"),
            ("messaging.destination.name", "d5"),
            ("messaging.operation.type", "deliver"),
        ])),
    ]);
    assert_eq!(
        o.lines(),
        l(&[
            "messaging.destination:d1 Consumes service:a calls=1",
            "service:b Publishes messaging.destination:d2 calls=1",
            "messaging.destination:d3 Consumes service:c calls=1",
            "service:e Publishes messaging.destination:d4 calls=1",
            "messaging.destination:d5 Consumes service:f calls=1",
        ])
    );
}

#[test]
fn settle_gives_nothing_but_the_destination() {
    let o = one(vec![sp(1, 0, CLIENT, "a").a(&msg(&[
        ("messaging.system", "k"),
        ("messaging.destination.name", "d"),
        ("messaging.operation.type", "settle"),
    ]))]);
    assert!(o.lines().is_empty());
    assert_eq!(o.counts.unnamed_calls, 0);
    assert!(o.has("messaging.destination:d"));
}

#[test]
fn client_messaging_without_a_type_is_unnamed() {
    let o = one(vec![sp(1, 0, CLIENT, "a").a(&msg(&[
        ("messaging.system", "k"),
        ("messaging.destination.name", "d"),
    ]))]);
    assert_eq!(o.counts.unnamed_calls, 1);
    assert!(o.lines().is_empty());
}

#[test]
fn batch_consumer_without_destination_counts_unnamed() {
    let o = one(vec![sp(1, 0, CONSUMER, "a").a(&msg(&[
        ("messaging.system", "k"),
        ("messaging.operation.type", "process"),
    ]))]);
    assert_eq!(o.counts.unnamed_calls, 1);
    assert!(o.lines().is_empty());
}

#[test]
fn messaging_span_never_gives_calls_or_external() {
    // A CLIENT chain answered by another service: the messaging rule only.
    let o = one(vec![
        sp(1, 0, CLIENT, "a").a(&msg(&[
            ("messaging.system", "k"),
            ("messaging.destination.name", "d"),
            ("messaging.operation.type", "send"),
            ("server.address", "broker"),
        ])),
        sp(2, 1, SERVER, "broker"),
        sp(3, 0, INTERNAL, "x"),
        sp(4, 3, CONSUMER, "y").a(&msg(&[
            ("messaging.system", "k"),
            ("messaging.destination.name", "d"),
        ])),
    ]);
    assert_eq!(
        o.lines(),
        l(&[
            "service:a Publishes messaging.destination:d calls=1",
            "messaging.destination:d Consumes service:y calls=1"
        ])
    );
}

#[test]
fn consumer_under_producer_gives_no_calls() {
    let o = one(vec![
        sp(1, 0, PRODUCER, "a").a(&msg(&[
            ("messaging.system", "k"),
            ("messaging.destination.name", "d"),
        ])),
        sp(2, 1, CONSUMER, "b").a(&msg(&[
            ("messaging.system", "k"),
            ("messaging.destination.name", "d"),
            ("messaging.operation.type", "process"),
        ])),
    ]);
    assert_eq!(
        o.lines(),
        l(&[
            "service:a Publishes messaging.destination:d calls=1",
            "messaging.destination:d Consumes service:b calls=1"
        ])
    );
}

#[test]
fn each_server_child_of_a_producer_in_another_service_consumes_once() {
    let o = one(vec![
        sp(1, 0, PRODUCER, "topic").a(&msg(&[
            ("messaging.system", "pubsub"),
            ("messaging.destination.name", "hooks"),
        ])),
        sp(2, 1, SERVER, "webhook"),
        sp(3, 1, SERVER, "webhook"),
        sp(4, 1, SERVER, "topic"),
    ]);
    assert_eq!(
        o.lines(),
        l(&[
            "service:topic Publishes messaging.destination:hooks calls=1",
            "messaging.destination:hooks Consumes service:webhook calls=2"
        ])
    );
}

#[test]
fn messaging_destination_is_system_and_name() {
    let m = |sys: &str, d: &str| {
        vec![sp(1, 0, PRODUCER, "a").a(&msg(&[
            ("messaging.system", sys),
            ("messaging.destination.name", d),
        ]))]
    };
    let o = run(&[m("kafka", "t"), m("rabbitmq", "t"), m("kafka", "t")]);
    assert_eq!(
        o.ents
            .iter()
            .filter(|e| e.kind == "messaging.destination")
            .count(),
        2
    );
}

// ---- agents and tools ----

#[test]
fn runs_once_per_invoke_agent_span() {
    let o = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, CLIENT, "a")
            .op("chat")
            .model("p", "m")
            .agent("planner"),
        sp(3, 1, CLIENT, "a")
            .op("chat")
            .model("p", "m")
            .agent("planner"),
        sp(4, 1, INTERNAL, "a")
            .op("execute_tool")
            .tool("t")
            .agent("planner"),
        sp(5, 1, CLIENT, "a")
            .op("invoke_agent")
            .agent("remote")
            .a(&[s("server.address", "h")]),
    ]);
    assert_eq!(
        o.edge("service:a", EdgeType::Runs, "agent:planner").calls,
        1
    );
    assert_eq!(
        o.edges.iter().filter(|e| e.kind == EdgeType::Runs).count(),
        1
    );
}

#[test]
fn invokes_by_ancestry_needs_another_agent() {
    let o = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("p"),
        sp(2, 1, INTERNAL, "a").op("invoke_agent").agent("critic"),
        sp(3, 2, INTERNAL, "a").op("invoke_agent").agent("critic"),
    ]);
    assert_eq!(
        o.edge("agent:p", EdgeType::Invokes, "agent:critic").calls,
        1
    );
    assert_eq!(
        o.edges
            .iter()
            .filter(|e| e.kind == EdgeType::Invokes)
            .count(),
        1
    );
    assert_eq!(o.edge("service:a", EdgeType::Runs, "agent:critic").calls, 2);
}

#[test]
fn agent_is_per_service() {
    let o = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("p"),
        sp(2, 1, SERVER, "b"),
        sp(3, 2, INTERNAL, "b").op("invoke_agent").agent("p"),
    ]);
    assert_eq!(o.ents.iter().filter(|e| e.kind == "agent").count(), 2);
    assert_eq!(
        o.edges
            .iter()
            .filter(|e| e.kind == EdgeType::Invokes)
            .count(),
        1
    );
}

#[test]
fn handoff_resolved_through_ancestry_counts_once() {
    let o = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, INTERNAL, "a")
            .t(10, 20)
            .op("execute_tool")
            .tool("transfer_to_researcher")
            .a(&[s("gen_ai.transfer.target.name", "researcher")]),
        sp(3, 1, INTERNAL, "a")
            .t(30, 90)
            .op("invoke_agent")
            .agent("researcher"),
    ]);
    assert_eq!(
        o.edge("agent:planner", EdgeType::Invokes, "agent:researcher")
            .calls,
        1
    );
    assert_eq!(
        o.edges
            .iter()
            .filter(|e| e.kind == EdgeType::Invokes)
            .count(),
        1
    );
}

#[test]
fn handoff_resolved_by_next_agent_span_at_or_after_the_tool() {
    // The researcher spans are not below the planner: one before the tool,
    // two after, the earlier of which is taken.
    let o = one(vec![
        sp(1, 0, INTERNAL, "a")
            .op("invoke_agent")
            .agent("planner")
            .t(0, 1000),
        sp(2, 1, INTERNAL, "a")
            .t(100, 110)
            .op("execute_tool")
            .tool("transfer")
            .a(&[s("gen_ai.transfer.target.name", "researcher")]),
        sp(3, 0, INTERNAL, "a")
            .t(50, 60)
            .op("invoke_agent")
            .agent("researcher"),
        sp(4, 0, INTERNAL, "b")
            .t(500, 600)
            .op("invoke_agent")
            .agent("researcher"),
        sp(5, 0, INTERNAL, "a")
            .t(120, 200)
            .op("invoke_agent")
            .agent("researcher"),
    ]);
    let inv: Vec<&Edge> = o
        .edges
        .iter()
        .filter(|e| e.kind == EdgeType::Invokes)
        .collect();
    assert_eq!(inv.len(), 1);
    assert_eq!(o.name(inv[0].src), "agent:planner");
    // The span 5 agent is (a, researcher).
    assert_eq!(o.name(inv[0].dst), "agent:researcher");
    assert_eq!(
        o.ents
            .iter()
            .filter(|e| e.kind == "agent" && label(e) == "agent:researcher")
            .count(),
        2
    );
    let dst = o.ents.iter().find(|e| e.id == inv[0].dst).unwrap();
    assert!(
        dst.key
            .iter()
            .any(|(k, v)| *k == "service.name" && v == "a")
    );
}

#[test]
fn handoff_unresolved_is_weak_agent_without_service() {
    let o = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, INTERNAL, "a")
            .op("execute_tool")
            .tool("t")
            .a(&[s("gen_ai.transfer.target.name", "ghost")]),
    ]);
    assert_eq!(
        o.edge(
            "agent:planner",
            EdgeType::Invokes,
            "agent:ghost[unresolved]"
        )
        .calls,
        1
    );
    let g = o.ent("agent:ghost[unresolved]");
    assert!(!g.strong);
    assert!(!g.key.iter().any(|(k, _)| k.starts_with("service")));
}

#[test]
fn handoff_without_agent_context_draws_nothing() {
    let o = one(vec![
        sp(1, 0, INTERNAL, "a")
            .op("execute_tool")
            .tool("t")
            .a(&[s("gen_ai.transfer.target.name", "x")]),
    ]);
    assert!(o.lines().is_empty());
}

#[test]
fn uses_tool_with_and_without_agent_context() {
    let o = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("p"),
        sp(2, 1, INTERNAL, "a")
            .op("execute_tool")
            .tool("web_search"),
        sp(3, 0, INTERNAL, "a").op("execute_tool").tool("orphan"),
    ]);
    assert_eq!(
        o.edge("agent:p", EdgeType::Uses, "tool:web_search").calls,
        1
    );
    assert!(o.has("tool:orphan"));
    assert_eq!(
        o.edges.iter().filter(|e| e.kind == EdgeType::Uses).count(),
        1
    );
}

#[test]
fn uses_tool_once_for_internal_plus_mcp_client_chain() {
    let o = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("p"),
        sp(2, 1, INTERNAL, "a")
            .t(0, 100)
            .op("execute_tool")
            .tool("lookup"),
        sp(3, 2, CLIENT, "a")
            .t(10, 90)
            .op("execute_tool")
            .tool("lookup")
            .a(&[s("server.address", "mcp.host")]),
        sp(4, 3, SERVER, "mcp").op("execute_tool").tool("lookup"),
    ]);
    assert_eq!(o.edge("agent:p", EdgeType::Uses, "tool:lookup").calls, 1);
    assert_eq!(
        o.edge("agent:p", EdgeType::Uses, "tool:lookup")
            .duration_sum_ns,
        100
    );
    assert_eq!(o.edge("service:a", EdgeType::Calls, "service:mcp").calls, 1);
}

#[test]
fn mcp_server_side_execute_tool_adds_no_use() {
    let o = one(vec![
        sp(1, 0, INTERNAL, "mcp").op("invoke_agent").agent("host"),
        sp(2, 1, SERVER, "mcp").op("execute_tool").tool("lookup"),
    ]);
    assert!(!o.has("tool:lookup"));
    assert!(!o.lines().iter().any(|x| x.contains("Uses")));
}

#[test]
fn tool_chain_of_two_services_is_two_chains() {
    let o = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("p"),
        sp(2, 1, INTERNAL, "a").op("execute_tool").tool("outer"),
        sp(3, 2, INTERNAL, "b").op("execute_tool").tool("inner"),
    ]);
    assert!(o.has("tool:outer"));
    assert!(o.has("tool:inner"));
}

// ---- resources ----

fn full_resource() -> Vec<Vec<u8>> {
    vec![
        s("service.namespace", "shop"),
        s("service.name", "orders"),
        s("host.id", "H1"),
        s("host.name", "Node-A"),
        s("k8s.cluster.uid", "cu"),
        s("k8s.cluster.name", "prod"),
        s("k8s.namespace.name", "shop"),
        s("k8s.node.uid", "nu"),
        s("k8s.node.name", "node-a"),
        s("k8s.deployment.uid", "du"),
        s("k8s.deployment.name", "orders"),
        s("k8s.pod.uid", "pu"),
        s("k8s.pod.name", "orders-1"),
    ]
}

#[test]
fn resource_entities_and_on_edges() {
    let o = one(vec![sp(1, 0, SERVER, "orders").res(&full_resource())]);
    assert_eq!(
        o.labels(),
        vec![
            "host:node-a".to_string(),
            "k8s.cluster:prod".to_string(),
            "k8s.namespace:shop".to_string(),
            "k8s.node:node-a".to_string(),
            "k8s.pod:orders-1".to_string(),
            "k8s.workload:orders".to_string(),
            "service:orders".to_string(),
        ]
    );
    assert_eq!(
        o.on(),
        l(&[
            "service:orders -> k8s.pod:orders-1",
            "k8s.pod:orders-1 -> k8s.node:node-a",
            "k8s.pod:orders-1 -> k8s.workload:orders",
            "k8s.workload:orders -> k8s.namespace:shop",
            "k8s.namespace:shop -> k8s.cluster:prod",
        ])
    );
    assert!(o.ents.iter().all(|e| e.strong));
    let svc = o.ent("service:orders");
    assert_eq!(
        svc.key,
        vec![
            ("service.namespace", "shop".to_string()),
            ("service.name", "orders".to_string())
        ]
    );
    for e in &o.edges {
        assert_eq!(
            (e.calls, e.errors, e.duration_sum_ns, e.duration_max_ns),
            (0, 0, 0, 0)
        );
        assert!(e.examples.is_empty());
    }
}

#[test]
fn service_with_a_namespace_and_without_are_two_services() {
    let o = one(vec![
        sp(1, 0, SERVER, "x").res(&[s("service.namespace", "n"), s("service.name", "x")]),
        sp(2, 0, SERVER, "x"),
    ]);
    assert_eq!(o.ents.iter().filter(|e| e.kind == "service").count(), 2);
}

#[test]
fn plain_host_service_is_on_the_host() {
    let o = one(vec![sp(1, 0, SERVER, "worker").res(&[
        s("service.name", "worker"),
        s("host.name", "VM-1"),
        s("host.id", "abc"),
    ])]);
    assert_eq!(o.on(), l(&["service:worker -> host:vm-1"]));
}

#[test]
fn pod_without_node_has_no_pod_node_edge() {
    let o = one(vec![sp(1, 0, SERVER, "a").res(&[
        s("service.name", "a"),
        s("k8s.namespace.name", "ns"),
        s("k8s.pod.uid", "pu"),
    ])]);
    assert_eq!(o.on(), l(&["service:a -> k8s.pod:pu"]));
    assert!(!o.ents.iter().any(|e| e.kind == "k8s.node"));
}

#[test]
fn weak_ids_host_name_pod_name_namespace_required() {
    let o = one(vec![sp(1, 0, SERVER, "a").res(&[
        s("service.name", "a"),
        s("host.name", "HOST"),
        s("k8s.pod.name", "p1"),
        s("k8s.node.name", "n1"),
        s("k8s.cluster.name", "c1"),
        s("k8s.namespace.name", "ns"),
        s("k8s.statefulset.name", "db"),
    ])]);
    // The pod has a namespace and a name, so it is made, weak.
    assert!(!o.ent("host:host").strong);
    assert!(
        o.ent("host:host")
            .key
            .iter()
            .any(|(k, v)| *k == "host.name" && v == "host")
    );
    assert!(!o.ent("k8s.pod:p1").strong);
    assert!(!o.ent("k8s.node:n1").strong);
    assert!(!o.ent("k8s.cluster:c1").strong);
    assert!(!o.ent("k8s.namespace:ns").strong);
    assert!(!o.ent("k8s.workload:db").strong);
    // No namespace: no pod and no workload by name; the service goes on the host.
    let o = one(vec![sp(1, 0, SERVER, "a").res(&[
        s("service.name", "a"),
        s("host.name", "h"),
        s("k8s.pod.name", "p1"),
        s("k8s.deployment.name", "d"),
    ])]);
    assert!(
        !o.ents
            .iter()
            .any(|e| e.kind == "k8s.pod" || e.kind == "k8s.workload")
    );
    assert_eq!(o.on(), l(&["service:a -> host:h"]));
}

#[test]
fn namespace_is_strong_only_with_a_strong_cluster() {
    let strong = one(vec![sp(1, 0, SERVER, "a").res(&[
        s("service.name", "a"),
        s("k8s.cluster.uid", "u"),
        s("k8s.namespace.name", "ns"),
    ])]);
    assert!(strong.ent("k8s.namespace:ns").strong);
    let none = one(vec![
        sp(1, 0, SERVER, "a").res(&[s("service.name", "a"), s("k8s.namespace.name", "ns")]),
    ]);
    assert!(!none.ent("k8s.namespace:ns").strong);
    // The same namespace name in two clusters is two namespaces.
    let two = run(&[
        vec![sp(1, 0, SERVER, "a").res(&[
            s("service.name", "a"),
            s("k8s.cluster.uid", "u1"),
            s("k8s.namespace.name", "default"),
        ])],
        vec![sp(1, 0, SERVER, "a").res(&[
            s("service.name", "a"),
            s("k8s.cluster.uid", "u2"),
            s("k8s.namespace.name", "default"),
        ])],
    ]);
    assert_eq!(
        two.ents
            .iter()
            .filter(|e| e.kind == "k8s.namespace")
            .count(),
        2
    );
}

#[test]
fn workload_first_uid_wins_and_edges_need_both_ends() {
    let o = one(vec![sp(1, 0, SERVER, "a").res(&[
        s("service.name", "a"),
        s("k8s.statefulset.uid", "su"),
        s("k8s.daemonset.uid", "dsu"),
        s("k8s.statefulset.name", "db"),
        s("k8s.pod.uid", "p"),
    ])]);
    assert!(o.has("k8s.workload:db"));
    assert_eq!(
        o.ents.iter().filter(|e| e.kind == "k8s.workload").count(),
        1
    );
    // A workload with no namespace has no `on` edge to one.
    assert_eq!(
        o.on(),
        l(&["service:a -> k8s.pod:p", "k8s.pod:p -> k8s.workload:db"])
    );
}

#[test]
fn a_resource_is_made_once_with_the_span_times() {
    let o = one(vec![
        sp(1, 0, SERVER, "a").t(100, 200),
        sp(2, 1, SERVER, "a").t(50, 150),
        sp(3, 1, INTERNAL, "a").t(120, 900),
    ]);
    let e = o.ent("service:a");
    assert_eq!((e.first_ns, e.last_ns), (50, 900));
}

#[test]
fn service_name_falls_back_to_the_column_and_a_span_without_one_takes_no_part() {
    let mut a = sp(1, 0, CLIENT, "a");
    a.res = None;
    let mut c = sp(2, 1, SERVER, "b");
    c.res = None;
    let mut nameless = sp(3, 0, CLIENT, "x").a(&[s("server.address", "somewhere")]);
    nameless.res = None;
    nameless.service = None;
    let o = one(vec![a, c, nameless]);
    assert_eq!(o.lines(), l(&["service:a Calls service:b calls=1"]));
    assert_eq!(o.counts.unnamed_calls, 0);
}

// ---- value text, identity ----

#[test]
fn identity_int_and_string_port_are_one_entity() {
    let o = one(vec![
        sp(1, 0, CLIENT, "a").a(&[s("server.address", "h"), i("server.port", 5432)]),
        sp(2, 0, CLIENT, "a").a(&[s("server.address", "h"), s("server.port", "5432")]),
    ]);
    assert_eq!(o.ents.iter().filter(|e| e.kind == "external").count(), 1);
    assert_eq!(
        o.edge("service:a", EdgeType::Calls, "external:h:5432")
            .calls,
        2
    );
}

#[test]
fn wrong_value_types_are_absent_and_the_next_name_applies() {
    let o = one(vec![sp(1, 0, CLIENT, "a").a(&[
        dbl("server.address", 1.5),
        boolean("server.service.name", true),
        s("peer.service", "fallback"),
    ])]);
    assert_eq!(o.lines(), l(&["service:a Calls external:fallback calls=1"]));
    let none = one(vec![
        sp(1, 0, CLIENT, "a").a(&[dbl("server.address", 1.5), boolean("peer.service", true)]),
    ]);
    assert_eq!(none.counts.unnamed_calls, 1);
}

#[test]
fn the_last_occurrence_of_a_key_is_its_value() {
    let o = one(vec![
        sp(1, 0, CLIENT, "a").a(&[s("peer.service", "first"), s("peer.service", "last")]),
    ]);
    assert_eq!(o.lines(), l(&["service:a Calls external:last calls=1"]));
}

#[test]
fn empty_string_is_absent_long_name_cut_id_full() {
    let empty = one(vec![
        sp(1, 0, CLIENT, "a").a(&[s("server.service.name", ""), s("peer.service", "p")]),
    ]);
    assert_eq!(empty.lines(), l(&["service:a Calls external:p calls=1"]));
    let long = |tail: &str| {
        let name = format!("{}{tail}", "x".repeat(300));
        vec![sp(1, 0, CLIENT, "a").a(&[s("peer.service", &name)])]
    };
    let o = run(&[long("A"), long("B"), long("A")]);
    let ext: Vec<&Entity> = o.ents.iter().filter(|e| e.kind == "external").collect();
    assert_eq!(ext.len(), 2, "the id covers the whole value");
    for e in ext {
        assert_eq!(e.name.len(), 256);
        assert!(e.name.ends_with("..."));
        assert!(e.key[0].1.len() <= 256);
    }
    // A cut never splits a character.
    let wide = format!("{}é", "x".repeat(252));
    let o = one(vec![
        sp(1, 0, CLIENT, "a").a(&[s("peer.service", &format!("{wide}{wide}"))]),
    ]);
    assert!(
        o.ents
            .iter()
            .any(|e| e.kind == "external" && e.name.len() <= 256)
    );
}

#[test]
fn dns_names_lower_cased_service_names_not() {
    let o = run(&[
        vec![sp(1, 0, CLIENT, "a").a(&[s("server.address", "API.Example.COM")])],
        vec![sp(1, 0, CLIENT, "a").a(&[s("net.peer.name", "api.example.com")])],
        vec![sp(1, 0, CLIENT, "A").a(&[s("peer.service", "Pay")])],
        vec![sp(1, 0, CLIENT, "a").a(&[s("peer.service", "pay")])],
    ]);
    assert_eq!(
        o.ents
            .iter()
            .filter(|e| e.kind == "external" && e.name.contains("example"))
            .count(),
        1
    );
    assert!(o.has("external:Pay") && o.has("external:pay"));
    assert!(o.has("service:A") && o.has("service:a"));
    let host = one(vec![
        sp(1, 0, SERVER, "a").res(&[s("service.name", "a"), s("host.name", "HoSt")]),
    ]);
    assert!(host.ent("host:host").key.iter().any(|(_, v)| v == "host"));
}

#[test]
fn ipv6_peer_is_weak_and_bracketed() {
    let o = run(&[
        vec![
            sp(1, 0, CLIENT, "a")
                .a(&[s("server.address", "[2001:DB8::1]"), i("server.port", 8080)]),
        ],
        vec![
            sp(1, 0, CLIENT, "a").a(&[s("server.address", "2001:db8::1"), i("server.port", 8080)]),
        ],
        vec![sp(1, 0, CLIENT, "a").a(&[s("server.address", "fe80::1%eth0")])],
        vec![sp(1, 0, CLIENT, "a").a(&[s("server.address", "10.0.0.1"), i("server.port", 80)])],
        vec![sp(1, 0, CLIENT, "a").a(&[s("server.address", "db.internal"), i("server.port", 80)])],
    ]);
    let ext = |n: &str| o.ent(&format!("external:{n}"));
    assert!(!ext("[2001:db8::1]:8080").strong);
    assert!(!ext("fe80::1%eth0").strong);
    assert!(!ext("10.0.0.1:80").strong);
    assert!(ext("db.internal:80").strong);
    assert_eq!(
        o.edge("service:a", EdgeType::Calls, "external:[2001:db8::1]:8080")
            .calls,
        2
    );
}

#[test]
fn negative_duration_counts_zero() {
    let o = one(vec![
        sp(1, 0, CLIENT, "a").t(500, 100),
        sp(2, 1, SERVER, "b"),
    ]);
    let e = o.edge("service:a", EdgeType::Calls, "service:b");
    assert_eq!((e.duration_sum_ns, e.duration_max_ns), (0, 0));
}

#[test]
fn examples_are_errored_then_smallest_ids() {
    let pair = |err: bool| {
        let c = sp(1, 0, CLIENT, "a");
        vec![if err { c.err() } else { c }, sp(2, 1, SERVER, "b")]
    };
    // Traces 1 to 6; 3 and 5 fail.
    let flags = [false, false, true, false, true, false];
    let traces: Vec<Vec<Sp>> = flags.iter().map(|&f| pair(f)).collect();
    let o = run(&traces);
    let e = o.edge("service:a", EdgeType::Calls, "service:b");
    assert_eq!((e.calls, e.errors), (6, 2));
    assert_eq!(e.examples, vec![tid(3), tid(5), tid(1)]);

    // Four failing traces: the three smallest.
    let o = run(&[pair(true), pair(true), pair(true), pair(true)]);
    assert_eq!(
        o.edge("service:a", EdgeType::Calls, "service:b").examples,
        vec![tid(1), tid(2), tid(3)]
    );
}

// ---- robustness ----

#[test]
fn zero_spans_make_nothing() {
    let o = run(&[vec![]]);
    assert!(o.ents.is_empty() && o.edges.is_empty());
    assert_eq!(o.counts, GraphCounts::default());
}

#[test]
fn missing_parent_counts_parent_missing() {
    let o = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 77, CLIENT, "a").a(&[s("peer.service", "x")]),
        sp(3, 78, SERVER, "b"),
    ]);
    assert_eq!(o.counts.parent_missing, 2);
    // The orphans are roots: the client still draws its call.
    assert!(o.has("external:x"));
}

#[test]
fn cycle_breaks_at_the_smallest_span_id() {
    // 2 -> 3 -> 4 -> 2, with a client in service a (2) answered by b (3):
    // breaking at 2 keeps 3 under 2 and 4 under 3.
    let o = one(vec![
        sp(2, 4, CLIENT, "a"),
        sp(3, 2, SERVER, "b"),
        sp(4, 3, CLIENT, "b").a(&[s("peer.service", "ext")]),
        sp(5, 4, SERVER, "c"),
    ]);
    assert_eq!(o.counts.parent_missing, 0);
    assert_eq!(
        o.lines(),
        l(&[
            "service:a Calls service:b calls=1",
            "service:b Calls service:c calls=1"
        ])
    );
}

#[test]
fn cycle_result_does_not_depend_on_where_the_walk_starts() {
    let spans = vec![
        sp(10, 12, SERVER, "a"),
        sp(11, 10, SERVER, "b"),
        sp(12, 11, SERVER, "c"),
        sp(13, 12, SERVER, "d"),
    ];
    let first = one(spans.clone()).lines();
    let mut rev = spans;
    rev.reverse();
    assert_eq!(one(rev).lines(), first);
    // Rooted at 10: a calls b, b calls c, c calls d.
    assert_eq!(
        first,
        l(&[
            "service:a Calls service:b calls=1",
            "service:b Calls service:c calls=1",
            "service:c Calls service:d calls=1"
        ])
    );
}

#[test]
fn self_parent_is_a_root() {
    let o = one(vec![sp(1, 1, CLIENT, "a").a(&[s("peer.service", "x")])]);
    assert_eq!(o.counts.parent_missing, 0);
    assert_eq!(o.lines(), l(&["service:a Calls external:x calls=1"]));
}

#[test]
fn two_spans_with_one_id_keep_the_first_by_a_total_order() {
    let a = sp(1, 0, CLIENT, "a").a(&[s("peer.service", "x")]).t(0, 10);
    let b = sp(1, 0, CLIENT, "a").a(&[s("peer.service", "y")]).t(0, 20);
    let one_way = one(vec![a.clone(), b.clone()]).lines();
    let other = one(vec![b, a]).lines();
    assert_eq!(one_way, other);
    assert_eq!(one_way.len(), 1);
}

#[test]
fn unparseable_bytes_are_counted_and_skipped() {
    let bad_attrs = [0x05u8, 0x0a, 0xff, 0xff];
    let o = one(vec![
        sp(1, 0, CLIENT, "a").raw_attrs(&bad_attrs),
        sp(2, 0, CLIENT, "b").a(&[s("peer.service", "ok")]),
        // Resource bytes that do not parse: the column still names the service.
        sp(3, 0, SERVER, "c").raw_res(&[0x0a, 0x7f]),
        sp(4, 0, SERVER, "c").raw_res(&[0x0a, 0x7f]),
    ]);
    // One bad attrs, one bad resource (once, however many spans carry it).
    assert_eq!(o.counts.unreadable_attrs, 2);
    assert_eq!(o.lines(), l(&["service:b Calls external:ok calls=1"]));
    assert!(o.has("service:c"));
    assert_eq!(o.counts.unnamed_calls, 1);
}

#[test]
fn attrs_are_read_only_for_the_spans_that_need_them() {
    let bad = [0xffu8; 4];
    let o = one(vec![
        sp(1, 0, SERVER, "a").raw_attrs(&bad),
        sp(2, 1, INTERNAL, "a").raw_attrs(&bad),
        sp(3, 2, INTERNAL, "a")
            .op("invoke_agent")
            .agent("p")
            .raw_attrs(&bad),
        sp(4, 3, INTERNAL, "a")
            .op("execute_tool")
            .tool("t")
            .raw_attrs(&bad),
        sp(5, 4, INTERNAL, "a")
            .op("execute_tool")
            .tool("t")
            .raw_attrs(&bad),
    ]);
    // Only the outermost span of the tool chain is read (for a transfer target).
    assert_eq!(o.counts.unreadable_attrs, 1);
    let o = one(vec![
        sp(1, 0, CLIENT, "a").raw_attrs(&bad),
        sp(2, 0, PRODUCER, "a").raw_attrs(&bad),
        sp(3, 0, CONSUMER, "a").raw_attrs(&bad),
    ]);
    assert_eq!(o.counts.unreadable_attrs, 3);
}

#[test]
fn huge_strings_do_not_break_anything() {
    let big = "z".repeat(1 << 20);
    let o = one(vec![sp(1, 0, CLIENT, "a").a(&[s("peer.service", &big)])]);
    assert_eq!(
        o.ents
            .iter()
            .find(|e| e.kind == "external")
            .unwrap()
            .name
            .len(),
        256
    );
}

fn shuffle_world() -> Vec<Vec<Sp>> {
    let mut traces = Vec::new();
    for t in 0..6u64 {
        traces.push(vec![
            sp(1, 0, INTERNAL, "agent")
                .op("invoke_agent")
                .agent("planner")
                .res(&full_resource()),
            sp(2, 1, CLIENT, "agent")
                .op("chat")
                .model("openai", "gpt-4o"),
            sp(3, 1, INTERNAL, "agent")
                .op("execute_tool")
                .tool("fetch")
                .a(&[s("gen_ai.transfer.target.name", "ghost")]),
            sp(4, 1, CLIENT, "agent").a(&[s("server.address", "mcp")]),
            sp(5, 4, SERVER, "mcp"),
            sp(6, 5, CLIENT, "mcp").a(&[s("db.system.name", "mysql"), s("server.address", "db")]),
            sp(7, 1, PRODUCER, "agent").a(&msg(&[
                ("messaging.system", "k"),
                ("messaging.destination.name", "q"),
            ])),
            sp(8, 7, CONSUMER, "worker").a(&msg(&[
                ("messaging.system", "k"),
                ("messaging.destination.name", "q"),
                ("messaging.operation.type", "process"),
            ])),
            sp(9, 1, INTERNAL, "agent")
                .op("invoke_agent")
                .agent("critic"),
            sp(10, 1, CLIENT, "agent")
                .t(0, 10 + t as i64)
                .a(&[s("peer.service", "ext")])
                .err_if(t % 2 == 0),
            sp(11, 77, SERVER, "agent"),
        ]);
    }
    traces
}

impl Sp {
    fn err_if(self, f: bool) -> Self {
        if f { self.err() } else { self }
    }
}

fn digest(o: &Out) -> String {
    let mut v: Vec<String> = o
        .ents
        .iter()
        .map(|e| {
            format!(
                "{:?}",
                (
                    e.id, e.kind, &e.key, &e.name, e.strong, e.first_ns, e.last_ns
                )
            )
        })
        .collect();
    v.extend(o.edges.iter().map(|e| format!("{e:?}")));
    v.push(format!("{:?}", o.counts));
    v.join("\n")
}

#[test]
fn order_independence_of_spans_and_traces() {
    let base = shuffle_world();
    let want = digest(&run(&base));
    assert!(base.len() > 1 && !want.is_empty());
    let mut rng = StdRng::seed_from_u64(0x5eed);
    for _ in 0..40 {
        let mut traces = base.clone();
        for t in &mut traces {
            t.shuffle(&mut rng);
        }
        // The trace ids follow the position, so keep each trace with its id
        // by shuffling the order the traces are added in instead.
        let mut order: Vec<usize> = (0..traces.len()).collect();
        order.shuffle(&mut rng);
        let mut g = Graph::new(BIG);
        for &n in &order {
            let views: Vec<GraphSpan<'_>> = traces[n].iter().map(Sp::view).collect();
            g.add_trace(tid(n as u8 + 1), &views).unwrap();
        }
        let (ents, edges, counts) = g.finish();
        assert_eq!(
            digest(&Out {
                ents,
                edges,
                counts
            }),
            want
        );
    }
}

#[test]
fn entity_cap_fails_whatever_the_order() {
    let traces: Vec<Vec<Sp>> = (0..6)
        .map(|n| vec![sp(1, 0, SERVER, &format!("svc{n}"))])
        .collect();
    let tight = GraphLimits {
        max_entities: 5,
        max_edges: 100,
    };
    let exact = GraphLimits {
        max_entities: 6,
        max_edges: 100,
    };
    let mut rng = StdRng::seed_from_u64(9);
    for _ in 0..20 {
        let mut order: Vec<usize> = (0..6).collect();
        order.shuffle(&mut rng);
        let add = |limits: GraphLimits| -> Result<(), Error> {
            let mut g = Graph::new(limits);
            for &n in &order {
                let views: Vec<GraphSpan<'_>> = traces[n].iter().map(Sp::view).collect();
                g.add_trace(tid(n as u8 + 1), &views)?;
            }
            Ok(())
        };
        let err = add(tight).unwrap_err();
        assert!(matches!(&err, Error::InvalidArgument(m) if m.contains("narrow the range")));
        add(exact).unwrap();
    }
}

#[test]
fn edge_cap_fails_whatever_the_order() {
    let traces: Vec<Vec<Sp>> = (0..5)
        .map(|n| vec![sp(1, 0, CLIENT, "a").a(&[s("peer.service", &format!("e{n}"))])])
        .collect();
    let tight = GraphLimits {
        max_entities: 100,
        max_edges: 4,
    };
    let exact = GraphLimits {
        max_entities: 100,
        max_edges: 5,
    };
    let mut rng = StdRng::seed_from_u64(3);
    for _ in 0..20 {
        let mut order: Vec<usize> = (0..5).collect();
        order.shuffle(&mut rng);
        let add = |limits: GraphLimits| -> Result<(), Error> {
            let mut g = Graph::new(limits);
            for &n in &order {
                let views: Vec<GraphSpan<'_>> = traces[n].iter().map(Sp::view).collect();
                g.add_trace(tid(n as u8 + 1), &views)?;
            }
            Ok(())
        };
        assert!(
            matches!(add(tight), Err(Error::InvalidArgument(m)) if m.contains("narrow the range"))
        );
        add(exact).unwrap();
    }
}

#[test]
fn finish_sorts_entities_by_id_and_edges_by_src_dst_type() {
    let o = one(shuffle_world().remove(0));
    assert!(o.ents.windows(2).all(|w| w[0].id < w[1].id));
    assert!(
        o.edges
            .windows(2)
            .all(|w| (w[0].src, w[0].dst, w[0].kind) < (w[1].src, w[1].dst, w[1].kind))
    );
}

#[test]
fn deep_and_wide_traces_are_handled() {
    // A path 60,000 spans deep, alternating a call and its answer, and a
    // root with 60,000 children, each in its own resource.
    let mut deep = vec![sp(1, 0, SERVER, "a")];
    for n in 2..60_000u64 {
        let (kind, svc) = if n % 2 == 0 {
            (CLIENT, "a")
        } else {
            (SERVER, "b")
        };
        deep.push(sp(n, n - 1, kind, svc));
    }
    let o = one(deep);
    assert_eq!(
        o.edge("service:a", EdgeType::Calls, "service:b").calls,
        29_999
    );
    let mut wide = vec![sp(1, 0, INTERNAL, "root")];
    for n in 2..60_000u64 {
        wide.push(sp(n, 1, SERVER, &format!("s{}", n % 5000)));
    }
    wide.reverse();
    let o = one(wide);
    assert_eq!(o.ents.iter().filter(|e| e.kind == "service").count(), 5001);
}

#[test]
fn resource_cache_reset_does_not_change_the_answer() {
    let spans: Vec<Sp> = (1..6000u64)
        .map(|n| {
            sp(n, 0, SERVER, "a")
                .res(&[s("service.name", "a"), s("k8s.pod.uid", &format!("pod{n}"))])
        })
        .collect();
    let first = digest(&one(spans.clone()));
    let mut g = Graph::new(BIG);
    for half in spans.chunks(2000) {
        let views: Vec<GraphSpan<'_>> = half.iter().map(Sp::view).collect();
        g.add_trace(tid(1), &views).unwrap();
    }
    let (ents, edges, counts) = g.finish();
    assert_eq!(ents.len(), 5999 + 1);
    assert_eq!(
        digest(&Out {
            ents,
            edges,
            counts
        })
        .lines()
        .count(),
        first.lines().count()
    );
}

// ---- whole traces, as the load generator sends them ----

#[test]
fn whole_trace_agent_shape() {
    let agent = |id, parent, kind| {
        sp(id, parent, kind, "agent")
            .res(&[s("service.namespace", "ai"), s("service.name", "agent")])
    };
    let mcp = |id, parent, kind| {
        sp(id, parent, kind, "mcp-tools")
            .res(&[s("service.namespace", "ai"), s("service.name", "mcp-tools")])
    };
    let summ = |id, parent, kind| {
        sp(id, parent, kind, "summarizer").res(&[
            s("service.namespace", "ai"),
            s("service.name", "summarizer"),
        ])
    };
    let chat = |sp: Sp, model: &str| {
        sp.op("chat")
            .model("openai", model)
            .a(&[s("server.address", "api.openai.com"), i("server.port", 443)])
    };
    let o = one(vec![
        agent(1, 0, INTERNAL)
            .t(0, 100_000)
            .op("invoke_agent")
            .agent("planner")
            .model("openai", "gpt-4o"),
        chat(agent(2, 1, CLIENT).t(10, 2000).agent("planner"), "gpt-4o"),
        // a plain tool
        agent(3, 1, INTERNAL)
            .t(2000, 3000)
            .op("execute_tool")
            .tool("web_search"),
        // a tool through MCP, answered by a server that calls a database
        agent(4, 1, INTERNAL)
            .t(3000, 6000)
            .op("execute_tool")
            .tool("lookup_inventory"),
        agent(5, 4, CLIENT)
            .t(3100, 5900)
            .op("execute_tool")
            .tool("lookup_inventory")
            .a(&[
                s("mcp.method.name", "tools/call"),
                s("server.address", "mcp-tools.ai.svc"),
                i("server.port", 8080),
            ]),
        mcp(6, 5, SERVER)
            .t(3200, 5800)
            .op("execute_tool")
            .tool("lookup_inventory"),
        mcp(7, 6, CLIENT).t(3300, 5700).a(&[
            s("db.system.name", "mysql"),
            s("db.namespace", "tools"),
            s("db.operation.name", "SELECT"),
            s("server.address", "tools-db.ai.svc"),
            i("server.port", 3306),
        ]),
        // a handoff to researcher
        agent(8, 1, INTERNAL)
            .t(6000, 6100)
            .op("execute_tool")
            .tool("transfer_to_researcher")
            .a(&[s("gen_ai.transfer.target.name", "researcher")]),
        agent(9, 1, INTERNAL)
            .t(6200, 9000)
            .op("invoke_agent")
            .agent("researcher")
            .model("openai", "gpt-4o"),
        chat(
            agent(10, 9, CLIENT).t(6300, 8000).agent("researcher"),
            "gpt-4o",
        ),
        // a nested agent
        agent(11, 1, INTERNAL)
            .t(9000, 9500)
            .op("invoke_agent")
            .agent("critic")
            .model("openai", "gpt-4o"),
        chat(
            agent(12, 11, CLIENT).t(9100, 9400).agent("critic"),
            "gpt-4o",
        ),
        // a remote agent answered in another service
        agent(13, 1, CLIENT)
            .t(9600, 12_000)
            .op("invoke_agent")
            .agent("summarizer")
            .a(&[
                s("server.address", "summarizer.ai.svc"),
                i("server.port", 8080),
            ]),
        summ(14, 13, SERVER)
            .t(9700, 11_900)
            .a(&[s("http.route", "/invoke")]),
        summ(15, 14, INTERNAL)
            .t(9800, 11_800)
            .op("invoke_agent")
            .agent("summarizer")
            .model("openai", "gpt-4o"),
        chat(
            summ(16, 15, CLIENT).t(9900, 11_000).agent("summarizer"),
            "gpt-4o",
        ),
    ]);
    assert_eq!(
        o.lines(),
        l(&[
            // services
            "service:agent Calls service:mcp-tools calls=1",
            "service:agent Calls service:summarizer calls=1",
            "service:mcp-tools Calls database:mysql calls=1",
            // runs: one per invoke_agent span that is in process
            "service:agent Runs agent:planner calls=1",
            "service:agent Runs agent:researcher calls=1",
            "service:agent Runs agent:critic calls=1",
            "service:summarizer Runs agent:summarizer calls=1",
            // agents calling agents: by ancestry, once each (the transfer tool
            // is resolved by ancestry and adds nothing)
            "agent:planner Invokes agent:researcher calls=1",
            "agent:planner Invokes agent:critic calls=1",
            "agent:planner Invokes agent:summarizer calls=1",
            // tools
            "agent:planner Uses tool:web_search calls=1",
            "agent:planner Uses tool:lookup_inventory calls=1",
            "agent:planner Uses tool:transfer_to_researcher calls=1",
            // models
            "agent:planner Uses model:gpt-4o calls=1",
            "agent:researcher Uses model:gpt-4o calls=1",
            "agent:critic Uses model:gpt-4o calls=1",
            "agent:summarizer Uses model:gpt-4o calls=1",
        ])
    );
    assert_eq!(o.counts, GraphCounts::default());
    assert!(!o.has("agent:summarizer[remote]"));
    assert!(
        !o.labels()
            .iter()
            .any(|x| x.starts_with("external") || x.contains("unresolved"))
    );
}

#[test]
fn whole_trace_web_shape() {
    let o = one(vec![
        sp(1, 0, SERVER, "gateway").t(0, 1000),
        sp(2, 1, CLIENT, "gateway").t(50, 950).a(&[
            s("server.address", "orders.shop.svc.cluster.local"),
            i("server.port", 8080),
        ]),
        sp(3, 2, SERVER, "orders").t(60, 940),
        sp(4, 3, CLIENT, "orders").a(&[
            s("db.system.name", "postgresql"),
            s("db.namespace", "orders"),
            s("server.address", "orders-db.shop.svc.cluster.local"),
            i("server.port", 5432),
        ]),
        sp(5, 3, CLIENT, "orders").a(&[
            s("db.system.name", "redis"),
            s("server.address", "redis.shop.svc.cluster.local"),
            i("server.port", 6379),
        ]),
        sp(6, 3, CLIENT, "orders").a(&[
            s("server.address", "inventory.shop.svc.cluster.local"),
            i("server.port", 8080),
        ]),
        sp(7, 6, SERVER, "inventory"),
    ]);
    assert_eq!(
        o.lines(),
        l(&[
            "service:gateway Calls service:orders calls=1",
            "service:orders Calls database:postgresql calls=1",
            "service:orders Calls database:redis calls=1",
            "service:orders Calls service:inventory calls=1",
        ])
    );
    assert!(o.ent("database:postgresql").strong);
}

#[test]
fn whole_trace_messaging_shape() {
    let o = one(vec![
        sp(1, 0, SERVER, "orders").t(0, 300),
        sp(2, 1, PRODUCER, "orders").t(150, 210).a(&[
            s("messaging.system.name", "kafka"),
            s("messaging.destination.name", "orders.created"),
            s("messaging.operation.type", "send"),
        ]),
        sp(3, 2, CONSUMER, "worker").t(900, 1000).a(&[
            s("messaging.system.name", "kafka"),
            s("messaging.destination.name", "orders.created"),
            s("messaging.operation.type", "process"),
        ]),
        sp(4, 3, CLIENT, "worker").a(&[
            s("db.system.name", "postgresql"),
            s("db.namespace", "fulfilment"),
            s("server.address", "pg-fulfilment.internal"),
            i("server.port", 5432),
        ]),
    ]);
    assert_eq!(
        o.lines(),
        l(&[
            "service:orders Publishes messaging.destination:orders.created calls=1",
            "messaging.destination:orders.created Consumes service:worker calls=1",
            "service:worker Calls database:postgresql calls=1",
        ])
    );
}

#[test]
fn whole_trace_external_variants() {
    let ext = |attrs: &[Vec<u8>]| {
        vec![
            sp(1, 0, SERVER, "billing"),
            sp(2, 1, CLIENT, "billing").a(attrs),
        ]
    };
    let o = run(&[
        ext(&[
            s("server.address", "api.payments.example"),
            i("server.port", 443),
        ]),
        ext(&[
            s("server.address", "api.payments.example"),
            i("server.port", 443),
            s("server.service.name", "payments-api"),
        ]),
        ext(&[
            s("net.peer.name", "api.payments.example"),
            i("net.peer.port", 443),
        ]),
        ext(&[s("peer.service", "payments-api")]),
    ]);
    assert_eq!(
        o.lines(),
        l(&[
            "service:billing Calls external:api.payments.example:443 calls=2",
            "service:billing Calls external:payments-api calls=2",
        ])
    );
    assert!(
        o.ents
            .iter()
            .filter(|e| e.kind == "external")
            .all(|e| e.strong)
    );
}

#[test]
fn whole_trace_self_call_shape() {
    let o = one(vec![
        sp(1, 0, SERVER, "gateway"),
        sp(2, 1, CLIENT, "gateway").a(&[
            s("server.address", "inventory.shop.svc.cluster.local"),
            i("server.port", 8080),
        ]),
        sp(3, 2, SERVER, "inventory"),
        sp(4, 3, CLIENT, "inventory").a(&[
            s("server.address", "inventory.shop.svc.cluster.local"),
            i("server.port", 8080),
        ]),
        sp(5, 4, SERVER, "inventory"),
    ]);
    assert_eq!(
        o.lines(),
        l(&[
            "service:gateway Calls service:inventory calls=1",
            "service:inventory Calls service:inventory calls=1",
        ])
    );
}

// ---- the Arrow adapter ----

fn request() -> Vec<u8> {
    let res = |name: &str| Resource {
        attributes: vec![common::kv("service.name", common::str_val(name))],
        ..Resource::default()
    };
    let span = |id: u8, parent: u8, kind: i32, attrs| Span {
        trace_id: vec![9; 16],
        span_id: vec![id; 8],
        parent_span_id: if parent == 0 { vec![] } else { vec![parent; 8] },
        name: "s".into(),
        kind,
        start_time_unix_nano: 100,
        end_time_unix_nano: 200,
        attributes: attrs,
        ..Span::default()
    };
    ExportTraceServiceRequest {
        resource_spans: vec![
            ResourceSpans {
                resource: Some(res("a")),
                scope_spans: vec![ScopeSpans {
                    spans: vec![
                        span(1, 0, SERVER, vec![]),
                        span(
                            2,
                            1,
                            CLIENT,
                            vec![common::kv("peer.service", common::str_val("ext"))],
                        ),
                    ],
                    ..ScopeSpans::default()
                }],
                ..ResourceSpans::default()
            },
            ResourceSpans {
                resource: Some(res("b")),
                scope_spans: vec![ScopeSpans {
                    spans: vec![span(3, 2, SERVER, vec![])],
                    ..ScopeSpans::default()
                }],
                ..ResourceSpans::default()
            },
        ],
    }
    .encode_to_vec()
}

#[test]
fn graph_spans_reads_projected_batches() {
    let batches = TraceDecoder::new(BatchLimits::DEFAULT)
        .decode(&request())
        .unwrap();
    let rows: Vec<(u32, u32)> = batches
        .iter()
        .enumerate()
        .flat_map(|(b, x)| (0..x.num_rows() as u32).map(move |r| (b as u32, r)))
        .collect();
    assert_eq!(rows.len(), 3);

    // Project to the columns the graph reads, as the engine hands them out.
    let idx: Vec<usize> = nwdb_otlp::graph::GRAPH_COLUMNS
        .iter()
        .map(|c| batches[0].schema().index_of(c).unwrap())
        .collect();
    let projected: Vec<_> = batches.iter().map(|b| b.project(&idx).unwrap()).collect();
    let mut spans = Vec::new();
    graph_spans(&projected, &rows, &mut spans).unwrap();
    assert_eq!(spans.len(), 3);
    assert_eq!(spans[0].kind, SERVER);
    assert_eq!(spans[0].parent, None);
    assert_eq!(spans[1].parent, Some(SpanId([1; 8])));
    assert_eq!(spans[1].service, Some("a"));
    assert!(spans[1].resource.is_some() && spans[1].attrs.is_some());
    assert_eq!((spans[1].start_ns, spans[1].end_ns), (100, 200));

    let mut g = Graph::new(BIG);
    g.add_trace(tid(1), &spans).unwrap();
    let (ents, edges, counts) = g.finish();
    let o = Out {
        ents,
        edges,
        counts,
    };
    assert_eq!(o.lines(), l(&["service:a Calls service:b calls=1"]));

    // A column missing is Corrupt, a row outside its batch is invalid.
    let without: Vec<usize> = idx.iter().copied().take(idx.len() - 2).collect();
    let short: Vec<_> = batches
        .iter()
        .map(|b| b.project(&without).unwrap())
        .collect();
    let mut out = Vec::new();
    assert!(matches!(
        graph_spans(&short, &rows, &mut out),
        Err(Error::Corrupt(_))
    ));
    assert!(matches!(
        graph_spans(&projected, &[(0, 99)], &mut out),
        Err(Error::InvalidArgument(_))
    ));
    assert!(matches!(
        graph_spans(&projected, &[(9, 0)], &mut out),
        Err(Error::InvalidArgument(_))
    ));
}

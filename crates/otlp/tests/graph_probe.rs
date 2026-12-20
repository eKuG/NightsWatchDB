//! Edge cases of the entity graph rules, generator-shaped whole traces worked
//! out by hand from the rules, random traces in random orders, and the cost
//! of large traces.

#![allow(dead_code)]

use nwdb_core::{Error, SpanId, TraceId};
use nwdb_otlp::graph::{Edge, EdgeType, Entity, Graph, GraphCounts, GraphLimits, GraphSpan};
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{Rng, SeedableRng};
use std::time::Instant;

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

fn i(key: &str, v: i64) -> Vec<u8> {
    let mut a = Vec::new();
    varint(&mut a, 3 << 3);
    varint(&mut a, v as u64);
    key_value(key, a)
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

fn run_ids(limits: GraphLimits, traces: &[(u64, Vec<Sp>)]) -> Result<Out, Error> {
    let mut g = Graph::new(limits);
    for (n, t) in traces {
        let views: Vec<GraphSpan<'_>> = t.iter().map(Sp::view).collect();
        g.add_trace(tid(*n), &views)?;
    }
    let (ents, edges, counts) = g.finish();
    Ok(Out {
        ents,
        edges,
        counts,
    })
}

fn run(traces: &[Vec<Sp>]) -> Out {
    let numbered: Vec<(u64, Vec<Sp>)> = traces
        .iter()
        .enumerate()
        .map(|(n, t)| (n as u64 + 1, t.clone()))
        .collect();
    run_ids(BIG, &numbered).unwrap()
}

fn one(spans: Vec<Sp>) -> Out {
    run(&[spans])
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

    fn labels(&self) -> Vec<String> {
        let mut v: Vec<String> = self.ents.iter().map(label).collect();
        v.sort();
        v
    }

    fn ent(&self, label_: &str) -> &Entity {
        let all: Vec<&Entity> = self.ents.iter().filter(|e| label(e) == label_).collect();
        assert_eq!(all.len(), 1, "entity {label_} in {:?}", self.labels());
        all[0]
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

    /// Everything `finish` gave, as text, for comparing two runs.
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

// ---- call chains ----

#[test]
fn client_chain_three_deep_takes_identity_from_the_middle_span() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, CLIENT, "a")
            .t(10, 90)
            .a(&[s("server.address", "x.example")]),
        sp(3, 2, CLIENT, "a").t(20, 80).a(&[
            s("db.system.name", "postgresql"),
            s("server.address", "pg.example"),
        ]),
        sp(4, 3, CLIENT, "a")
            .t(30, 70)
            .a(&[s("server.address", "y.example")]),
    ]);
    assert_eq!(
        out.lines(),
        l(&["service:a Calls database:postgresql pg.example calls=1"])
    );
    let e = out.edge(
        "service:a",
        EdgeType::Calls,
        "database:postgresql pg.example",
    );
    assert_eq!(e.duration_sum_ns, 80, "stats are the outermost span's");
    assert_eq!(out.counts.unnamed_calls, 0);
}

#[test]
fn chain_answered_by_two_servers_of_one_service_is_one_call() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, CLIENT, "a"),
        sp(3, 2, CLIENT, "a"),
        sp(4, 2, SERVER, "b"),
        sp(5, 3, SERVER, "b"),
    ]);
    assert_eq!(out.lines(), l(&["service:a Calls service:b calls=1"]));
}

#[test]
fn chain_answered_by_own_service_and_another_gives_self_loop_and_call() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, CLIENT, "a"),
        sp(3, 2, SERVER, "a"),
        sp(4, 2, SERVER, "b"),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "service:a Calls service:a calls=1",
            "service:a Calls service:b calls=1"
        ])
    );
}

#[test]
fn client_under_client_of_another_service_is_answered_by_it() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, CLIENT, "a"),
        sp(3, 2, CLIENT, "b"),
        sp(4, 3, SERVER, "c"),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "service:a Calls service:b calls=1",
            "service:b Calls service:c calls=1"
        ])
    );
}

/// Known limit: an INTERNAL span without model identity between a database
/// client and its HTTP transport splits one call into two.
#[test]
fn internal_span_without_model_identity_between_clients_splits_the_chain_and_draws_twice() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, CLIENT, "a").a(&[
            s("db.system.name", "elasticsearch"),
            s("server.address", "es.example"),
        ]),
        sp(3, 2, INTERNAL, "a"),
        sp(4, 3, CLIENT, "a").a(&[s("server.address", "es.example"), i("server.port", 9200)]),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "service:a Calls database:elasticsearch es.example calls=1",
            "service:a Calls external:es.example:9200 calls=1",
        ])
    );
}

/// A PRODUCER is a chain member: its HTTP transport span is part of the
/// same call, so one message draws `publishes` and no external.
#[test]
fn producer_with_http_client_child_draws_only_publishes() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, PRODUCER, "a").t(0, 100).a(&msg(&[
            ("messaging.system", "aws_sqs"),
            ("messaging.destination.name", "orders"),
            ("messaging.operation.type", "send"),
        ])),
        sp(3, 2, CLIENT, "a")
            .t(5, 50)
            .a(&[s("server.address", "sqs.eu-west-1.amazonaws.com")]),
    ]);
    assert_eq!(
        out.lines(),
        l(&["service:a Publishes messaging.destination:orders calls=1"])
    );
    assert_eq!(out.counts.unnamed_calls, 0);
    assert_eq!(
        out.edge(
            "service:a",
            EdgeType::Publishes,
            "messaging.destination:orders"
        )
        .duration_sum_ns,
        100,
        "the producer's duration, not the transport's"
    );
}

/// The external name comes from the first span that has one: a wrapper
/// CLIENT with no peer attributes does not hide the address of its HTTP child.
#[test]
fn external_name_comes_from_the_first_span_that_has_one() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, CLIENT, "a").t(0, 80),
        sp(3, 2, CLIENT, "a")
            .t(5, 50)
            .a(&[s("server.address", "s3.amazonaws.com")]),
    ]);
    assert_eq!(
        out.lines(),
        l(&["service:a Calls external:s3.amazonaws.com calls=1"])
    );
    assert_eq!(out.counts.unnamed_calls, 0);
    assert_eq!(
        out.edge("service:a", EdgeType::Calls, "external:s3.amazonaws.com")
            .duration_sum_ns,
        80,
        "stats are the outermost span's"
    );
}

/// The search is breadth first, then earliest start: a deeper span that
/// starts earlier does not win over a shallower one.
#[test]
fn external_name_search_is_breadth_first_before_earliest_start() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, CLIENT, "a").t(10, 90),
        sp(3, 2, CLIENT, "a")
            .t(60, 70)
            .a(&[s("server.address", "shallow.example")]),
        sp(4, 2, CLIENT, "a").t(30, 80),
        sp(5, 4, CLIENT, "a")
            .t(35, 40)
            .a(&[s("server.address", "deep.example")]),
    ]);
    assert_eq!(
        out.lines(),
        l(&["service:a Calls external:shallow.example calls=1"])
    );
}

/// With no span of the chain naming a peer the call is unnamed.
#[test]
fn chain_with_no_peer_name_anywhere_is_unnamed() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, CLIENT, "a"),
        sp(3, 2, CLIENT, "a"),
    ]);
    assert_eq!(out.lines(), Vec::<String>::new());
    assert_eq!(out.counts.unnamed_calls, 1);
}

// ---- databases ----

#[test]
fn database_without_address_is_weak_and_named_by_system() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, CLIENT, "a").a(&[s("db.system.name", "sqlite")]),
    ]);
    let d = out.ent("database:sqlite");
    assert!(!d.strong);
    assert_eq!(out.lines(), l(&["service:a Calls database:sqlite calls=1"]));
}

#[test]
fn old_and_new_database_names_for_one_store_are_one_database() {
    let out = run(&[
        vec![
            sp(1, 0, SERVER, "a"),
            sp(2, 1, CLIENT, "a").a(&[
                s("db.system", "postgresql"),
                s("db.name", "orders"),
                s("net.peer.name", "PG.example"),
                i("net.peer.port", 5432),
            ]),
        ],
        vec![
            sp(1, 0, SERVER, "a"),
            sp(2, 1, CLIENT, "a").a(&[
                s("db.system.name", "postgresql"),
                s("db.namespace", "orders"),
                s("server.address", "pg.example"),
                s("server.port", "5432"),
            ]),
        ],
    ]);
    assert_eq!(
        out.lines(),
        l(&["service:a Calls database:postgresql pg.example:5432 orders calls=2"])
    );
}

// ---- messaging ----

#[test]
fn every_operation_type_value_picks_its_edge() {
    for (typ, want) in [
        ("create", "Publishes"),
        ("send", "Publishes"),
        ("publish", "Publishes"),
        ("receive", "Consumes"),
        ("process", "Consumes"),
        ("deliver", "Consumes"),
    ] {
        for kind in [PRODUCER, CONSUMER, CLIENT] {
            let out = one(vec![
                sp(1, 0, SERVER, "a"),
                sp(2, 1, kind, "a").a(&msg(&[
                    ("messaging.system", "kafka"),
                    ("messaging.destination.name", "t"),
                    ("messaging.operation.type", typ),
                ])),
            ]);
            let line = if want == "Publishes" {
                "service:a Publishes messaging.destination:t calls=1"
            } else {
                "messaging.destination:t Consumes service:a calls=1"
            };
            assert_eq!(out.lines(), l(&[line]), "type {typ} kind {kind}");
        }
    }
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, CLIENT, "a").a(&msg(&[
            ("messaging.system", "kafka"),
            ("messaging.destination.name", "t"),
            ("messaging.operation.type", "settle"),
        ])),
    ]);
    assert_eq!(out.lines(), Vec::<String>::new());
    assert_eq!(out.counts.unnamed_calls, 0);
}

#[test]
fn operation_type_wins_over_operation_when_both_disagree() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, PRODUCER, "a").a(&msg(&[
            ("messaging.system", "kafka"),
            ("messaging.destination.name", "t"),
            ("messaging.operation", "publish"),
            ("messaging.operation.type", "receive"),
        ])),
    ]);
    assert_eq!(
        out.lines(),
        l(&["messaging.destination:t Consumes service:a calls=1"])
    );
}

#[test]
fn consumer_under_producer_of_the_same_service_publishes_and_consumes() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, PRODUCER, "a").a(&msg(&[
            ("messaging.system", "kafka"),
            ("messaging.destination.name", "t"),
        ])),
        sp(3, 2, CONSUMER, "a").a(&msg(&[
            ("messaging.system", "kafka"),
            ("messaging.destination.name", "t"),
        ])),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "messaging.destination:t Consumes service:a calls=1",
            "service:a Publishes messaging.destination:t calls=1",
        ])
    );
}

/// Rules, section 4: "a SERVER span of another service that is the child of
/// a PRODUCER span gives `consumes`": one per SERVER span. Two deliveries to
/// one service (two push subscriptions, or a retried webhook) are two.
#[test]
fn two_server_children_of_one_service_under_a_producer_consume_twice() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, PRODUCER, "a").a(&msg(&[
            ("messaging.system", "gcp_pubsub"),
            ("messaging.destination.name", "t"),
        ])),
        sp(3, 2, SERVER, "b").t(10, 20),
        sp(4, 2, SERVER, "b").t(30, 40),
    ]);
    assert_eq!(
        out.edge("messaging.destination:t", EdgeType::Consumes, "service:b")
            .calls,
        2,
        "{:?}",
        out.lines()
    );
}

/// Messaging attributes are read only on CLIENT, PRODUCER and CONSUMER
/// spans (reading `attrs` is the cost that matters): an INTERNAL or SERVER
/// span that carries them gives nothing.
#[test]
fn internal_and_server_spans_with_messaging_attributes_give_nothing() {
    let out = one(vec![
        sp(1, 0, SERVER, "a").a(&msg(&[
            ("messaging.system", "rabbitmq"),
            ("messaging.destination.name", "jobs"),
            ("messaging.operation.type", "process"),
        ])),
        sp(2, 1, INTERNAL, "a").a(&msg(&[
            ("messaging.system", "rabbitmq"),
            ("messaging.destination.name", "jobs"),
            ("messaging.operation.type", "process"),
        ])),
    ]);
    assert_eq!(out.lines(), Vec::<String>::new());
    assert_eq!(out.counts, GraphCounts::default());
    assert!(!out.labels().iter().any(|x| x.starts_with("messaging")));
}

// ---- agents ----

#[test]
fn three_nested_agents_invoke_down_the_line() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, INTERNAL, "a").op("invoke_agent").agent("critic"),
        sp(3, 2, INTERNAL, "a").op("invoke_agent").agent("judge"),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "agent:critic@a Invokes agent:judge@a calls=1",
            "agent:planner@a Invokes agent:critic@a calls=1",
            "service:a Runs agent:critic@a calls=1",
            "service:a Runs agent:judge@a calls=1",
            "service:a Runs agent:planner@a calls=1",
        ])
    );
}

#[test]
fn agent_nested_in_itself_runs_twice_and_invokes_nothing() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, INTERNAL, "a").op("invoke_agent").agent("planner"),
    ]);
    assert_eq!(out.lines(), l(&["service:a Runs agent:planner@a calls=2"]));
}

/// An in-process agent span of the callee's name right below the CLIENT
/// gives the `invokes` by ancestry: the call draws no remote entity, whether
/// or not anybody answers it.
#[test]
fn client_invoke_agent_with_in_process_agent_below_in_same_service_draws_no_remote_entity() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, CLIENT, "a").op("invoke_agent").agent("helper"),
        sp(3, 2, INTERNAL, "a").op("invoke_agent").agent("helper"),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "agent:planner@a Invokes agent:helper@a calls=1",
            "service:a Runs agent:helper@a calls=1",
            "service:a Runs agent:planner@a calls=1",
        ])
    );
    assert!(!out.labels().contains(&"agent:helper[remote]".to_string()));
}

#[test]
fn client_invoke_agent_with_the_named_agent_elsewhere_is_remote() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, CLIENT, "a")
            .op("invoke_agent")
            .agent("helper")
            .a(&[s("server.address", "helper.example")]),
        sp(3, 2, SERVER, "b"),
        sp(4, 1, INTERNAL, "a").op("invoke_agent").agent("helper"),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "agent:planner@a Invokes agent:helper@a calls=1",
            "agent:planner@a Invokes agent:helper[remote] calls=1",
            "service:a Calls service:b calls=1",
            "service:a Runs agent:helper@a calls=1",
            "service:a Runs agent:planner@a calls=1",
        ])
    );
}

/// Step 3 of the transfer rule: a handoff back to the agent that handed off
/// (its span still open, an ancestor) is drawn to that agent.
#[test]
fn handoff_back_to_an_ancestor_agent_invokes_that_agent() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a")
            .op("invoke_agent")
            .agent("triage")
            .t(0, 1000),
        sp(2, 1, INTERNAL, "a")
            .op("execute_tool")
            .tool("transfer_to_billing")
            .t(10, 20)
            .a(&[s("gen_ai.transfer.target.name", "billing")]),
        sp(3, 1, INTERNAL, "a")
            .op("invoke_agent")
            .agent("billing")
            .t(30, 900),
        sp(4, 3, INTERNAL, "a")
            .op("execute_tool")
            .tool("transfer_back_to_triage")
            .t(40, 50)
            .a(&[s("gen_ai.transfer.target.name", "triage")]),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "agent:billing@a Invokes agent:triage@a calls=1",
            "agent:billing@a Uses tool:transfer_back_to_triage@a calls=1",
            "agent:triage@a Invokes agent:billing@a calls=1",
            "agent:triage@a Uses tool:transfer_to_billing@a calls=1",
            "service:a Runs agent:billing@a calls=1",
            "service:a Runs agent:triage@a calls=1",
        ])
    );
    assert!(!out.labels().iter().any(|x| x.contains("[unresolved]")));
}

/// Step 3 comes before step 4: the ancestor named T wins over a later span
/// named T of another service.
#[test]
fn handoff_to_an_ancestor_wins_over_a_later_agent_of_the_same_name() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "b")
            .op("invoke_agent")
            .agent("t")
            .t(0, 1000),
        sp(2, 1, INTERNAL, "b")
            .op("invoke_agent")
            .agent("g")
            .t(10, 900),
        sp(3, 2, INTERNAL, "b")
            .op("execute_tool")
            .tool("back")
            .t(20, 30)
            .a(&[s("gen_ai.transfer.target.name", "t")]),
        sp(4, 99, INTERNAL, "c")
            .op("invoke_agent")
            .agent("t")
            .t(500, 600),
    ]);
    assert!(
        out.lines()
            .contains(&"agent:g@b Invokes agent:t@b calls=1".to_string()),
        "{:?}",
        out.lines()
    );
    assert!(
        !out.lines()
            .iter()
            .any(|x| x.contains("agent:t@c Invokes") || x.contains("Invokes agent:t@c")),
        "{:?}",
        out.lines()
    );
}

/// Step 3 takes the nearest ancestor of that name.
#[test]
fn handoff_to_an_ancestor_takes_the_nearest_one() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "b")
            .op("invoke_agent")
            .agent("t")
            .t(0, 1000),
        sp(2, 1, INTERNAL, "c")
            .op("invoke_agent")
            .agent("t")
            .t(10, 900),
        sp(3, 2, INTERNAL, "c")
            .op("invoke_agent")
            .agent("g")
            .t(20, 800),
        sp(4, 3, INTERNAL, "c")
            .op("execute_tool")
            .tool("back")
            .t(30, 40)
            .a(&[s("gen_ai.transfer.target.name", "t")]),
    ]);
    assert!(
        out.lines()
            .contains(&"agent:g@c Invokes agent:t@c calls=1".to_string()),
        "{:?}",
        out.lines()
    );
    assert!(
        !out.lines()
            .contains(&"agent:g@c Invokes agent:t@b calls=1".to_string()),
        "{:?}",
        out.lines()
    );
}

/// Step 2 comes before step 3: when a span named T already has G as its
/// caller agent (so ancestry drew G to T), the tool draws nothing more, even
/// though an ancestor is named T as well.
#[test]
fn handoff_drawn_by_ancestry_is_not_drawn_again_when_an_ancestor_has_the_name() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a")
            .op("invoke_agent")
            .agent("triage")
            .t(0, 1000),
        sp(2, 1, INTERNAL, "a")
            .op("invoke_agent")
            .agent("billing")
            .t(10, 900),
        sp(3, 2, INTERNAL, "a")
            .op("invoke_agent")
            .agent("triage")
            .t(20, 100),
        sp(4, 2, INTERNAL, "a")
            .op("execute_tool")
            .tool("back")
            .t(30, 40)
            .a(&[s("gen_ai.transfer.target.name", "triage")]),
    ]);
    assert_eq!(
        out.edge("agent:billing@a", EdgeType::Invokes, "agent:triage@a")
            .calls,
        1
    );
}

/// An agent span of the target's name that ended just before the tool (it is
/// not an ancestor) does not resolve a handoff that no later span answers.
#[test]
fn handoff_target_that_ended_just_before_the_tool_is_not_an_ancestor() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "c")
            .op("invoke_agent")
            .agent("researcher")
            .t(10, 20),
        sp(2, 0, INTERNAL, "a")
            .op("execute_tool")
            .tool("go")
            .agent("planner")
            .t(30, 40)
            .a(&[s("gen_ai.transfer.target.name", "researcher")]),
    ]);
    assert!(
        out.lines()
            .contains(&"agent:planner@a Invokes agent:researcher[unresolved] calls=1".to_string()),
        "{:?}",
        out.lines()
    );
}

/// Step 1: a transfer to the calling agent's own name draws nothing, whether
/// or not another span of that name comes later.
#[test]
fn handoff_to_the_agents_own_name_draws_nothing() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a")
            .op("invoke_agent")
            .agent("planner")
            .t(0, 100),
        sp(2, 1, INTERNAL, "a")
            .op("execute_tool")
            .tool("again")
            .t(10, 20)
            .a(&[s("gen_ai.transfer.target.name", "planner")]),
        sp(3, 99, INTERNAL, "a")
            .op("invoke_agent")
            .agent("planner")
            .t(200, 300),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "agent:planner@a Uses tool:again@a calls=1",
            "service:a Runs agent:planner@a calls=2",
        ])
    );
}

/// Step 1 and the ancestor of step 3 are different cases: with the transfer
/// to its own name and the self agent an ancestor too, nothing is drawn.
#[test]
fn handoff_to_the_agents_own_name_inside_a_nested_agent_of_that_name_draws_nothing() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a")
            .op("invoke_agent")
            .agent("planner")
            .t(0, 100),
        sp(2, 1, INTERNAL, "a")
            .op("invoke_agent")
            .agent("planner")
            .t(5, 90),
        sp(3, 2, INTERNAL, "a")
            .op("execute_tool")
            .tool("again")
            .t(10, 20)
            .a(&[s("gen_ai.transfer.target.name", "planner")]),
    ]);
    assert!(
        !out.lines().iter().any(|x| x.contains("Invokes")),
        "{:?}",
        out.lines()
    );
}

#[test]
fn transfer_attribute_on_an_inner_tool_span_is_not_read() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a")
            .op("invoke_agent")
            .agent("planner")
            .t(0, 100),
        sp(2, 1, INTERNAL, "a")
            .op("execute_tool")
            .tool("handoff")
            .t(10, 20),
        sp(3, 2, CLIENT, "a")
            .op("execute_tool")
            .tool("handoff")
            .t(11, 19)
            .a(&[s("gen_ai.transfer.target.name", "researcher")]),
        sp(4, 98, INTERNAL, "a")
            .op("invoke_agent")
            .agent("researcher")
            .t(30, 40),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "agent:planner@a Uses tool:handoff@a calls=1",
            "service:a Runs agent:planner@a calls=1",
            "service:a Runs agent:researcher@a calls=1",
        ])
    );
    assert_eq!(
        out.counts.unnamed_calls, 1,
        "the CLIENT tool span is unnamed"
    );
}

/// The agent context for `uses` stops at a service boundary: a plain service
/// called by an agent's service keeps its own `calls` edge to its model.
#[test]
fn model_call_of_a_called_service_is_its_own_call_not_the_callers_agent_use() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, CLIENT, "a").a(&[s("server.address", "rag.example")]),
        sp(3, 2, SERVER, "rag"),
        sp(4, 3, CLIENT, "rag")
            .op("chat")
            .model("openai", "m-large")
            .a(&[s("server.address", "api.openai.com")]),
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

/// The agent context of a model call is the nearest in-process agent span of
/// the call's own service, however far up it is.
#[test]
fn model_call_inside_an_agent_of_its_own_service_is_a_use_of_that_agent() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, CLIENT, "a").a(&[s("server.address", "rag.example")]),
        sp(3, 2, SERVER, "rag"),
        sp(4, 3, INTERNAL, "rag").op("invoke_agent").agent("ranker"),
        sp(5, 4, INTERNAL, "rag"),
        sp(6, 5, CLIENT, "rag")
            .op("chat")
            .model("openai", "m-large"),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "agent:planner@a Invokes agent:ranker@rag calls=1",
            "agent:ranker@rag Uses model:m-large calls=1",
            "service:a Calls service:rag calls=1",
            "service:a Runs agent:planner@a calls=1",
            "service:rag Runs agent:ranker@rag calls=1",
        ])
    );
}

/// The caller agent of an in-process agent span still crosses services: a
/// remote sub-agent shape gives `invokes` from the caller's agent.
#[test]
fn remote_sub_agent_is_invoked_by_the_agent_across_the_service_boundary() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, CLIENT, "a")
            .op("invoke_agent")
            .agent("summarizer")
            .a(&[s("server.address", "summarizer.example")]),
        sp(3, 2, SERVER, "summarizer"),
        sp(4, 3, INTERNAL, "summarizer")
            .op("invoke_agent")
            .agent("summarizer"),
        sp(5, 4, CLIENT, "summarizer")
            .op("chat")
            .model("openai", "m-small"),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "agent:planner@a Invokes agent:summarizer@summarizer calls=1",
            "agent:summarizer@summarizer Uses model:m-small calls=1",
            "service:a Calls service:summarizer calls=1",
            "service:a Runs agent:planner@a calls=1",
            "service:summarizer Runs agent:summarizer@summarizer calls=1",
        ])
    );
}

/// The caller agent of a remote agent call crosses services too: a plain
/// service called by an agent that calls a remote agent is a call of that
/// agent.
#[test]
fn remote_agent_called_from_a_called_service_is_invoked_by_the_calling_agent() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, CLIENT, "a").a(&[s("server.address", "gateway.example")]),
        sp(3, 2, SERVER, "gateway"),
        sp(4, 3, CLIENT, "gateway")
            .op("invoke_agent")
            .agent("summ")
            .a(&[s("server.address", "summ.example")]),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "agent:planner@a Invokes agent:summ[remote] calls=1",
            "service:a Calls service:gateway calls=1",
            "service:a Runs agent:planner@a calls=1",
        ])
    );
}

/// A tool of a called service is not a `uses` of the agent of the calling
/// service; the tool is an entity only.
#[test]
fn tool_of_a_called_service_without_its_own_agent_is_an_entity_only() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, CLIENT, "a").a(&[s("server.address", "tools.example")]),
        sp(3, 2, SERVER, "tools"),
        sp(4, 3, INTERNAL, "tools").op("execute_tool").tool("calc"),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "service:a Calls service:tools calls=1",
            "service:a Runs agent:planner@a calls=1",
        ])
    );
    assert!(out.labels().contains(&"tool:calc@tools".to_string()));
}

/// The caller agent of the transfer rule crosses services: a tool in a
/// called service that names a handoff target is a handoff of the calling
/// agent, and still not a `uses`.
#[test]
fn transfer_in_a_called_service_is_a_handoff_of_the_agent_that_called() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a")
            .op("invoke_agent")
            .agent("planner")
            .t(0, 1000),
        sp(2, 1, CLIENT, "a")
            .t(5, 500)
            .a(&[s("server.address", "tools.example")]),
        sp(3, 2, SERVER, "tools").t(10, 400),
        sp(4, 3, INTERNAL, "tools")
            .op("execute_tool")
            .tool("go")
            .t(20, 30)
            .a(&[s("gen_ai.transfer.target.name", "researcher")]),
        sp(5, 99, INTERNAL, "a")
            .op("invoke_agent")
            .agent("researcher")
            .t(600, 900),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "agent:planner@a Invokes agent:researcher@a calls=1",
            "service:a Calls service:tools calls=1",
            "service:a Runs agent:planner@a calls=1",
            "service:a Runs agent:researcher@a calls=1",
        ])
    );
}

// ---- tools ----

#[test]
fn tool_chain_of_three_is_one_use() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, INTERNAL, "a").op("execute_tool").tool("search"),
        sp(3, 2, INTERNAL, "a").op("execute_tool").tool("search"),
        sp(4, 3, CLIENT, "a")
            .op("execute_tool")
            .tool("search")
            .a(&[s("server.address", "mcp.example")]),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "agent:planner@a Uses tool:search@a calls=1",
            "service:a Calls external:mcp.example calls=1",
            "service:a Runs agent:planner@a calls=1",
        ])
    );
}

/// An MCP server that also emits an INTERNAL `execute_tool` under its SERVER
/// `execute_tool` span is the far side of a tool call already counted: no
/// edge and no tool entity.
#[test]
fn tool_chain_under_a_server_execute_tool_span_gives_nothing() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, INTERNAL, "a").op("execute_tool").tool("get_price"),
        sp(3, 2, CLIENT, "a").op("execute_tool").tool("get_price"),
        sp(4, 3, SERVER, "mcp").op("execute_tool").tool("get_price"),
        sp(5, 4, INTERNAL, "mcp")
            .op("execute_tool")
            .tool("get_price"),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "agent:planner@a Uses tool:get_price@a calls=1",
            "service:a Calls service:mcp calls=1",
            "service:a Runs agent:planner@a calls=1",
        ])
    );
    assert!(!out.labels().contains(&"tool:get_price@mcp".to_string()));
    assert_eq!(out.counts.unnamed_calls, 0);
}

/// A tool chain that is not below a SERVER `execute_tool` span in the same
/// service is a tool call as before, even below a SERVER span of another
/// operation.
#[test]
fn tool_chain_under_a_server_span_of_another_operation_is_a_tool_call() {
    let out = one(vec![
        sp(1, 0, SERVER, "mcp").op("chat"),
        sp(2, 1, INTERNAL, "mcp").op("execute_tool").tool("calc"),
    ]);
    assert!(out.labels().contains(&"tool:calc@mcp".to_string()));
}

#[test]
fn tool_without_agent_anywhere_is_an_entity_only() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, INTERNAL, "a").op("execute_tool").tool("calc"),
    ]);
    assert_eq!(out.lines(), Vec::<String>::new());
    assert!(out.labels().contains(&"tool:calc@a".to_string()));
}

/// The tool's name is the first tool name from the outermost span inward;
/// stats are the outermost span's.
#[test]
fn tool_name_comes_from_the_first_span_that_has_one() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, INTERNAL, "a").op("execute_tool").t(10, 70),
        sp(3, 2, INTERNAL, "a")
            .op("execute_tool")
            .tool("calc")
            .t(20, 30),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "agent:planner@a Uses tool:calc@a calls=1",
            "service:a Runs agent:planner@a calls=1"
        ])
    );
    assert_eq!(
        out.edge("agent:planner@a", EdgeType::Uses, "tool:calc@a")
            .duration_sum_ns,
        60
    );
    assert_eq!(out.counts.unnamed_calls, 0);
}

/// Breadth first, then earliest start, as for the identity of a call chain.
#[test]
fn tool_name_search_is_breadth_first_before_earliest_start() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, INTERNAL, "a").op("execute_tool").t(10, 70),
        sp(3, 2, INTERNAL, "a")
            .op("execute_tool")
            .tool("shallow")
            .t(60, 65),
        sp(4, 2, INTERNAL, "a").op("execute_tool").t(20, 30),
        sp(5, 4, INTERNAL, "a")
            .op("execute_tool")
            .tool("deep")
            .t(21, 22),
    ]);
    assert!(out.labels().contains(&"tool:shallow@a".to_string()));
    assert!(!out.labels().contains(&"tool:deep@a".to_string()));
}

/// A tool chain with no tool name on any span is counted and draws nothing.
#[test]
fn tool_chain_with_no_name_anywhere_counts_unnamed_and_draws_nothing() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, INTERNAL, "a").op("execute_tool"),
        sp(3, 2, INTERNAL, "a").op("execute_tool"),
    ]);
    assert_eq!(out.lines(), l(&["service:a Runs agent:planner@a calls=1"]));
    assert_eq!(out.counts.unnamed_calls, 1);
}

// ---- models ----

/// Some frameworks emit their chat span as INTERNAL. With its HTTP transport
/// below it, it is one model call: `uses` from the agent, no external.
#[test]
fn internal_chat_span_with_an_agent_and_http_child_is_one_use_of_the_model() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner"),
        sp(2, 1, INTERNAL, "a")
            .op("chat")
            .model("openai", "m-large")
            .t(10, 90),
        sp(3, 2, CLIENT, "a")
            .t(20, 80)
            .a(&[s("server.address", "api.openai.com")]),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "agent:planner@a Uses model:m-large calls=1",
            "service:a Runs agent:planner@a calls=1",
        ])
    );
    assert_eq!(
        out.edge("agent:planner@a", EdgeType::Uses, "model:m-large")
            .duration_sum_ns,
        80
    );
    assert_eq!(out.counts.unnamed_calls, 0);
}

/// An INTERNAL chat span with no agent is a call of its service to the
/// model, and its HTTP child draws nothing.
#[test]
fn internal_chat_span_without_an_agent_is_a_call_of_the_service_to_the_model() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, INTERNAL, "a")
            .op("chat")
            .model("openai", "m-large"),
        sp(3, 2, CLIENT, "a").a(&[s("server.address", "api.openai.com")]),
    ]);
    assert_eq!(out.lines(), l(&["service:a Calls model:m-large calls=1"]));
}

/// A PRODUCER inside a CLIENT chain gives the identity of the chain; the
/// kind and the type are the PRODUCER's, so with no type it publishes.
#[test]
fn producer_inside_a_client_chain_publishes() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, CLIENT, "a").t(0, 100),
        sp(3, 2, PRODUCER, "a").t(10, 60).a(&msg(&[
            ("messaging.system", "kafka"),
            ("messaging.destination.name", "t"),
        ])),
    ]);
    assert_eq!(
        out.lines(),
        l(&["service:a Publishes messaging.destination:t calls=1"])
    );
    assert_eq!(out.counts.unnamed_calls, 0);
    assert_eq!(
        out.edge("service:a", EdgeType::Publishes, "messaging.destination:t")
            .duration_sum_ns,
        100,
        "stats are the outermost span's"
    );
}

/// The type of the span that gave the identity decides: a CLIENT inside a
/// PRODUCER chain with `receive` consumes.
#[test]
fn chain_messaging_type_is_that_of_the_span_with_the_identity() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, PRODUCER, "a"),
        sp(3, 2, CLIENT, "a").a(&msg(&[
            ("messaging.system", "kafka"),
            ("messaging.destination.name", "t"),
            ("messaging.operation.type", "receive"),
        ])),
    ]);
    assert_eq!(
        out.lines(),
        l(&["messaging.destination:t Consumes service:a calls=1"])
    );
}

/// A CONSUMER is never a chain member: a CLIENT chain above it stays its own
/// call (unnamed here) and the consumer draws its own `consumes`.
#[test]
fn consumer_below_a_client_is_not_part_of_the_chain() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, CLIENT, "a").t(0, 100),
        sp(3, 2, CONSUMER, "a").t(10, 40).a(&msg(&[
            ("messaging.system", "kafka"),
            ("messaging.destination.name", "t"),
        ])),
    ]);
    assert_eq!(
        out.lines(),
        l(&["messaging.destination:t Consumes service:a calls=1"])
    );
    assert_eq!(out.counts.unnamed_calls, 1);
    assert_eq!(
        out.edge("messaging.destination:t", EdgeType::Consumes, "service:a")
            .duration_sum_ns,
        30
    );
}

/// An INTERNAL span with a request model joins a chain only as a model call;
/// an INTERNAL `invoke_agent` span with one never does.
#[test]
fn internal_span_with_a_model_but_invoke_agent_is_not_a_chain_member() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, INTERNAL, "a")
            .op("invoke_agent")
            .agent("planner")
            .model("openai", "m-large"),
        sp(3, 2, CLIENT, "a").a(&[s("server.address", "x.example")]),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "service:a Calls external:x.example calls=1",
            "service:a Runs agent:planner@a calls=1",
        ])
    );
}

// ---- resources ----

#[test]
fn pod_without_namespace_puts_the_service_on_the_host() {
    let out = one(vec![sp(1, 0, SERVER, "a").res(&[
        s("service.name", "a"),
        s("k8s.pod.name", "a-1"),
        s("host.name", "n1"),
    ])]);
    assert_eq!(out.on(), l(&["service:a -> host:n1"]));
    assert!(!out.labels().iter().any(|x| x.starts_with("k8s.pod")));
}

#[test]
fn node_by_name_is_weak_with_or_without_a_cluster() {
    let out = run(&[
        vec![sp(1, 0, SERVER, "a").res(&[
            s("service.name", "a"),
            s("k8s.node.name", "minikube"),
            s("k8s.cluster.name", "dev"),
        ])],
        vec![sp(1, 0, SERVER, "b").res(&[s("service.name", "b"), s("k8s.node.name", "minikube")])],
    ]);
    let nodes: Vec<&Entity> = out.ents.iter().filter(|e| e.kind == "k8s.node").collect();
    assert_eq!(nodes.len(), 2, "a node without a cluster is its own id");
    assert!(nodes.iter().all(|n| !n.strong));
}

#[test]
fn job_started_by_a_cronjob_is_the_job() {
    let out = one(vec![sp(1, 0, SERVER, "a").res(&[
        s("service.name", "a"),
        s("k8s.namespace.name", "ns"),
        s("k8s.pod.uid", "p-uid"),
        s("k8s.pod.name", "p"),
        s("k8s.cronjob.uid", "cj-uid"),
        s("k8s.cronjob.name", "nightly"),
        s("k8s.job.uid", "job-uid"),
        s("k8s.job.name", "nightly-123"),
    ])]);
    let w = out.ent("k8s.workload:nightly-123");
    assert_eq!(w.key, vec![("k8s.job.uid", "job-uid".to_string())]);
}

/// One host id reported with two host names (an SDK sends the short name,
/// another the full one). The shown name is that of the first trace added,
/// so `finish` depends on the order of the traces.
#[test]
fn host_seen_by_id_with_two_names_gives_one_answer_in_any_order() {
    let t1 = vec![sp(1, 0, SERVER, "a").res(&[
        s("service.name", "a"),
        s("host.id", "machine-1"),
        s("host.name", "web-1"),
    ])];
    let t2 = vec![sp(1, 0, SERVER, "b").res(&[
        s("service.name", "b"),
        s("host.id", "machine-1"),
        s("host.name", "web-1.example.com"),
    ])];
    let ab = run_ids(BIG, &[(1, t1.clone()), (2, t2.clone())]).unwrap();
    let ba = run_ids(BIG, &[(2, t2), (1, t1)]).unwrap();
    assert_eq!(ab.labels(), ba.labels());
}

#[test]
fn resource_without_service_name_makes_its_entities_but_no_service_edge() {
    let mut x = sp(1, 0, SERVER, "a").res(&[s("host.name", "n1")]);
    x.service = Some("a".to_string());
    let out = one(vec![x]);
    assert!(out.labels().contains(&"host:n1".to_string()));
    assert!(out.labels().contains(&"service:a".to_string()));
    assert_eq!(out.on(), Vec::<String>::new());
}

// ---- identity text ----

#[test]
fn ipv6_with_and_without_brackets_is_one_weak_external() {
    let out = run(&[
        vec![
            sp(1, 0, SERVER, "a"),
            sp(2, 1, CLIENT, "a").a(&[s("server.address", "[::1]"), i("server.port", 443)]),
        ],
        vec![
            sp(1, 0, SERVER, "a"),
            sp(2, 1, CLIENT, "a").a(&[s("server.address", "::1"), s("server.port", "443")]),
        ],
        vec![
            sp(1, 0, SERVER, "a"),
            sp(2, 1, CLIENT, "a").a(&[s("server.address", "FE80::1%eth0")]),
        ],
        vec![
            sp(1, 0, SERVER, "a"),
            sp(2, 1, CLIENT, "a").a(&[s("server.address", "10.0.0.1")]),
        ],
    ]);
    let x = out.ent("external:[::1]:443");
    assert!(!x.strong);
    assert!(!out.ent("external:fe80::1%eth0").strong);
    assert!(!out.ent("external:10.0.0.1").strong);
    assert_eq!(
        out.edge("service:a", EdgeType::Calls, "external:[::1]:443")
            .calls,
        2
    );
}

#[test]
fn all_digit_names_are_text_and_strong() {
    let out = one(vec![
        sp(1, 0, SERVER, "a").res(&[i("service.name", 12345)]),
        sp(2, 1, CLIENT, "a").a(&[s("server.address", "12345")]),
    ]);
    assert!(out.labels().contains(&"service:12345".to_string()));
    assert!(out.ent("external:12345").strong);
}

// ---- robustness ----

/// Durations are u64 and summed with `+`: spans with a zero start (an unset
/// start time, or a null `start_ns` read as 0) and a real end time are about
/// 1.8e18 ns each, and eleven of them overflow the sum of one edge. A debug
/// build panics; a release build wraps to a wrong sum.
#[test]
fn huge_durations_saturate_instead_of_overflowing() {
    let now = 1_798_000_000_000_000_000i64;
    let mut t = vec![sp(1, 0, SERVER, "a").t(0, now)];
    for n in 0..11u64 {
        t.push(
            sp(2 + n, 1, CLIENT, "a")
                .t(0, now)
                .a(&[s("server.address", "x.example")]),
        );
    }
    let out = one(t);
    let e = out.edge("service:a", EdgeType::Calls, "external:x.example");
    assert_eq!(e.calls, 11);
    assert_eq!(e.duration_sum_ns, u64::MAX);
}

/// `add_trace` with the same trace twice (a split trace given in two parts,
/// or a retry) doubles the counts, which a caller must not do; the trace id
/// is still held once in the examples of an edge that failed in one part and
/// not in the other.
#[test]
fn the_same_trace_added_twice_doubles_counts_and_holds_its_example_once() {
    let part1 = vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, CLIENT, "a").err(),
        sp(3, 2, SERVER, "b"),
    ];
    let part2 = vec![
        sp(1, 0, SERVER, "a"),
        sp(4, 1, CLIENT, "a"),
        sp(5, 4, SERVER, "b"),
    ];
    let out = run_ids(BIG, &[(7, part1), (7, part2)]).unwrap();
    let e = out.edge("service:a", EdgeType::Calls, "service:b");
    assert_eq!(e.calls, 2);
    assert_eq!(e.examples, vec![tid(7)]);
}

/// Two traces whose duration sums together pass `u64::MAX` saturate when the
/// graph merges them.
#[test]
fn huge_durations_of_two_traces_saturate_when_merged() {
    let now = 1_798_000_000_000_000_000i64;
    let big = |n: u64| {
        let mut t = vec![sp(1, 0, SERVER, "a").t(0, now)];
        for k in 0..6u64 {
            t.push(
                sp(2 + k, 1, CLIENT, "a")
                    .t(0, now)
                    .a(&[s("server.address", "x.example")]),
            );
        }
        (n, t)
    };
    let out = run_ids(BIG, &[big(1), big(2), big(3)]).unwrap();
    let e = out.edge("service:a", EdgeType::Calls, "external:x.example");
    assert_eq!(e.calls, 18);
    assert_eq!(e.duration_sum_ns, u64::MAX);
    assert_eq!(e.duration_max_ns, now as u64);
}

/// A resource that was merged before only has the times of its entities
/// widened: the first and last times cover every trace that carried it.
#[test]
fn a_resource_seen_in_several_traces_widens_the_times_of_its_entities() {
    let res = [
        s("service.name", "a"),
        s("host.id", "machine-1"),
        s("host.name", "web-1"),
        s("k8s.pod.uid", "pod-1"),
        s("k8s.namespace.name", "ns"),
    ];
    let tr = |a: i64, b: i64| vec![sp(1, 0, SERVER, "a").res(&res).t(a, b)];
    let out = run_ids(
        BIG,
        &[(1, tr(100, 200)), (2, tr(10, 50)), (3, tr(300, 400))],
    )
    .unwrap();
    for name in ["host:web-1", "k8s.pod:pod-1", "service:a"] {
        let e = out.ent(name);
        assert_eq!((e.first_ns, e.last_ns), (10, 400), "{name}");
    }
    assert_eq!(out.on(), l(&["service:a -> k8s.pod:pod-1"]));
    let single = out.edges.iter().filter(|e| e.kind == EdgeType::On).count();
    assert_eq!(single, 1);
}

/// Two resources of one trace that share an identity keep the smallest name,
/// whichever comes first.
#[test]
fn shown_name_is_the_smallest_seen_within_one_trace() {
    let mk = |first: &str, second: &str| {
        vec![
            sp(1, 0, SERVER, "a").res(&[
                s("service.name", "a"),
                s("host.id", "machine-1"),
                s("host.name", first),
            ]),
            sp(2, 1, SERVER, "b").res(&[
                s("service.name", "b"),
                s("host.id", "machine-1"),
                s("host.name", second),
            ]),
        ]
    };
    for (x, y) in [("web-1", "web-2"), ("web-2", "web-1")] {
        let out = one(mk(x, y));
        assert!(out.labels().contains(&"host:web-1".to_string()), "{x} {y}");
    }
}

/// The shown name of an entity that is identified by one attribute and shown
/// by another is the smallest seen, whatever the order of the traces.
#[test]
fn shown_name_is_the_smallest_seen() {
    let mk = |svc: &str, name: &str| {
        vec![sp(1, 0, SERVER, svc).res(&[
            s("service.name", svc),
            s("host.id", "machine-1"),
            s("k8s.pod.uid", "pod-1"),
            s("k8s.pod.name", name),
            s("host.name", name),
        ])]
    };
    for order in [[1u64, 2, 3], [3, 2, 1], [2, 3, 1]] {
        let traces: Vec<(u64, Vec<Sp>)> = order
            .iter()
            .map(|&n| {
                (
                    n,
                    match n {
                        1 => mk("a", "web-2"),
                        2 => mk("b", "web-1.example.com"),
                        _ => mk("c", "web-3"),
                    },
                )
            })
            .collect();
        let out = run_ids(BIG, &traces).unwrap();
        assert!(out.labels().contains(&"host:web-1.example.com".to_string()));
        assert!(
            out.labels()
                .contains(&"k8s.pod:web-1.example.com".to_string())
        );
    }
}

/// Random bytes that look like `attrs` or a `Resource`: valid pieces, cut
/// pieces and noise.
fn random_bytes(rng: &mut StdRng, framing_attrs: bool, host_id: bool) -> Vec<u8> {
    const KEYS: [&str; 15] = [
        "k8s.node.uid",
        "server.address",
        "server.port",
        "db.system.name",
        "messaging.system",
        "messaging.destination.name",
        "messaging.operation.type",
        "gen_ai.transfer.target.name",
        "peer.service",
        "service.name",
        "host.name",
        "host.id",
        "k8s.pod.uid",
        "k8s.namespace.name",
        "k8s.node.name",
    ];
    const VALS: [&str; 10] = [
        "x", "X", "", "kafka", "send", "process", "a", "b", "::1", "settle",
    ];
    // Without `host_id`, no key whose entity is shown by another attribute
    // (a host id, a node uid, a pod uid) is drawn.
    let keys: Vec<&str> = KEYS
        .iter()
        .copied()
        .filter(|k| host_id || !matches!(*k, "host.id" | "k8s.node.uid" | "k8s.pod.uid"))
        .collect();
    let mut kvs = Vec::new();
    for _ in 0..rng.random_range(0..6) {
        let k = keys[rng.random_range(0..keys.len())];
        kvs.push(match rng.random_range(0..3) {
            0 => i(k, rng.random_range(-5..70000)),
            _ => s(k, VALS[rng.random_range(0..VALS.len())]),
        });
    }
    let mut b = if framing_attrs {
        attrs(&kvs)
    } else {
        resource(&kvs)
    };
    match rng.random_range(0..6) {
        0 => {
            let cut = rng.random_range(0..=b.len());
            b.truncate(cut);
        }
        1 => {
            for _ in 0..rng.random_range(1..20) {
                b.push(rng.random());
            }
        }
        2 if !b.is_empty() => {
            let at = rng.random_range(0..b.len());
            b[at] = rng.random();
        }
        _ => {}
    }
    b
}

fn random_trace(rng: &mut StdRng, n: usize, bounded_times: bool, host_id: bool) -> Vec<Sp> {
    const SVCS: [&str; 4] = ["a", "b", "c", ""];
    const OPS: [&str; 4] = ["invoke_agent", "execute_tool", "chat", "x"];
    const NAMES: [&str; 3] = ["p", "q", ""];
    let mut v = Vec::with_capacity(n);
    for k in 0..n {
        let id = rng.random_range(1..=(n as u64 + 2));
        let parent = match rng.random_range(0..5) {
            0 => 0,
            1 => id,
            2 => rng.random_range(1..=(n as u64 * 2 + 3)),
            _ => rng.random_range(1..=(n as u64 + 2)),
        };
        let (start, end) = if bounded_times {
            let a = rng.random_range(-1000..1000i64);
            (a, a + rng.random_range(-50..500i64))
        } else {
            (rng.random(), rng.random())
        };
        let svc = SVCS[rng.random_range(0..SVCS.len())];
        let pick = |rng: &mut StdRng, xs: &[&str]| -> Option<String> {
            rng.random_bool(0.5)
                .then(|| xs[rng.random_range(0..xs.len())].to_string())
        };
        let res = match rng.random_range(0..4) {
            0 => None,
            1 => Some(random_bytes(rng, false, host_id)),
            _ => Some(resource(&[
                s("service.name", svc),
                s("host.name", ["h1", "h2"][k % 2]),
            ])),
        };
        v.push(Sp {
            id,
            parent,
            kind: rng.random_range(-2..9),
            error: rng.random_bool(0.2),
            start,
            end,
            res,
            service: rng.random_bool(0.7).then(|| svc.to_string()),
            op: pick(rng, &OPS),
            provider: pick(rng, &NAMES),
            model: pick(rng, &NAMES),
            agent: pick(rng, &NAMES),
            tool: pick(rng, &NAMES),
            attrs: rng
                .random_bool(0.8)
                .then(|| random_bytes(rng, true, host_id)),
        });
    }
    v
}

/// Random traces (cycles, self parents, missing parents, repeated span ids,
/// kinds from -2 to 8, cut and noisy bytes, repeated trace ids) give one
/// `finish` whatever the order of spans and traces, when no entity is shown
/// by an attribute other than its id.
fn order_rounds(host_id: bool) -> Option<String> {
    for seed in 0..40u64 {
        let mut rng = StdRng::seed_from_u64(seed);
        let traces: Vec<(u64, Vec<Sp>)> = (0..12)
            .map(|_| {
                let n = rng.random_range(0..40);
                (
                    rng.random_range(1..6),
                    random_trace(&mut rng, n, true, host_id),
                )
            })
            .collect();
        let want = run_ids(BIG, &traces).unwrap().digest();
        for round in 0..4 {
            let mut shuffled = traces.clone();
            shuffled.shuffle(&mut rng);
            for (_, t) in shuffled.iter_mut() {
                t.shuffle(&mut rng);
            }
            let got = run_ids(BIG, &shuffled).unwrap().digest();
            if got != want {
                return Some(format!("seed {seed} round {round} differs"));
            }
        }
    }
    None
}

#[test]
fn random_traces_in_any_span_and_trace_order_give_one_answer() {
    assert_eq!(order_rounds(false), None);
}

/// The same with host ids, node uids and pod uids drawn: an id shown with
/// two names makes the answer depend on the order of traces.
#[test]
fn random_traces_with_ids_shown_by_name_give_one_answer() {
    assert_eq!(order_rounds(true), None);
}

/// Any start and end times, as a corrupt or hostile sender may send them.
/// Random pairs rarely put three long calls on one edge; the overflow is
/// shown by `huge_durations_saturate_instead_of_overflowing`.
#[test]
fn random_traces_with_any_times_do_not_panic() {
    for seed in 100..140u64 {
        let mut rng = StdRng::seed_from_u64(seed);
        let t = random_trace(&mut rng, 60, false, true);
        let out = one(t);
        assert!(out.ents.len() < 10_000);
    }
}

#[test]
fn caps_give_the_same_outcome_in_any_order() {
    let mut rng = StdRng::seed_from_u64(77);
    let traces: Vec<(u64, Vec<Sp>)> = (0..30u64)
        .map(|t| (t + 1, random_trace(&mut rng, 30, true, true)))
        .collect();
    let all = run_ids(BIG, &traces).unwrap();
    let (ne, nd) = (all.ents.len(), all.edges.len());
    assert!(ne > 2 && nd > 2);
    for (limits, fail) in [
        (
            GraphLimits {
                max_entities: ne - 1,
                max_edges: BIG.max_edges,
            },
            true,
        ),
        (
            GraphLimits {
                max_entities: ne,
                max_edges: BIG.max_edges,
            },
            false,
        ),
        (
            GraphLimits {
                max_entities: BIG.max_entities,
                max_edges: nd - 1,
            },
            true,
        ),
        (
            GraphLimits {
                max_entities: BIG.max_entities,
                max_edges: nd,
            },
            false,
        ),
    ] {
        for _ in 0..6 {
            let mut t = traces.clone();
            t.shuffle(&mut rng);
            assert_eq!(run_ids(limits, &t).is_err(), fail, "{limits:?}");
        }
    }
}

// ---- traces shaped like the load generator's ----

fn pod(svc: &str, ns: &str, pod: &str, node: &str) -> Vec<Vec<u8>> {
    vec![
        s("service.name", svc),
        s("service.namespace", ns),
        s("service.version", "1.0.0"),
        s("deployment.environment.name", "production"),
        s("host.name", node),
        s("host.id", &format!("hid-{node}")),
        s("k8s.cluster.name", "prod-eu"),
        s("k8s.cluster.uid", "cluster-uid"),
        s("k8s.namespace.name", ns),
        s("k8s.node.name", node),
        s("k8s.node.uid", &format!("nid-{node}")),
        s("k8s.deployment.name", svc),
        s("k8s.deployment.uid", &format!("dep-{svc}")),
        s("k8s.pod.name", pod),
        s("k8s.pod.uid", &format!("uid-{pod}")),
    ]
}

/// A span of the generator's world: service `svc` on pod `p`.
fn gsp(id: u64, parent: u64, kind: i32, svc: &str, ns: &str, p: &str) -> Sp {
    let mut x = sp(id, parent, kind, svc).res(&pod(svc, ns, p, "node-a"));
    x.service = Some(svc.to_string());
    x
}

fn http(addr: &str, port: i64) -> Vec<Vec<u8>> {
    vec![
        s("http.request.method", "GET"),
        s("server.address", addr),
        i("server.port", port),
        i("http.response.status_code", 200),
    ]
}

#[test]
fn generator_web_shape_with_sidecar_and_nests() {
    let g = |id, parent, kind, svc: &str| gsp(id, parent, kind, svc, "shop", &format!("{svc}-0"));
    let out = one(vec![
        g(1, 0, SERVER, "gateway").t(0, 400),
        g(2, 1, CLIENT, "gateway")
            .t(20, 380)
            .a(&http("orders.shop.svc.cluster.local", 8080)),
        g(3, 2, CLIENT, "gateway")
            .t(60, 340)
            .a(&http("orders.shop.svc.cluster.local", 8080)),
        g(4, 3, SERVER, "orders").t(100, 300),
        g(5, 4, SERVER, "orders").t(110, 290),
        g(6, 5, CLIENT, "orders").t(120, 150).a(&[
            s("db.system.name", "postgresql"),
            s("db.namespace", "orders"),
            s("db.operation.name", "SELECT"),
            s("server.address", "orders-db.shop.svc.cluster.local"),
            i("server.port", 5432),
        ]),
        g(7, 5, CLIENT, "orders").t(160, 170).a(&[
            s("db.system.name", "redis"),
            s("db.operation.name", "GET"),
            s("server.address", "redis.shop.svc.cluster.local"),
            i("server.port", 6379),
        ]),
        g(8, 7, CLIENT, "orders")
            .t(161, 169)
            .a(&http("redis.shop.svc.cluster.local", 6379)),
        g(9, 5, CLIENT, "orders")
            .t(180, 280)
            .a(&http("inventory.shop.svc.cluster.local", 8080)),
        g(10, 9, SERVER, "inventory").t(182, 278),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "service:gateway Calls service:orders calls=1",
            "service:orders Calls database:postgresql orders-db.shop.svc.cluster.local:5432 orders calls=1",
            "service:orders Calls database:redis redis.shop.svc.cluster.local:6379 calls=1",
            "service:orders Calls service:inventory calls=1",
        ])
    );
    assert_eq!(
        out.edge("service:gateway", EdgeType::Calls, "service:orders")
            .duration_sum_ns,
        360,
        "the outermost CLIENT's duration"
    );
    assert_eq!(out.on().len(), 3 * 4 + 1);
    assert_eq!(out.counts, GraphCounts::default());
}

#[test]
fn generator_messaging_shape() {
    let mut worker = sp(4, 3, CONSUMER, "worker").t(400, 500).a(&msg(&[
        ("messaging.system.name", "kafka"),
        ("messaging.destination.name", "orders.created"),
        ("messaging.operation.type", "process"),
    ]));
    worker.res = Some(resource(&[
        s("service.name", "worker"),
        s("service.namespace", "shop"),
        s("host.name", "worker-vm-1"),
        s("host.id", "hid-w1"),
    ]));
    let mut db = sp(5, 4, CLIENT, "worker").t(420, 480).a(&[
        s("db.system.name", "postgresql"),
        s("db.namespace", "fulfilment"),
        s("server.address", "pg-fulfilment.internal"),
        i("server.port", 5432),
    ]);
    db.res = worker.res.clone();
    let out = one(vec![
        gsp(1, 0, SERVER, "orders", "shop", "orders-0").t(0, 300),
        gsp(3, 1, PRODUCER, "orders", "shop", "orders-0")
            .t(150, 210)
            .a(&msg(&[
                ("messaging.system.name", "kafka"),
                ("messaging.destination.name", "orders.created"),
                ("messaging.operation.type", "send"),
            ])),
        worker,
        db,
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "messaging.destination:orders.created Consumes service:worker calls=1",
            "service:orders Publishes messaging.destination:orders.created calls=1",
            "service:worker Calls database:postgresql pg-fulfilment.internal:5432 fulfilment calls=1",
        ])
    );
    assert!(
        out.on()
            .contains(&"service:worker -> host:worker-vm-1".to_string())
    );
}

/// The four peer variants of the external shape fold into two nodes: by
/// address and port (v0 and v2), by name (v1 and v3). The truth file keys
/// its callee by the attributes as sent, so it has four rows for them.
#[test]
fn generator_external_variants_fold_into_two_nodes() {
    let variants: [Vec<Vec<u8>>; 4] = [
        vec![
            s("server.address", "api.payments.example"),
            i("server.port", 443),
        ],
        vec![
            s("server.address", "api.payments.example"),
            i("server.port", 443),
            s("server.service.name", "payments-api"),
        ],
        vec![
            s("net.peer.name", "api.payments.example"),
            i("net.peer.port", 443),
        ],
        vec![s("peer.service", "payments-api")],
    ];
    let traces: Vec<Vec<Sp>> = variants
        .iter()
        .map(|peer| {
            let mut a = vec![
                s("http.request.method", "POST"),
                i("http.response.status_code", 200),
            ];
            a.extend(peer.iter().cloned());
            vec![
                gsp(1, 0, SERVER, "billing", "shop", "billing-0"),
                gsp(2, 1, CLIENT, "billing", "shop", "billing-0").a(&a),
            ]
        })
        .collect();
    let out = run(&traces);
    assert_eq!(
        out.lines(),
        l(&[
            "service:billing Calls external:api.payments.example:443 calls=2",
            "service:billing Calls external:payments-api calls=2",
        ])
    );
}

#[test]
fn generator_self_call_shape() {
    let out = one(vec![
        gsp(1, 0, SERVER, "gateway", "shop", "gateway-0"),
        gsp(2, 1, CLIENT, "gateway", "shop", "gateway-0")
            .a(&http("inventory.shop.svc.cluster.local", 8080)),
        gsp(3, 2, SERVER, "inventory", "shop", "inventory-0"),
        gsp(4, 3, CLIENT, "inventory", "shop", "inventory-0")
            .a(&http("inventory.shop.svc.cluster.local", 8080)),
        gsp(5, 4, SERVER, "inventory", "shop", "inventory-1"),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "service:gateway Calls service:inventory calls=1",
            "service:inventory Calls service:inventory calls=1",
        ])
    );
}

/// One agent run with every step of the generator: chat (with its HTTP
/// nest), a plain tool, an MCP tool, a handoff, a nested critic and a remote
/// summarizer. Worked out by hand from the rules.
#[test]
fn generator_agent_run_every_step() {
    let ag = |id, parent, kind, svc: &str| gsp(id, parent, kind, svc, "ai", &format!("{svc}-0"));
    let chat = |id, parent, svc: &str, agent: &str, model: &str, t0: i64| {
        ag(id, parent, CLIENT, svc)
            .op("chat")
            .model("openai", model)
            .agent(agent)
            .t(t0, t0 + 10)
            .a(&[
                s("server.address", "api.openai.com"),
                i("server.port", 443),
                s("gen_ai.agent.name", agent),
            ])
    };
    let tool = |id, parent, name: &str, t0: i64| {
        ag(id, parent, INTERNAL, "agent")
            .op("execute_tool")
            .tool(name)
            .t(t0, t0 + 10)
    };
    let inv = |id, parent, svc: &str, agent: &str, t0: i64, t1: i64| {
        ag(id, parent, INTERNAL, svc)
            .op("invoke_agent")
            .agent(agent)
            .model("openai", "m-large")
            .t(t0, t1)
    };
    let out = one(vec![
        inv(1, 0, "agent", "planner", 0, 10_000),
        chat(2, 1, "agent", "planner", "m-large", 100),
        ag(3, 2, CLIENT, "agent")
            .t(101, 109)
            .a(&http("api.openai.com", 443)),
        tool(4, 1, "web_search", 200),
        tool(5, 1, "lookup_inventory", 300),
        ag(6, 5, CLIENT, "agent")
            .op("execute_tool")
            .tool("lookup_inventory")
            .t(301, 309)
            .a(&[
                s("server.address", "mcp-tools.ai.svc.cluster.local"),
                i("server.port", 8080),
                s("mcp.method.name", "tools/call"),
            ]),
        ag(7, 6, SERVER, "mcp-tools")
            .op("execute_tool")
            .tool("lookup_inventory")
            .t(302, 308),
        ag(8, 7, CLIENT, "mcp-tools").t(303, 307).a(&[
            s("db.system.name", "mysql"),
            s("db.namespace", "tools"),
            s("server.address", "tools-db.ai.svc.cluster.local"),
            i("server.port", 3306),
        ]),
        tool(9, 1, "transfer_to_researcher", 400)
            .a(&[s("gen_ai.transfer.target.name", "researcher")]),
        inv(10, 1, "agent", "researcher", 420, 800),
        chat(11, 10, "agent", "researcher", "m-small", 430),
        tool(12, 10, "calculator", 450),
        chat(13, 10, "agent", "researcher", "m-small", 470),
        inv(14, 1, "agent", "critic", 900, 1000),
        chat(15, 14, "agent", "critic", "m-critic", 910),
        ag(16, 1, CLIENT, "agent")
            .op("invoke_agent")
            .agent("summarizer")
            .t(1100, 2000)
            .a(&[
                s("server.address", "summarizer.ai.svc.cluster.local"),
                i("server.port", 8080),
            ]),
        ag(17, 16, SERVER, "summarizer").t(1110, 1990),
        inv(18, 17, "summarizer", "summarizer", 1120, 1980),
        chat(19, 18, "summarizer", "summarizer", "m-summary", 1200),
    ]);
    assert_eq!(
        out.lines(),
        l(&[
            "agent:critic@agent Uses model:m-critic calls=1",
            "agent:planner@agent Invokes agent:critic@agent calls=1",
            "agent:planner@agent Invokes agent:researcher@agent calls=1",
            "agent:planner@agent Invokes agent:summarizer@summarizer calls=1",
            "agent:planner@agent Uses model:m-large calls=1",
            "agent:planner@agent Uses tool:lookup_inventory@agent calls=1",
            "agent:planner@agent Uses tool:transfer_to_researcher@agent calls=1",
            "agent:planner@agent Uses tool:web_search@agent calls=1",
            "agent:researcher@agent Uses model:m-small calls=2",
            "agent:researcher@agent Uses tool:calculator@agent calls=1",
            "agent:summarizer@summarizer Uses model:m-summary calls=1",
            "service:agent Calls service:mcp-tools calls=1",
            "service:agent Calls service:summarizer calls=1",
            "service:agent Runs agent:critic@agent calls=1",
            "service:agent Runs agent:planner@agent calls=1",
            "service:agent Runs agent:researcher@agent calls=1",
            "service:mcp-tools Calls database:mysql tools-db.ai.svc.cluster.local:3306 tools calls=1",
            "service:summarizer Runs agent:summarizer@summarizer calls=1",
        ])
    );
    assert_eq!(out.counts, GraphCounts::default());
}

// ---- cost ----

fn timed(name: &str, traces: &[Vec<Sp>]) -> f64 {
    let views: Vec<Vec<GraphSpan<'_>>> = traces
        .iter()
        .map(|t| t.iter().map(Sp::view).collect())
        .collect();
    let spans: usize = views.iter().map(Vec::len).sum();
    let mut g = Graph::new(BIG);
    let t0 = Instant::now();
    for (n, v) in views.iter().enumerate() {
        g.add_trace(tid(n as u64), v).unwrap();
    }
    let ns = t0.elapsed().as_nanos() as f64 / spans as f64;
    let _ = g.finish();
    println!("cost {name}: {spans} spans, {ns:.0} ns a span (debug build)");
    ns
}

fn deep_chain(n: u64) -> Vec<Sp> {
    (1..=n)
        .map(|k| {
            let svc = ["a", "b"][(k / 2 % 2) as usize];
            let kind = if k % 2 == 1 { SERVER } else { CLIENT };
            let mut x = sp(k, k - 1, kind, svc).a(&[s("server.address", "x.example")]);
            if k == 1 {
                x = x.op("invoke_agent").agent("planner").t(0, 1);
                x.kind = INTERNAL;
            }
            x
        })
        .collect()
}

fn flat(n: u64) -> Vec<Sp> {
    let mut v = vec![sp(1, 0, SERVER, "a")];
    v.extend((2..=n).map(|k| sp(k, 1, INTERNAL, ["b", "c", "d"][(k % 3) as usize])));
    v
}

fn wide_clients(n: u64) -> Vec<Sp> {
    let mut v = vec![sp(1, 0, INTERNAL, "a").op("invoke_agent").agent("planner")];
    v.extend((2..=n).map(|k| {
        sp(k, 1, CLIENT, "a")
            .t(k as i64, k as i64 + 5)
            .a(&[s("server.address", "x.example"), i("server.port", 443)])
    }));
    v
}

/// `traces` traces of 15 spans over 20 shared resources, as the engine hands
/// them: every span of one resource borrows the same bytes.
fn many_small(traces: u64) -> f64 {
    let names: Vec<String> = (0..20).map(|r| format!("svc{}", r % 5)).collect();
    let res: Vec<Vec<u8>> = (0..20)
        .map(|r| resource(&pod(&names[r], "ns", &format!("p{r}"), "node-a")))
        .collect();
    let peer = attrs(&[s("server.address", "x.example"), i("server.port", 443)]);
    let mut g = Graph::new(BIG);
    let mut spans = 0usize;
    let mut views = Vec::with_capacity(15);
    let t0 = Instant::now();
    for t in 0..traces {
        views.clear();
        for k in 1..=15u64 {
            let r = ((t + k) % 20) as usize;
            views.push(GraphSpan {
                span_id: span_id(k),
                parent: (k > 1).then(|| span_id(k / 2)),
                kind: [SERVER, CLIENT, INTERNAL][(k % 3) as usize],
                start_ns: k as i64,
                end_ns: k as i64 + 10,
                service: Some(&names[r]),
                resource: Some(&res[r]),
                attrs: Some(&peer),
                ..GraphSpan::default()
            });
        }
        spans += views.len();
        g.add_trace(tid(t), &views).unwrap();
    }
    let ns = t0.elapsed().as_nanos() as f64 / spans as f64;
    let _ = g.finish();
    println!("cost {traces} traces of 15: {spans} spans, {ns:.0} ns a span (debug build)");
    ns
}

#[test]
fn cost_grows_linearly_with_the_input() {
    let mut rows = Vec::new();
    for (name, n) in [("deep", 50_000u64), ("deep", 100_000), ("deep", 200_000)] {
        rows.push((name, n, timed(&format!("{name} {n}"), &[deep_chain(n)])));
    }
    for n in [50_000u64, 100_000, 200_000] {
        rows.push(("flat", n, timed(&format!("flat {n}"), &[flat(n)])));
    }
    for n in [50_000u64, 100_000, 200_000] {
        rows.push((
            "wide",
            n,
            timed(&format!("wide clients {n}"), &[wide_clients(n)]),
        ));
    }
    for n in [25_000u64, 50_000, 100_000] {
        rows.push(("small", n, many_small(n)));
    }
    for w in rows.windows(2) {
        if w[0].0 == w[1].0 {
            assert!(
                w[1].2 < w[0].2 * 3.0,
                "{} at {} costs {:.0} ns a span, at {} {:.0}",
                w[0].0,
                w[0].1,
                w[0].2,
                w[1].1,
                w[1].2
            );
        }
    }
}

// ---- rules no test of the rule file protects ----

/// Identity is breadth first, then earliest start: a deeper span with an
/// identity that starts earlier does not win over a shallower one.
#[test]
fn chain_identity_is_breadth_first_before_earliest_start() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, CLIENT, "a").t(10, 90),
        sp(3, 2, CLIENT, "a").t(50, 60).a(&[
            s("db.system.name", "redis"),
            s("server.address", "cache.example"),
        ]),
        sp(4, 2, CLIENT, "a").t(15, 45),
        sp(5, 4, CLIENT, "a").t(20, 40).a(&[
            s("db.system.name", "postgresql"),
            s("server.address", "pg.example"),
        ]),
    ]);
    assert_eq!(
        out.lines(),
        l(&["service:a Calls database:redis cache.example calls=1"])
    );
}

/// A model chain answered by its own service (a local model server that
/// reports under the caller's name) draws no self loop.
#[test]
fn model_chain_answered_by_its_own_service_draws_no_self_loop() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, CLIENT, "a").op("chat").model("local", "m-local"),
        sp(3, 2, SERVER, "a"),
    ]);
    assert_eq!(out.lines(), l(&["service:a Calls model:m-local calls=1"]));
}

/// The handoff target is the agent span with the earliest start AT or after
/// the tool span's start.
#[test]
fn handoff_target_starting_at_the_tool_start_resolves() {
    let out = one(vec![
        sp(1, 0, INTERNAL, "a")
            .op("invoke_agent")
            .agent("planner")
            .t(0, 100),
        sp(2, 1, INTERNAL, "a")
            .op("execute_tool")
            .tool("go")
            .t(10, 20)
            .a(&[s("gen_ai.transfer.target.name", "researcher")]),
        sp(3, 99, INTERNAL, "a")
            .op("invoke_agent")
            .agent("researcher")
            .t(10, 50),
    ]);
    assert!(
        out.lines()
            .contains(&"agent:planner@a Invokes agent:researcher@a calls=1".to_string()),
        "{:?}",
        out.lines()
    );
}

/// After a cap error the graph is spent: every later `add_trace` fails, even
/// for a trace that would fit, so a caller cannot answer from a partial graph
/// by mistake.
#[test]
fn after_a_cap_error_every_later_add_trace_returns_an_error() {
    let limits = GraphLimits {
        max_entities: 2,
        max_edges: BIG.max_edges,
    };
    let mut g = Graph::new(limits);
    let t = [
        sp(1, 0, SERVER, "a"),
        sp(2, 1, CLIENT, "a").a(&[s("server.address", "x.example")]),
    ];
    let v: Vec<GraphSpan<'_>> = t.iter().map(Sp::view).collect();
    assert!(g.add_trace(tid(1), &v).is_ok());
    let t2 = [sp(1, 0, SERVER, "b"), sp(2, 1, SERVER, "c")];
    let v2: Vec<GraphSpan<'_>> = t2.iter().map(Sp::view).collect();
    assert!(g.add_trace(tid(2), &v2).is_err());
    assert!(
        g.add_trace(tid(3), &v).is_err(),
        "a trace already seen fits"
    );
    assert!(g.add_trace(tid(4), &[]).is_err(), "an empty trace");
}

/// Only a SERVER child of another service under a PRODUCER consumes; an
/// INTERNAL child gives nothing (no `calls` either, the parent is a PRODUCER).
#[test]
fn internal_child_of_producer_in_another_service_gives_nothing() {
    let out = one(vec![
        sp(1, 0, SERVER, "a"),
        sp(2, 1, PRODUCER, "a").a(&msg(&[
            ("messaging.system", "kafka"),
            ("messaging.destination.name", "t"),
        ])),
        sp(3, 2, INTERNAL, "b"),
    ]);
    assert_eq!(
        out.lines(),
        l(&["service:a Publishes messaging.destination:t calls=1"])
    );
}

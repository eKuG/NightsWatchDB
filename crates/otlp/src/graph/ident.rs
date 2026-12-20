//! Entity identity: the text of an attribute value, the peer attributes of a
//! span, the entities a resource holds, and the entity specs the rules build.

use super::{Entity, EntityId};
use crate::walk::{Next, Rd, Val};
use std::borrow::Cow;
use std::net::IpAddr;
use twox_hash::XxHash3_128;

/// Names and keys shown are cut to this many bytes.
const SHOWN_BYTES: usize = 256;

/// `s` cut to 256 bytes, ending in `...` when it was cut.
pub(super) fn short(s: &str) -> String {
    if s.len() <= SHOWN_BYTES {
        return s.to_string();
    }
    let mut end = SHOWN_BYTES - 3;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &s[..end])
}

/// A decoded `AnyValue`; only strings and integers can be identity.
#[derive(Clone, Copy)]
enum Value<'a> {
    Text(&'a str),
    Int(i64),
    Other,
}

/// Reads one `AnyValue`. `None` when its bytes do not parse. The fields form
/// a oneof: the last one on the wire wins.
fn any_value(msg: &[u8]) -> Option<Value<'_>> {
    let mut v = Value::Other;
    let mut r = Rd::new(msg);
    loop {
        match r.field() {
            Next::End => return Some(v),
            Next::Bad => return None,
            Next::Item((1, Val::Len(b))) => {
                v = std::str::from_utf8(b).map_or(Value::Other, Value::Text);
            }
            Next::Item((3, Val::Varint(x))) => v = Value::Int(x as i64),
            Next::Item((1..=7, _)) => v = Value::Other,
            Next::Item(_) => {}
        }
    }
}

/// How the `KeyValue` messages of a column are framed.
#[derive(Clone, Copy)]
enum Framing {
    /// The `attrs` column: each message preceded by its length.
    Prefixed,
    /// A `Resource` message: the messages are its field 1.
    Resource,
}

/// Calls `f(key, value)` for each `KeyValue`, in stored order. `false` when
/// the bytes do not parse; `f` may already have been called for earlier
/// entries, so the caller drops what it collected.
fn for_each_kv<'a>(
    bytes: &'a [u8],
    framing: Framing,
    mut f: impl FnMut(&'a [u8], Value<'a>),
) -> bool {
    let mut one = |kv: &'a [u8]| -> bool {
        let (mut key, mut value): (&[u8], Option<&[u8]>) = (&[], None);
        let mut r = Rd::new(kv);
        loop {
            match r.field() {
                Next::End => break,
                Next::Bad => return false,
                Next::Item((1, Val::Len(b))) => key = b,
                Next::Item((2, Val::Len(b))) => value = Some(b),
                Next::Item(_) => {}
            }
        }
        match value.map(any_value) {
            None => f(key, Value::Other),
            Some(None) => return false,
            Some(Some(v)) => f(key, v),
        }
        true
    };
    match framing {
        Framing::Prefixed => {
            let mut r = Rd::new(bytes);
            loop {
                match r.prefixed() {
                    Next::End => return true,
                    Next::Bad => return false,
                    Next::Item(kv) => {
                        if !one(kv) {
                            return false;
                        }
                    }
                }
            }
        }
        Framing::Resource => {
            let mut r = Rd::new(bytes);
            loop {
                match r.field() {
                    Next::End => return true,
                    Next::Bad => return false,
                    Next::Item((1, Val::Len(kv))) => {
                        if !one(kv) {
                            return false;
                        }
                    }
                    Next::Item(_) => {}
                }
            }
        }
    }
}

/// The text of a value: a string as it is, an integer in decimal. Any other
/// type, and an empty string, is absent.
fn text(v: Value<'_>) -> Option<Cow<'_, str>> {
    match v {
        Value::Text(s) if !s.is_empty() => Some(Cow::Borrowed(s)),
        Value::Int(i) => Some(Cow::Owned(i.to_string())),
        _ => None,
    }
}

fn lower(c: Cow<'_, str>) -> Cow<'_, str> {
    if c.bytes().any(|b| b.is_ascii_uppercase()) || c.chars().any(char::is_uppercase) {
        Cow::Owned(c.to_lowercase())
    } else {
        c
    }
}

/// A DNS name or address in the form used for identity: lower case, without
/// the brackets of an IPv6 literal.
fn address(c: Cow<'_, str>) -> Cow<'_, str> {
    let c = lower(c);
    match c.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
        Some(inner) => Cow::Owned(inner.to_string()),
        None => c,
    }
}

/// True for an IPv4 or IPv6 address, ignoring a `%zone` and `[ ]`.
fn is_ip(addr: &str) -> bool {
    let a = addr.trim_start_matches('[').trim_end_matches(']');
    a.split('%')
        .next()
        .is_some_and(|a| a.parse::<IpAddr>().is_ok())
}

/// `addr` or `addr:port`, with `[addr]:port` for an IPv6 address.
fn host_port(addr: &str, port: Option<&str>) -> String {
    match port {
        None => addr.to_string(),
        Some(p) if addr.contains(':') => format!("[{addr}]:{p}"),
        Some(p) => format!("{addr}:{p}"),
    }
}

// The peer attribute names, and no others. The order is the order of the
// design: the slot of a name is its position here.
const PEER_NAMES: [&str; 18] = [
    "server.service.name",
    "service.peer.name",
    "peer.service",
    "server.address",
    "net.peer.name",
    "server.port",
    "net.peer.port",
    "db.system.name",
    "db.system",
    "db.namespace",
    "db.name",
    "messaging.system.name",
    "messaging.system",
    "messaging.destination.name",
    "messaging.destination",
    "messaging.operation.type",
    "messaging.operation",
    "gen_ai.transfer.target.name",
];
const SERVER_ADDRESS: usize = 3;
const NET_PEER_NAME: usize = 4;

/// The peer attributes of one span, read from its `attrs` bytes. When a key
/// occurs more than once its last occurrence is its value.
#[derive(Default)]
pub(super) struct Peer<'a> {
    v: [Option<Cow<'a, str>>; 18],
}

impl<'a> Peer<'a> {
    /// `None` when the bytes do not parse.
    pub(super) fn parse(attrs: &'a [u8]) -> Option<Self> {
        let mut p = Self::default();
        let ok = for_each_kv(attrs, Framing::Prefixed, |k, v| {
            if let Some(i) = PEER_NAMES.iter().position(|n| n.as_bytes() == k) {
                p.v[i] = text(v).map(|t| {
                    if i == SERVER_ADDRESS || i == NET_PEER_NAME {
                        address(t)
                    } else {
                        t
                    }
                });
            }
        });
        ok.then_some(p)
    }

    fn first(&self, a: usize, b: usize) -> Option<&str> {
        self.v[a].as_deref().or(self.v[b].as_deref())
    }

    /// The first of `server.service.name`, `service.peer.name`,
    /// `peer.service` that is present.
    pub(super) fn named(&self) -> Option<&str> {
        (0..3).find_map(|i| self.v[i].as_deref())
    }
    /// True when [`external`] can name an entity from these attributes.
    pub(super) fn has_name(&self) -> bool {
        self.named().is_some() || self.address().is_some()
    }
    pub(super) fn address(&self) -> Option<&str> {
        self.first(SERVER_ADDRESS, NET_PEER_NAME)
    }
    fn port(&self) -> Option<&str> {
        self.first(5, 6)
    }
    pub(super) fn db_system(&self) -> Option<&str> {
        self.first(7, 8)
    }
    pub(super) fn msg_system(&self) -> Option<&str> {
        self.first(11, 12)
    }
    pub(super) fn msg_type(&self) -> Option<&str> {
        self.first(15, 16)
    }
    pub(super) fn transfer(&self) -> Option<&str> {
        self.v[17].as_deref()
    }
}

/// What one entity is, before it is built: its type, the identity
/// attributes (the id covers all of them in full) and how it is shown.
pub(super) struct Spec<'a> {
    kind: &'static str,
    key: Vec<(&'static str, Cow<'a, str>)>,
    name: Cow<'a, str>,
    strong: bool,
}

impl Spec<'_> {
    /// XXH3-128 over the type and each identity attribute (name and text,
    /// each with its length), so a value under one name never collides with
    /// the same text under another.
    pub(super) fn id(&self) -> EntityId {
        let mut b = Vec::with_capacity(64);
        let mut put = |s: &str| {
            b.extend_from_slice(&(s.len() as u64).to_le_bytes());
            b.extend_from_slice(s.as_bytes());
        };
        put(self.kind);
        for (k, v) in &self.key {
            put(k);
            put(v);
        }
        EntityId(XxHash3_128::oneshot(&b))
    }

    pub(super) fn entity(&self) -> Entity {
        Entity {
            id: self.id(),
            kind: self.kind,
            key: self.key.iter().map(|(k, v)| (*k, short(v))).collect(),
            name: short(&self.name),
            strong: self.strong,
            first_ns: 0,
            last_ns: 0,
        }
    }
}

fn spec<'a>(
    kind: &'static str,
    key: Vec<(&'static str, Cow<'a, str>)>,
    name: Cow<'a, str>,
    strong: bool,
) -> Spec<'a> {
    Spec {
        kind,
        key,
        name,
        strong,
    }
}

fn b(s: &str) -> Cow<'_, str> {
    Cow::Borrowed(s)
}

pub(super) fn service<'a>(namespace: Option<&'a str>, name: &'a str) -> Spec<'a> {
    let mut key = Vec::with_capacity(2);
    if let Some(ns) = namespace {
        key.push(("service.namespace", b(ns)));
    }
    key.push(("service.name", b(name)));
    spec("service", key, b(name), true)
}

/// The database a peer names; `None` without a database system.
pub(super) fn database<'a>(p: &'a Peer<'_>) -> Option<Spec<'a>> {
    let system = p.db_system()?;
    let addr = p.address();
    let port = p.port();
    let ns = p.first(9, 10);
    let mut key = vec![("db.system.name", b(system))];
    let mut name = system.to_string();
    if let Some(a) = addr {
        key.push(("server.address", b(a)));
        name = format!("{name} {}", host_port(a, port));
    }
    if let (None, Some(port)) = (addr, port) {
        name = format!("{name} :{port}");
    }
    if let Some(port) = port {
        key.push(("server.port", b(port)));
    }
    if let Some(n) = ns {
        key.push(("db.namespace", b(n)));
        name = format!("{name} {n}");
    }
    let strong = addr.is_some_and(|a| !is_ip(a));
    Some(spec("database", key, Cow::Owned(name), strong))
}

/// The messaging destination a peer names; `None` without a system and a
/// destination name.
pub(super) fn destination<'a>(p: &'a Peer<'_>) -> Option<Spec<'a>> {
    let system = p.msg_system()?;
    let dest = p.first(13, 14)?;
    Some(spec(
        "messaging.destination",
        vec![
            ("messaging.system", b(system)),
            ("messaging.destination.name", b(dest)),
        ],
        b(dest),
        true,
    ))
}

/// The external service a peer names: by name, else by address and port.
pub(super) fn external<'a>(p: &'a Peer<'_>) -> Option<Spec<'a>> {
    // The same service under any of the three names is one entity.
    if let Some(v) = p.named() {
        return Some(spec(
            "external",
            vec![("server.service.name", b(v))],
            b(v),
            true,
        ));
    }
    let addr = p.address()?;
    let port = p.port();
    let mut key = vec![("server.address", b(addr))];
    if let Some(port) = port {
        key.push(("server.port", b(port)));
    }
    Some(spec(
        "external",
        key,
        Cow::Owned(host_port(addr, port)),
        !is_ip(addr),
    ))
}

pub(super) fn model<'a>(provider: Option<&'a str>, request_model: &'a str) -> Spec<'a> {
    let mut key = Vec::with_capacity(2);
    if let Some(p) = provider.filter(|p| !p.is_empty()) {
        key.push(("gen_ai.provider.name", b(p)));
    }
    key.push(("gen_ai.request.model", b(request_model)));
    spec("model", key, b(request_model), true)
}

pub(super) fn agent_in_process<'a>(
    namespace: Option<&'a str>,
    service: &'a str,
    agent: &'a str,
) -> Spec<'a> {
    let mut key = Vec::with_capacity(3);
    if let Some(ns) = namespace {
        key.push(("service.namespace", b(ns)));
    }
    key.push(("service.name", b(service)));
    key.push(("gen_ai.agent.name", b(agent)));
    spec("agent", key, b(agent), true)
}

/// An agent reached over the network: by address, else by provider; the
/// agent name is part of the identity either way.
pub(super) fn agent_remote<'a>(
    address: Option<&'a str>,
    provider: Option<&'a str>,
    agent: &'a str,
) -> Spec<'a> {
    let mut key = vec![("agent.scope", b("remote"))];
    match (address, provider.filter(|p| !p.is_empty())) {
        (Some(a), _) => key.push(("server.address", b(a))),
        (None, Some(p)) => key.push(("gen_ai.provider.name", b(p))),
        (None, None) => {}
    }
    key.push(("gen_ai.agent.name", b(agent)));
    spec("agent", key, b(agent), false)
}

/// The target of a handoff that no agent span answers.
pub(super) fn agent_unresolved(agent: &str) -> Spec<'_> {
    spec(
        "agent",
        vec![
            ("agent.scope", b("unresolved")),
            ("gen_ai.agent.name", b(agent)),
        ],
        b(agent),
        false,
    )
}

pub(super) fn tool<'a>(namespace: Option<&'a str>, service: &'a str, tool: &'a str) -> Spec<'a> {
    let mut key = Vec::with_capacity(3);
    if let Some(ns) = namespace {
        key.push(("service.namespace", b(ns)));
    }
    key.push(("service.name", b(service)));
    key.push(("gen_ai.tool.name", b(tool)));
    spec("tool", key, b(tool), true)
}

// Resource attribute slots.
const RES_NAMES: [&str; 21] = [
    "service.namespace",
    "service.name",
    "host.id",
    "host.name",
    "k8s.cluster.uid",
    "k8s.cluster.name",
    "k8s.namespace.name",
    "k8s.node.uid",
    "k8s.node.name",
    "k8s.deployment.uid",
    "k8s.deployment.name",
    "k8s.statefulset.uid",
    "k8s.statefulset.name",
    "k8s.daemonset.uid",
    "k8s.daemonset.name",
    "k8s.job.uid",
    "k8s.job.name",
    "k8s.cronjob.uid",
    "k8s.cronjob.name",
    "k8s.pod.uid",
    "k8s.pod.name",
];
const HOST_NAME: usize = 3;
/// The (uid slot, name slot) of each workload kind, in order.
const WORKLOADS: [(usize, usize); 5] = [(9, 10), (11, 12), (13, 14), (15, 16), (17, 18)];

/// What one `Resource` holds: its service and the other entities, and the
/// `on` edges between them.
#[derive(Default)]
pub(super) struct ParsedResource {
    /// The `service.namespace` and `service.name` of the resource.
    pub(super) service: Option<(Option<String>, String)>,
    /// The entities other than the service.
    pub(super) entities: Vec<Entity>,
    /// `on` edges as (source, destination); the service is made by the rules.
    pub(super) on: Vec<(EntityId, EntityId)>,
    /// `on` edges from the service, to the pod or else the host.
    pub(super) service_on: Option<EntityId>,
    /// The bytes did not parse; the resource holds nothing.
    pub(super) unreadable: bool,
}

impl ParsedResource {
    pub(super) fn parse(bytes: &[u8]) -> Self {
        let mut a: [Option<Cow<'_, str>>; 21] = Default::default();
        let ok = for_each_kv(bytes, Framing::Resource, |k, v| {
            if let Some(i) = RES_NAMES.iter().position(|n| n.as_bytes() == k) {
                a[i] = text(v).map(|t| if i == HOST_NAME { lower(t) } else { t });
            }
        });
        if !ok {
            return Self {
                unreadable: true,
                ..Self::default()
            };
        }
        let g = |i: usize| a[i].as_deref();
        let mut r = Self::default();
        if let Some(name) = g(1) {
            r.service = Some((g(0).map(str::to_string), name.to_string()));
        }
        let push = |r: &mut Self, s: Spec<'_>| -> EntityId {
            let e = s.entity();
            let id = e.id;
            r.entities.push(e);
            id
        };

        let host = match (g(2), g(3)) {
            (Some(id), name) => Some(push(
                &mut r,
                spec(
                    "host",
                    vec![("host.id", b(id))],
                    b(name.unwrap_or(id)),
                    true,
                ),
            )),
            (None, Some(name)) => Some(push(
                &mut r,
                spec("host", vec![("host.name", b(name))], b(name), false),
            )),
            (None, None) => None,
        };

        // The cluster identity: (attribute, value, strong).
        let cluster_key = match (g(4), g(5)) {
            (Some(uid), _) => Some(("k8s.cluster.uid", uid, true)),
            (None, Some(name)) => Some(("k8s.cluster.name", name, false)),
            (None, None) => None,
        };
        let cluster = cluster_key.map(|(k, v, strong)| {
            let shown = g(5).unwrap_or(v);
            push(
                &mut r,
                spec("k8s.cluster", vec![(k, b(v))], b(shown), strong),
            )
        });
        let cluster_part = || cluster_key.map(|(k, v, _)| (k, b(v)));
        let cluster_strong = cluster_key.is_some_and(|(_, _, s)| s);

        let namespace = g(6).map(|ns| {
            let mut key: Vec<_> = cluster_part().into_iter().collect();
            key.push(("k8s.namespace.name", b(ns)));
            push(&mut r, spec("k8s.namespace", key, b(ns), cluster_strong))
        });

        let node = match (g(7), g(8)) {
            (Some(uid), name) => Some(push(
                &mut r,
                spec(
                    "k8s.node",
                    vec![("k8s.node.uid", b(uid))],
                    b(name.unwrap_or(uid)),
                    true,
                ),
            )),
            (None, Some(name)) => {
                let mut key: Vec<_> = cluster_part().into_iter().collect();
                key.push(("k8s.node.name", b(name)));
                Some(push(&mut r, spec("k8s.node", key, b(name), false)))
            }
            (None, None) => None,
        };

        let by_uid = WORKLOADS
            .iter()
            .enumerate()
            .find_map(|(n, &(u, _))| g(u).map(|uid| ((RES_NAMES[u], uid), g(WORKLOADS[n].1))));
        let workload = if let Some(((attr, uid), name)) = by_uid {
            Some(push(
                &mut r,
                spec(
                    "k8s.workload",
                    vec![(attr, b(uid))],
                    b(name.unwrap_or(uid)),
                    true,
                ),
            ))
        } else if let Some(ns) = g(6) {
            WORKLOADS
                .iter()
                .find_map(|&(_, n)| g(n).map(|name| (RES_NAMES[n], name)))
                .map(|(attr, name)| {
                    let mut key: Vec<_> = cluster_part().into_iter().collect();
                    key.push(("k8s.namespace.name", b(ns)));
                    key.push((attr, b(name)));
                    push(&mut r, spec("k8s.workload", key, b(name), false))
                })
        } else {
            None
        };

        let pod = match (g(19), g(6), g(20)) {
            (Some(uid), _, name) => Some(push(
                &mut r,
                spec(
                    "k8s.pod",
                    vec![("k8s.pod.uid", b(uid))],
                    b(name.unwrap_or(uid)),
                    true,
                ),
            )),
            (None, Some(ns), Some(name)) => Some(push(
                &mut r,
                spec(
                    "k8s.pod",
                    vec![("k8s.namespace.name", b(ns)), ("k8s.pod.name", b(name))],
                    b(name),
                    false,
                ),
            )),
            _ => None,
        };

        r.service_on = pod.or(host);
        let mut on = |s: Option<EntityId>, d: Option<EntityId>| {
            if let (Some(s), Some(d)) = (s, d) {
                r.on.push((s, d));
            }
        };
        on(pod, node);
        on(pod, workload);
        on(workload, namespace);
        on(namespace, cluster);
        r
    }
}

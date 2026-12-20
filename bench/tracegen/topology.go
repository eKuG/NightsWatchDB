package main

import (
	"container/heap"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"sort"
	"time"
)

// The topology profile builds a small fixed world of services, pods and nodes
// and sends traces that cross it, plus a truth file that states what was sent.
// Spans are sent when they end, in end-time order, by per-service batchers.
// One event loop runs on a virtual clock; paced mode sleeps until the real
// clock reaches each event, so both modes send the same requests.

const (
	kindServer   = 2
	kindProducer = 4
	kindConsumer = 5
)

type topoConfig struct {
	rate     float64       // traces per second
	duration time.Duration // run length when --traces is not set
	paced    bool
	truth    string
	now      func() time.Time
	sleep    func(time.Duration)
}

type tsvc struct {
	name, ns string
	pods     int
	plain    bool // a plain host: no k8s attributes
	delay    time.Duration
	version  string
}

const (
	sGateway = iota
	sOrders
	sInventory
	sBilling
	sWorker
	sAgent
	sMCP
	sSummarizer
)

var topoSvcs = []tsvc{
	{"gateway", "shop", 3, false, 1 * time.Second, "2.4.1"},
	{"orders", "shop", 3, false, 2 * time.Second, "1.9.0"},
	{"inventory", "shop", 2, false, 1 * time.Second, "1.3.2"},
	{"billing", "shop", 2, false, 5 * time.Second, "3.0.1"},
	{"worker", "shop", 2, true, 3 * time.Second, "1.2.0"},
	{"agent", "ai", 3, false, 4 * time.Second, "0.8.0"},
	{"mcp-tools", "ai", 2, false, 2 * time.Second, "0.4.5"},
	{"summarizer", "ai", 2, false, 3 * time.Second, "0.2.0"},
}

var shapeNames = []string{"web", "messaging", "external", "self_call", "agent"}
var shapeWeights = []float64{0.35, 0.15, 0.15, 0.10, 0.25}

const (
	errorFraction   = 0.02
	missingFraction = 0.015
	dupFraction     = 0.015
)

var providerHost = map[string]string{
	"openai": "api.openai.com", "anthropic": "api.anthropic.com", "gcp.gemini": "generativelanguage.googleapis.com",
	"mistral": "api.mistral.ai", "deepseek": "api.deepseek.com",
}

var agentTools = []string{"web_search", "sql_query", "fetch_url", "calculator", "get_weather"}
var mcpTools = []string{"lookup_inventory", "get_price"}

// ---- world ----

type resInfo struct {
	attrs       map[string]string
	spans       int64
	first, last int64
}

type world struct {
	sess [][][2]*session
	info map[*session]*resInfo
	svc  map[*session]int
	pod  map[*session]string
}

func uuid(r *rand.Rand) string {
	h := hexID(r, 16)
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}

func newWorld(seed uint64) *world {
	r := rand.New(rand.NewPCG(seed, 0x7090109c))
	w := &world{info: map[*session]*resInfo{}, svc: map[*session]int{}, pod: map[*session]string{}}
	type node struct{ name, uid, hostID string }
	nodes := []node{}
	for _, n := range []string{"node-a", "node-b", "node-c"} {
		nodes = append(nodes, node{n, uuid(r), hexID(r, 16)})
	}
	clusterUID := uuid(r)
	for si, sv := range topoSvcs {
		depUID := uuid(r)
		w.sess = append(w.sess, make([][2]*session, sv.pods))
		for pi := 0; pi < sv.pods; pi++ {
			for gen := 0; gen < 2; gen++ {
				if gen == 1 && !(si == sOrders && pi == 1) {
					break
				}
				a := []string{"service.name", sv.name, "service.namespace", sv.ns, "service.version", sv.version,
					"deployment.environment.name", "production"}
				pod := fmt.Sprintf("%s-%s-%s", sv.name, hexID(r, 3)[:5], hexID(r, 3)[:5])
				if sv.plain {
					pod = fmt.Sprintf("%s-vm-%d", sv.name, pi+1)
					a = append(a, "host.name", pod, "host.id", hexID(r, 16))
				} else {
					n := nodes[(si+pi)%len(nodes)]
					a = append(a, "host.name", n.name, "host.id", n.hostID,
						"k8s.cluster.name", "prod-eu", "k8s.cluster.uid", clusterUID,
						"k8s.namespace.name", sv.ns, "k8s.node.name", n.name, "k8s.node.uid", n.uid,
						"k8s.deployment.name", sv.name, "k8s.deployment.uid", depUID,
						"k8s.pod.name", pod, "k8s.pod.uid", uuid(r))
				}
				var attrs []attr
				m := map[string]string{}
				for i := 0; i < len(a); i += 2 {
					attrs = append(attrs, str(a[i], a[i+1]))
					m[a[i]] = a[i+1]
				}
				s := &session{service: sv.name, resource: encodeResource(attrs)}
				w.sess[si][pi][gen] = s
				w.info[s] = &resInfo{attrs: m}
				w.svc[s] = si
				w.pod[s] = pod
			}
		}
	}
	return w
}

// resource returns the resource of a pod for trace idx of n. One orders pod is
// replaced halfway through the run.
func (w *world) resource(svc, pod, idx, n int) *session {
	g := 0
	if svc == sOrders && pod == 1 && n > 1 && idx >= n/2 {
		g = 1
	}
	return w.sess[svc][pod][g]
}

// ---- truth ----

type svcRef struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}
type dbRef struct {
	System    string `json:"system"`
	Address   string `json:"address"`
	Port      int64  `json:"port"`
	Namespace string `json:"namespace"`
}
type msgRef struct {
	System      string `json:"system"`
	Destination string `json:"destination"`
	Direction   string `json:"direction"`
}
type modelRef struct {
	Provider     string `json:"provider"`
	RequestModel string `json:"request_model"`
}
type callee struct {
	Service   *svcRef           `json:"service,omitempty"`
	Database  *dbRef            `json:"database,omitempty"`
	Messaging *msgRef           `json:"messaging,omitempty"`
	External  map[string]string `json:"external,omitempty"`
	Model     *modelRef         `json:"model,omitempty"`
}
type agentRef struct {
	Service svcRef `json:"service"`
	Agent   string `json:"agent"`
}
type callAcc struct {
	Caller        svcRef `json:"caller"`
	Callee        callee `json:"callee"`
	Self          bool   `json:"self,omitempty"`
	Calls         int64  `json:"calls"`
	Errors        int64  `json:"errors"`
	DurationSumNs int64  `json:"duration_sum_ns"`
	DurationMaxNs int64  `json:"duration_max_ns"`
}
type invAcc struct {
	Service     svcRef `json:"service"`
	Agent       string `json:"agent"`
	Invocations int64  `json:"invocations"`
}
type toolAcc struct {
	Service svcRef `json:"service"`
	Agent   string `json:"agent"`
	Tool    string `json:"tool"`
	Calls   int64  `json:"calls"`
}
type chatAcc struct {
	Service  svcRef `json:"service"`
	Agent    string `json:"agent"`
	Provider string `json:"provider"`
	Model    string `json:"model"`
	Calls    int64  `json:"calls"`
}
type edgeAcc struct {
	Caller agentRef `json:"caller"`
	Callee agentRef `json:"callee"`
	How    string   `json:"how"`
	Calls  int64    `json:"calls"`
}
type mcpAcc struct {
	Service   svcRef `json:"service"`
	Agent     string `json:"agent"`
	Tool      string `json:"tool"`
	McpServer svcRef `json:"mcp_server"`
	Calls     int64  `json:"calls"`
}
type resOut struct {
	Attributes     map[string]string `json:"attributes"`
	Spans          int64             `json:"spans"`
	FirstStartUnix int64             `json:"first_span_start_unix_nano"`
	LastStartUnix  int64             `json:"last_span_start_unix_nano"`
}
type shapeCount struct {
	Traces int64 `json:"traces"`
	Spans  int64 `json:"spans"`
}

type truth struct {
	w                          *world
	calls                      map[string]*callAcc
	inv                        map[string]*invAcc
	tools                      map[string]*toolAcc
	chats                      map[string]*chatAcc
	edges                      map[string]*edgeAcc
	mcps                       map[string]*mcpAcc
	shapes                     map[string]*shapeCount
	traces                     int64
	spans                      int64 // distinct spans
	sends                      int64
	missing                    int64
	duplicates                 int64
	errTraces                  int64
	minStart                   int64
	maxEnd                     int64
	nestChat, nestDB, sidecars int64
}

func get[T any](m map[string]*T, init T) *T {
	k, _ := json.Marshal(init)
	if v, ok := m[string(k)]; ok {
		return v
	}
	v := &init
	m[string(k)] = v
	return v
}

func sorted[T any](m map[string]*T) []*T {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]*T, 0, len(keys))
	for _, k := range keys {
		out = append(out, m[k])
	}
	return out
}

func ref(i int) svcRef { return svcRef{topoSvcs[i].ns, topoSvcs[i].name} }

func (t *truth) call(caller int, ce callee, s *span) {
	a := get(t.calls, callAcc{Caller: ref(caller), Callee: ce, Self: ce.Service != nil && *ce.Service == ref(caller)})
	d := s.end - s.start
	a.Calls++
	a.DurationSumNs += d
	a.DurationMaxNs = max(a.DurationMaxNs, d)
	if s.isErr {
		a.Errors++
	}
}

// fact records what one span says about the topology when it is first sent.
type fact func(t *truth, s *span)

func (t *truth) doc(seed uint64, flags map[string]any) map[string]any {
	res := []resOut{}
	infos := make([]*session, 0, len(t.w.info))
	for s := range t.w.info {
		infos = append(infos, s)
	}
	sort.Slice(infos, func(i, j int) bool {
		a, b := infos[i], infos[j]
		if t.w.svc[a] != t.w.svc[b] {
			return t.w.svc[a] < t.w.svc[b]
		}
		return t.w.pod[a] < t.w.pod[b]
	})
	for _, s := range infos {
		if i := t.w.info[s]; i.spans > 0 {
			res = append(res, resOut{i.attrs, i.spans, i.first, i.last})
		}
	}
	return map[string]any{
		"seed": seed, "flags": flags,
		"time_range": map[string]int64{"first_span_start_unix_nano": t.minStart, "last_span_end_unix_nano": t.maxEnd},
		"resources":  res,
		"calls":      sorted(t.calls),
		"agents": map[string]any{
			"invocations": sorted(t.inv), "tool_calls": sorted(t.tools), "chat_calls": sorted(t.chats),
			"agent_calls": sorted(t.edges), "mcp_calls": sorted(t.mcps),
		},
		"oddities": map[string]any{
			"traces": t.traces, "spans": t.spans, "span_sends": t.sends,
			"missing_parent_spans": t.missing, "duplicate_sends": t.duplicates, "error_traces": t.errTraces,
			"by_shape": t.shapes, "nested_http_under_chat": t.nestChat, "nested_http_under_database": t.nestDB,
			"sidecar_pairs": t.sidecars,
		},
	}
}

// ---- trace building ----

type tsp struct {
	span                            span
	loc                             loc
	par                             *tsp
	kids                            []*tsp
	awaits                          []*tsp // children that end no later than this span: sent first
	sess                            *session
	facts                           []fact
	missing, dup, copy, sent, inReq bool
	seq                             int
}

type loc struct{ svc, pod int }

type tb struct {
	r      *rand.Rand
	n      *rand.Rand // decides and shapes the nests, so the other draws of a trace do not move
	sp     []*tsp
	tid    [16]byte
	pairs  [][2]*tsp // client, server
	leaves []*tsp    // leaf spans that may lose their parent
	conv   string
}

func (b *tb) rid() (id [8]byte) {
	v := b.r.Uint64() | 1
	for i := range id {
		id[i] = byte(v >> (8 * i))
	}
	return
}

// nest runs f with the nest stream in place of the main one.
func (b *tb) nest(f func()) {
	b.r, b.n = b.n, b.r
	f()
	b.r, b.n = b.n, b.r
}

func (b *tb) ms(lo, hi int) int64 { return int64(lo+b.r.IntN(hi-lo+1)) * 1e6 }
func (b *tb) at(svc int) loc      { return loc{svc, b.r.IntN(topoSvcs[svc].pods)} }
func (b *tb) other(l loc) loc {
	return loc{l.svc, (l.pod + 1 + b.r.IntN(topoSvcs[l.svc].pods-1)) % topoSvcs[l.svc].pods}
}

func (b *tb) add(parent *tsp, l loc, kind int, name string, start, end int64, attrs ...attr) *tsp {
	t := &tsp{loc: l, par: parent, span: span{traceID: b.tid, id: b.rid(), name: name, kind: kind,
		start: start, end: end, attrs: attrs, agent: -1}}
	if parent != nil {
		t.span.parent, t.span.hasParent = parent.span.id, true
		parent.kids = append(parent.kids, t)
	}
	b.sp = append(b.sp, t)
	return t
}

func (t *tsp) on(f fact) { t.facts = append(t.facts, f) }

func host(svc int) string { return topoSvcs[svc].name + "." + topoSvcs[svc].ns + ".svc.cluster.local" }

func svcCallee(svc int) callee { r := ref(svc); return callee{Service: &r} }

// lat is how far a server span sits inside its client span on each side.
func (b *tb) lat(start, end int64) int64 { return min(b.ms(1, 3), (end-start)/4) }

func (b *tb) rpc(parent *tsp, from, to loc, method, route string, start, end int64) (*tsp, *tsp) {
	l := b.lat(start, end)
	c := b.add(parent, from, kindClient, method+" "+route, start, end, str("http.request.method", method),
		str("server.address", host(to.svc)), num("server.port", 8080), num("http.response.status_code", 200))
	s := b.add(c, to, kindServer, method+" "+route, start+l, end-l, str("http.request.method", method),
		str("http.route", route), num("http.response.status_code", 200))
	c.on(func(t *truth, sp *span) { t.call(from.svc, svcCallee(to.svc), sp) })
	b.pairs = append(b.pairs, [2]*tsp{c, s})
	return c, s
}

func (b *tb) root(l loc, method, route string, end int64) *tsp {
	return b.add(nil, l, kindServer, method+" "+route, 0, end, str("http.request.method", method),
		str("http.route", route), num("http.response.status_code", 200))
}

func (b *tb) db(parent *tsp, from loc, sys, ns, addr string, port int64, op string, start, end int64) {
	a := []attr{str("db.system.name", sys)}
	if ns != "" {
		a = append(a, str("db.namespace", ns))
	}
	a = append(a, str("db.operation.name", op), str("server.address", addr), num("server.port", port))
	t := b.add(parent, from, kindClient, op+" "+sys, start, end, a...)
	t.on(func(tr *truth, sp *span) {
		tr.call(from.svc, callee{Database: &dbRef{sys, addr, port, ns}}, sp)
	})
	b.leaves = append(b.leaves, t)
	if sys == "redis" { // a cache client that speaks HTTP: its HTTP span is part of the same call
		b.nest(func() {
			if b.r.IntN(3) == 0 {
				l := b.lat(start, end)
				h := b.add(t, from, kindClient, "POST", start+l, end-l, str("http.request.method", "POST"),
					str("server.address", addr), num("server.port", port))
				h.on(func(tr *truth, _ *span) { tr.nestDB++ })
			}
		})
	}
}

// sidecar puts an outbound and an inbound proxy span between an rpc client and
// its server: client, client of the same service, server, server of the same service.
func (b *tb) sidecar(c, s *tsp) {
	dl := (s.span.start - c.span.start) / 3
	m := c.span.attrs[0].parts[0]
	out := b.add(c, c.loc, kindClient, "outbound proxy "+c.span.name, c.span.start+dl, c.span.end-dl,
		str("http.request.method", string(m)), str("server.address", host(s.loc.svc)), num("server.port", 8080),
		num("http.response.status_code", 200))
	in := b.add(out, s.loc, kindServer, "inbound proxy "+c.span.name, c.span.start+2*dl, c.span.end-2*dl,
		str("http.request.method", string(m)), num("http.response.status_code", 200))
	c.kids = slices.DeleteFunc(c.kids, func(k *tsp) bool { return k == s })
	s.par, s.span.parent = in, in.span.id
	in.kids = append(in.kids, s)
	out.on(func(tr *truth, _ *span) { tr.sidecars++ })
}

// within returns the sub-interval of [lo,hi] between fractions f and g.
func within(lo, hi int64, f, g float64) (int64, int64) {
	d := float64(hi - lo)
	return lo + int64(d*f), lo + int64(d*g)
}

func (b *tb) web() {
	d := b.ms(40, 400)
	gw := b.at(sGateway)
	root := b.root(gw, "GET", "/api/orders", d)
	s0, e0 := within(0, d, 0.05, 0.95)
	c, so := b.rpc(root, gw, b.at(sOrders), "GET", "/orders", s0, e0)
	b.nest(func() {
		if b.r.IntN(3) == 0 {
			b.sidecar(c, so)
		}
	})
	a, z := within(so.span.start, so.span.end, 0.05, 0.25)
	b.db(so, so.loc, "postgresql", "orders", "orders-db.shop.svc.cluster.local", 5432, "SELECT", a, z)
	a, z = within(so.span.start, so.span.end, 0.27, 0.35)
	b.db(so, so.loc, "redis", "", "redis.shop.svc.cluster.local", 6379, "GET", a, z)
	a, z = within(so.span.start, so.span.end, 0.4, 0.9)
	b.rpc(so, so.loc, b.at(sInventory), "GET", "/stock", a, z)
}

func (b *tb) messaging() {
	d := b.ms(40, 300)
	l := b.at(sOrders)
	root := b.root(l, "POST", "/orders", d)
	ps, pe := within(0, d, 0.5, 0.7)
	p := b.add(root, l, kindProducer, "orders.created publish", ps, pe, str("messaging.system.name", "kafka"),
		str("messaging.destination.name", "orders.created"), str("messaging.operation.type", "send"))
	p.on(func(t *truth, s *span) {
		t.call(sOrders, callee{Messaging: &msgRef{"kafka", "orders.created", "publish"}}, s)
	})
	w := b.at(sWorker)
	cs := pe + b.ms(50, 2000)
	ce := cs + b.ms(30, 200)
	c := b.add(p, w, kindConsumer, "orders.created process", cs, ce, str("messaging.system.name", "kafka"),
		str("messaging.destination.name", "orders.created"), str("messaging.operation.type", "process"))
	c.on(func(t *truth, s *span) {
		t.call(sWorker, callee{Messaging: &msgRef{"kafka", "orders.created", "consume"}}, s)
	})
	a, z := within(cs, ce, 0.2, 0.8)
	b.db(c, w, "postgresql", "fulfilment", "pg-fulfilment.internal", 5432, "INSERT", a, z)
}

func (b *tb) external() {
	d := b.ms(60, 500)
	l := b.at(sBilling)
	root := b.root(l, "POST", "/charge", d)
	s, e := within(0, d, 0.1, 0.9)
	peer := []attr{}
	switch b.r.IntN(4) {
	case 0:
		peer = append(peer, str("server.address", "api.payments.example"), num("server.port", 443))
	case 1:
		peer = append(peer, str("server.address", "api.payments.example"), num("server.port", 443), str("server.service.name", "payments-api"))
	case 2:
		peer = append(peer, str("net.peer.name", "api.payments.example"), num("net.peer.port", 443))
	default:
		peer = append(peer, str("peer.service", "payments-api"))
	}
	ext := map[string]string{}
	for _, a := range peer {
		if a.kind == kInt {
			ext[a.key] = fmt.Sprint(a.n)
		} else {
			ext[a.key] = string(a.parts[0])
		}
	}
	t := b.add(root, l, kindClient, "POST /v1/charges", s, e,
		append([]attr{str("http.request.method", "POST"), num("http.response.status_code", 200)}, peer...)...)
	t.on(func(tr *truth, sp *span) { tr.call(sBilling, callee{External: ext}, sp) })
	b.leaves = append(b.leaves, t)
}

func (b *tb) self() {
	d := b.ms(60, 400)
	gw := b.at(sGateway)
	root := b.root(gw, "GET", "/api/stock", d)
	s, e := within(0, d, 0.05, 0.95)
	_, s1 := b.rpc(root, gw, b.at(sInventory), "GET", "/stock", s, e)
	s, e = within(s1.span.start, s1.span.end, 0.2, 0.8)
	b.rpc(s1, s1.loc, b.other(s1.loc), "GET", "/stock/reserve", s, e)
}

// ---- agent shape ----

type agentCtx struct {
	l     loc
	name  string
	model *model
}

func (b *tb) chat(parent *tsp, a agentCtx, start, dur int64) int64 {
	m := a.model
	in := int64(500 + b.r.IntN(8000))
	out := int64(50 + b.r.IntN(1500))
	t := b.add(parent, a.l, kindClient, "chat "+m.name, start, start+dur,
		str(names.Operation, "chat"), str(names.Provider, m.provider), str(names.ReqModel, m.name), str(names.RespModel, m.name),
		num(names.InTokens, in), num(names.OutTokens, out), str("server.address", providerHost[m.provider]), num("server.port", 443),
		str(names.Conversation, b.conv), str(names.AgentName, a.name),
		attr{key: names.FinishReasons, kind: kStrArr, strs: []string{"stop"}})
	b.nest(func() { // the HTTP request under the chat span is part of the same call
		if b.r.IntN(2) == 0 {
			l := b.lat(start, start+dur)
			h := b.add(t, a.l, kindClient, "POST", start+l, start+dur-l, str("http.request.method", "POST"),
				str("server.address", providerHost[m.provider]), num("server.port", 443), num("http.response.status_code", 200))
			h.on(func(tr *truth, _ *span) { tr.nestChat++ })
		}
	})
	svc, agent, prov, mod := a.l.svc, a.name, m.provider, m.name
	t.on(func(tr *truth, sp *span) {
		tr.call(svc, callee{Model: &modelRef{prov, mod}}, sp)
		get(tr.chats, chatAcc{Service: ref(svc), Agent: agent, Provider: prov, Model: mod}).Calls++
	})
	return start + dur
}

func (b *tb) tool(parent *tsp, a agentCtx, name string, start, dur int64, extra ...attr) *tsp {
	t := b.add(parent, a.l, kindInternal, "execute_tool "+name, start, start+dur,
		append([]attr{str(names.Operation, "execute_tool"), str(names.ToolName, name),
			str(names.ToolCallID, "call_"+hexID(b.r, 6)), str(names.ToolType, "function")}, extra...)...)
	svc, agent := a.l.svc, a.name
	t.on(func(tr *truth, _ *span) { get(tr.tools, toolAcc{Service: ref(svc), Agent: agent, Tool: name}).Calls++ })
	return t
}

func (b *tb) invoke(parent *tsp, a agentCtx, start int64, how string, from *agentCtx) *tsp {
	t := b.add(parent, a.l, kindInternal, "invoke_agent "+a.name, start, start,
		str(names.Operation, "invoke_agent"), str(names.AgentName, a.name), str(names.Conversation, b.conv),
		str(names.Provider, a.model.provider), str(names.ReqModel, a.model.name))
	svc, name := a.l.svc, a.name
	var caller agentCtx
	if from != nil {
		caller = *from
	}
	t.on(func(tr *truth, _ *span) {
		get(tr.inv, invAcc{Service: ref(svc), Agent: name}).Invocations++
		if from != nil {
			get(tr.edges, edgeAcc{agentRef{ref(caller.l.svc), caller.name}, agentRef{ref(svc), name}, how, 0}).Calls++
		}
	})
	return t
}

// step runs one action of an agent starting at cur and returns the time after it.
func (b *tb) step(parent *tsp, a agentCtx, kind int, cur int64) int64 {
	gap := b.ms(1, 10)
	switch kind {
	case 0: // chat
		return b.chat(parent, a, cur, b.ms(2000, 12000)) + gap
	case 1: // plain tool
		d := b.ms(300, 8000)
		b.tool(parent, a, agentTools[b.r.IntN(len(agentTools))], cur, d)
		return cur + d + gap
	case 2: // tool through MCP
		d := b.ms(500, 8000)
		name := mcpTools[b.r.IntN(len(mcpTools))]
		t := b.tool(parent, a, name, cur, d)
		l := b.lat(cur, cur+d)
		mcp := []attr{str("mcp.method.name", "tools/call"), str(names.Operation, "execute_tool"), str(names.ToolName, name)}
		c := b.add(t, a.l, kindClient, "tools/call "+name, cur+l, cur+d-l,
			append([]attr{str("server.address", host(sMCP)), num("server.port", 8080)}, mcp...)...)
		ml := b.lat(c.span.start, c.span.end)
		to := b.at(sMCP)
		s := b.add(c, to, kindServer, "tools/call "+name, c.span.start+ml, c.span.end-ml, mcp...)
		c.on(func(tr *truth, sp *span) {
			tr.call(a.l.svc, svcCallee(sMCP), sp)
			get(tr.mcps, mcpAcc{Service: ref(a.l.svc), Agent: a.name, Tool: name, McpServer: ref(sMCP)}).Calls++
		})
		b.pairs = append(b.pairs, [2]*tsp{c, s})
		x, y := within(s.span.start, s.span.end, 0.2, 0.8)
		b.db(s, to, "mysql", "tools", "tools-db.ai.svc.cluster.local", 3306, "SELECT", x, y)
		return cur + d + gap
	case 3: // handoff
		d := b.ms(50, 300)
		b.tool(parent, a, "transfer_to_researcher", cur, d, str("gen_ai.transfer.target.name", "researcher"))
		r := agentCtx{a.l, "researcher", pickModel(b.r)}
		return b.sub(parent, r, &a, "handoff", cur+d+gap, []int{0, 1, 0}) + gap
	case 4: // nested sub-agent
		r := agentCtx{a.l, "critic", pickModel(b.r)}
		return b.sub(parent, r, &a, "nested", cur, []int{0}) + gap
	}
	// remote sub-agent in another service
	d := b.ms(3000, 20000)
	l := b.lat(cur, cur+d)
	c := b.add(parent, a.l, kindClient, "invoke_agent summarizer", cur+l, cur+d-l,
		str(names.Operation, "invoke_agent"), str(names.AgentName, "summarizer"), str(names.Conversation, b.conv),
		str("server.address", host(sSummarizer)), num("server.port", 8080))
	sl := b.lat(c.span.start, c.span.end)
	to := b.at(sSummarizer)
	s := b.add(c, to, kindServer, "POST /invoke", c.span.start+sl, c.span.end-sl,
		str("http.request.method", "POST"), str("http.route", "/invoke"), num("http.response.status_code", 200))
	sa := agentCtx{to, "summarizer", pickModel(b.r)}
	il := b.lat(s.span.start, s.span.end)
	in := b.invoke(s, sa, s.span.start+il, "", nil)
	in.span.end = s.span.end - il
	ca := agentCtx{to, "summarizer", sa.model}
	w := in.span.end - in.span.start
	b.chat(in, ca, in.span.start+w/10, w*7/10)
	c.on(func(tr *truth, sp *span) {
		tr.call(a.l.svc, svcCallee(sSummarizer), sp)
		get(tr.edges, edgeAcc{agentRef{ref(a.l.svc), a.name}, agentRef{ref(sSummarizer), "summarizer"}, "remote", 0}).Calls++
	})
	b.pairs = append(b.pairs, [2]*tsp{c, s})
	return cur + d + gap
}

// sub runs an agent inside the same service with the given steps.
func (b *tb) sub(parent *tsp, a agentCtx, from *agentCtx, how string, cur int64, steps []int) int64 {
	t := b.invoke(parent, a, cur, how, from)
	cur += b.ms(1, 3)
	for _, k := range steps {
		cur = b.step(t, a, k, cur)
	}
	t.span.end = cur + b.ms(2, 5)
	return t.span.end
}

func (b *tb) agent() {
	b.conv = hexID(b.r, 16)
	target := b.ms(20_000, 300_000)
	l := b.at(sAgent)
	a := agentCtx{l, "planner", pickModel(b.r)}
	root := b.invoke(nil, a, 0, "", nil)
	root.span.attrs = append(root.span.attrs, str(names.SessionID, b.conv), str(names.UserID, "u_"+hexID(b.r, 6)))
	cur := b.ms(20, 60)
	order := []int{0, 1, 2, 3, 5}
	b.r.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
	for _, k := range order {
		cur = b.step(root, a, k, cur)
	}
	extra := []int{0, 0, 0, 1, 1, 1, 2, 3, 4, 5}
	for cur < target-35e9 {
		cur = b.step(root, a, extra[b.r.IntN(len(extra))], cur)
	}
	dur := b.ms(2000, 12000)
	dur = max(dur, 20e9-cur)
	cur = b.chat(root, a, cur, dur)
	root.span.end = cur + b.ms(2, 5)
}

// buildTrace generates trace idx with times relative to its start, then
// shifts them to base and fixes the oddities.
func buildTrace(w *world, tr *truth, seed uint64, idx, n int, base int64, seq *int) []*tsp {
	r := rand.New(rand.NewPCG(seed, 0xda942042e4dd58b5))
	b := &tb{r: r, n: rand.New(rand.NewPCG(seed, 0x6e657374))}
	for i := range b.tid {
		b.tid[i] = byte(r.Uint32())
	}
	x, shape := r.Float64(), len(shapeWeights)-1
	for i, wt := range shapeWeights {
		if x < wt {
			shape = i
			break
		}
		x -= wt
	}
	wantErr, wantMissing, wantDup := r.Float64() < errorFraction, r.Float64() < missingFraction, r.Float64() < dupFraction
	switch shape {
	case 0:
		b.web()
	case 1:
		b.messaging()
	case 2:
		b.external()
	case 3:
		b.self()
	default:
		b.agent()
	}
	tr.traces++
	name := shapeNames[shape]
	if tr.shapes[name] == nil {
		tr.shapes[name] = &shapeCount{}
	}
	tr.shapes[name].Traces++
	tr.shapes[name].Spans += int64(len(b.sp))
	tr.spans += int64(len(b.sp))
	if wantErr && len(b.pairs) > 0 {
		p := b.pairs[r.IntN(len(b.pairs))]
		for _, t := range p {
			t.span.isErr = true
			t.span.attrs = append(t.span.attrs, str(names.ErrorType, "server_error"))
			for i := range t.span.attrs {
				if t.span.attrs[i].key == "http.response.status_code" {
					t.span.attrs[i].n = 500
				}
			}
		}
		tr.errTraces++
	}
	if wantMissing && len(b.leaves) > 0 {
		t := b.leaves[r.IntN(len(b.leaves))]
		t.missing = true
		t.span.parent = b.rid()
		tr.missing++
	}
	if wantDup {
		b.sp[r.IntN(len(b.sp))].dup = true
	}
	for _, t := range b.sp {
		t.span.start += base
		t.span.end += base
		t.sess = w.resource(t.loc.svc, t.loc.pod, idx, n)
		t.seq = *seq
		*seq++
	}
	for _, t := range b.sp {
		if t.par != nil && !t.missing && t.span.end <= t.par.span.end {
			t.par.awaits = append(t.par.awaits, t)
		}
	}
	return b.sp
}

// ---- event loop ----

type spanHeap []*tsp

func (h spanHeap) Len() int { return len(h) }
func (h spanHeap) Less(i, j int) bool {
	if h[i].span.end != h[j].span.end {
		return h[i].span.end < h[j].span.end
	}
	return h[i].seq < h[j].seq
}
func (h spanHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *spanHeap) Push(x any)   { *h = append(*h, x.(*tsp)) }
func (h *spanHeap) Pop() any {
	o := *h
	x := o[len(o)-1]
	*h = o[:len(o)-1]
	return x
}

type svcState struct {
	buf   []*tsp
	next  int64 // next tick time, 0 when the buffer is empty
	phase int64
	delay int64
}

var topoScope = encodeScope("tracegen.topology", "0.1.0")

func runTopology(c *config) (*summary, error) {
	tc := c.topo
	n := c.traces
	if n == 0 {
		n = int(math.Round(tc.rate * tc.duration.Seconds()))
	}
	if n < 1 {
		return nil, fmt.Errorf("topology run has no traces")
	}
	begin := tc.now()
	origin := c.start.UnixNano()
	if tc.paced {
		origin = begin.UnixNano()
	}
	gap := int64(1e9 / tc.rate)
	w := newWorld(c.seed)
	tr := &truth{w: w, calls: map[string]*callAcc{}, inv: map[string]*invAcc{}, tools: map[string]*toolAcc{},
		chats: map[string]*chatAcc{}, edges: map[string]*edgeAcc{}, mcps: map[string]*mcpAcc{},
		shapes: map[string]*shapeCount{}, minStart: math.MaxInt64}
	master := rand.New(rand.NewPCG(c.seed, 0x9e3779b97f4a7c15))
	b := &batcher{c: c, sinks: c.sinks, scope: topoScope, maxN: c.batchSpans}
	st := make([]svcState, len(topoSvcs))
	for i, sv := range topoSvcs {
		st[i].delay = int64(sv.delay)
		st[i].phase = int64(i) * 137e6 % st[i].delay
	}
	grid := func(i int, x int64) int64 {
		s := &st[i]
		first := origin + s.phase
		if x <= first {
			return first
		}
		return first + (x-first+s.delay-1)/s.delay*s.delay
	}
	h := &spanHeap{}
	seq, k := 0, 0
	for {
		t := int64(math.MaxInt64)
		if k < n {
			t = origin + int64(k)*gap
		}
		if h.Len() > 0 {
			t = min(t, (*h)[0].span.end)
		}
		for i := range st {
			if st[i].next > 0 {
				t = min(t, st[i].next)
			}
		}
		if t == math.MaxInt64 {
			break
		}
		if tc.paced {
			if d := begin.Add(time.Duration(t - origin)).Sub(tc.now()); d > 0 {
				tc.sleep(d)
			}
		}
		for k < n && origin+int64(k)*gap <= t {
			for _, s := range buildTrace(w, tr, master.Uint64(), k, n, origin+int64(k)*gap, &seq) {
				heap.Push(h, s)
			}
			k++
		}
		for h.Len() > 0 && (*h)[0].span.end <= t {
			s := heap.Pop(h).(*tsp)
			i := s.loc.svc
			st[i].buf = append(st[i].buf, s)
			if st[i].next == 0 {
				st[i].next = grid(i, t)
			}
		}
		for i := range st {
			if st[i].next != t {
				continue
			}
			if err := flushService(b, tr, &st[i]); err != nil {
				return nil, err
			}
			st[i].next = 0
			if len(st[i].buf) > 0 {
				st[i].next = grid(i, t+1)
			}
		}
	}
	end := tc.now()
	flags := map[string]any{"traces": n, "trace_rate": tc.rate, "paced": tc.paced,
		"start_unix_nano": origin, "duration_ns": int64(tc.duration)}
	out, err := json.MarshalIndent(tr.doc(c.seed, flags), "", "  ")
	if err != nil {
		return nil, err
	}
	if tc.truth != "" {
		if err := os.WriteFile(tc.truth, append(out, '\n'), 0o644); err != nil {
			return nil, err
		}
	}
	return &summary{seed: c.seed, traces: uint64(tr.traces), spans: uint64(tr.sends), bytes: b.total, begin: begin,
		topoDoc: map[string]any{"mode": "topology", "seed": c.seed, "traces": tr.traces, "spans": tr.spans,
			"span_sends": tr.sends, "requests": b.reqs, "encoded_bytes": b.total,
			"bytes_per_span":  math.Round(float64(b.total)/float64(max(tr.sends, 1))*10) / 10,
			"elapsed_seconds": math.Round(end.Sub(begin).Seconds()*1000) / 1000, "truth_file": tc.truth}}, nil
}

// flushService sends the longest prefix of the buffer, in end-time order,
// whose awaited children are already sent or in the same request.
func flushService(b *batcher, tr *truth, s *svcState) error {
	cut := 0
	for ; cut < len(s.buf); cut++ {
		x := s.buf[cut]
		ok := true
		for _, a := range x.awaits {
			if !a.sent && !a.inReq {
				ok = false
				break
			}
		}
		if !ok {
			break
		}
		x.inReq = true
	}
	if cut == 0 {
		return nil
	}
	pref := slices.Clone(s.buf[:cut])
	s.buf = slices.Clone(s.buf[cut:])
	for _, x := range pref {
		e, _ := x.span.encode()
		if err := b.add(x.sess, e); err != nil {
			return err
		}
	}
	if err := b.flush(); err != nil {
		return err
	}
	for _, x := range pref {
		x.inReq = false
		info := tr.w.info[x.sess]
		info.spans++
		if info.first == 0 || x.span.start < info.first {
			info.first = x.span.start
		}
		info.last = max(info.last, x.span.start)
		tr.sends++
		if x.copy {
			tr.duplicates++
			continue
		}
		x.sent = true
		tr.minStart = min(tr.minStart, x.span.start)
		tr.maxEnd = max(tr.maxEnd, x.span.end)
		for _, f := range x.facts {
			f(tr, &x.span)
		}
		if x.dup {
			cp := *x
			cp.copy, cp.dup, cp.awaits, cp.facts = true, false, nil, nil
			s.buf = append(s.buf, &cp)
		}
	}
	return nil
}

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// memSink keeps every request and the time it was sent.
type memSink struct {
	frames [][]byte
	at     []time.Time
	now    func() time.Time
}

func (m *memSink) write(frame []byte, _ int) error {
	m.frames = append(m.frames, append([]byte(nil), frame...))
	m.at = append(m.at, m.now())
	return nil
}
func (m *memSink) close() error { return nil }

type fakeClock struct {
	t     time.Time
	slept time.Duration
}

func (f *fakeClock) now() time.Time { return f.t }
func (f *fakeClock) sleep(d time.Duration) {
	f.t = f.t.Add(d)
	f.slept += d
}

type topoOut struct {
	sink  *memSink
	truth []byte
	clock *fakeClock
}

func topoRunWith(t *testing.T, seed uint64, traces int, paced bool, origin time.Time) topoOut {
	clk := &fakeClock{t: origin}
	truth := filepath.Join(t.TempDir(), "truth.json")
	sk := &memSink{now: clk.now}
	c := &config{seed: seed, traces: traces, window: time.Hour, start: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		batchSpans: 512, batchBytes: 3 << 20, sinks: []sink{sk},
		topo: &topoConfig{rate: 20, paced: paced, truth: truth, now: clk.now, sleep: clk.sleep}}
	if _, err := runTopology(c); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(truth)
	if err != nil {
		t.Fatal(err)
	}
	return topoOut{sk, b, clk}
}

func (o topoOut) bytes() []byte { return bytes.Join(o.sink.frames, nil) }

// dsp is one decoded span with its request and resource.
type dsp struct {
	req            int
	ns, svc        string
	res            map[string]string
	trace, id, par string
	name           string
	kind           ptrace.SpanKind
	start, end     int64
	err            bool
	attrs          map[string]string
	copy           bool
}

func (d *dsp) op() string { return d.attrs["gen_ai.operation.name"] }

func decodeAll(t *testing.T, frames [][]byte) []*dsp {
	var out []*dsp
	seen := map[string]bool{}
	for ri, f := range frames {
		td, err := (&ptrace.ProtoUnmarshaler{}).UnmarshalTraces(f[4:])
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < td.ResourceSpans().Len(); i++ {
			rs := td.ResourceSpans().At(i)
			res := map[string]string{}
			rs.Resource().Attributes().Range(func(k string, v pcommon.Value) bool { res[k] = v.AsString(); return true })
			for j := 0; j < rs.ScopeSpans().Len(); j++ {
				sp := rs.ScopeSpans().At(j).Spans()
				for k := 0; k < sp.Len(); k++ {
					s := sp.At(k)
					d := &dsp{req: ri, ns: res["service.namespace"], svc: res["service.name"], res: res,
						trace: s.TraceID().String(), id: s.SpanID().String(), par: "", name: s.Name(), kind: s.Kind(),
						start: int64(s.StartTimestamp()), end: int64(s.EndTimestamp()),
						err: s.Status().Code() == ptrace.StatusCodeError, attrs: map[string]string{}}
					if !s.ParentSpanID().IsEmpty() {
						d.par = s.ParentSpanID().String()
					}
					s.Attributes().Range(func(k string, v pcommon.Value) bool { d.attrs[k] = v.AsString(); return true })
					key := d.trace + d.id
					d.copy = seen[key]
					seen[key] = true
					out = append(out, d)
				}
			}
		}
	}
	return out
}

type tindex struct {
	spans  map[string]*dsp // first send of each span, by trace+id
	kids   map[string][]*dsp
	traces map[string][]*dsp
}

func index(all []*dsp) *tindex {
	x := &tindex{spans: map[string]*dsp{}, kids: map[string][]*dsp{}, traces: map[string][]*dsp{}}
	for _, d := range all {
		if d.copy {
			continue
		}
		x.spans[d.trace+d.id] = d
		x.traces[d.trace] = append(x.traces[d.trace], d)
	}
	for _, d := range x.spans {
		if d.par != "" {
			x.kids[d.trace+d.par] = append(x.kids[d.trace+d.par], d)
		}
	}
	return x
}

func (x *tindex) parent(d *dsp) *dsp { return x.spans[d.trace+d.par] }

func TestTopologyDeterministic(t *testing.T) {
	o0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	a := topoRunWith(t, 3, 300, false, o0)
	b := topoRunWith(t, 3, 300, false, o0)
	c := topoRunWith(t, 4, 300, false, o0)
	if !bytes.Equal(a.bytes(), b.bytes()) || !bytes.Equal(a.truth, b.truth) {
		t.Error("same seed and count produced different output")
	}
	if bytes.Equal(a.bytes(), c.bytes()) {
		t.Error("different seed produced identical output")
	}
	// Paced mode sends the same requests; only the times differ.
	p := topoRunWith(t, 3, 300, true, time.Date(2031, 5, 5, 5, 5, 5, 0, time.UTC))
	if len(p.sink.frames) != len(a.sink.frames) {
		t.Fatalf("paced sent %d requests, fast %d", len(p.sink.frames), len(a.sink.frames))
	}
	ids := func(o topoOut) string {
		var sb strings.Builder
		for _, d := range decodeAll(t, o.sink.frames) {
			fmt.Fprintf(&sb, "%d %s %s %s %v\n", d.req, d.trace, d.id, d.name, d.attrs)
		}
		return sb.String()
	}
	if ids(a) != ids(p) {
		t.Error("paced and fast runs sent different spans")
	}
	if !bytes.Equal(stripTimes(t, a.truth), stripTimes(t, p.truth)) {
		t.Error("truth differs between paced and fast beyond times")
	}
	if p.clock.slept < 10*time.Second {
		t.Errorf("paced run slept only %v", p.clock.slept)
	}
	if bytes.Equal(a.truth, p.truth) {
		t.Error("paced truth has the fast run's times")
	}
}

func stripTimes(t *testing.T, b []byte) []byte {
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	delete(m["flags"].(map[string]any), "start_unix_nano")
	delete(m, "time_range")
	delete(m["flags"].(map[string]any), "paced")
	for _, r := range m["resources"].([]any) {
		delete(r.(map[string]any), "first_span_start_unix_nano")
		delete(r.(map[string]any), "last_span_start_unix_nano")
	}
	out, _ := json.Marshal(m)
	return out
}

// nested reports whether d is a client under a client of the same service, or a
// server under a server of the same service: one call or one answer, not a new one.
func nested(d, p *dsp) bool {
	return d.kind == p.kind && d.ns == p.ns && d.svc == p.svc &&
		(d.kind == ptrace.SpanKindClient || d.kind == ptrace.SpanKindServer)
}

func TestTopologyStructure(t *testing.T) {
	o := topoRunWith(t, 1, 1500, false, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	all := decodeAll(t, o.sink.frames)
	x := index(all)
	roots := map[string]int{}
	var danglers, remoteSrv, mcpSrv, handoffs, selfCalls, oldNames, peerOnly, consumers, agentRuns int
	for _, d := range x.spans {
		if d.par == "" {
			roots[d.trace]++
		}
		p := x.parent(d)
		if d.par != "" && p == nil {
			danglers++
			if d.kind != ptrace.SpanKindClient {
				t.Fatalf("span %q lost its parent but is not a client", d.name)
			}
			for _, k := range x.kids[d.trace+d.id] {
				if !nested(k, d) {
					t.Fatalf("span %q lost its parent but has a child that is not a nest", d.name)
				}
			}
			continue
		}
		switch d.kind {
		case ptrace.SpanKindServer:
			if p != nil && p.kind != ptrace.SpanKindClient && !nested(d, p) {
				t.Fatalf("server %q has parent kind %v", d.name, p.kind)
			}
			if p != nil && !(d.start > p.start && d.end < p.end) {
				t.Fatalf("server %q is not strictly inside its client", d.name)
			}
			if d.attrs["mcp.method.name"] == "tools/call" && d.svc == "mcp-tools" {
				mcpSrv++
			}
			if p != nil && p.attrs["gen_ai.operation.name"] == "invoke_agent" && d.svc == "summarizer" {
				remoteSrv++
			}
			if p != nil && p.svc == d.svc && p.res["k8s.pod.name"] != d.res["k8s.pod.name"] {
				selfCalls++
			}
		case ptrace.SpanKindConsumer:
			consumers++
			if p == nil || p.kind != ptrace.SpanKindProducer || d.start < p.end {
				t.Fatalf("consumer %q is not after its producer", d.name)
			}
		default:
			if p != nil && (d.start < p.start || d.end > p.end) {
				t.Fatalf("%q (%v) lies outside its parent %q", d.name, d.kind, p.name)
			}
		}
		if d.kind == ptrace.SpanKindClient && p != nil && p.kind == ptrace.SpanKindClient && !nested(d, p) {
			t.Fatalf("client %q under client", d.name)
		}
		if d.attrs["gen_ai.transfer.target.name"] != "" {
			handoffs++
		}
		if d.kind == ptrace.SpanKindClient {
			if d.attrs["net.peer.name"] != "" {
				oldNames++
			}
			if d.attrs["peer.service"] != "" && d.attrs["server.address"] == "" && d.attrs["net.peer.name"] == "" {
				peerOnly++
			}
		}
		if d.op() == "invoke_agent" && d.kind == ptrace.SpanKindInternal && d.par == "" {
			agentRuns++
			if dur := time.Duration(d.end - d.start); dur < 20*time.Second || dur > 6*time.Minute {
				t.Fatalf("agent run lasts %v", dur)
			}
		}
	}
	for tr, n := range roots {
		if n != 1 {
			t.Fatalf("trace %s has %d roots", tr, n)
		}
	}
	for name, n := range map[string]int{"dangling parents": danglers, "mcp servers": mcpSrv, "remote agent servers": remoteSrv,
		"handoffs": handoffs, "self calls": selfCalls, "old-name peers": oldNames, "peer.service only": peerOnly,
		"consumers": consumers, "agent runs": agentRuns} {
		if n == 0 {
			t.Errorf("no %s generated", name)
		}
	}
	// Resources: pods, the plain host and the restart.
	pods := map[string]map[string]bool{}
	for _, d := range all {
		if d.svc == "worker" {
			for k := range d.res {
				if strings.HasPrefix(k, "k8s.") {
					t.Fatalf("plain host has %s", k)
				}
			}
			continue
		}
		if len(d.res) != 15 {
			t.Fatalf("%s resource has %d attributes", d.svc, len(d.res))
		}
		if pods[d.svc] == nil {
			pods[d.svc] = map[string]bool{}
		}
		pods[d.svc][d.res["k8s.pod.uid"]] = true
	}
	if len(pods) != 7 || len(pods["orders"]) != 4 || len(pods["gateway"]) != 3 {
		t.Errorf("unexpected pods: %d services, %d orders pod uids", len(pods), len(pods["orders"]))
	}
	depUIDs := map[string]bool{}
	for _, d := range all {
		if d.svc == "orders" {
			depUIDs[d.res["k8s.deployment.uid"]] = true
		}
	}
	if len(depUIDs) != 1 {
		t.Errorf("orders has %d deployment uids", len(depUIDs))
	}
	if len(x.traces) != 1500 {
		t.Errorf("%d traces", len(x.traces))
	}
}

// ---- independent recount ----

func calleeKey(ns, name string) string { return "service:" + ns + "/" + name }

func extKey(m map[string]string) string {
	var p []string
	for k, v := range m {
		p = append(p, k+"="+v)
	}
	sort.Strings(p)
	return "external:" + strings.Join(p, ",")
}

type acc struct{ n, errs, sum, max int64 }

func (a acc) String() string { return fmt.Sprintf("%d/%d/%d/%d", a.n, a.errs, a.sum, a.max) }

// agentOf walks up to the enclosing invoke_agent span.
func (x *tindex) agentOf(d *dsp) *dsp {
	for p := x.parent(d); p != nil; p = x.parent(p) {
		if p.op() == "invoke_agent" && p.kind == ptrace.SpanKindInternal {
			return p
		}
	}
	return nil
}

func recount(t *testing.T, all []*dsp) map[string]string {
	x := index(all)
	calls := map[string]*acc{}
	counts := map[string]int64{}
	// serverBelow finds the server a client call was answered by, looking through
	// clients of the same service.
	var serverBelow func(d *dsp) *dsp
	serverBelow = func(d *dsp) *dsp {
		for _, k := range x.kids[d.trace+d.id] {
			if k.kind == ptrace.SpanKindServer {
				return k
			}
			if nested(k, d) {
				if s := serverBelow(k); s != nil {
					return s
				}
			}
		}
		return nil
	}
	for _, d := range x.spans {
		if p := x.parent(d); p != nil && nested(d, p) {
			continue // part of the call or answer above it
		}
		caller := d.ns + "/" + d.svc
		var ce string
		switch {
		case d.kind == ptrace.SpanKindProducer:
			ce = "messaging:" + d.attrs["messaging.system.name"] + "/" + d.attrs["messaging.destination.name"] + "/publish"
		case d.kind == ptrace.SpanKindConsumer:
			ce = "messaging:" + d.attrs["messaging.system.name"] + "/" + d.attrs["messaging.destination.name"] + "/consume"
		case d.kind == ptrace.SpanKindClient && d.attrs["db.system.name"] != "":
			ce = "database:" + d.attrs["db.system.name"] + "/" + d.attrs["server.address"] + "/" + d.attrs["server.port"] + "/" + d.attrs["db.namespace"]
		case d.kind == ptrace.SpanKindClient && d.op() == "chat":
			ce = "model:" + d.attrs["gen_ai.provider.name"] + "/" + d.attrs["gen_ai.request.model"]
		case d.kind == ptrace.SpanKindClient:
			if srv := serverBelow(d); srv != nil {
				ce = calleeKey(srv.ns, srv.svc)
			} else {
				m := map[string]string{}
				for _, k := range []string{"server.address", "server.port", "server.service.name", "net.peer.name", "net.peer.port", "peer.service"} {
					if v, ok := d.attrs[k]; ok {
						m[k] = v
					}
				}
				ce = extKey(m)
			}
		default:
			ce = ""
		}
		if ce != "" {
			a := calls[caller+" -> "+ce]
			if a == nil {
				a = &acc{}
				calls[caller+" -> "+ce] = a
			}
			dur := d.end - d.start
			a.n++
			a.sum += dur
			a.max = max(a.max, dur)
			if d.err {
				a.errs++
			}
		}
		if d.kind != ptrace.SpanKindInternal && d.kind != ptrace.SpanKindClient {
			continue
		}
		ag := x.agentOf(d)
		agent := ""
		if ag != nil {
			agent = ag.attrs["gen_ai.agent.name"]
		}
		sv := d.ns + "/" + d.svc
		switch {
		case d.kind == ptrace.SpanKindInternal && d.op() == "invoke_agent":
			counts["inv "+sv+" "+d.attrs["gen_ai.agent.name"]]++
			if p := x.parent(d); p != nil && p.kind == ptrace.SpanKindInternal && p.op() == "invoke_agent" {
				how := "nested"
				for _, sib := range x.kids[p.trace+p.id] {
					if sib.op() == "execute_tool" && sib.attrs["gen_ai.transfer.target.name"] == d.attrs["gen_ai.agent.name"] {
						how = "handoff"
					}
				}
				counts["edge "+p.ns+"/"+p.svc+" "+p.attrs["gen_ai.agent.name"]+" -> "+sv+" "+d.attrs["gen_ai.agent.name"]+" "+how]++
			}
		case d.kind == ptrace.SpanKindInternal && d.op() == "execute_tool":
			counts["tool "+sv+" "+agent+" "+d.attrs["gen_ai.tool.name"]]++
		case d.kind == ptrace.SpanKindClient && d.op() == "chat":
			counts["chat "+sv+" "+agent+" "+d.attrs["gen_ai.provider.name"]+" "+d.attrs["gen_ai.request.model"]]++
		case d.kind == ptrace.SpanKindClient && d.op() == "invoke_agent":
			for _, k := range x.kids[d.trace+d.id] {
				if k.kind == ptrace.SpanKindServer {
					counts["edge "+sv+" "+agent+" -> "+k.ns+"/"+k.svc+" "+d.attrs["gen_ai.agent.name"]+" remote"]++
				}
			}
		case d.kind == ptrace.SpanKindClient && d.attrs["mcp.method.name"] != "":
			for _, k := range x.kids[d.trace+d.id] {
				if k.kind == ptrace.SpanKindServer {
					counts["mcp "+sv+" "+agent+" "+d.attrs["gen_ai.tool.name"]+" "+k.ns+"/"+k.svc]++
				}
			}
		}
	}
	out := map[string]string{}
	for k, a := range calls {
		out["call "+k] = a.String()
	}
	for k, n := range counts {
		out[k] = fmt.Sprint(n)
	}
	// Oddities, resources and time range.
	var sends, missing, errTraces int
	var lo, hi int64 = 1 << 62, 0
	res := map[string]*[3]int64{}
	for _, d := range all {
		sends++
		rk, _ := json.Marshal(d.res)
		r := res[string(rk)]
		if r == nil {
			r = &[3]int64{0, 1 << 62, 0}
			res[string(rk)] = r
		}
		r[0]++
		r[1] = min(r[1], d.start)
		r[2] = max(r[2], d.start)
	}
	for _, d := range x.spans {
		if d.par != "" && x.parent(d) == nil {
			missing++
		}
		lo, hi = min(lo, d.start), max(hi, d.end)
	}
	for _, ss := range x.traces {
		for _, d := range ss {
			if d.err {
				errTraces++
				break
			}
		}
	}
	out["odd traces"] = fmt.Sprint(len(x.traces))
	out["odd spans"] = fmt.Sprint(len(x.spans))
	out["odd sends"] = fmt.Sprint(sends)
	out["odd missing"] = fmt.Sprint(missing)
	out["odd duplicates"] = fmt.Sprint(sends - len(x.spans))
	out["odd errors"] = fmt.Sprint(errTraces)
	out["range"] = fmt.Sprintf("%d-%d", lo, hi)
	for k, r := range res {
		out["res "+k] = fmt.Sprintf("%d/%d/%d", r[0], r[1], r[2])
	}
	return out
}

// fromTruth renders the truth file in the same keys as recount.
func fromTruth(t *testing.T, b []byte) map[string]string {
	var tf struct {
		TimeRange struct {
			First int64 `json:"first_span_start_unix_nano"`
			Last  int64 `json:"last_span_end_unix_nano"`
		} `json:"time_range"`
		Resources []resOut  `json:"resources"`
		Calls     []callAcc `json:"calls"`
		Agents    struct {
			Invocations []invAcc  `json:"invocations"`
			Tools       []toolAcc `json:"tool_calls"`
			Chats       []chatAcc `json:"chat_calls"`
			Edges       []edgeAcc `json:"agent_calls"`
			MCP         []mcpAcc  `json:"mcp_calls"`
		} `json:"agents"`
		Oddities struct {
			Traces, Spans, Sends, Missing, Dups, Errors int64
			ByShape                                     map[string]shapeCount `json:"by_shape"`
		}
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &tf); err != nil {
		t.Fatal(err)
	}
	var od map[string]json.RawMessage
	_ = json.Unmarshal(raw["oddities"], &od)
	num := func(k string) string { return strings.TrimSpace(string(od[k])) }
	out := map[string]string{}
	sv := func(s svcRef) string { return s.Namespace + "/" + s.Name }
	for _, c := range tf.Calls {
		var ce string
		switch {
		case c.Callee.Service != nil:
			ce = calleeKey(c.Callee.Service.Namespace, c.Callee.Service.Name)
		case c.Callee.Database != nil:
			d := c.Callee.Database
			ce = fmt.Sprintf("database:%s/%s/%d/%s", d.System, d.Address, d.Port, d.Namespace)
		case c.Callee.Messaging != nil:
			m := c.Callee.Messaging
			ce = "messaging:" + m.System + "/" + m.Destination + "/" + m.Direction
		case c.Callee.Model != nil:
			ce = "model:" + c.Callee.Model.Provider + "/" + c.Callee.Model.RequestModel
		default:
			ce = extKey(c.Callee.External)
		}
		if c.Self != (c.Callee.Service != nil && *c.Callee.Service == c.Caller) {
			t.Errorf("self flag wrong for %v", c)
		}
		out["call "+sv(c.Caller)+" -> "+ce] = acc{c.Calls, c.Errors, c.DurationSumNs, c.DurationMaxNs}.String()
	}
	for _, a := range tf.Agents.Invocations {
		out["inv "+sv(a.Service)+" "+a.Agent] = fmt.Sprint(a.Invocations)
	}
	for _, a := range tf.Agents.Tools {
		out["tool "+sv(a.Service)+" "+a.Agent+" "+a.Tool] = fmt.Sprint(a.Calls)
	}
	for _, a := range tf.Agents.Chats {
		out["chat "+sv(a.Service)+" "+a.Agent+" "+a.Provider+" "+a.Model] = fmt.Sprint(a.Calls)
	}
	for _, a := range tf.Agents.Edges {
		out["edge "+sv(a.Caller.Service)+" "+a.Caller.Agent+" -> "+sv(a.Callee.Service)+" "+a.Callee.Agent+" "+a.How] = fmt.Sprint(a.Calls)
	}
	for _, a := range tf.Agents.MCP {
		out["mcp "+sv(a.Service)+" "+a.Agent+" "+a.Tool+" "+sv(a.McpServer)] = fmt.Sprint(a.Calls)
	}
	out["odd traces"], out["odd spans"], out["odd sends"] = num("traces"), num("spans"), num("span_sends")
	out["odd missing"], out["odd duplicates"], out["odd errors"] = num("missing_parent_spans"), num("duplicate_sends"), num("error_traces")
	out["range"] = fmt.Sprintf("%d-%d", tf.TimeRange.First, tf.TimeRange.Last)
	for _, r := range tf.Resources {
		rk, _ := json.Marshal(r.Attributes)
		out["res "+string(rk)] = fmt.Sprintf("%d/%d/%d", r.Spans, r.FirstStartUnix, r.LastStartUnix)
	}
	var shapeTraces int64
	for _, s := range tf.Oddities.ByShape {
		shapeTraces += s.Traces
	}
	if fmt.Sprint(shapeTraces) != out["odd traces"] || len(tf.Oddities.ByShape) != len(shapeNames) {
		t.Errorf("by_shape traces %d, shapes %d", shapeTraces, len(tf.Oddities.ByShape))
	}
	return out
}

func TestTopologyTruthMatchesRecount(t *testing.T) {
	for _, paced := range []bool{false, true} {
		o := topoRunWith(t, 7, 1200, paced, time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC))
		got, want := fromTruth(t, o.truth), recount(t, decodeAll(t, o.sink.frames))
		for k, v := range want {
			if got[k] != v {
				t.Errorf("paced=%v %q: truth %q, recount %q", paced, k, got[k], v)
			}
		}
		for k := range got {
			if _, ok := want[k]; !ok {
				t.Errorf("paced=%v truth has %q that was not sent", paced, k)
			}
		}
		if want["odd missing"] == "0" || want["odd duplicates"] == "0" || want["odd errors"] == "0" {
			t.Errorf("an oddity was never generated: %v %v %v", want["odd missing"], want["odd duplicates"], want["odd errors"])
		}
	}
}

func TestTopologySendOrder(t *testing.T) {
	for _, paced := range []bool{false, true} {
		origin := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
		o := topoRunWith(t, 9, 600, paced, origin)
		all := decodeAll(t, o.sink.frames)
		x := index(all)
		// Spans of one service are in end-time order across requests; inside a
		// request they are grouped by pod.
		last, cur, curReq := map[string]int64{}, map[string]int64{}, map[string]int{}
		for _, d := range all {
			if !d.copy && curReq[d.svc] != d.req {
				last[d.svc], curReq[d.svc] = max(last[d.svc], cur[d.svc]), d.req
			}
			if paced && d.end > o.sink.at[d.req].UnixNano() {
				t.Fatalf("span %q sent at %v before it ended", d.name, o.sink.at[d.req])
			}
			if paced && d.start < origin.UnixNano() {
				t.Fatalf("span starts before the run")
			}
			if d.copy {
				continue
			}
			if d.end < last[d.svc] {
				t.Fatalf("paced=%v: %s sent a span ending at %d after one ending at %d", paced, d.svc, d.end, last[d.svc])
			}
			cur[d.svc] = max(cur[d.svc], d.end)
			if p := x.parent(d); p != nil && d.end <= p.end && d.req > p.req {
				t.Fatalf("paced=%v: parent %q sent in request %d before its child %q in %d", paced, p.name, p.req, d.name, d.req)
			}
		}
		// Duplicates are in a different request than the original.
		first := map[string]int{}
		for _, d := range all {
			k := d.trace + d.id
			if d.copy {
				if first[k] == d.req {
					t.Fatalf("duplicate sent in the same request")
				}
			} else {
				first[k] = d.req
			}
		}
		if paced && o.clock.slept < 10*time.Second {
			t.Errorf("slept only %v", o.clock.slept)
		}
	}
}

func TestTopologyNests(t *testing.T) {
	o := topoRunWith(t, 5, 1500, false, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	x := index(decodeAll(t, o.sink.frames))
	var chats, chatHTTP, dbs, dbHTTP, sidecars int
	inside := func(d, p *dsp) bool { return d.start > p.start && d.end < p.end }
	for _, d := range x.spans {
		if d.kind == ptrace.SpanKindClient && d.op() == "chat" {
			chats++
		}
		if d.kind == ptrace.SpanKindClient && d.attrs["db.system.name"] == "redis" {
			dbs++
		}
		p := x.parent(d)
		if p == nil || !nested(d, p) || d.kind != ptrace.SpanKindClient {
			continue
		}
		if !inside(d, p) || p.res["k8s.pod.name"] != d.res["k8s.pod.name"] {
			t.Fatalf("nested %q is not inside %q on the same pod", d.name, p.name)
		}
		switch {
		case p.op() == "chat":
			chatHTTP++
			if d.attrs["http.request.method"] != "POST" || d.attrs["server.address"] != p.attrs["server.address"] ||
				d.attrs["server.port"] != "443" || d.attrs["gen_ai.operation.name"] != "" || len(x.kids[d.trace+d.id]) != 0 {
				t.Fatalf("bad http span under chat: %v", d.attrs)
			}
		case p.attrs["db.system.name"] == "redis":
			dbHTTP++
			if d.attrs["http.request.method"] == "" || d.attrs["server.address"] != p.attrs["server.address"] ||
				d.attrs["server.port"] != p.attrs["server.port"] || d.attrs["db.system.name"] != "" || len(x.kids[d.trace+d.id]) != 0 {
				t.Fatalf("bad http span under database: %v", d.attrs)
			}
		case p.svc == "gateway":
			sidecars++
			in := x.kids[d.trace+d.id]
			if len(in) != 1 || in[0].kind != ptrace.SpanKindServer || in[0].svc != "orders" || !inside(in[0], d) {
				t.Fatalf("outbound proxy %q has no inbound proxy server", d.name)
			}
			app := x.kids[in[0].trace+in[0].id]
			if len(app) != 1 || app[0].kind != ptrace.SpanKindServer || app[0].svc != "orders" || !nested(app[0], in[0]) || !inside(app[0], in[0]) {
				t.Fatalf("inbound proxy %q has no app server", in[0].name)
			}
		default:
			t.Fatalf("unexpected nest %q under %q", d.name, p.name)
		}
	}
	if chatHTTP < chats/3 || chatHTTP > chats*2/3 || dbHTTP < dbs/5 || dbHTTP > dbs/2 || sidecars == 0 {
		t.Errorf("shares: chat %d of %d, redis %d of %d, sidecars %d", chatHTTP, chats, dbHTTP, dbs, sidecars)
	}
	var tf struct {
		Oddities struct {
			Chat    int `json:"nested_http_under_chat"`
			DB      int `json:"nested_http_under_database"`
			Sidecar int `json:"sidecar_pairs"`
		}
	}
	if err := json.Unmarshal(o.truth, &tf); err != nil {
		t.Fatal(err)
	}
	got := [3]int{tf.Oddities.Chat, tf.Oddities.DB, tf.Oddities.Sidecar}
	if got != [3]int{chatHTTP, dbHTTP, sidecars} {
		t.Errorf("truth says %v nests, spans have %v", got, [3]int{chatHTTP, dbHTTP, sidecars})
	}
}

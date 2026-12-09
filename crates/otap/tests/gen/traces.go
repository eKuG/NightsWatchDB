package main

import (
	"fmt"

	cfg "github.com/open-telemetry/otel-arrow/go/pkg/config"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

func fullSpan(ss ptrace.ScopeSpans, n int, name string) ptrace.Span {
	sp := ss.Spans().AppendEmpty()
	sp.SetTraceID(tid(n))
	sp.SetSpanID(sid(n))
	sp.SetParentSpanID(sid(n + 1000))
	sp.SetName(name)
	sp.SetKind(ptrace.SpanKind(n%6 + 1))
	sp.SetStartTimestamp(ts(n))
	sp.SetEndTimestamp(ts(n + 2))
	sp.TraceState().FromRaw("vendor=a,other=b")
	sp.SetFlags(0x300 | uint32(n%4))
	sp.SetDroppedAttributesCount(1)
	sp.SetDroppedEventsCount(2)
	sp.SetDroppedLinksCount(3)
	sp.Status().SetCode(ptrace.StatusCodeError)
	sp.Status().SetMessage("boom")
	allKinds(sp.Attributes())
	for i := 0; i < 2; i++ {
		ev := sp.Events().AppendEmpty()
		ev.SetTimestamp(ts(n + i))
		ev.SetName(fmt.Sprintf("event-%d", i))
		ev.Attributes().PutStr("ev.str", "e")
		ev.Attributes().PutInt("ev.int", int64(i))
		ev.SetDroppedAttributesCount(uint32(i))
	}
	for i := 0; i < 2; i++ {
		l := sp.Links().AppendEmpty()
		l.SetTraceID(tid(n + 500 + i))
		l.SetSpanID(sid(n + 500 + i))
		l.TraceState().FromRaw("link=state")
		l.SetFlags(0x100)
		l.Attributes().PutStr("link.str", "l")
		l.Attributes().PutBool("link.bool", i == 0)
		l.SetDroppedAttributesCount(uint32(i + 1))
	}
	return sp
}

func minimalSpan(ss ptrace.ScopeSpans, n int, name string) ptrace.Span {
	sp := ss.Spans().AppendEmpty()
	sp.SetTraceID(tid(n))
	sp.SetSpanID(sid(n))
	sp.SetName(name)
	sp.SetStartTimestamp(ts(n))
	sp.SetEndTimestamp(ts(n + 1))
	return sp
}

func tracesBasic() ptrace.Traces {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.SetSchemaUrl("https://opentelemetry.io/schemas/1.26.0")
	rs.Resource().Attributes().PutStr("service.name", "checkout")
	allKinds(rs.Resource().Attributes())
	rs.Resource().SetDroppedAttributesCount(4)
	ss := rs.ScopeSpans().AppendEmpty()
	ss.SetSchemaUrl("https://opentelemetry.io/schemas/1.27.0")
	ss.Scope().SetName("lib.a")
	ss.Scope().SetVersion("1.2.3")
	ss.Scope().Attributes().PutStr("scope.attr", "sa")
	ss.Scope().SetDroppedAttributesCount(5)
	fullSpan(ss, 1, "full-span-1")
	minimalSpan(ss, 2, "min-span-2")
	fullSpan(ss, 3, "full-span-3")
	ss2 := rs.ScopeSpans().AppendEmpty()
	ss2.Scope().SetName("lib.b")
	minimalSpan(ss2, 4, "min-span-4")

	rs2 := td.ResourceSpans().AppendEmpty()
	rs2.Resource().Attributes().PutStr("service.name", "billing")
	ss3 := rs2.ScopeSpans().AppendEmpty()
	ss3.Scope().SetName("lib.a")
	ss3.Scope().SetVersion("1.2.3")
	minimalSpan(ss3, 5, "min-span-5")
	fullSpan(ss3, 6, "full-span-6")

	// A resource with no attributes and a scope with no name.
	rs3 := td.ResourceSpans().AppendEmpty()
	minimalSpan(rs3.ScopeSpans().AppendEmpty(), 7, "bare-span-7")
	return td
}

// kindsAndStatus has one span per kind and per status code.
func tracesKinds() ptrace.Traces {
	td := ptrace.NewTraces()
	ss := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty()
	for k := 0; k <= 5; k++ {
		sp := minimalSpan(ss, k, fmt.Sprintf("kind-%d", k))
		sp.SetKind(ptrace.SpanKind(k))
	}
	for c := 0; c <= 2; c++ {
		sp := minimalSpan(ss, 10+c, fmt.Sprintf("status-%d", c))
		sp.Status().SetCode(ptrace.StatusCode(c))
		if c == 2 {
			sp.Status().SetMessage("failed")
		}
	}
	for i, f := range []uint32{0, 0x100, 0x200, 0x300, 0xFF} {
		sp := minimalSpan(ss, 20+i, fmt.Sprintf("flags-%d", i))
		sp.SetFlags(f)
	}
	return td
}

func tracesEdge() ptrace.Traces {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	edgeAttrs(rs.Resource().Attributes())
	ss := rs.ScopeSpans().AppendEmpty()
	ss.Scope().SetName("")
	edgeAttrs(ss.Scope().Attributes())
	sp := minimalSpan(ss, 1, "edge-attrs")
	edgeAttrs(sp.Attributes())
	ev := sp.Events().AppendEmpty()
	ev.SetName("")
	edgeAttrs(ev.Attributes())
	l := sp.Links().AppendEmpty()
	l.SetTraceID(tid(9))
	l.SetSpanID(sid(9))
	edgeAttrs(l.Attributes())
	// Zero duration, empty name, empty trace state, zero ids.
	z := ss.Spans().AppendEmpty()
	z.SetName("")
	z.SetStartTimestamp(ts(5))
	z.SetEndTimestamp(ts(5))
	zd := minimalSpan(ss, 2, "zero-duration")
	zd.SetEndTimestamp(zd.StartTimestamp())
	zt := minimalSpan(ss, 3, "zero-timestamps")
	zt.SetStartTimestamp(0)
	zt.SetEndTimestamp(0)
	es := minimalSpan(ss, 4, "empty-status-message")
	es.Status().SetCode(ptrace.StatusCodeOk)
	es.Status().SetMessage("")
	return td
}

// tracesOrdering feeds everything in descending order, to show what the
// producer reorders: spans, attributes, events and links.
func tracesOrdering() ptrace.Traces {
	td := ptrace.NewTraces()
	// Two resources and two scopes, in descending order of their content.
	for r := 1; r >= 0; r-- {
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("svc", fmt.Sprintf("res-%d", r))
		for s := 1; s >= 0; s-- {
			ss := rs.ScopeSpans().AppendEmpty()
			ss.Scope().SetName(fmt.Sprintf("scope-%d", s))
			for i := 3; i >= 1; i-- {
				sp := minimalSpan(ss, 100*r+10*s+i, fmt.Sprintf("span-%d", i))
				sp.Attributes().PutBool("z.bool", true)
				sp.Attributes().PutInt("y.int", 1)
				sp.Attributes().PutStr("x.str", "x")
				sp.Attributes().PutStr("b.str", "b")
				sp.Attributes().PutStr("a.str", "a")
				for e := 3; e >= 1; e-- {
					ev := sp.Events().AppendEmpty()
					ev.SetName(fmt.Sprintf("event-%d", e))
					ev.SetTimestamp(ts(4 - e)) // name and time order are opposite
					ev.Attributes().PutStr("b", "b")
					ev.Attributes().PutStr("a", "a")
				}
				for l := 3; l >= 1; l-- {
					lk := sp.Links().AppendEmpty()
					lk.SetTraceID(tid(l))
					lk.SetSpanID(sid(4 - l)) // trace id and span id order are opposite
					lk.Attributes().PutStr("b", "b")
					lk.Attributes().PutStr("a", "a")
				}
			}
		}
	}
	// Same name and trace id: tie order depends on the other columns.
	ss := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty()
	for _, n := range []int{3, 1, 2} {
		sp := minimalSpan(ss, 0, "tie")
		sp.SetSpanID(sid(n))
		sp.SetStartTimestamp(ts(10 - n))
	}
	return td
}

func tracesResourceIDs() ptrace.Traces {
	td := ptrace.NewTraces()
	for i, f := range resourceVariants() {
		rs := td.ResourceSpans().AppendEmpty()
		f(rs.Resource().Attributes())
		minimalSpan(rs.ScopeSpans().AppendEmpty(), i, fmt.Sprintf("resource-variant-%02d", i))
	}
	// Same attributes in a different insertion order.
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("b", "z")
	rs.Resource().Attributes().PutStr("a", "x")
	minimalSpan(rs.ScopeSpans().AppendEmpty(), 50, "resource-variant-reordered")
	// Two scopes that differ only by version or attribute type.
	rs2 := td.ResourceSpans().AppendEmpty()
	rs2.Resource().Attributes().PutStr("svc", "scopes")
	for i, f := range []func(s pcommon.InstrumentationScope){
		func(s pcommon.InstrumentationScope) { s.SetName("lib"); s.Attributes().PutStr("k", "1") },
		func(s pcommon.InstrumentationScope) { s.SetName("lib"); s.Attributes().PutInt("k", 1) },
		func(s pcommon.InstrumentationScope) { s.SetName("lib"); s.SetVersion("1") },
		func(s pcommon.InstrumentationScope) { s.SetName("lib"); s.SetVersion("") },
	} {
		ss := rs2.ScopeSpans().AppendEmpty()
		f(ss.Scope())
		minimalSpan(ss, 60+i, fmt.Sprintf("scope-variant-%d", i))
	}
	return td
}

// tracesWithNames builds one message with the given span names, one span each.
func tracesWithNames(base int, names []string) ptrace.Traces {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "dict")
	ss := rs.ScopeSpans().AppendEmpty()
	ss.Scope().SetName("dict.lib")
	for i, n := range names {
		sp := minimalSpan(ss, base+i, n)
		sp.Attributes().PutStr("host", n)
		sp.SetKind(ptrace.SpanKindServer)
	}
	return td
}

func nameRange(prefix string, from, to int) []string {
	var out []string
	for i := from; i < to; i++ {
		out = append(out, fmt.Sprintf("%s%d", prefix, i))
	}
	return out
}

func tracesCases() []Case {
	var growth []any
	for m := 0; m < 6; m++ {
		// Each message repeats two earlier names and adds new ones.
		names := append([]string{"GET /", "POST /"}, nameRange(fmt.Sprintf("op-m%d-", m), 0, 4)...)
		growth = append(growth, tracesWithNames(m*100, names))
	}
	var up16 []any
	up16 = append(up16, tracesWithNames(0, nameRange("n", 0, 10)))
	up16 = append(up16, tracesWithNames(1000, nameRange("n", 5, 305)))
	up16 = append(up16, tracesWithNames(2000, nameRange("n", 300, 320)))
	up16 = append(up16, tracesWithNames(3000, nameRange("n", 0, 5)))
	var fall []any
	fall = append(fall, tracesWithNames(0, nameRange("n", 0, 10)))
	fall = append(fall, tracesWithNames(1000, nameRange("n", 5, 400)))
	fall = append(fall, tracesWithNames(2000, nameRange("n", 0, 5)))
	var zr []any
	zr = append(zr, tracesWithNames(0, nameRange("n", 0, 3)), ptrace.NewTraces(), tracesWithNames(10, nameRange("n", 3, 5)))
	// A resource and scope with no spans.
	emptyScope := ptrace.NewTraces()
	emptyScope.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty()
	zr = append(zr, emptyScope)

	return []Case{
		{Name: "traces-basic", Signal: "traces", Desc: "Several resources and scopes; full and minimal spans; every attribute kind; events, links, status, trace state, flags, dropped counts, schema URLs.", Loss: []string{lossEmptyValue}, Msgs: []any{tracesBasic()}},
		{Name: "traces-kinds-status-flags", Signal: "traces", Desc: "Spans for every kind, every status code and several flag values.", Msgs: []any{tracesKinds()}},
		{Name: "traces-edge-attributes", Signal: "traces", Desc: "Empty keys, Empty values, falsy values, empty containers and duplicate keys at every attribute level; empty names; zero duration and zero timestamps.", Loss: []string{lossEmptyKey, lossEmptyValue, lossDup, lossNested, "Spans with an empty name, zero duration and zero timestamps, and an Ok status with an empty message, come back unchanged."}, Msgs: []any{dupTraces(tracesEdge())}},
		{Name: "traces-edge-ordering", Signal: "traces", Desc: "Resources, scopes, spans, attributes, events and links supplied in descending order, to show what the producer reorders.", Msgs: []any{tracesOrdering()}},
		{Name: "traces-edge-resource-ids", Signal: "traces", Desc: "Resources and scopes that differ only in value type, separators inside values or insertion order.", Loss: []string{lossResources, "Two scopes that differ only in an int 1 versus a string \"1\" attribute are merged into one scope that carries the string. Scopes that differ by version, or by version \"1\" versus no version, stay separate."}, Msgs: []any{tracesResourceIDs()}},
		{Name: "traces-stream-dict-growth", Signal: "traces", Desc: "Six messages; the dictionaries gain new entries in every message while two entries repeat.", Msgs: growth},
		{Name: "traces-stream-dict-upgrade-u16", Signal: "traces", Desc: "Default producer; a message with 300 distinct values moves dictionary indices from 8 to 16 bits mid-stream.", Msgs: up16},
		{Name: "traces-stream-dict-fallback-plain", Signal: "traces", Desc: "Dictionary index limit lowered to 8 bits; a message with 395 distinct values makes the producer fall back from a dictionary to plain strings.", Opts: []cfg.Option{cfg.WithUint8LimitDictIndex()}, Msgs: fall},
		{Name: "traces-stream-no-dictionary", Signal: "traces", Desc: "Producer option WithNoDictionary: every string column is plain.", Opts: []cfg.Option{cfg.WithNoDictionary()}, Msgs: growth[:3]},
		{Name: "traces-compression-zstd", Signal: "traces", Desc: "Producer default (zstd IPC compression on); same data as traces-compression-none.", Loss: []string{lossEmptyValue}, Msgs: []any{tracesBasic(), tracesKinds()}},
		{Name: "traces-compression-none", Signal: "traces", Desc: "IPC compression off (WithNoZstd); same data as traces-compression-zstd.", Opts: []cfg.Option{cfg.WithNoZstd()}, Loss: []string{lossEmptyValue}, Msgs: []any{tracesBasic(), tracesKinds()}},
		{Name: "traces-stream-zero-rows", Signal: "traces", Desc: "A stream that includes an empty export request and a resource with a scope but no spans.", Loss: []string{"An empty export request produces a message with one zero-row span record; the consumer returns no data and expected is an empty request.", "A resource and scope that hold no spans produce the same zero-row message and are not returned."}, Msgs: zr},
	}
}

package main

// The graph mode: reads /api/v1/graph and /api/v1/entities of one server and
// compares them with the truth file of the load generator's topology profile.
// The mapping from the truth file to the graph is the one of the server's test
// graph_matches_the_truth_file_of_the_topology_profile.

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"
)

type obj = map[string]any

func asObj(v any) obj { o, _ := v.(obj); return o }

func asList(v any) []any { l, _ := v.([]any); return l }

// text is the text of a string or a number; anything else is "".
func text(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case json.Number:
		return x.String()
	}
	return ""
}

// num is the integer of a number; anything else is 0.
func num(v any) int64 {
	if n, ok := v.(json.Number); ok {
		i, err := n.Int64()
		if err != nil {
			f, _ := n.Float64()
			return int64(f)
		}
		return i
	}
	return 0
}

func labelOf(kind string, key map[string]string) string {
	p := make([]string, 0, len(key))
	for k, v := range key {
		p = append(p, k+"="+v)
	}
	sort.Strings(p)
	return kind + "{" + strings.Join(p, ",") + "}"
}

type ent struct {
	kind        string
	key         map[string]string
	first, last int64
}

func (e ent) label() string { return labelOf(e.kind, e.key) }

type edgeKey struct{ src, dst, kind string }

// stat is what an edge says: calls always, the rest when timed.
type stat struct {
	calls, errors, sum, max int64
	timed                   bool
}

func (s *stat) add(o stat) {
	s.calls += o.calls
	s.errors += o.errors
	s.sum += o.sum
	if o.max > s.max {
		s.max = o.max
	}
}

func (s stat) String() string {
	if !s.timed {
		return fmt.Sprintf("calls %d", s.calls)
	}
	return fmt.Sprintf("calls %d errors %d duration_sum_ns %d duration_max_ns %d", s.calls, s.errors, s.sum, s.max)
}

func (s stat) same(o stat) bool {
	if s.timed {
		return s.calls == o.calls && s.errors == o.errors && s.sum == o.sum && s.max == o.max
	}
	return s.calls == o.calls
}

func svcLabel(v any) string {
	o := asObj(v)
	return labelOf("service", map[string]string{"service.namespace": text(o["namespace"]), "service.name": text(o["name"])})
}

func svcKey(service any, extra string, val any) map[string]string {
	o := asObj(service)
	k := map[string]string{"service.namespace": text(o["namespace"]), "service.name": text(o["name"])}
	k[extra] = text(val)
	return k
}

func agentLabel(service, name any) string {
	return labelOf("agent", svcKey(service, "gen_ai.agent.name", name))
}

func toolLabel(service, name any) string {
	return labelOf("tool", svcKey(service, "gen_ai.tool.name", name))
}

func modelLabel(provider, name any) string {
	return labelOf("model", map[string]string{"gen_ai.provider.name": text(provider), "gen_ai.request.model": text(name)})
}

func databaseLabel(d obj) string {
	k := map[string]string{"db.system.name": text(d["system"]), "server.address": text(d["address"]), "server.port": text(d["port"])}
	if ns := text(d["namespace"]); ns != "" {
		k["db.namespace"] = ns
	}
	return labelOf("database", k)
}

func destinationLabel(m obj) string {
	return labelOf("messaging.destination", map[string]string{"messaging.system": text(m["system"]), "messaging.destination.name": text(m["destination"])})
}

// externalLabel is the external service a set of peer attributes names: by
// name when there is one, else by address and port. Two spans that name one
// service differently are one entity.
func externalLabel(a obj) (string, error) {
	for _, k := range []string{"server.service.name", "service.peer.name", "peer.service"} {
		if v, ok := a[k]; ok {
			return labelOf("external", map[string]string{"server.service.name": text(v)}), nil
		}
	}
	addr, ok := a["server.address"]
	if !ok {
		if addr, ok = a["net.peer.name"]; !ok {
			return "", fmt.Errorf("an external callee without a name or an address: %v", a)
		}
	}
	key := map[string]string{"server.address": strings.ToLower(text(addr))}
	port, ok := a["server.port"]
	if !ok {
		port, ok = a["net.peer.port"]
	}
	if ok {
		key["server.port"] = text(port)
	}
	return labelOf("external", key), nil
}

type expectation struct {
	edges     map[edgeKey]stat
	resources map[string]bool
	// times: for each entity a resource makes, the earliest and the latest
	// span start over the resources that make it.
	times map[string][2]int64
}

func (x *expectation) put(src, dst, kind string, s stat) {
	k := edgeKey{src, dst, kind}
	e := x.edges[k]
	e.timed = s.timed
	e.add(s)
	x.edges[k] = e
}

func timedStat(c obj) stat {
	return stat{calls: num(c["calls"]), errors: num(c["errors"]), sum: num(c["duration_sum_ns"]), max: num(c["duration_max_ns"]), timed: true}
}

func countStat(v any) stat { return stat{calls: num(v)} }

// expected maps the truth file to the edges a graph must hold and the
// entities the resources make.
func expected(truth obj) (*expectation, error) {
	x := &expectation{edges: map[edgeKey]stat{}, resources: map[string]bool{}, times: map[string][2]int64{}}
	for _, c := range asList(truth["calls"]) {
		c := asObj(c)
		caller, callee, s := svcLabel(c["caller"]), asObj(c["callee"]), timedStat(c)
		switch {
		case callee["service"] != nil:
			x.put(caller, svcLabel(callee["service"]), "calls", s)
		case callee["database"] != nil:
			x.put(caller, databaseLabel(asObj(callee["database"])), "calls", s)
		case callee["messaging"] != nil:
			m := asObj(callee["messaging"])
			dest := destinationLabel(m)
			switch text(m["direction"]) {
			case "publish":
				x.put(caller, dest, "publishes", s)
			case "consume":
				x.put(dest, caller, "consumes", s)
			default:
				return nil, fmt.Errorf("messaging direction %q", text(m["direction"]))
			}
		case callee["external"] != nil:
			l, err := externalLabel(asObj(callee["external"]))
			if err != nil {
				return nil, err
			}
			x.put(caller, l, "calls", s)
		case callee["model"] != nil:
			// A model call is under an agent: checked as `uses` edges.
		default:
			return nil, fmt.Errorf("a call with no known callee: %v", c)
		}
	}
	ag := asObj(truth["agents"])
	for _, r := range asList(ag["invocations"]) {
		r := asObj(r)
		x.put(svcLabel(r["service"]), agentLabel(r["service"], r["agent"]), "runs", countStat(r["invocations"]))
	}
	for _, r := range asList(ag["tool_calls"]) {
		r := asObj(r)
		x.put(agentLabel(r["service"], r["agent"]), toolLabel(r["service"], r["tool"]), "uses", countStat(r["calls"]))
	}
	for _, r := range asList(ag["chat_calls"]) {
		r := asObj(r)
		x.put(agentLabel(r["service"], r["agent"]), modelLabel(r["provider"], r["model"]), "uses", countStat(r["calls"]))
	}
	for _, r := range asList(ag["agent_calls"]) {
		r := asObj(r)
		a, b := asObj(r["caller"]), asObj(r["callee"])
		x.put(agentLabel(a["service"], a["agent"]), agentLabel(b["service"], b["agent"]), "invokes", countStat(r["calls"]))
	}
	for _, r := range asList(truth["resources"]) {
		a := asObj(asObj(r)["attributes"])
		get := func(k string) (string, bool) { v, ok := a[k]; return text(v), ok }
		one := func(attr string) map[string]string {
			if v, ok := get(attr); ok {
				return map[string]string{attr: v}
			}
			return nil
		}
		join := func(ms ...map[string]string) map[string]string {
			o := map[string]string{}
			for _, m := range ms {
				for k, v := range m {
					o[k] = v
				}
			}
			return o
		}
		mk := func(kind string, key map[string]string) string {
			if len(key) == 0 {
				return ""
			}
			return labelOf(kind, key)
		}
		ns, _ := get("service.namespace")
		name, _ := get("service.name")
		service := labelOf("service", map[string]string{"service.namespace": ns, "service.name": name})
		host := ""
		if id, ok := get("host.id"); ok {
			host = labelOf("host", map[string]string{"host.id": id})
		} else if hn, ok := get("host.name"); ok {
			host = labelOf("host", map[string]string{"host.name": strings.ToLower(hn)})
		}
		cluster := mk("k8s.cluster", one("k8s.cluster.uid"))
		namespace := ""
		if _, ok := get("k8s.namespace.name"); ok {
			namespace = mk("k8s.namespace", join(one("k8s.cluster.uid"), one("k8s.namespace.name")))
		}
		node := mk("k8s.node", one("k8s.node.uid"))
		workload := mk("k8s.workload", one("k8s.deployment.uid"))
		pod := mk("k8s.pod", one("k8s.pod.uid"))
		first, last := num(asObj(r)["first_span_start_unix_nano"]), num(asObj(r)["last_span_start_unix_nano"])
		for _, e := range []string{service, host, cluster, namespace, node, workload, pod} {
			if e != "" {
				x.resources[e] = true
				t, ok := x.times[e]
				if !ok {
					t = [2]int64{first, last}
				}
				t[0], t[1] = min(t[0], first), max(t[1], last)
				x.times[e] = t
			}
		}
		link := func(a, b string) {
			if a != "" && b != "" {
				x.put(a, b, "on", stat{})
			}
		}
		top := pod
		if top == "" {
			top = host
		}
		link(service, top)
		link(pod, node)
		link(pod, workload)
		link(workload, namespace)
		link(namespace, cluster)
	}
	return x, nil
}

type answer struct {
	ents   map[string]ent // by id
	labels map[string]ent // by label
	edges  map[edgeKey]stat
	// examples: the example trace ids of each edge
	examples map[edgeKey][]string
}

// parseAnswer reads the entities and edges of a graph or entities reply.
// Problems with the document itself are returned as messages.
func parseAnswer(doc obj) (*answer, []string) {
	a := &answer{ents: map[string]ent{}, labels: map[string]ent{}, edges: map[edgeKey]stat{}, examples: map[edgeKey][]string{}}
	var bad []string
	for _, e := range asList(doc["entities"]) {
		e := asObj(e)
		key := map[string]string{}
		for k, v := range asObj(e["key"]) {
			key[k] = text(v)
		}
		en := ent{kind: text(e["type"]), key: key, first: num(e["first_ns"]), last: num(e["last_ns"])}
		id := text(e["id"])
		if _, dup := a.ents[id]; dup {
			bad = append(bad, "the entity id "+id+" is listed twice")
		}
		if _, dup := a.labels[en.label()]; dup {
			bad = append(bad, "the entity "+en.label()+" is listed twice")
		}
		a.ents[id] = en
		a.labels[en.label()] = en
	}
	for _, e := range asList(doc["edges"]) {
		e := asObj(e)
		src, ok1 := a.ents[text(e["src"])]
		dst, ok2 := a.ents[text(e["dst"])]
		if !ok1 || !ok2 {
			bad = append(bad, fmt.Sprintf("an edge names an entity the answer does not list: %v", e))
			continue
		}
		kind := text(e["type"])
		s := stat{}
		if kind != "on" {
			s = timedStat(e)
		}
		k := edgeKey{src.label(), dst.label(), kind}
		if _, dup := a.edges[k]; dup {
			bad = append(bad, fmt.Sprintf("two edges %s -%s-> %s", k.src, k.kind, k.dst))
		}
		a.edges[k] = s
		var ids []string
		for _, id := range asList(e["examples"]) {
			ids = append(ids, text(id))
		}
		a.examples[k] = ids
	}
	return a, bad
}

var edgeKinds = []string{"calls", "publishes", "consumes", "runs", "uses", "invokes", "on"}

// compareGraph compares a graph reply and an entities reply with a truth file.
// It returns one block per group, the differing items first and then a line
// that ends in EQUAL or DIFFERS, and whether everything was equal.
func compareGraph(graph, entities, truth obj) ([]string, bool) {
	var out []string
	allEqual := true
	group := func(name, summary string, diffs []string) {
		sort.Strings(diffs)
		out = append(out, diffs...)
		verdict := "EQUAL"
		if len(diffs) > 0 {
			verdict = fmt.Sprintf("DIFFERS (%d)", len(diffs))
			allEqual = false
		}
		out = append(out, fmt.Sprintf("%-22s %s: %s", name, summary, verdict))
	}
	want, err := expected(truth)
	if err != nil {
		return append(out, "truth file: "+err.Error()), false
	}
	got, docBad := parseAnswer(graph)

	// Edges, one group per type.
	diffs := map[string][]string{}
	nWant, nGot := map[string]int{}, map[string]int{}
	for k := range want.edges {
		nWant[k.kind]++
	}
	for k := range got.edges {
		nGot[k.kind]++
	}
	for k, w := range want.edges {
		g, ok := got.edges[k]
		switch {
		case !ok:
			diffs[k.kind] = append(diffs[k.kind], fmt.Sprintf("  missing edge %s -%s-> %s\n    expected: %s\n    got:      nothing", k.src, k.kind, k.dst, w))
		case !w.same(g):
			g.timed = w.timed
			diffs[k.kind] = append(diffs[k.kind], fmt.Sprintf("  edge %s -%s-> %s\n    expected: %s\n    got:      %s", k.src, k.kind, k.dst, w, g))
		}
	}
	for k, g := range got.edges {
		if _, ok := want.edges[k]; !ok {
			g.timed = k.kind != "on"
			diffs[k.kind] = append(diffs[k.kind], fmt.Sprintf("  extra edge %s -%s-> %s\n    expected: nothing\n    got:      %s", k.src, k.kind, k.dst, g))
		}
	}
	for _, kind := range edgeKinds {
		group(kind+" edges", fmt.Sprintf("%d expected, %d got", nWant[kind], nGot[kind]), diffs[kind])
	}

	// Model calls: the truth counts them by caller service, the graph by
	// agent, so the `uses` edges of a service's agents to the model are summed.
	var md []string
	nModels := 0
	for _, c := range asList(truth["calls"]) {
		c := asObj(c)
		m := asObj(asObj(c["callee"])["model"])
		if m == nil {
			continue
		}
		nModels++
		w := timedStat(c)
		dst := modelLabel(m["provider"], m["request_model"])
		sum := stat{timed: true}
		caller := asObj(c["caller"])
		for k, s := range got.edges {
			src := got.labels[k.src]
			if k.kind == "uses" && k.dst == dst && src.kind == "agent" &&
				src.key["service.name"] == text(caller["name"]) && src.key["service.namespace"] == text(caller["namespace"]) {
				sum.add(s)
			}
		}
		if !w.same(sum) {
			md = append(md, fmt.Sprintf("  model %s called by %s\n    expected: %s\n    got:      %s (sum of the uses edges of its agents)", dst, svcLabel(caller), w, sum))
		}
	}
	group("model calls", fmt.Sprintf("%d expected", nModels), md)

	// Entities: those of the resources and the ends of the expected edges.
	wantEnts := map[string]bool{}
	for e := range want.resources {
		wantEnts[e] = true
	}
	for k := range want.edges {
		wantEnts[k.src], wantEnts[k.dst] = true, true
	}
	ed := append([]string{}, docBad...)
	for e := range wantEnts {
		if _, ok := got.labels[e]; !ok {
			ed = append(ed, "  missing entity "+e)
		}
	}
	for e := range got.labels {
		if !wantEnts[e] {
			ed = append(ed, "  extra entity "+e)
		}
	}
	group("entities", fmt.Sprintf("%d expected, %d got", len(wantEnts), len(got.labels)), ed)

	// Times of the entities the resources make: first_ns is the earliest span
	// start of the resources that carry it; last_ns is the latest end, so at or
	// after their latest span start.
	var td []string
	for l, t := range want.times {
		g, ok := got.labels[l]
		if !ok {
			continue
		}
		if g.first != t[0] {
			td = append(td, fmt.Sprintf("  entity %s first_ns\n    expected: %d (earliest span start)\n    got:      %d", l, t[0], g.first))
		}
		if g.last < t[1] {
			td = append(td, fmt.Sprintf("  entity %s last_ns\n    expected: at least %d (latest span start)\n    got:      %d", l, t[1], g.last))
		}
	}
	group("entity times", fmt.Sprintf("%d entities", len(want.times)), td)

	// Examples: 1 to 3 distinct trace ids on every edge with calls.
	var xd []string
	for k, ids := range got.examples {
		seen := map[string]bool{}
		for _, id := range ids {
			seen[id] = true
		}
		if (got.edges[k].calls > 0 && (len(ids) < 1 || len(ids) > 3)) || len(seen) != len(ids) {
			xd = append(xd, fmt.Sprintf("  edge %s -%s-> %s\n    expected: 1 to 3 distinct example trace ids\n    got:      %v", k.src, k.kind, k.dst, ids))
		}
	}
	group("examples", fmt.Sprintf("%d edges", len(got.examples)), xd)

	// The entities route lists what the graph answer holds.
	var rd []string
	ents, entBad := parseAnswer(entities)
	rd = append(rd, entBad...)
	for e := range got.labels {
		if _, ok := ents.labels[e]; !ok {
			rd = append(rd, "  /api/v1/entities lacks "+e)
		}
	}
	for e := range ents.labels {
		if _, ok := got.labels[e]; !ok {
			rd = append(rd, "  /api/v1/entities has, and /api/v1/graph lacks, "+e)
		}
	}
	if entities["covered_from_ns"] != graph["covered_from_ns"] {
		rd = append(rd, fmt.Sprintf("  covered_from_ns differs: graph %v, entities %v", graph["covered_from_ns"], entities["covered_from_ns"]))
	}
	for _, n := range stableCounts {
		if asObj(entities["counts"])[n] != asObj(graph["counts"])[n] {
			rd = append(rd, fmt.Sprintf("  counts.%s differs: graph %v, entities %v", n, asObj(graph["counts"])[n], asObj(entities["counts"])[n]))
		}
	}
	if entities["truncated"] != false {
		rd = append(rd, "  /api/v1/entities is truncated")
	}
	group("entities route", fmt.Sprintf("%d entities", len(ents.labels)), rd)

	// The counters and flags.
	var cd []string
	odd, counts := asObj(truth["oddities"]), asObj(graph["counts"])
	diff := func(name string, have, want any) {
		if num(have) != num(want) || text(have) == "" {
			cd = append(cd, fmt.Sprintf("  %s\n    expected: %v\n    got:      %v", name, want, have))
		}
	}
	diff("parent_missing (truth: missing_parent_spans)", counts["parent_missing"], odd["missing_parent_spans"])
	diff("traces", counts["traces"], odd["traces"])
	diff("spans", counts["spans"], odd["spans"])
	for _, n := range []string{"unnamed_calls", "unreadable_attrs", "traces_over_cap"} {
		diff(n, counts[n], json.Number("0"))
	}
	// A copy that reaches the same part as its twin is dropped by the flush,
	// and one dropped by a merge is gone before the walk: the walk sees at
	// most as many as were sent.
	if num(counts["duplicates_dropped"]) > num(odd["duplicate_sends"]) {
		cd = append(cd, fmt.Sprintf("  duplicates_dropped %v is over duplicate_sends %v", counts["duplicates_dropped"], odd["duplicate_sends"]))
	}
	if graph["complete"] != true {
		cd = append(cd, fmt.Sprintf("  complete\n    expected: true\n    got:      %v", graph["complete"]))
	}
	if graph["truncated"] != false {
		cd = append(cd, fmt.Sprintf("  truncated\n    expected: false\n    got:      %v", graph["truncated"]))
	}
	if graph["covered_from_ns"] != graph["from_ns"] {
		cd = append(cd, fmt.Sprintf("  covered_from_ns\n    expected: %v (from_ns)\n    got:      %v", graph["from_ns"], graph["covered_from_ns"]))
	}
	group("counters", "traces, spans, parent_missing, flags", cd)
	return out, allEqual
}

// stableCounts are the counts two reads of one state agree on; the others
// (split traces and reads) depend on when a flush or a merge happened.
var stableCounts = []string{"traces", "spans", "parent_missing", "unnamed_calls", "unreadable_attrs", "traces_over_cap"}

func decode(r io.Reader) (obj, error) {
	d := json.NewDecoder(r)
	d.UseNumber()
	var o obj
	return o, d.Decode(&o)
}

// fetch asks a route; a 503 (the server runs one graph query at a time) is
// asked again after a second, up to ten times.
func fetch(addr, path string) (obj, error) {
	c := &http.Client{Timeout: 120 * time.Second}
	for try := 0; ; try++ {
		resp, err := c.Get("http://" + addr + path)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode == http.StatusServiceUnavailable && try < 10 {
			resp.Body.Close()
			time.Sleep(time.Second)
			continue
		}
		o, err := decode(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("GET %s: status %d", path, resp.StatusCode)
		}
		return o, err
	}
}

// graphMain returns the exit code: 0 equal, 1 different, 2 could not compare.
func graphMain(addr, truthPath string, from, to int64) int {
	raw, err := os.Open(truthPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	truth, err := decode(raw)
	raw.Close()
	if err != nil {
		fmt.Fprintln(os.Stderr, "truth file:", err)
		return 2
	}
	tr := asObj(truth["time_range"])
	if from == 0 {
		from = num(tr["first_span_start_unix_nano"]) - 1_000_000_000
	}
	if to == 0 {
		to = num(tr["last_span_end_unix_nano"]) + 1_000_000_000
	}
	q := fmt.Sprintf("?from=%d&to=%d&limit=10000", from, to)
	g, err := fetch(addr, "/api/v1/graph"+q)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	e, err := fetch(addr, "/api/v1/entities"+q)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	c := asObj(g["counts"])
	fmt.Printf("range %d to %d: %d entities, %d edges\n", from, to, len(asList(g["entities"])), len(asList(g["edges"])))
	fmt.Printf("counts: traces %v spans %v split_traces %v split_reads %v evicted_reads %v duplicates_dropped %v parent_missing %v\n",
		c["traces"], c["spans"], c["split_traces"], c["split_reads"], c["evicted_reads"], c["duplicates_dropped"], c["parent_missing"])
	lines, ok := compareGraph(g, e, truth)
	for _, l := range lines {
		fmt.Println(l)
	}
	if !ok {
		fmt.Println("NOT EQUAL")
		return 1
	}
	fmt.Println("EQUAL")
	return 0
}

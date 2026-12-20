package main

import (
	"os"
	"strings"
	"testing"
)

const truthJSON = `{
 "calls": [
  {"caller":{"namespace":"shop","name":"gateway"},"callee":{"service":{"namespace":"shop","name":"orders"}},"calls":2,"errors":1,"duration_sum_ns":30,"duration_max_ns":20,"examples":["t1"]},
  {"caller":{"namespace":"shop","name":"gateway"},"callee":{"external":{"peer.service":"pay"}},"calls":1,"errors":0,"duration_sum_ns":5,"duration_max_ns":5},
  {"caller":{"namespace":"shop","name":"gateway"},"callee":{"external":{"server.address":"x.example","server.port":"443","server.service.name":"pay"}},"calls":2,"errors":0,"duration_sum_ns":10,"duration_max_ns":7},
  {"caller":{"namespace":"shop","name":"gateway"},"callee":{"external":{"server.address":"API.example","server.port":"443"}},"calls":1,"errors":0,"duration_sum_ns":4,"duration_max_ns":4},
  {"caller":{"namespace":"shop","name":"gateway"},"callee":{"external":{"net.peer.name":"api.example","net.peer.port":"443"}},"calls":2,"errors":0,"duration_sum_ns":6,"duration_max_ns":3},
  {"caller":{"namespace":"shop","name":"orders"},"callee":{"model":{"provider":"p","request_model":"m"}},"calls":3,"errors":0,"duration_sum_ns":9,"duration_max_ns":4,"examples":["t1"]}
 ],
 "agents": {
  "invocations": [{"service":{"namespace":"shop","name":"orders"},"agent":"planner","invocations":1}],
  "tool_calls": [],
  "chat_calls": [{"service":{"namespace":"shop","name":"orders"},"agent":"planner","provider":"p","model":"m","calls":3}],
  "agent_calls": []
 },
 "resources": [
  {"first_span_start_unix_nano":110,"last_span_start_unix_nano":150,"attributes":{"service.namespace":"shop","service.name":"gateway","host.name":"Node-A"}},
  {"first_span_start_unix_nano":105,"last_span_start_unix_nano":160,"attributes":{"service.namespace":"shop","service.name":"orders","host.name":"node-a"}}
 ],
 "oddities": {"traces":5,"spans":20,"missing_parent_spans":1,"duplicate_sends":1}
}`

const entsJSON = `[
 {"id":"e1","type":"service","key":{"service.namespace":"shop","service.name":"gateway"},"first_ns":110,"last_ns":170},
 {"id":"e2","type":"service","key":{"service.namespace":"shop","service.name":"orders"},"first_ns":105,"last_ns":161},
 {"id":"e3","type":"external","key":{"server.service.name":"pay"}},
 {"id":"e4","type":"external","key":{"server.address":"api.example","server.port":"443"}},
 {"id":"e5","type":"host","key":{"host.name":"node-a"},"first_ns":105,"last_ns":170},
 {"id":"e6","type":"agent","key":{"service.namespace":"shop","service.name":"orders","gen_ai.agent.name":"planner"}},
 {"id":"e7","type":"model","key":{"gen_ai.provider.name":"p","gen_ai.request.model":"m"}}
]`

const edgesJSON = `[
 {"src":"e1","dst":"e2","type":"calls","calls":2,"errors":1,"duration_sum_ns":30,"duration_max_ns":20,"examples":["t1"]},
 {"src":"e1","dst":"e3","type":"calls","calls":3,"errors":0,"duration_sum_ns":15,"duration_max_ns":7,"examples":["t1","t2"]},
 {"src":"e1","dst":"e4","type":"calls","calls":3,"errors":0,"duration_sum_ns":10,"duration_max_ns":4,"examples":["t3"]},
 {"src":"e2","dst":"e6","type":"runs","calls":1,"errors":0,"duration_sum_ns":0,"duration_max_ns":0,"examples":["t1"]},
 {"src":"e6","dst":"e7","type":"uses","calls":3,"errors":0,"duration_sum_ns":9,"duration_max_ns":4,"examples":["t1"]},
 {"src":"e1","dst":"e5","type":"on"},
 {"src":"e2","dst":"e5","type":"on"}
]`

const countsJSON = `{"traces":5,"spans":20,"split_traces":2,"parent_missing":1,"duplicates_dropped":0,"unnamed_calls":0,"unreadable_attrs":0,"traces_over_cap":0}`

func graphJSON(ents, edges, counts string) string {
	return `{"from_ns":100,"to_ns":200,"covered_from_ns":100,"complete":true,"truncated":false,"entities":` + ents +
		`,"edges":` + edges + `,"counts":` + counts + `}`
}

func mustDecode(t *testing.T, s string) obj {
	t.Helper()
	o, err := decode(strings.NewReader(s))
	if err != nil {
		t.Fatal(err)
	}
	return o
}

// run compares a graph document (the entities route gets the same entities)
// with a truth, and returns the output and the verdict.
func run(t *testing.T, graph, truth string) (string, bool) {
	t.Helper()
	g := mustDecode(t, graph)
	e := mustDecode(t, `{"covered_from_ns":100,"truncated":false,"entities":`+entsJSON+`,"counts":`+countsJSON+`}`)
	lines, ok := compareGraph(g, e, mustDecode(t, truth))
	return strings.Join(lines, "\n"), ok
}

func mutate(t *testing.T, s, from, to string) string {
	t.Helper()
	if !strings.Contains(s, from) {
		t.Fatalf("no %q to replace", from)
	}
	return strings.Replace(s, from, to, 1)
}

func good() string { return graphJSON(entsJSON, edgesJSON, countsJSON) }

func TestEqual(t *testing.T) {
	out, ok := run(t, good(), truthJSON)
	if !ok {
		t.Fatalf("a matching graph differs:\n%s", out)
	}
	if strings.Contains(out, "DIFFERS") || !strings.Contains(out, "calls edges") || !strings.Contains(out, "3 expected, 3 got: EQUAL") {
		t.Errorf("unexpected report:\n%s", out)
	}
}

func TestExtraEdgeFails(t *testing.T) {
	g := graphJSON(entsJSON, mutate(t, edgesJSON, `{"src":"e1","dst":"e5","type":"on"}`,
		`{"src":"e1","dst":"e5","type":"on"},{"src":"e2","dst":"e1","type":"calls","calls":1,"errors":0,"duration_sum_ns":1,"duration_max_ns":1}`), countsJSON)
	out, ok := run(t, g, truthJSON)
	if ok || !strings.Contains(out, "extra edge") || !strings.Contains(out, "calls edges") {
		t.Errorf("an extra edge was not reported (ok=%v):\n%s", ok, out)
	}
}

func TestMissingEdgeFails(t *testing.T) {
	g := graphJSON(entsJSON, mutate(t, edgesJSON, `{"src":"e1","dst":"e2","type":"calls","calls":2,"errors":1,"duration_sum_ns":30,"duration_max_ns":20,"examples":["t1"]},`, ""), countsJSON)
	out, ok := run(t, g, truthJSON)
	if ok || !strings.Contains(out, "missing edge") {
		t.Errorf("a missing edge was not reported (ok=%v):\n%s", ok, out)
	}
}

func TestWrongNumbersFail(t *testing.T) {
	for _, c := range []struct{ from, to string }{
		{`"duration_sum_ns":30`, `"duration_sum_ns":31`},
		{`"duration_max_ns":20`, `"duration_max_ns":21`},
		{`"errors":1`, `"errors":0`},
		{`"calls":2,"errors":1`, `"calls":3,"errors":1`},
	} {
		out, ok := run(t, graphJSON(entsJSON, mutate(t, edgesJSON, c.from, c.to), countsJSON), truthJSON)
		if ok || !strings.Contains(out, "expected: calls 2 errors 1 duration_sum_ns 30 duration_max_ns 20") {
			t.Errorf("%s to %s was not reported (ok=%v):\n%s", c.from, c.to, ok, out)
		}
	}
	// the untimed edges are compared by calls only
	out, ok := run(t, graphJSON(entsJSON, mutate(t, edgesJSON, `"type":"runs","calls":1`, `"type":"runs","calls":2`), countsJSON), truthJSON)
	if ok || !strings.Contains(out, "runs edges") || !strings.Contains(out, "got:      calls 2") {
		t.Errorf("a wrong runs count was not reported (ok=%v):\n%s", ok, out)
	}
}

func TestExternalFolding(t *testing.T) {
	x, err := expected(mustDecode(t, truthJSON))
	if err != nil {
		t.Fatal(err)
	}
	var ext []string
	for k, s := range x.edges {
		if strings.HasPrefix(k.dst, "external{") {
			ext = append(ext, k.dst)
			if k.dst == `external{server.service.name=pay}` && (s.calls != 3 || s.sum != 15 || s.max != 7) {
				t.Errorf("the named external is %v", s)
			}
			if k.dst == `external{server.address=api.example,server.port=443}` && (s.calls != 3 || s.sum != 10 || s.max != 4) {
				t.Errorf("the address external is %v", s)
			}
		}
	}
	if len(ext) != 2 {
		t.Errorf("four variants should fold into two nodes, got %v", ext)
	}
	// a graph that keeps the address variants apart differs
	split := mutate(t, entsJSON, `{"id":"e5"`, `{"id":"e8","type":"external","key":{"server.address":"api.example"}},{"id":"e5"`)
	edges := mutate(t, edgesJSON, `{"src":"e1","dst":"e4","type":"calls","calls":3,"errors":0,"duration_sum_ns":10,"duration_max_ns":4,"examples":["t3"]}`,
		`{"src":"e1","dst":"e4","type":"calls","calls":1,"errors":0,"duration_sum_ns":4,"duration_max_ns":4},{"src":"e1","dst":"e8","type":"calls","calls":2,"errors":0,"duration_sum_ns":6,"duration_max_ns":3}`)
	out, ok := run(t, graphJSON(split, edges, countsJSON), truthJSON)
	if ok || !strings.Contains(out, "extra entity external{server.address=api.example}") {
		t.Errorf("unfolded externals were not reported (ok=%v):\n%s", ok, out)
	}
}

func TestModelCallsUnderAgents(t *testing.T) {
	// the truth counts the model call by the caller service; the uses edge is by agent
	g := graphJSON(entsJSON, mutate(t, edgesJSON, `"type":"uses","calls":3,"errors":0,"duration_sum_ns":9`, `"type":"uses","calls":3,"errors":0,"duration_sum_ns":10`), countsJSON)
	out, ok := run(t, g, truthJSON)
	if ok || !strings.Contains(out, "model model{") || !strings.Contains(out, "duration_sum_ns 9") {
		t.Errorf("a wrong model sum was not reported (ok=%v):\n%s", ok, out)
	}
	// an agent of another service does not count
	other := mutate(t, entsJSON, `"service.name":"orders","gen_ai.agent.name"`, `"service.name":"billing","gen_ai.agent.name"`)
	out, ok = run(t, graphJSON(other, edgesJSON, countsJSON), truthJSON)
	if ok || !strings.Contains(out, "model model{") {
		t.Errorf("the uses edge of another service's agent was counted (ok=%v):\n%s", ok, out)
	}
}

func TestEntitiesAndCounters(t *testing.T) {
	out, ok := run(t, graphJSON(mutate(t, entsJSON, `{"id":"e5"`, `{"id":"e9","type":"host","key":{"host.name":"other"}},{"id":"e5"`), edgesJSON, countsJSON), truthJSON)
	if ok || !strings.Contains(out, "extra entity host{host.name=other}") {
		t.Errorf("an extra entity was not reported (ok=%v):\n%s", ok, out)
	}
	for _, c := range []struct{ from, to, want string }{
		{`"parent_missing":1`, `"parent_missing":2`, "parent_missing"},
		{`"traces":5`, `"traces":4`, "traces"},
		{`"spans":20`, `"spans":21`, "spans"},
		{`"unnamed_calls":0`, `"unnamed_calls":1`, "unnamed_calls"},
		{`"traces_over_cap":0`, `"traces_over_cap":1`, "traces_over_cap"},
	} {
		out, ok := run(t, graphJSON(entsJSON, edgesJSON, mutate(t, countsJSON, c.from, c.to)), truthJSON)
		if ok || !strings.Contains(out, c.want) || !strings.Contains(out, "counters") {
			t.Errorf("%s was not reported (ok=%v):\n%s", c.from, ok, out)
		}
	}
	for _, c := range []struct{ from, to string }{
		{`"complete":true`, `"complete":false`},
		{`"covered_from_ns":100`, `"covered_from_ns":120`},
		{`"truncated":false`, `"truncated":true`},
	} {
		out, ok := run(t, mutate(t, good(), c.from, c.to), truthJSON)
		if ok {
			t.Errorf("%s was not reported:\n%s", c.from, out)
		}
	}
}

func TestEntitiesRouteMustAgree(t *testing.T) {
	g := mustDecode(t, good())
	e := mustDecode(t, `{"covered_from_ns":100,"truncated":false,"entities":`+mutate(t, entsJSON, `{"id":"e7","type":"model","key":{"gen_ai.provider.name":"p","gen_ai.request.model":"m"}}`, `{"id":"e7","type":"model","key":{"gen_ai.provider.name":"q","gen_ai.request.model":"m"}}`)+`,"counts":`+countsJSON+`}`)
	lines, ok := compareGraph(g, e, mustDecode(t, truthJSON))
	out := strings.Join(lines, "\n")
	if ok || !strings.Contains(out, "/api/v1/entities lacks model{") {
		t.Errorf("a different entity list was not reported (ok=%v):\n%s", ok, out)
	}
}

func TestDoctoredTruthFails(t *testing.T) {
	out, ok := run(t, good(), mutate(t, truthJSON, `"calls":2,"errors":1`, `"calls":92,"errors":1`))
	if ok || !strings.Contains(out, "expected: calls 92") {
		t.Errorf("a doctored truth was not reported (ok=%v):\n%s", ok, out)
	}
}

func TestEmptyGraphAgainstTruth(t *testing.T) {
	empty := `{"from_ns":100,"to_ns":200,"covered_from_ns":100,"complete":true,"truncated":false,"entities":[],"edges":[],"counts":{"traces":0,"spans":0,"parent_missing":0,"unnamed_calls":0,"unreadable_attrs":0,"traces_over_cap":0}}`
	if _, ok := run(t, empty, truthJSON); ok {
		t.Error("an empty graph equals a truth with data")
	}
}

// The truth file the server's own test uses maps without error, and its
// external callees fold into two nodes.
func TestFixtureTruthMaps(t *testing.T) {
	f, err := os.Open("../../crates/server/tests/fixtures/topology/truth.json")
	if err != nil {
		t.Skip("no fixture:", err)
	}
	defer f.Close()
	truth, err := decode(f)
	if err != nil {
		t.Fatal(err)
	}
	x, err := expected(truth)
	if err != nil {
		t.Fatal(err)
	}
	ext := map[string]bool{}
	kinds := map[string]bool{}
	for k := range x.edges {
		kinds[k.kind] = true
		if strings.HasPrefix(k.dst, "external{") {
			ext[k.dst] = true
		}
	}
	if len(ext) != 2 || len(kinds) != len(edgeKinds) {
		t.Errorf("%d external nodes, edge kinds %v", len(ext), kinds)
	}
}

func TestEntityTimesAndExamples(t *testing.T) {
	for _, c := range []struct{ from, to, want string }{
		{`"first_ns":110`, `"first_ns":111`, "first_ns"},
		{`"last_ns":161`, `"last_ns":159`, "last_ns"},
	} {
		out, ok := run(t, graphJSON(mutate(t, entsJSON, c.from, c.to), edgesJSON, countsJSON), truthJSON)
		if ok || !strings.Contains(out, c.want) || !strings.Contains(out, "entity times") {
			t.Errorf("%s was not reported (ok=%v):\n%s", c.from, ok, out)
		}
	}
	for _, to := range []string{`"examples":[]`, `"examples":["t1","t2","t3","t4"]`, `"examples":["t1","t1"]`} {
		out, ok := run(t, graphJSON(entsJSON, mutate(t, edgesJSON, `"examples":["t1","t2"]`, to), countsJSON), truthJSON)
		if ok || !strings.Contains(out, "1 to 3 distinct") {
			t.Errorf("%s was not reported (ok=%v):\n%s", to, ok, out)
		}
	}
}

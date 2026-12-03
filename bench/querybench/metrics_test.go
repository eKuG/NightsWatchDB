package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// metricStub serves replies of the specified shape. fault names a kind of
// reply to break: "buckets", "null", "groups", "json", "empty" or "400".
type metricStub struct {
	mu    sync.Mutex
	paths []string
	reqs  []url.Values
	fault string
	// hosts is the number of groups a grouped query returns.
	hosts int
}

func (s *metricStub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	s.mu.Lock()
	s.paths = append(s.paths, r.URL.Path)
	s.reqs = append(s.reqs, q)
	s.mu.Unlock()
	if s.fault == "400" {
		w.WriteHeader(400)
		fmt.Fprint(w, `{"error":"`+strings.Repeat("x", 300)+`"}`)
		return
	}
	if s.fault == "json" {
		fmt.Fprint(w, `{"metrics":[`)
		return
	}
	switch r.URL.Path {
	case "/api/v1/metrics":
		if s.fault == "empty" {
			fmt.Fprint(w, `{"metrics":[]}`)
			return
		}
		fmt.Fprint(w, `{"metrics":[{"name":"system.memory.usage","kind":"gauge","unit":"By","points":10,"series_max":4},`+
			`{"name":"system.network.io","kind":"sum","temporality":"cumulative","monotonic":true,"unit":"By","points":10,"series_max":6}]}`)
	case "/api/v1/metrics/series":
		if s.fault == "empty" {
			fmt.Fprint(w, `{"series":[]}`)
			return
		}
		fmt.Fprint(w, `{"series":[{"id":"0c5e7a9f3b1d4e2a8f6c0b7d9e1a3c5f","resource":{"service.name":"tracegen.genai"},`+
			`"scope":{"attributes":{}},"attributes":{"gen_ai.token.type":"input"}}]}`)
	case "/api/v1/metrics/query":
		from, _ := strconv.ParseInt(q.Get("from"), 10, 64)
		to, _ := strconv.ParseInt(q.Get("to"), 10, 64)
		step, _ := strconv.ParseInt(q.Get("step"), 10, 64)
		n := int((to - from + step - 1) / step)
		if s.fault == "buckets" {
			n--
		}
		vals := make([]string, n)
		for i := range vals {
			vals[i] = "1.5"
			if s.fault == "null" {
				vals[i] = "null"
			}
		}
		by, key := "[]", "{}"
		groups := 1
		if b := q.Get("by"); b != "" {
			by = `["` + b + `"]`
			groups = max(s.hosts, 1)
		}
		if s.fault == "groups" {
			groups = groupLimit + 1
		}
		var gs []string
		for g := 0; g < groups; g++ {
			if b := q.Get("by"); b != "" {
				key = fmt.Sprintf(`{"%s":"v%d"}`, b, g)
			}
			gs = append(gs, fmt.Sprintf(`{"key":%s,"series":1,"values":[%s],"incompatible":[]}`, key, strings.Join(vals, ",")))
		}
		fmt.Fprintf(w, `{"name":%q,"kind":"gauge","unit":"By","fn":%q,"step":%d,"from":%d,"to":%d,"by":%s,"groups":[%s],"points_read":7}`,
			q.Get("name"), q.Get("fn"), step, from, to, by, strings.Join(gs, ","))
	case "/api/v1/metrics/exemplars":
		if s.fault == "empty" {
			fmt.Fprint(w, `{"exemplars":[],"truncated":false}`)
			return
		}
		fmt.Fprint(w, `{"exemplars":[{"series":"0c5e7a9f3b1d4e2a8f6c0b7d9e1a3c5f","point_time":2,"time":1,"value":0.84,`+
			`"trace_id":"5b8efff798038103d269b633813fc60c","span_id":"eee19b7ec3c1b174","attributes":{}},`+
			`{"series":"1a2b3c4d5e6f708192a3b4c5d6e7f809","point_time":2,"$unparsed":"Cgr/AQ=="}],"truncated":false}`)
	default:
		http.NotFound(w, r)
	}
}

func runStub(fault string, seed int64, warm, n int) (*metricStub, []kindResult) {
	s := &metricStub{fault: fault, hosts: 38}
	srv := httptest.NewServer(s)
	defer srv.Close()
	c := &client{base: srv.URL, http: srv.Client()}
	const from = 1767225600000000000
	return s, runMetrics(c, newMetricParams(seed, from, from+25*3600*1e9), warm, n, 1)
}

var metricKinds = []string{"metrics_list", "metrics_series", "metrics_last", "metrics_rate", "metrics_quantile", "metrics_exemplars"}

func TestMetricKindsSendSpecifiedRequests(t *testing.T) {
	const from = int64(1767225600000000000)
	s, got := runStub("", 1, 1, 3)
	if len(got) != 6 {
		t.Fatalf("%d kinds", len(got))
	}
	for i, k := range got {
		if k.Kind != metricKinds[i] || k.Count != 3 || k.Errors != 0 || k.Results == 0 {
			t.Errorf("%+v", k)
		}
	}
	if got[3].Results != 3*38 || got[2].Results != 3 {
		t.Errorf("rate groups %d, last groups %d", got[3].Results, got[2].Results)
	}
	// Four requests (one warm-up, three timed) per kind, in kind order.
	wantPath := []string{"", "/series", "/query", "/query", "/query", "/exemplars"}
	for i, k := range metricKinds {
		for j := 0; j < 4; j++ {
			q := s.reqs[i*4+j]
			if s.paths[i*4+j] != "/api/v1/metrics"+wantPath[i] {
				t.Fatalf("%s: path %s", k, s.paths[i*4+j])
			}
			f, _ := strconv.ParseInt(q.Get("from"), 10, 64)
			to, _ := strconv.ParseInt(q.Get("to"), 10, 64)
			switch k {
			case "metrics_list", "metrics_series":
				if f != from || to != from+25*3600e9 || q.Get("limit") != "1000" {
					t.Errorf("%s: %v", k, q)
				}
			case "metrics_exemplars":
				if to-f != 300e9 || (f-from)%60e9 != 0 || to > from+24*3600e9 {
					t.Errorf("%s: range %d to %d", k, f, to)
				}
			default:
				if to-f != 3600e9 || (f-from)%60e9 != 0 || f < from || to > from+24*3600e9 || q.Get("step") != "60000000000" {
					t.Errorf("%s: range %d to %d, step %s", k, f, to, q.Get("step"))
				}
			}
		}
	}
	want := []url.Values{
		nil,
		{"name": {"gen_ai.client.token.usage"}, "kind": {"histogram"}, "unit": {"{token}"}, "temporality": {"cumulative"}, "monotonic": {"false"}},
		{"name": {"system.memory.usage"}, "kind": {"gauge"}, "unit": {"By"}, "monotonic": {"false"}, "fn": {"last"}},
		{"name": {"system.network.io"}, "kind": {"sum"}, "unit": {"By"}, "temporality": {"cumulative"}, "monotonic": {"true"}, "fn": {"rate"},
			"by": {"host.name"}, "attr.cloud.region": {"us-east-1"}},
		{"name": {"gen_ai.client.operation.duration"}, "kind": {"histogram"}, "unit": {"s"}, "temporality": {"cumulative"}, "monotonic": {"false"},
			"fn": {"quantile"}, "q": {"0.99"}, "by": {"gen_ai.request.model"}},
		{"name": {"gen_ai.client.operation.duration"}, "kind": {"histogram"}, "unit": {"s"}, "temporality": {"cumulative"}, "monotonic": {"false"}},
	}
	for i, k := range metricKinds {
		q := s.reqs[i*4]
		for key, v := range want[i] {
			if q.Get(key) != v[0] {
				t.Errorf("%s: %s = %q, want %q", k, key, q.Get(key), v[0])
			}
		}
		for key := range q {
			if _, ok := want[i][key]; !ok && key != "from" && key != "to" && key != "limit" && key != "step" {
				t.Errorf("%s: unexpected parameter %s", k, key)
			}
		}
	}
}

func TestMetricParametersAreDeterministic(t *testing.T) {
	a, _ := runStub("", 7, 2, 4)
	b, _ := runStub("", 7, 2, 4)
	c, _ := runStub("", 8, 2, 4)
	same := func(x, y *metricStub) bool {
		for i := range x.reqs {
			if x.reqs[i].Encode() != y.reqs[i].Encode() {
				return false
			}
		}
		return true
	}
	if !same(a, b) {
		t.Error("the same seed gave different requests")
	}
	if same(a, c) {
		t.Error("another seed gave the same requests")
	}
}

func TestMetricChecksFailOnBadReplies(t *testing.T) {
	cases := []struct {
		fault string
		kinds []string // the kinds whose replies the fault breaks
	}{
		{"buckets", []string{"metrics_last", "metrics_rate", "metrics_quantile"}},
		{"null", []string{"metrics_last", "metrics_rate", "metrics_quantile"}},
		{"groups", []string{"metrics_last", "metrics_rate", "metrics_quantile"}},
		{"json", metricKinds},
		{"empty", []string{"metrics_list", "metrics_series", "metrics_exemplars"}},
	}
	for _, c := range cases {
		_, got := runStub(c.fault, 1, 0, 2)
		for _, k := range got {
			want := 0
			for _, f := range c.kinds {
				if f == k.Kind {
					want = 2
				}
			}
			if k.Errors != want {
				t.Errorf("%s fault, %s: %d errors, want %d", c.fault, k.Kind, k.Errors, want)
			}
			if want > 0 && k.FirstError == "" {
				t.Errorf("%s fault, %s: no message kept", c.fault, k.Kind)
			}
		}
	}
}

func TestMetricClientErrorKeepsServerMessage(t *testing.T) {
	_, got := runStub("400", 1, 0, 2)
	for _, k := range got {
		if k.Errors != 2 || !strings.Contains(k.FirstError, "status 400") || !strings.Contains(k.FirstError, "xxxx") {
			t.Errorf("%+v", k)
		}
		if len(k.FirstError) > 300 {
			t.Errorf("%s: message not truncated (%d bytes)", k.Kind, len(k.FirstError))
		}
	}
}

func TestMetricQueryRejectsOtherRequestEcho(t *testing.T) {
	w := queryShape{name: "m", fn: "last", from: 0, to: 120, step: 60}
	ok := `{"name":"m","fn":"last","step":60,"from":0,"to":120,"by":[],"groups":[{"key":{},"series":1,"values":[1,null],"incompatible":[]}],"points_read":1}`
	if err := checkQuery(w)([]byte(ok)); err != nil {
		t.Fatal(err)
	}
	bad := strings.Replace(ok, `"step":60`, `"step":30`, 1)
	if checkQuery(w)([]byte(bad)) == nil {
		t.Error("a reply with another step passed")
	}
}

func TestMetricQueryNeedsACellThatHoldsANumber(t *testing.T) {
	w := queryShape{name: "m", fn: "quantile", from: 0, to: 120, step: 60}
	reply := func(values string) []byte {
		return []byte(`{"name":"m","fn":"quantile","step":60,"from":0,"to":120,"by":[],"groups":[{"key":{},"series":1,"values":[` +
			values + `],"incompatible":[]}],"points_read":1}`)
	}
	if err := checkQuery(w)(reply(`0.5,"NaN"`)); err != nil {
		t.Fatal(err)
	}
	for _, values := range []string{`null,null`, `"NaN","NaN"`, `"+Inf",null`} {
		if checkQuery(w)(reply(values)) == nil {
			t.Errorf("a reply with the cells %s passed", values)
		}
	}
}

package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"
)

// logStub serves the frozen shape of /api/v1/logs: pages of two records, a
// `next` cursor while there are more pages than the request has followed, and
// a 500 for the service named "broken".
type logStub struct {
	mu     sync.Mutex
	pages  int // pages available in total
	params []url.Values
}

func (s *logStub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	s.mu.Lock()
	s.params = append(s.params, q)
	s.mu.Unlock()
	if r.URL.Path != "/api/v1/logs" || q.Get("service") == "broken" {
		http.Error(w, "boom", 500)
		return
	}
	page := 1
	if b := q.Get("before"); b != "" {
		page, _ = strconv.Atoi(b)
	}
	next := ""
	if page < s.pages {
		next = fmt.Sprintf(`,"next":"%d"`, page+1)
	}
	fmt.Fprintf(w, `{"logs":[{"key":"1.%d.0","time_ns":1,"time_unix_nano":1,"observed_time_unix_nano":1,"severity_number":9,"service_name":"svc-a"},`+
		`{"key":"1.%d.1","time_ns":1,"time_unix_nano":1,"observed_time_unix_nano":1,"severity_number":9,"service_name":"svc-a"}]%s}`, page, page, next)
}

func stubClient(s *logStub) (*client, func()) {
	srv := httptest.NewServer(s)
	return &client{base: srv.URL, http: srv.Client()}, srv.Close
}

var testLogParams = logParams{Service: "svc-a", TraceIDs: []string{"aa", "bb"}, Word: "timeout", Phrase: "pool size"}

func TestLogKindsSendExpectedParameters(t *testing.T) {
	s := &logStub{pages: 1}
	c, stop := stubClient(s)
	defer stop()
	got := runLogs(c, testLogParams, 100, 200, 0, 2, 1)
	if len(got) != 7 {
		t.Fatalf("%d kinds", len(got))
	}
	want := []struct {
		kind  string
		extra map[string]string
	}{
		{"logs_newest", nil},
		{"logs_service", map[string]string{"service": "svc-a"}},
		{"logs_errors", map[string]string{"severity_min": "ERROR"}},
		{"logs_trace", map[string]string{"trace_id": "aa"}},
		{"logs_word", map[string]string{"q": "timeout"}},
		{"logs_phrase", map[string]string{"q": `"pool size"`}},
		{"logs_page10", nil},
	}
	for i, w := range want {
		k := got[i]
		if k.Kind != w.kind || k.Count != 2 || k.Errors != 0 || k.Results != 4 {
			t.Errorf("%+v, want kind %s with 2 requests, no errors, 4 records", k, w.kind)
		}
		q := s.params[i*2] // two requests per kind, one page each
		if q.Get("from") != "100" || q.Get("to") != "200" || q.Get("limit") != "100" {
			t.Errorf("%s: from/to/limit = %v", w.kind, q)
		}
		for key, v := range q {
			if key == "from" || key == "to" || key == "limit" {
				continue
			}
			if w.extra[key] != v[0] {
				t.Errorf("%s: unexpected parameter %s=%v", w.kind, key, v)
			}
		}
		for key, v := range w.extra {
			if q.Get(key) != v {
				t.Errorf("%s: %s = %q, want %q", w.kind, key, q.Get(key), v)
			}
		}
	}
	// logs_trace goes through the given trace ids.
	if s.params[7].Get("trace_id") != "bb" {
		t.Errorf("second logs_trace request used %q", s.params[7].Get("trace_id"))
	}
}

func TestLogPagingFollowsNext(t *testing.T) {
	s := &logStub{pages: 50}
	c, stop := stubClient(s)
	defer stop()
	got := runLogs(c, testLogParams, 1, 2, 0, 1, 1)
	// 6 single-page kinds, then ten pages.
	if len(s.params) != 6+pagesDeep {
		t.Fatalf("%d requests, want %d", len(s.params), 6+pagesDeep)
	}
	for i := 0; i < pagesDeep; i++ {
		q := s.params[6+i]
		wantBefore := ""
		if i > 0 {
			wantBefore = strconv.Itoa(i + 1)
		}
		if q.Get("before") != wantBefore {
			t.Errorf("page %d: before = %q, want %q", i+1, q.Get("before"), wantBefore)
		}
	}
	// The timed page is the tenth: it holds the records of page 10.
	if k := got[6]; k.Kind != "logs_page10" || k.Results != 2 || k.Errors != 0 {
		t.Errorf("%+v", k)
	}
}

func TestLogPagingStopsWithoutNext(t *testing.T) {
	s := &logStub{pages: 3}
	c, stop := stubClient(s)
	defer stop()
	runLogs(c, testLogParams, 1, 2, 0, 1, 1)
	if n := len(s.params) - 6; n != 3 {
		t.Errorf("followed %d pages, want 3 (no next after the third)", n)
	}
}

func TestLogNon200IsAnError(t *testing.T) {
	s := &logStub{pages: 1}
	c, stop := stubClient(s)
	defer stop()
	in := testLogParams
	in.Service = "broken"
	for _, k := range runLogs(c, in, 1, 2, 1, 3, 2) {
		want := 0
		if k.Kind == "logs_service" {
			want = 3
		}
		if k.Errors != want {
			t.Errorf("%s: %d errors, want %d", k.Kind, k.Errors, want)
		}
	}
	// A page-10 run whose later page fails is an error too.
	bad := &client{base: "http://127.0.0.1:1", http: &http.Client{Timeout: time.Second}}
	for _, k := range runLogs(bad, testLogParams, 1, 2, 0, 1, 1) {
		if k.Errors != 1 {
			t.Errorf("%s against a dead server: %d errors", k.Kind, k.Errors)
		}
	}
}

func TestLogInputsFromSummary(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.json")
	body := `{"logs":{"sample_traces":[{"trace_id":"aa","logs":4},{"trace_id":"bb","logs":6}],` +
		`"sample_words":[{"text":"w1","records":9},{"text":"w2","records":5},{"text":"w3","records":1}],` +
		`"sample_phrase":{"text":"two words","records":3}}}`
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	p, err := logInputs(path, "svc", "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if p.Service != "svc" || len(p.TraceIDs) != 2 || p.TraceIDs[1] != "bb" || p.Word != "w2" || p.Phrase != "two words" {
		t.Errorf("%+v", p)
	}
	p, err = logInputs(path, "", "x,y,z", "other", "a b")
	if err != nil || len(p.TraceIDs) != 3 || p.Word != "other" || p.Phrase != "a b" {
		t.Errorf("flags must win: %+v %v", p, err)
	}
	if _, err := logInputs("", "", "", "", ""); err == nil {
		t.Error("expected an error without a word and phrase")
	}
}

func TestBusiestLogService(t *testing.T) {
	s := &logStub{pages: 1}
	c, stop := stubClient(s)
	defer stop()
	got, err := c.busiestLogService(1, 2)
	if err != nil || got != "svc-a" {
		t.Errorf("%q %v", got, err)
	}
	if q := s.params[0]; q.Get("limit") != "1000" || q.Get("from") != "1" || q.Get("to") != "2" {
		t.Errorf("%v", q)
	}
}

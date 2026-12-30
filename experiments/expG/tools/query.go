// The queries of each store, in that store's own interface, the reduction of
// each reply to the rows of the reference, the check and the timing.
package main

import (
	"bytes"
	"cmp"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/url"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

type rows = []map[string]string

// reply is what a request gives back: the answer in the reference's form, the
// number of rows the store returned, the bytes received and the time from
// sending the request to the last of them.
type reply struct {
	answer []string
	rows   int
	bytes  int
	wire   time.Duration
	facts  map[string]any // what the store says of its own work
}

// q is one kind of query. run sends request i (a trace id, a word, a time range;
// a kind without variants has one request).
type q struct {
	kind     string
	variants int
	text     func(i int) string
	run      func(i int) (reply, error)
	plan     func() (string, error) // the store's own account of request 0
	prepare  func() error           // run once before the first request, untimed
	want     string                 // key of the expected answer, when it is not kind
	check    func(got reply, want []string) string
	// main is the key of the answer by the rules of the reference, for a query
	// that the store answers by rules of its own: want is then the answer by
	// those rules, and how often the two agree is recorded.
	main string
	// scanned says that no text index of the store covers the question.
	scanned bool
	// cacheOff asks the timed requests a second time with the store's result
	// cache off.
	cacheOff bool
	// second forms of a question: a different answer or an error is recorded and
	// does not fail the run.
	second  bool
	missing string // why the store cannot express it
}

type store struct {
	name                 string
	run                  string // the kind of run: default or indexed
	ref                  *reference
	pg                   *pg
	base, user, password string
	http                 *http.Client
	list                 []q
	noCache              bool // ask OpenObserve not to use its result cache
}

func (s *store) do(method, path string, body []byte) (b []byte, r reply, err error) {
	req, err := http.NewRequest(method, s.base+path, bytes.NewReader(body))
	if err != nil {
		return nil, r, err
	}
	if s.user != "" {
		req.SetBasicAuth(s.user, s.password)
		req.Header.Set("Content-Type", "application/json")
	}
	start := time.Now()
	resp, err := s.http.Do(req)
	if err != nil {
		return nil, r, err
	}
	defer resp.Body.Close()
	b, err = io.ReadAll(resp.Body)
	r = reply{bytes: len(b), wire: time.Since(start), facts: map[string]any{}}
	if e := resp.Header.Get("Content-Encoding"); e != "" {
		r.facts["encoding"] = e
	}
	if err == nil && resp.StatusCode != 200 {
		err = fmt.Errorf("status %d: %.300s", resp.StatusCode, b)
	}
	return b, r, err
}

func decode(b []byte, v any) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	return d.Decode(v)
}

// text is a JSON value as the SQL protocol would give it: strings unquoted.
func text(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case json.Number:
		return x.String()
	}
	b, _ := json.Marshal(v)
	return string(b)
}

func textRows(l []map[string]any) rows {
	out := make(rows, len(l))
	for i, r := range l {
		m := make(map[string]string, len(r))
		for k, v := range r {
			if v != nil {
				m[k] = text(v)
			}
		}
		out[i] = m
	}
	return out
}

func f(s string) float64 { v, _ := strconv.ParseFloat(s, 64); return v }
func n(s string) int64 {
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		v = int64(f(s))
	}
	return v
}

// micros reads a time of the SQL protocol ("2026-01-01 00:00:00.123456[789]").
func micros(s string) int64 {
	t, err := time.Parse("2006-01-02 15:04:05.999999999", strings.TrimSuffix(strings.TrimSuffix(s, "+00"), "+0000"))
	if err != nil {
		return -1
	}
	return t.UnixMicro()
}

// sql is a query over the PostgreSQL protocol.
func (s *store) sql(kind string, variants int, textOf func(int) string, shape func(rows) []string) q {
	return q{kind: kind, variants: variants, text: textOf, run: func(i int) (reply, error) {
		l, size, wire, err := s.pg.query(textOf(i))
		if err != nil {
			return reply{}, err
		}
		return reply{answer: shape(l), rows: len(l), bytes: size, wire: wire}, nil
	}, plan: func() (string, error) { return s.explain("EXPLAIN ANALYZE VERBOSE " + textOf(0)) }}
}

func (s *store) explain(text string) (string, error) {
	l, _, _, err := s.pg.query(text)
	var b strings.Builder
	for _, x := range l {
		for _, k := range slices.Sorted(maps.Keys(x)) {
			fmt.Fprintf(&b, "%s: %s\n", k, x[k])
		}
	}
	return b.String(), err
}

// search is a query over OpenObserve's SQL search API, for the time range
// [from, to) in microseconds that span gives.
func (s *store) search(kind, stream string, variants int, textOf func(int) string, span func(int) (int64, int64), size int, shape func(rows) []string) q {
	path := "/api/default/_search?type=" + stream
	body := func(sql string, i, size int) []byte {
		from, to := span(i)
		b, _ := json.Marshal(map[string]any{"query": map[string]any{"sql": sql, "start_time": from, "end_time": to, "from": 0, "size": size}})
		return b
	}
	ask := func(b []byte) (rows, reply, error) {
		p := path
		if s.noCache {
			p += "&use_cache=false"
		}
		b, got, err := s.do("POST", p, b)
		if err != nil {
			return nil, got, err
		}
		var r map[string]any
		if err := decode(b, &r); err != nil {
			return nil, got, err
		}
		if r["is_partial"] == true {
			return nil, got, fmt.Errorf("partial result: %.300s", b)
		}
		for _, k := range []string{"took", "took_detail", "scan_files", "scan_records", "scan_size", "idx_scan_size", "cached_ratio", "result_cache_ratio"} {
			got.facts[k] = r[k]
		}
		var l []map[string]any
		hits, _ := r["hits"].([]any)
		for _, x := range hits {
			m, _ := x.(map[string]any)
			l = append(l, m)
		}
		return textRows(l), got, nil
	}
	return q{kind: kind, variants: variants, cacheOff: variants == 1,
		text: func(i int) string { return "POST " + path + " " + string(body(textOf(i), i, size)) },
		run: func(i int) (reply, error) {
			l, got, err := ask(body(textOf(i), i, size))
			if err == nil {
				got.answer, got.rows = shape(l), len(l)
			}
			return got, err
		},
		plan: func() (string, error) {
			l, _, err := ask(body("EXPLAIN ANALYZE "+textOf(0), 0, 1000))
			var b strings.Builder
			for _, x := range l {
				for _, k := range slices.Sorted(maps.Keys(x)) {
					fmt.Fprintf(&b, "%s: %s\n", k, x[k])
				}
			}
			return b.String(), err
		}}
}

// get is a GET of NightsWatchDB's HTTP API.
func (s *store) get(kind string, variants int, path func(int) string, shape func(body []byte) ([]string, int, error)) q {
	return q{kind: kind, variants: variants, text: func(i int) string { return "GET " + path(i) }, run: func(i int) (reply, error) {
		b, r, err := s.do("GET", path(i), nil)
		if err != nil {
			return r, err
		}
		r.answer, r.rows, err = shape(b)
		return r, err
	}}
}

// promql is a range query over a store's Prometheus-compatible HTTP API: one
// value a minute of the hour after from[i]. keys are the labels of a row.
func (s *store) promql(kind, api, expr string, from []int64, keys ...string) q {
	path := func(i int) string {
		v := url.Values{"query": {expr}, "start": {i64(from[i]/second + 60)}, "end": {i64((from[i] + hourNs) / second)}, "step": {"60s"}}
		return api + "/query_range?" + v.Encode()
	}
	return q{kind: kind, variants: len(from), second: true, text: func(i int) string { return "GET " + path(i) }, run: func(i int) (reply, error) {
		p := path(i)
		if s.noCache {
			p += "&use_cache=false"
		}
		b, r, err := s.do("GET", p, nil)
		if err != nil {
			return r, err
		}
		var m struct {
			Status string `json:"status"`
			Data   struct {
				Result []struct {
					Metric map[string]string `json:"metric"`
					Values [][2]any          `json:"values"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := decode(b, &m); err != nil || m.Status != "success" {
			return r, fmt.Errorf("no result (%v): %.300s", err, b)
		}
		for _, x := range m.Data.Result {
			for _, v := range x.Values {
				var parts []any
				for _, k := range keys {
					parts = append(parts, x.Metric[k])
				}
				r.answer = append(r.answer, row(append(parts, (n(text(v[0]))-from[i]/second)/60-1, f(text(v[1])))...))
				r.rows++
			}
		}
		return r, nil
	}}
}

func once(s string) func(int) string { return func(int) string { return s } }

// ---- shapes: rows of a reply to rows of the reference ----

type cols struct {
	span, start, end, name, service, in, out string
	text                                     func(x map[string]string, key string) string // a message attribute
	startScale                               func(string) int64                           // to microseconds
}

func (c cols) openShape(r rows) []string {
	var a []string
	for _, x := range r {
		a = append(a, row(x[c.span], c.startScale(x[c.start]), c.startScale(x[c.end]), x[c.name], x[c.service], n(x[c.in]), n(x[c.out]), texts(func(k string) string { return c.text(x, k) })))
	}
	sort.Strings(a)
	return a
}

func column(name string) func(rows) []string {
	return func(r rows) []string {
		var a []string
		for _, x := range r {
			a = append(a, x[name])
		}
		return a
	}
}

// pageShape reads a page that is newest first: us is the time of a row in
// microseconds, ids the columns that name it.
func pageShape(limit int, skipped bool, us func(map[string]string) int64, ids ...string) func(rows) []string {
	return func(r rows) []string {
		var l []hit
		for _, x := range r {
			var id []any
			for _, k := range ids {
				v := x[k]
				if k == "body" && len(v) > 1 && v[0] == '"' {
					json.Unmarshal([]byte(v), &v)
				}
				id = append(id, v)
			}
			l = append(l, hit{us(x), row(id...)})
		}
		return page(l, limit, skipped)
	}
}

// timeOf reads a time column: whole numbers of div-ths of a microsecond, or,
// for div 0, the text of the SQL protocol.
func timeOf(col string, div int64) func(map[string]string) int64 {
	return func(x map[string]string) int64 {
		if div == 0 {
			return micros(x[col])
		}
		return n(x[col]) / div
	}
}

func tokenShape(r rows) []string {
	var a []string
	for _, x := range r {
		a = append(a, row(x["model"], n(x["n"]), n(x["i"]), n(x["o"])))
	}
	sort.Strings(a)
	return a
}

// cells turns rows (key columns, bucket b, value v) into the reference's rows.
func cells(keys ...string) func(rows) []string {
	return func(r rows) []string {
		var a []string
		for _, x := range r {
			var p []any
			for _, k := range keys {
				p = append(p, x[k])
			}
			a = append(a, row(append(p, n(x["b"]), f(x["v"]))...))
		}
		sort.Strings(a)
		return a
	}
}

// quantiles turns rows (m, b, le, c: increase of the bucket le, cumulative or,
// when own is set, of the bucket alone) into one value a model and minute. The
// interpolation runs in the client.
func quantiles(own bool) func(rows) []string {
	return func(r rows) []string {
		type b struct{ le, c float64 }
		cell := map[string][]b{}
		for _, x := range r {
			le := math.Inf(1)
			if v, ok := x["le"]; ok {
				le = f(v) // ParseFloat reads "+Inf"
			}
			k := row(x["m"], n(x["b"]))
			cell[k] = append(cell[k], b{le, f(x["c"])})
		}
		var a []string
		for k, l := range cell {
			sort.Slice(l, func(i, j int) bool { return l[i].le < l[j].le })
			var bounds, cum []float64
			for _, x := range l {
				bounds, cum = append(bounds, x.le), append(cum, x.c)
			}
			if own {
				cum = cumulative(cum)
			}
			a = append(a, row(k, quantile(0.99, bounds[:len(bounds)-1], cum)))
		}
		sort.Strings(a)
		return a
	}
}

var suffixes = []string{"_bucket", "_count", "_sum", "_min", "_max", "_exemplars", "_total", "_seconds", "_bytes"}

// streamNames reduces the names of tables or streams to the metric names.
func streamNames(names []string) []string {
	seen := map[string]bool{}
	for _, name := range names {
		for cut := true; cut; {
			cut = false
			for _, s := range suffixes {
				if t, ok := strings.CutSuffix(name, s); ok {
					name, cut = t, true
				}
			}
		}
		seen[name] = true
	}
	var a []string
	for k := range seen {
		a = append(a, k)
	}
	sort.Strings(a)
	return a
}

func seriesShape(op, req, resp, typ string) func(rows) []string {
	return func(r rows) []string {
		var a []string
		for _, x := range r {
			a = append(a, row(x[op], x[req], x[resp], x[typ]))
		}
		sort.Strings(a)
		return a
	}
}

// exemplarShape takes the exemplars, a JSON array in each row, apart and keeps
// the first 100.
func exemplarShape(r rows) []string {
	var a []string
	for _, x := range r {
		var l []map[string]any
		decode([]byte(x["exemplars"]), &l)
		for _, e := range textRows(l) {
			if len(a) < logLimit {
				a = append(a, row(e["trace_id"], e["span_id"], f(e["value"])))
			}
		}
	}
	return a
}

// exemplarCheck: a reply holds min(limit, all) of the window's exemplars.
func exemplarCheck(got reply, want []string) string {
	if len(got.answer) != min(len(want), logLimit) {
		return fmt.Sprintf("%d exemplars, expected %d", len(got.answer), min(len(want), logLimit))
	}
	left := map[string]int{}
	for _, x := range want {
		left[x]++
	}
	for _, x := range got.answer {
		if left[x] == 0 {
			return "not an exemplar of the window: " + x
		}
		left[x]--
	}
	return ""
}

// compare matches rows (key, value) by their key. It returns how many of the
// expected rows have a value within the relative distance near, the largest
// distance of any pair, and the number of rows that only one side has. A cell
// without a value (NaN) counts as no row: one store leaves it out, the other
// sends it.
func compare(got, want []string, near float64) (same, of, single int, worst float64) {
	values := func(l []string) map[string]float64 {
		m := map[string]float64{}
		for _, x := range l {
			i := strings.LastIndexByte(x, '|')
			if v := f(x[i+1:]); v == v {
				m[x[:i]] = v
			}
		}
		return m
	}
	a, b := values(got), values(want)
	for k, w := range b {
		v, ok := a[k]
		if !ok {
			single++
			continue
		}
		d := math.Abs(v - w)
		if d > 0 {
			d /= math.Max(math.Abs(v), math.Abs(w))
		}
		if worst = max(worst, d); d <= near {
			same++
		}
	}
	for k := range a {
		if _, ok := b[k]; !ok {
			single++
		}
	}
	return same, len(b), single, worst
}

// closeTo is the check of a query whose sums are added in another order than
// the reference adds them, which keeps 9 digits.
func closeTo(got reply, want []string) string {
	if same, of, single, worst := compare(got.answer, want, 1e-8); same < of || single > 0 {
		return fmt.Sprintf("%d of %d values equal, %d only on one side, largest relative difference %.2g", same, of, single, worst)
	}
	return ""
}

func diff(got, want []string) string {
	if slices.Equal(got, want) {
		return ""
	}
	only := func(a, b []string) string {
		for _, x := range a {
			if !slices.Contains(b, x) {
				return x
			}
		}
		return "(order or repeats)"
	}
	return fmt.Sprintf("%d rows, expected %d; first only in the reply %.200q; first only expected %.200q", len(got), len(want), only(got, want), only(want, got))
}

// ---- timing ----

// result is a line of queries.jsonl. Times are milliseconds from sending the
// request to the last byte of the reply; total also holds the client's work of
// taking the reply apart.
type result struct {
	Kind    string    `json:"kind"`
	Missing string    `json:"not_expressible,omitempty"`
	Second  bool      `json:"second_form,omitempty"`
	Scanned bool      `json:"scanned,omitempty"`
	First   float64   `json:"first_ms"` // the first request of the kind after the restart
	Ms      []float64 `json:"ms,omitempty"`
	Total   []float64 `json:"total_ms,omitempty"`
	// Distinct is the number of different requests among the timed ones: all of
	// them, or 1 when the question has one request, which is then repeated.
	Distinct   int       `json:"distinct"`
	OffMs      []float64 `json:"cache_off_ms,omitempty"` // the same requests, result cache off
	OffTotal   []float64 `json:"cache_off_total_ms,omitempty"`
	FromCache  int       `json:"answered_from_result_cache"` // of the timed requests, as the store says
	Rows       int       `json:"rows"`                       // of the first reply
	Bytes      int       `json:"bytes"`
	Equal      bool      `json:"answer_equal"`
	Difference string    `json:"difference,omitempty"`
	Failed     bool      `json:"failed,omitempty"` // a request got no answer; Difference has the message
	Agrees     *agrees   `json:"agrees_with_the_reference_rule,omitempty"`
	// Counters are the store's own cache counters over all requests of the kind.
	Counters map[string]float64 `json:"cache_counters,omitempty"`
}

// agrees compares a store's answers by its own rule with the answers by the
// rule of the reference: requests with the same rows, or values within 0.1 %.
type agrees struct {
	What  string  `json:"what"`
	Same  int     `json:"same"`
	Of    int     `json:"of"`
	Worst float64 `json:"largest_relative_difference,omitempty"`
}

// line is a line of replies.jsonl: one request.
type line struct {
	Kind    string         `json:"kind"`
	Request int            `json:"request"`
	Phase   string         `json:"phase"` // first, timed or cache_off
	Ms      float64        `json:"ms"`
	TotalMs float64        `json:"total_ms"`
	Rows    int            `json:"rows"`
	Bytes   int            `json:"bytes"`
	Facts   map[string]any `json:"store,omitempty"`
}

// measure sends the first request, then up to count timed ones, each of them
// different from all before when the kind has that many. A second form of a
// question is asked at least five times and then for ten minutes at most. Every
// answer is checked, in the run that is timed.
func (s *store) measure(x q, count int, log func(line)) result {
	res := result{Kind: x.kind, Missing: x.missing, Second: x.second, Scanned: x.scanned}
	if x.missing != "" {
		res.Equal = true
		return res
	}
	want := cmp.Or(x.want, x.kind)
	expected := s.ref.Answers[want]
	bad := func(format string, a ...any) {
		if res.Difference == "" {
			res.Difference = fmt.Sprintf(format, a...)
		}
	}
	if len(expected) != x.variants {
		bad("the reference has %d answers %q for %d requests", len(expected), want, x.variants)
		return res
	}
	if x.prepare != nil {
		if err := x.prepare(); err != nil {
			res.Failed = true
			bad("before the first request: %v", err)
			return res
		}
	}
	ask := func(i int, phase string) (reply, line, bool) {
		start := time.Now()
		r, err := x.run(i)
		l := line{x.kind, i, phase, ms(r.wire), ms(time.Since(start)), r.rows, r.bytes, r.facts}
		if err != nil {
			res.Failed = res.Difference == ""
			bad("request %d: %v", i, err)
			return r, l, false
		}
		var d string
		if x.check != nil {
			d = x.check(r, expected[i])
		} else {
			d = diff(r.answer, expected[i])
		}
		if d != "" {
			bad("request %d: %s", i, d)
		}
		log(l)
		return r, l, true
	}
	before := s.counters()
	r, l, ok := ask(0, "first")
	res.First, res.Rows, res.Bytes = l.Ms, r.rows, r.bytes
	if !ok {
		return res
	}
	request := func(k int) int { return 0 }
	res.Distinct = 1
	if x.variants > 1 {
		request = func(k int) int { return k + 1 }
		count = min(count, x.variants-1)
		res.Distinct = count
	}
	began := time.Now()
	for k := range count {
		// a scan that takes a minute is not asked fifty times for a second form
		if x.second && k >= 5 && time.Since(began) > 10*time.Minute {
			count, res.Distinct = k, min(res.Distinct, k)
			break
		}
		i := request(k)
		r, l, ok := ask(i, "timed")
		if !ok {
			return res
		}
		res.Ms, res.Total = append(res.Ms, l.Ms), append(res.Total, l.TotalMs)
		if v := f(text(r.facts["result_cache_ratio"])); v > 0 {
			res.FromCache++
		}
		if x.main == "" {
			continue
		}
		if res.Agrees == nil {
			res.Agrees = &agrees{What: "requests with the same rows"}
		}
		rule := s.ref.Answers[x.main][i]
		if x.check == nil {
			if res.Agrees.Of++; slices.Equal(expected[i], rule) {
				res.Agrees.Same++
			}
			continue
		}
		res.Agrees.What = "values within 0.1 %"
		same, of, _, worst := compare(r.answer, rule, 1e-3)
		res.Agrees.Same, res.Agrees.Of, res.Agrees.Worst = res.Agrees.Same+same, res.Agrees.Of+of, max(res.Agrees.Worst, worst)
	}
	res.Counters = s.counters()
	for k, v := range before {
		if res.Counters[k] -= v; res.Counters[k] == 0 {
			delete(res.Counters, k)
		}
	}
	if x.cacheOff {
		s.noCache = true
		defer func() { s.noCache = false }()
		for k := range count {
			_, l, ok := ask(request(k), "cache_off")
			if !ok {
				return res
			}
			res.OffMs, res.OffTotal = append(res.OffMs, l.Ms), append(res.OffTotal, l.TotalMs)
		}
	}
	res.Equal = res.Difference == ""
	return res
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// counters reads GreptimeDB's counters of cache hits and misses; the other
// stores have none, or say it with each reply.
func (s *store) counters() map[string]float64 {
	if s.name != "greptimedb" {
		return nil
	}
	b, _, err := s.do("GET", "/metrics", nil)
	if err != nil {
		return nil
	}
	m := map[string]float64{}
	for _, l := range strings.Split(string(b), "\n") {
		if k, v, ok := strings.Cut(l, "} "); ok && (strings.HasPrefix(k, "greptime_mito_cache_hit{") || strings.HasPrefix(k, "greptime_mito_cache_miss{")) {
			m[strings.TrimPrefix(k, "greptime_mito_cache_")+"}"] = f(v)
		}
	}
	return m
}

func query(args []string) error {
	fs := flag.NewFlagSet("query", flag.ExitOnError)
	name := fs.String("store", "", "nwdb, greptimedb or openobserve")
	run := fs.String("run", "default", "default, or indexed: the store's text index is on for the message columns of spans")
	refFile := fs.String("ref", "", "the reference written by ref")
	httpBase := fs.String("http", "", "base URL of the store's HTTP API")
	pgAddr := fs.String("pg", "", "HOST:PORT of the store's PostgreSQL protocol")
	count := fs.Int("n", 50, "timed requests a kind, fewer when a kind has fewer")
	counts := fs.Bool("counts", false, "print the store's row counts and exit")
	one := fs.String("ask", "", "METHOD PATH: send this request to the store's HTTP API, print the reply and exit")
	out := fs.String("out", "", "directory for queries.txt, replies.jsonl and plans.txt")
	fs.Parse(args)
	b, err := os.ReadFile(*refFile)
	if err != nil {
		return err
	}
	s := &store{name: *name, run: *run, ref: &reference{}, base: *httpBase, http: &http.Client{Timeout: 15 * time.Minute, Transport: plainReplies()}}
	if err := json.Unmarshal(b, s.ref); err != nil {
		return err
	}
	if s.name == "openobserve" {
		s.user, s.password = os.Getenv("OO_USER"), os.Getenv("OO_PASSWORD")
	}
	if *pgAddr != "" {
		if s.pg, err = dialPG(*pgAddr, "public"); err != nil {
			return err
		}
	}
	if method, path, ok := strings.Cut(*one, " "); ok {
		b, _, err := s.do(method, path, nil)
		fmt.Printf("%s\n", b)
		return err
	}
	set := s.ref.Params.Set
	if *counts {
		c, err := s.counts(set)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(c)
	}
	switch s.name {
	case "nwdb":
		s.nwdb(set)
	case "greptimedb":
		s.greptime(set)
	case "openobserve":
		s.openobserve(set)
	default:
		return fmt.Errorf("unknown store %q", s.name)
	}
	// Open the HTTP connection that the queries use, as the SQL one is open.
	health := "/healthz"
	if s.name == "greptimedb" {
		health = "/health"
	}
	if _, _, err := s.do("GET", health, nil); err != nil {
		return err
	}
	replies, err := os.Create(*out + "/replies.jsonl")
	if err != nil {
		return err
	}
	defer replies.Close()
	each := json.NewEncoder(replies)
	var texts, plans strings.Builder
	failed := 0
	enc := json.NewEncoder(os.Stdout)
	for _, x := range s.list {
		if x.missing != "" {
			fmt.Fprintf(&texts, "-- %s\nnot expressible: %s\n\n", x.kind, x.missing)
		} else {
			fmt.Fprintf(&texts, "-- %s (the first of %d requests)\n%s\n\n", x.kind, x.variants, x.text(0))
		}
		r := s.measure(x, *count, func(l line) { each.Encode(l) })
		if !r.Equal {
			fmt.Fprintf(os.Stderr, "DIFFERENT %s %s: %s\n", s.name, r.Kind, r.Difference)
			if !r.Second {
				failed++
			}
		}
		enc.Encode(r)
	}
	// Untimed, after everything that is: how the store ran the first request.
	if s.name != "nwdb" {
		for _, x := range s.list {
			if x.plan != nil {
				p, err := x.plan()
				fmt.Fprintf(&plans, "==== %s (error: %v)\n%s\n", x.kind, err, p)
			}
		}
	}
	if err := os.WriteFile(*out+"/queries.txt", []byte(texts.String()), 0o644); err != nil {
		return err
	}
	if err := os.WriteFile(*out+"/plans.txt", []byte(plans.String()), 0o644); err != nil {
		return err
	}
	if failed > 0 {
		return fmt.Errorf("%d queries gave a different answer or failed", failed)
	}
	return nil
}

func esc(s string) string { return strings.ReplaceAll(s, "'", "''") }

package main

// Profiles mode: the two profile routes and the SQL table profile_samples of
// one server against the truth file of the load generator's profiles mode
// (scripts/profiles-check.sh).

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type profKey struct {
	Service    string `json:"service"`
	SampleType string `json:"sample_type"`
	SampleUnit string `json:"sample_unit"`
	PeriodType string `json:"period_type"`
	PeriodUnit string `json:"period_unit"`
	Period     int64  `json:"period"`
}

func (k profKey) String() string {
	return fmt.Sprintf("%s %s/%s %s/%s %d", k.Service, k.SampleType, k.SampleUnit, k.PeriodType, k.PeriodUnit, k.Period)
}

type keyTruth struct {
	profKey
	Additive        bool    `json:"additive"`
	Rows            int64   `json:"rows"`
	Sum             int64   `json:"sum"`
	Observations    int64   `json:"observations"`
	FirstTime       int64   `json:"first_time_ns"`
	LastTime        int64   `json:"last_time_ns"`
	LargestDuration int64   `json:"largest_duration_ns"`
	ProfileTimes    int64   `json:"profile_times"`
	NegativeRows    int64   `json:"negative_rows"`
	NegativeTotal   int64   `json:"negative_total"`
	Tree            [][]any `json:"tree"`
	Snapshots       []struct {
		Time         int64 `json:"time_ns"`
		Rows         int64 `json:"rows"`
		Sum          int64 `json:"sum"`
		Observations int64 `json:"observations"`
	} `json:"snapshots"`
}

type linkTruth struct {
	TraceID string `json:"trace_id"`
	SpanID  string `json:"span_id"`
	Key     int    `json:"key"`
	Rows    int64  `json:"rows"`
	Sum     int64  `json:"sum"`
}

type profTruth struct {
	Counts struct {
		Samples int64 `json:"samples"`
	} `json:"counts"`
	Keys   []keyTruth  `json:"keys"`
	Traces []linkTruth `json:"traces"`
	Spans  []linkTruth `json:"spans"`
}

type typeEntry struct {
	Service    string `json:"service"`
	Type       string `json:"type"`
	Unit       string `json:"unit"`
	PeriodType string `json:"period_type"`
	PeriodUnit string `json:"period_unit"`
	Period     int64  `json:"period"`
	Rows       int64  `json:"rows"`
	First      int64  `json:"first_ns"`
	Last       int64  `json:"last_ns"`
	Largest    int64  `json:"largest_duration_ns"`
	Additive   bool   `json:"additive"`
	Sum        *int64 `json:"sum"`
}

type flame struct {
	Names         []string   `json:"names"`
	Nodes         [][4]int64 `json:"nodes"`
	Total         int64      `json:"total"`
	Unit          string     `json:"unit"`
	PeriodType    string     `json:"period_type"`
	PeriodUnit    string     `json:"period_unit"`
	Period        int64      `json:"period"`
	Rows          int64      `json:"rows"`
	Observations  int64      `json:"observations"`
	ProfileTimes  int64      `json:"profile_times"`
	Aggregation   string     `json:"aggregation"`
	Largest       int64      `json:"largest_duration_ns"`
	NegativeRows  int64      `json:"negative_rows"`
	NegativeTotal int64      `json:"negative_total"`
	TraceTotal    *int64     `json:"trace_total"`
}

// nodePaths is a tree as the sorted list of its nodes, each written as the
// labels from the root to it, its total and its self: two trees are equal
// when these lists are, whatever order the siblings came in. Parents come
// before children.
func nodePaths(n int, node func(i int) (parent int, label string, total, self int64)) ([]string, error) {
	paths := make([]string, n)
	out := make([]string, n)
	for i := range n {
		p, label, total, self := node(i)
		switch {
		case i == 0 && p == -1:
			paths[i] = label
		case p >= 0 && p < i:
			paths[i] = paths[p] + ";" + label
		default:
			return nil, fmt.Errorf("node %d has parent %d", i, p)
		}
		out[i] = paths[i] + " total=" + strconv.FormatInt(total, 10) + " self=" + strconv.FormatInt(self, 10)
	}
	sort.Strings(out)
	return out, nil
}

// treeInvariants says what is wrong with a tree cut to limit nodes, of a full
// tree of full nodes whose root holds total.
func treeInvariants(f *flame, limit, full int, total int64) []string {
	var bad []string
	if len(f.Nodes) == 0 || f.Nodes[0][0] != -1 {
		return []string{"no root"}
	}
	children := make([]int64, len(f.Nodes))
	others := map[int64]bool{}
	kept := 0
	for i, n := range f.Nodes {
		if i > 0 {
			if n[0] < 0 || n[0] >= int64(i) {
				return []string{fmt.Sprintf("node %d has parent %d", i, n[0])}
			}
			children[n[0]] += n[2]
		}
		if i > 0 && f.Names[n[1]] == "other" {
			if others[n[0]] || n[2] != n[3] {
				bad = append(bad, fmt.Sprintf("node %d: a second other node, or one with total != self", i))
			}
			others[n[0]] = true
		} else {
			kept++
		}
	}
	for i, n := range f.Nodes {
		if n[2] != n[3]+children[i] {
			bad = append(bad, fmt.Sprintf("node %d: total %d, self %d, children %d", i, n[2], n[3], children[i]))
			break
		}
	}
	if f.Nodes[0][2] != total || f.Total != total {
		bad = append(bad, fmt.Sprintf("root total %d and total %d, want %d", f.Nodes[0][2], f.Total, total))
	}
	if kept != min(limit, full) {
		bad = append(bad, fmt.Sprintf("%d nodes beside the other nodes, want %d", kept, min(limit, full)))
	}
	return bad
}

type profRun struct {
	api             string
	db              *pgx.Conn
	diffs, requests int
}

func (r *profRun) differ(what string, got, want any) {
	r.diffs++
	if r.diffs <= 20 {
		fmt.Printf("DIFFERS %s\n  got:  %s\n  want: %s\n", what, cut(fmt.Sprintf("%+v", got), 600), cut(fmt.Sprintf("%+v", want), 600))
	}
}

func (r *profRun) same(what string, got, want any) {
	if g, w := fmt.Sprint(got), fmt.Sprint(want); g != w {
		r.differ(what, g, w)
	}
}

// get asks a route, again while both walks of the gate are taken.
func (r *profRun) get(path string, q url.Values, into any) (int, string, error) {
	u := "http://" + r.api + path + "?" + q.Encode()
	c := http.Client{Timeout: time.Minute}
	for try := 0; ; try++ {
		res, err := c.Get(u)
		if err != nil {
			return 0, u, err
		}
		body, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil {
			return 0, u, err
		}
		if res.StatusCode == http.StatusServiceUnavailable && try < 50 {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		r.requests++
		if res.StatusCode == http.StatusOK {
			err = json.Unmarshal(body, into)
		}
		return res.StatusCode, u, err
	}
}

// ask is get for a request that must be answered 200.
func (r *profRun) ask(path string, q url.Values, into any) (string, bool, error) {
	code, u, err := r.get(path, q, into)
	if err == nil && code != http.StatusOK {
		r.differ(u, fmt.Sprintf("status %d", code), "status 200")
	}
	return u, code == http.StatusOK, err
}

func ranged(from, to int64) url.Values {
	return url.Values{"from": {strconv.FormatInt(from, 10)}, "to": {strconv.FormatInt(to, 10)}}
}

// keyQuery selects exactly the rows of one key of the truth file.
func keyQuery(k *keyTruth, from, to int64) url.Values {
	q := ranged(from, to)
	q.Set("type", k.SampleType)
	q.Set("unit", k.SampleUnit)
	q.Set("period_type", k.PeriodType)
	q.Set("period_unit", k.PeriodUnit)
	q.Set("period", strconv.FormatInt(k.Period, 10))
	q.Set("service", k.Service)
	q.Set("max_nodes", "65536")
	return q
}

// types compares the list of one request with the entries wanted, by key.
func (r *profRun) types(q url.Values, want map[profKey]typeEntry, whole bool) error {
	var got struct {
		Types []typeEntry `json:"types"`
	}
	u, ok, err := r.ask("/api/v1/profiles/types", q, &got)
	if !ok || err != nil {
		return err
	}
	seen := map[profKey]bool{}
	for _, e := range got.Types {
		k := profKey{e.Service, e.Type, e.Unit, e.PeriodType, e.PeriodUnit, e.Period}
		w, ok := want[k]
		if !ok || seen[k] {
			r.differ(u+" entry "+k.String(), "listed", "not listed, or listed once")
			continue
		}
		seen[k] = true
		if !whole { // under a filter only the rows and the sum are known
			e.First, e.Last, e.Largest = 0, 0, 0
		}
		g, _ := json.Marshal(e)
		x, _ := json.Marshal(w)
		r.same(u+" entry "+k.String(), string(g), string(x))
	}
	for k := range want {
		if !seen[k] {
			r.differ(u+" entry "+k.String(), "missing", "listed")
		}
	}
	return nil
}

func entryOf(k *keyTruth, rows, sum int64) typeEntry {
	e := typeEntry{Service: k.Service, Type: k.SampleType, Unit: k.SampleUnit, PeriodType: k.PeriodType,
		PeriodUnit: k.PeriodUnit, Period: k.Period, Rows: rows, Additive: k.Additive}
	if k.Additive {
		e.Sum = &sum
	}
	return e
}

// graph compares the flame graph of one key over the whole range, its tree
// included.
func (r *profRun) graph(k *keyTruth, from, to int64) error {
	q := keyQuery(k, from, to)
	aggregation := "sum"
	if !k.Additive {
		if k.ProfileTimes < 2 {
			r.differ(k.String(), "one profile time", "a snapshot type at several times")
		}
		var none flame
		code, u, err := r.get("/api/v1/profiles/flamegraph", q, &none)
		if err != nil {
			return err
		}
		r.same(u+" status of a snapshot type over several times", code, http.StatusBadRequest)
		q.Set("agg", "sum")
	}
	var f flame
	u, ok, err := r.ask("/api/v1/profiles/flamegraph", q, &f)
	if !ok || err != nil {
		return err
	}
	total := num(k.Tree[0][2])
	r.same(u+" total, rows, observations, profile_times, largest_duration_ns, negative_rows, negative_total",
		[]int64{f.Total, f.Rows, f.Observations, f.ProfileTimes, f.Largest, f.NegativeRows, f.NegativeTotal},
		[]int64{total, k.Rows, k.Observations, k.ProfileTimes, k.LargestDuration, k.NegativeRows, k.NegativeTotal})
	r.same(u+" unit, period_type, period_unit, period, aggregation",
		fmt.Sprint(f.Unit, f.PeriodType, f.PeriodUnit, f.Period, f.Aggregation),
		fmt.Sprint(k.SampleUnit, k.PeriodType, k.PeriodUnit, k.Period, aggregation))
	got, err := nodePaths(len(f.Nodes), func(i int) (int, string, int64, int64) {
		n := f.Nodes[i]
		return int(n[0]), f.Names[n[1]], n[2], n[3]
	})
	if err != nil {
		r.differ(u+" tree", err, "a tree")
		return nil
	}
	want, err := nodePaths(len(k.Tree), func(i int) (int, string, int64, int64) {
		n := k.Tree[i]
		label, _ := n[1].(string)
		if i == 0 {
			label = "all" // the routes name the root; the truth file does not
		}
		return int(num(n[0])), label, num(n[2]), num(n[3])
	})
	if err != nil {
		return fmt.Errorf("truth file, tree of %s: %w", k, err)
	}
	if !slices.Equal(got, want) {
		onlyGot, onlyWant := missingFrom(got, want), missingFrom(want, got)
		r.differ(u+" tree", fmt.Sprintf("%d nodes, only here: %q", len(got), onlyGot), fmt.Sprintf("%d nodes, only here: %q", len(want), onlyWant))
	}
	// one time of a snapshot type is that profile alone
	for _, s := range k.Snapshots {
		var one flame
		u, ok, err := r.ask("/api/v1/profiles/flamegraph", keyQuery(k, s.Time-1, s.Time), &one)
		if err != nil {
			return err
		}
		if ok {
			r.same(u+" total, rows, observations, profile_times, aggregation",
				fmt.Sprint(one.Total, one.Rows, one.Observations, one.ProfileTimes, one.Aggregation),
				fmt.Sprint(s.Sum, s.Rows, s.Observations, 1, "snapshot"))
		}
	}
	return nil
}

// missingFrom is up to three entries of a that the sorted list b lacks.
func missingFrom(a, b []string) []string {
	var out []string
	for _, x := range a {
		if _, found := slices.BinarySearch(b, x); !found && len(out) < 3 {
			// the labels nearest to the node
			out = append(out, x[max(0, len(x)-160):])
		}
	}
	return out
}

// linked asks every trace and every span of the truth file.
func (r *profRun) linked(t *profTruth, from, to int64) error {
	type of struct {
		trace string
		key   int
	}
	whole := map[of]int64{}
	byTrace := map[string]map[profKey]typeEntry{}
	for _, l := range t.Traces {
		whole[of{l.TraceID, l.Key}] = l.Sum
		if byTrace[l.TraceID] == nil {
			byTrace[l.TraceID] = map[profKey]typeEntry{}
		}
		k := &t.Keys[l.Key]
		byTrace[l.TraceID][k.profKey] = entryOf(k, l.Rows, l.Sum)
	}
	for id, want := range byTrace {
		q := ranged(from, to)
		q.Set("trace_id", id)
		if err := r.types(q, want, false); err != nil {
			return err
		}
	}
	for _, l := range slices.Concat(t.Traces, t.Spans) {
		k := &t.Keys[l.Key]
		q := keyQuery(k, from, to)
		q.Set("trace_id", l.TraceID)
		if l.SpanID != "" {
			q.Set("span_id", l.SpanID)
		}
		if !k.Additive {
			q.Set("agg", "sum")
		}
		var f flame
		u, ok, err := r.ask("/api/v1/profiles/flamegraph", q, &f)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		r.same(u+" total, rows", []int64{f.Total, f.Rows}, []int64{l.Sum, l.Rows})
		got, want := "none", "none"
		if f.TraceTotal != nil {
			got = strconv.FormatInt(*f.TraceTotal, 10)
		}
		if l.SpanID != "" {
			want = strconv.FormatInt(whole[of{l.TraceID, l.Key}], 10)
		}
		r.same(u+" trace_total", got, want)
	}
	return nil
}

// cuts asks the key with the largest tree with a few values of max_nodes.
func (r *profRun) cuts(t *profTruth, from, to int64) error {
	k := &t.Keys[0]
	for i := range t.Keys {
		if len(t.Keys[i].Tree) > len(k.Tree) {
			k = &t.Keys[i]
		}
	}
	full := len(k.Tree)
	for _, limit := range []int{1, 2, 10, 100, full - 1, full} {
		q := keyQuery(k, from, to)
		q.Set("max_nodes", strconv.Itoa(limit))
		if !k.Additive {
			q.Set("agg", "sum")
		}
		var f flame
		u, ok, err := r.ask("/api/v1/profiles/flamegraph", q, &f)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		if bad := treeInvariants(&f, limit, full, num(k.Tree[0][2])); bad != nil {
			r.differ(u+" invariants", bad, "none broken")
		}
	}
	return nil
}

// rows runs one statement and returns each row as its values joined, sorted.
func (r *profRun) rows(ctx context.Context, sql string) ([]string, error) {
	rs, err := r.db.Query(ctx, sql)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", sql, err)
	}
	defer rs.Close()
	var out []string
	for rs.Next() {
		v, err := rs.Values()
		if err != nil {
			return nil, err
		}
		p := make([]string, len(v))
		for i := range v {
			p[i] = fmt.Sprint(v[i])
		}
		out = append(out, strings.Join(p, "|"))
	}
	r.requests++
	sort.Strings(out)
	return out, rs.Err()
}

func (r *profRun) sqlSame(ctx context.Context, sql string, want []string) error {
	got, err := r.rows(ctx, sql)
	if err != nil {
		return err
	}
	sort.Strings(want)
	if !slices.Equal(got, want) {
		r.differ(sql, fmt.Sprintf("%d rows, only here: %q", len(got), missingFrom(got, want)),
			fmt.Sprintf("%d rows, only here: %q", len(want), missingFrom(want, got)))
	}
	return nil
}

func lit(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

func (r *profRun) sql(ctx context.Context, t *profTruth) error {
	var keys []string
	for _, k := range t.Keys {
		keys = append(keys, fmt.Sprintf("%s|%s|%s|%s|%s|%d|%d|%d", k.Service, k.SampleType, k.SampleUnit, k.PeriodType, k.PeriodUnit, k.Period, k.Rows, k.Sum))
	}
	const cols = "service_name, sample_type, sample_unit, period_type, period_unit, period"
	if err := r.sqlSame(ctx, "select "+cols+", count(*), cast(sum(value) as bigint) from profile_samples group by "+cols, keys); err != nil {
		return err
	}
	if err := r.sqlSame(ctx, "select count(*) from profile_samples", []string{strconv.FormatInt(t.Counts.Samples, 10)}); err != nil {
		return err
	}
	for i := range t.Keys {
		k := &t.Keys[i]
		where := fmt.Sprintf("service_name = %s and sample_type = %s and sample_unit = %s and period_type = %s and period_unit = %s and period = %d and value >= 0",
			lit(k.Service), lit(k.SampleType), lit(k.SampleUnit), lit(k.PeriodType), lit(k.PeriodUnit), k.Period)
		// By leaf: the self of every node with that label; the empty stack has
		// no function. By frame: a label counts once for each of its frames in
		// a stack, which is the total of every node with that label.
		self, occurrences := map[string]int64{}, map[string]int64{}
		for j, n := range k.Tree {
			label, _ := n[1].(string)
			if j == 0 {
				label = "<nil>"
			} else {
				occurrences[label] += num(n[2])
			}
			self[label] += num(n[3])
		}
		var leaves, frames []string
		for l, v := range self {
			if v != 0 {
				leaves = append(leaves, fmt.Sprintf("%s|%d", l, v))
			}
		}
		for l, v := range occurrences {
			frames = append(frames, fmt.Sprintf("%s|%d", l, v))
		}
		if err := r.sqlSame(ctx, "select function, cast(sum(value) as bigint) from profile_samples where "+where+" group by function", leaves); err != nil {
			return err
		}
		if err := r.sqlSame(ctx, "select f, cast(sum(value) as bigint) from (select unnest(functions) as f, value from profile_samples where "+where+") t group by f", frames); err != nil {
			return err
		}
	}
	// linked samples, joined to the spans they name
	type sum struct{ rows, value int64 }
	byService := map[string]*sum{}
	for _, l := range t.Spans {
		s := byService[t.Keys[l.Key].Service]
		if s == nil {
			s = &sum{}
			byService[t.Keys[l.Key].Service] = s
		}
		s.rows += l.Rows
		s.value += l.Sum
	}
	var joined []string
	for n, s := range byService {
		joined = append(joined, fmt.Sprintf("%s|%d|%d", n, s.rows, s.value))
	}
	// a span that was sent twice is two rows of spans until a merge
	return r.sqlSame(ctx, `select p.service_name, count(*), cast(sum(p.value) as bigint) from profile_samples p
		join (select distinct trace_id, span_id, service_name from spans) s
		on p.trace_id = s.trace_id and p.span_id = s.span_id and p.service_name = s.service_name
		group by p.service_name`, joined)
}

func profilesMain(api, sqlAddr, truthPath string) int {
	fail := func(what string, err error) int {
		fmt.Fprintln(os.Stderr, what+":", err)
		return 2
	}
	b, err := os.ReadFile(truthPath)
	if err != nil {
		return fail("truth file", err)
	}
	var t profTruth
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber() // the trees are untyped, and their totals are 64-bit
	if err := d.Decode(&t); err != nil {
		return fail("truth file", err)
	}
	if len(t.Keys) == 0 || len(t.Spans) == 0 {
		return fail("truth file", fmt.Errorf("no keys or no linked samples"))
	}
	from, to := int64(math.MaxInt64), int64(0)
	for _, k := range t.Keys {
		if len(k.Tree) == 0 {
			return fail("truth file", fmt.Errorf("a key without a tree"))
		}
		from, to = min(from, k.FirstTime-1), max(to, k.LastTime)
	}

	ctx := context.Background()
	cfg, err := pgx.ParseConfig("postgres://any@" + sqlAddr + "/nwdb?sslmode=disable&connect_timeout=10")
	if err != nil {
		return fail("sql", err)
	}
	cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	db, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return fail("sql", err)
	}
	defer db.Close(ctx)
	r := &profRun{api: api, db: db}

	want := map[profKey]typeEntry{}
	for i := range t.Keys {
		k := &t.Keys[i]
		e := entryOf(k, k.Rows, k.Sum)
		e.First, e.Last, e.Largest = k.FirstTime, k.LastTime, k.LargestDuration
		want[k.profKey] = e
	}
	if err := r.types(ranged(from, to), want, true); err != nil {
		return fail("types", err)
	}
	for i := range t.Keys {
		if err := r.graph(&t.Keys[i], from, to); err != nil {
			return fail("flame graph", err)
		}
	}
	if err := r.linked(&t, from, to); err != nil {
		return fail("trace and span filters", err)
	}
	if err := r.cuts(&t, from, to); err != nil {
		return fail("max_nodes", err)
	}
	if err := r.sql(ctx, &t); err != nil {
		return fail("sql", err)
	}
	fmt.Printf("counts: keys %d traces %d spans %d samples %d requests %d differences %d\n",
		len(t.Keys), len(t.Traces), len(t.Spans), t.Counts.Samples, r.requests, r.diffs)
	if r.diffs > 0 {
		fmt.Println("NOT EQUAL")
		return 1
	}
	fmt.Println("EQUAL")
	return 0
}

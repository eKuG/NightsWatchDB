package main

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"net/url"
	"regexp"
	"strconv"
	"time"
)

const (
	minuteNs = int64(60 * time.Second)
	// dataMinutes is the length of the data set the metric kinds are written
	// for: 24 hours of exports every 60 s. Random ranges stay inside it.
	dataMinutes = 24 * 60
	// groupLimit is the most groups a query may list.
	groupLimit = 100
	// hostRegion keeps the rate query under the group limit: the 200 hosts
	// are spread over four regions and this one has 38 of them (data seed 1).
	hostRegion = "us-east-1"
)

// metricParams are the fixed inputs of the metric kinds.
type metricParams struct {
	Seed   int64  `json:"seed"`
	FromNs int64  `json:"from_ns"` // start of the data; the random ranges start on whole minutes after it
	ToNs   int64  `json:"to_ns"`   // end of the window of the list and series kinds
	Region string `json:"region"`  // attr.cloud.region of the rate kind
}

func newMetricParams(seed, from, to int64) metricParams {
	return metricParams{Seed: seed, FromNs: from, ToNs: to, Region: hostRegion}
}

var hex32 = regexp.MustCompile(`^[0-9a-f]{32}$`)

// metricCheck reads a reply and returns the check it fails, if any.
type metricCheck func(b []byte) error

func checkList(b []byte) error {
	var r struct {
		Metrics *[]struct {
			Name string  `json:"name"`
			Kind string  `json:"kind"`
			Unit *string `json:"unit"`
		} `json:"metrics"`
	}
	if err := json.Unmarshal(b, &r); err != nil {
		return fmt.Errorf("bad JSON: %w", err)
	}
	if r.Metrics == nil || len(*r.Metrics) == 0 {
		return fmt.Errorf("no metrics listed")
	}
	for _, m := range *r.Metrics {
		if m.Name == "" || m.Kind == "" || m.Unit == nil {
			return fmt.Errorf("a listed metric lacks name, kind or unit")
		}
	}
	return nil
}

func checkSeries(limit int) metricCheck {
	return func(b []byte) error {
		var r struct {
			Series *[]struct {
				ID         string          `json:"id"`
				Resource   json.RawMessage `json:"resource"`
				Attributes json.RawMessage `json:"attributes"`
			} `json:"series"`
		}
		if err := json.Unmarshal(b, &r); err != nil {
			return fmt.Errorf("bad JSON: %w", err)
		}
		if r.Series == nil || len(*r.Series) == 0 {
			return fmt.Errorf("no series listed")
		}
		if len(*r.Series) > limit {
			return fmt.Errorf("%d series, limit %d", len(*r.Series), limit)
		}
		for _, s := range *r.Series {
			if !hex32.MatchString(s.ID) || s.Resource == nil || s.Attributes == nil {
				return fmt.Errorf("a series lacks a 32 hex digit id, resource or attributes")
			}
		}
		return nil
	}
}

// queryShape is what a query reply must repeat of its request.
type queryShape struct {
	name, fn, by string
	from, to     int64
	step         int64
}

func checkQuery(w queryShape) metricCheck {
	buckets := int((w.to - w.from + w.step - 1) / w.step)
	return func(b []byte) error {
		var r struct {
			Name   string   `json:"name"`
			Fn     string   `json:"fn"`
			Step   int64    `json:"step"`
			From   int64    `json:"from"`
			To     int64    `json:"to"`
			By     []string `json:"by"`
			Groups *[]struct {
				Key          map[string]json.RawMessage `json:"key"`
				Series       int                        `json:"series"`
				Values       []json.RawMessage          `json:"values"`
				Incompatible []int                      `json:"incompatible"`
			} `json:"groups"`
			PointsRead *int64 `json:"points_read"`
		}
		if err := json.Unmarshal(b, &r); err != nil {
			return fmt.Errorf("bad JSON: %w", err)
		}
		if r.Name != w.name || r.Fn != w.fn || r.Step != w.step || r.From != w.from || r.To != w.to || r.PointsRead == nil {
			return fmt.Errorf("the reply does not repeat the request (name %q fn %q step %d from %d to %d)", r.Name, r.Fn, r.Step, r.From, r.To)
		}
		wantBy := 0
		if w.by != "" {
			wantBy = 1
		}
		if len(r.By) != wantBy || (wantBy == 1 && r.By[0] != w.by) {
			return fmt.Errorf("by is %v, want %q", r.By, w.by)
		}
		if r.Groups == nil {
			return fmt.Errorf("no groups field")
		}
		g := *r.Groups
		if len(g) > groupLimit {
			return fmt.Errorf("%d groups, limit %d", len(g), groupLimit)
		}
		if w.by == "" && len(g) != 1 {
			return fmt.Errorf("%d groups without by, want 1", len(g))
		}
		cells := 0
		for _, x := range g {
			if len(x.Values) != buckets {
				return fmt.Errorf("a group has %d values, want %d buckets", len(x.Values), buckets)
			}
			if x.Key == nil || x.Incompatible == nil || x.Series < 1 {
				return fmt.Errorf("a group lacks key, series or incompatible")
			}
			if w.by != "" {
				if _, ok := x.Key[w.by]; !ok || len(x.Key) != 1 {
					return fmt.Errorf("a group key is not {%q: ...}", w.by)
				}
			}
			// A cell is null, a number, or a string for a value that is not
			// finite ("NaN", "+Inf", "-Inf"). Only numbers count as answers.
			for _, v := range x.Values {
				if len(v) > 0 && v[0] != 'n' && v[0] != '"' {
					cells++
				}
			}
		}
		if cells == 0 {
			return fmt.Errorf("no cell holds a number")
		}
		return nil
	}
}

func checkExemplars(b []byte) error {
	var r struct {
		Exemplars *[]map[string]json.RawMessage `json:"exemplars"`
		Truncated *bool                         `json:"truncated"`
	}
	if err := json.Unmarshal(b, &r); err != nil {
		return fmt.Errorf("bad JSON: %w", err)
	}
	if r.Exemplars == nil || r.Truncated == nil {
		return fmt.Errorf("no exemplars or truncated field")
	}
	if len(*r.Exemplars) == 0 {
		return fmt.Errorf("no exemplars")
	}
	for _, e := range *r.Exemplars {
		_, unparsed := e["$unparsed"]
		_, hasTime := e["time"]
		_, hasAttrs := e["attributes"]
		if e["series"] == nil || e["point_time"] == nil || !(unparsed || (hasTime && hasAttrs)) {
			return fmt.Errorf("an exemplar lacks series, point_time, time or attributes")
		}
	}
	return nil
}

// countField is the length of the array under one key of a reply, 0 if the
// reply has none.
func countField(field string) func([]byte) int {
	return func(b []byte) int {
		var m map[string]json.RawMessage
		var a []json.RawMessage
		if json.Unmarshal(b, &m) != nil || json.Unmarshal(m[field], &a) != nil {
			return 0
		}
		return len(a)
	}
}

// runMetrics times the six metric kinds. The range of each request is drawn
// from the seed, in kind order, on whole minutes inside the 24 hours after
// p.FromNs. Results counts the metrics, series, groups or exemplars returned.
func runMetrics(c *client, p metricParams, warm, n, conc int) []kindResult {
	ns := func(v int64) string { return strconv.FormatInt(v, 10) }
	rng := rand.New(rand.NewSource(p.Seed))
	// starts draws the start of each request's range of `minutes`.
	starts := func(minutes int) []int64 {
		out := make([]int64, warm+n)
		for i := range out {
			out[i] = p.FromNs + int64(rng.Intn(dataMinutes-minutes+1))*minuteNs
		}
		return out
	}
	// stream selects one stream by every parameter that identifies it.
	stream := func(name, kind, unit, temporality, monotonic string) url.Values {
		q := url.Values{"name": {name}, "kind": {kind}, "unit": {unit}, "monotonic": {monotonic}}
		if temporality != "" {
			q.Set("temporality", temporality)
		}
		return q
	}
	// with copies q and sets from and to.
	with := func(q url.Values, from, to int64) url.Values {
		r := url.Values{"from": {ns(from)}, "to": {ns(to)}}
		for k, v := range q {
			r[k] = v
		}
		return r
	}
	var out []kindResult
	// add runs a kind; req gives the request and the check of request i.
	add := func(kind, path, rows string, req func(i int) (url.Values, metricCheck)) {
		out = append(out, runWith(kind, warm, n, conc, countField(rows), func(i int) (time.Duration, []byte, error) {
			q, check := req(i)
			t := time.Now()
			b, err := c.get(path, q)
			d := time.Since(t)
			if err == nil {
				err = check(b)
			}
			return d, b, err
		}))
	}

	list := with(url.Values{"limit": {"1000"}}, p.FromNs, p.ToNs)
	add("metrics_list", "/api/v1/metrics", "metrics", func(int) (url.Values, metricCheck) { return list, checkList })
	token := with(stream("gen_ai.client.token.usage", "histogram", "{token}", "cumulative", "false"), p.FromNs, p.ToNs)
	token.Set("limit", "1000")
	add("metrics_series", "/api/v1/metrics/series", "series", func(int) (url.Values, metricCheck) { return token, checkSeries(1000) })

	// query adds a kind that asks `fn` over one hour in 60 s steps: 60 buckets.
	query := func(kind string, q url.Values, fn, by string) {
		q.Set("fn", fn)
		q.Set("step", ns(minuteNs))
		if by != "" {
			q.Set("by", by)
		}
		from := starts(60)
		add(kind, "/api/v1/metrics/query", "groups", func(i int) (url.Values, metricCheck) {
			to := from[i] + 60*minuteNs
			return with(q, from[i], to), checkQuery(queryShape{name: q.Get("name"), fn: fn, by: by, from: from[i], to: to, step: minuteNs})
		})
	}
	query("metrics_last", stream("system.memory.usage", "gauge", "By", "", "false"), "last", "")
	rate := stream("system.network.io", "sum", "By", "cumulative", "true")
	rate.Set("attr.cloud.region", p.Region)
	query("metrics_rate", rate, "rate", "host.name")
	quantile := stream("gen_ai.client.operation.duration", "histogram", "s", "cumulative", "false")
	quantile.Set("q", "0.99")
	query("metrics_quantile", quantile, "quantile", "gen_ai.request.model")

	duration := stream("gen_ai.client.operation.duration", "histogram", "s", "cumulative", "false")
	from := starts(5)
	add("metrics_exemplars", "/api/v1/metrics/exemplars", "exemplars", func(i int) (url.Values, metricCheck) {
		return with(duration, from[i], from[i]+5*minuteNs), checkExemplars
	})
	return out
}

// jclient times requests to Jaeger's query API (HTTP), one request at a time on one keep-alive
// connection, the way bench/querybench times the server: warm-up requests first, then timed ones; the
// clock runs from sending the request to reading the last byte of the answer. The request paths come
// from a file, one path and query string per line; request i uses line i modulo the number of lines.
// It prints one JSON line: kind, count, errors, p50/p95/p99/max in ms, bytes received, traces and
// spans returned (summed over the timed requests; for trace summaries the spans the summaries count). With -detail it also writes one TSV line per timed
// request: index, ms, bytes, traces, spans, trace ids (comma-separated, in the order returned).
// With -one PATH it sends that one request, prints the answer's body to stdout and exits.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"
)

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(math.Ceil(p/100*float64(len(sorted)))) - 1
	return sorted[max(0, min(i, len(sorted)-1))]
}

func ms3(v float64) float64 { return math.Round(v*1000) / 1000 }

// answer is what one response holds, whichever API it came from: the v3 find-traces and get-trace
// answers (a stream of {"result":{"resourceSpans":[...]}} values with OTLP JSON), the v3 trace-summaries
// answer ({"summaries":[...]}), or the v2 answer ({"data":[{"traceID","spans"}]}).
type answer struct {
	Result struct {
		ResourceSpans []struct {
			ScopeSpans []struct {
				Spans []struct {
					TraceID string `json:"traceId"`
				} `json:"spans"`
			} `json:"scopeSpans"`
		} `json:"resourceSpans"`
	} `json:"result"`
	Summaries []struct {
		TraceID   string `json:"traceId"`
		SpanCount int    `json:"spanCount"`
	} `json:"summaries"`
	Data []struct {
		TraceID string            `json:"traceID"`
		Spans   []json.RawMessage `json:"spans"`
	} `json:"data"`
}

// parse returns the trace ids in the order first seen and the number of spans (for summaries, the sum
// of the spanCount fields).
func parse(body []byte) (ids []string, spans int) {
	seen := map[string]bool{}
	add := func(id string) {
		if !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	for {
		var a answer
		if err := dec.Decode(&a); err != nil {
			return
		}
		for _, rs := range a.Result.ResourceSpans {
			for _, ss := range rs.ScopeSpans {
				for _, sp := range ss.Spans {
					add(sp.TraceID)
					spans++
				}
			}
		}
		for _, s := range a.Summaries {
			add(s.TraceID)
			spans += s.SpanCount
		}
		for _, d := range a.Data {
			add(d.TraceID)
			spans += len(d.Spans)
		}
	}
}

func main() {
	addr := flag.String("addr", "jaeger:16686", "host:port of the query API")
	kind := flag.String("kind", "", "name of the query kind")
	n := flag.Int("n", 200, "timed requests")
	warm := flag.Int("warmup", 20, "unmeasured requests first")
	paths := flag.String("paths", "", "file with one request path (with query string) per line")
	detail := flag.String("detail", "", "write one TSV line per timed request to this file")
	one := flag.String("one", "", "send this one request, print the body, exit")
	flag.Parse()
	cl := &http.Client{Timeout: 5 * time.Minute}
	if *one != "" {
		resp, err := cl.Get("http://" + *addr + *one)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		defer resp.Body.Close()
		fmt.Fprintln(os.Stderr, resp.Status)
		io.Copy(os.Stdout, resp.Body)
		return
	}
	if *kind == "" || *paths == "" {
		fmt.Fprintln(os.Stderr, "usage: jclient -kind NAME -paths FILE [-n 200] [-warmup 20] [-detail FILE]")
		os.Exit(2)
	}
	fh, err := os.Open(*paths)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	var reqs []string
	sc := bufio.NewScanner(fh)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		if l := strings.TrimSpace(sc.Text()); l != "" {
			reqs = append(reqs, l)
		}
	}
	if len(reqs) == 0 {
		fmt.Fprintln(os.Stderr, "no requests in", *paths)
		os.Exit(2)
	}
	var det *bufio.Writer
	if *detail != "" {
		f, err := os.Create(*detail)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		defer f.Close()
		det = bufio.NewWriter(f)
		defer det.Flush()
	}
	var lat []float64
	var bytesIn, traces, spans int64
	errs := 0
	firstErr := ""
	for i := 0; i < *warm+*n; i++ {
		path := reqs[i%len(reqs)]
		t := time.Now()
		resp, err := cl.Get("http://" + *addr + path)
		var body []byte
		if err == nil {
			body, err = io.ReadAll(resp.Body)
			resp.Body.Close()
			if err == nil && resp.StatusCode != 200 {
				err = fmt.Errorf("%s: %.200s", resp.Status, body)
			}
		}
		el := float64(time.Since(t)) / 1e6
		if i < *warm {
			continue
		}
		if err != nil {
			errs++
			if firstErr == "" {
				firstErr = err.Error()
			}
			continue
		}
		ids, nsp := parse(body)
		lat = append(lat, el)
		bytesIn += int64(len(body))
		traces += int64(len(ids))
		spans += int64(nsp)
		if det != nil {
			fmt.Fprintf(det, "%d\t%.3f\t%d\t%d\t%d\t%s\n", i-*warm, el, len(body), len(ids), nsp, strings.Join(ids, ","))
		}
	}
	sort.Float64s(lat)
	out := map[string]any{"kind": *kind, "count": *n, "errors": errs, "p50_ms": ms3(percentile(lat, 50)),
		"p95_ms": ms3(percentile(lat, 95)), "p99_ms": ms3(percentile(lat, 99)),
		"max_ms": ms3(percentile(lat, 100)), "bytes": bytesIn, "traces": traces, "spans": spans}
	if firstErr != "" {
		out["first_error"] = firstErr
	}
	b, _ := json.Marshal(out)
	fmt.Println(string(b))
}

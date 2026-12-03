// chclient times SQL queries over ClickHouse's HTTP interface, one request at a
// time on one keep-alive connection, the way bench/querybench times the server:
// warm-up requests first, then timed ones; the clock runs from sending the
// request to reading the last byte of the answer. With several -sql flags the
// request i uses query i modulo the number of queries (the trace id kind).
// It prints one JSON line: kind, count, errors, p50/p95/p99/max in ms, bytes
// received and rows (lines of the JSONEachRow answer) summed over the timed
// requests, and the server's read_rows / read_bytes of the last request.
package main

import (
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

type list []string

func (l *list) String() string     { return strings.Join(*l, "|") }
func (l *list) Set(s string) error { *l = append(*l, s); return nil }

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(math.Ceil(p/100*float64(len(sorted)))) - 1
	return sorted[max(0, min(i, len(sorted)-1))]
}

func ms3(v float64) float64 { return math.Round(v*1000) / 1000 }

func main() {
	addr := flag.String("addr", "clickhouse:8123", "host:port of the HTTP interface")
	kind := flag.String("kind", "", "name of the query kind")
	n := flag.Int("n", 200, "timed requests")
	warm := flag.Int("warmup", 20, "unmeasured requests first")
	var sqls list
	flag.Var(&sqls, "sql", "query (repeatable)")
	file := flag.String("file", "", "file of queries separated by a line holding only \";;\" (request i uses query i modulo the count)")
	flag.Parse()
	if *file != "" {
		b, err := os.ReadFile(*file)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		for _, q := range strings.Split(string(b), "\n;;\n") {
			if q = strings.TrimSpace(q); q != "" {
				sqls = append(sqls, q)
			}
		}
	}
	if *kind == "" || len(sqls) == 0 {
		fmt.Fprintln(os.Stderr, "usage: chclient -kind NAME -sql QUERY [-sql QUERY ...]")
		os.Exit(2)
	}
	cl := &http.Client{}
	var lat []float64
	var bytesIn, rows int64
	errs := 0
	var lastSummary string
	for i := 0; i < *warm+*n; i++ {
		q := sqls[i%len(sqls)] + "\nFORMAT JSONEachRow"
		t := time.Now()
		resp, err := cl.Post("http://"+*addr+"/?database=otel", "text/plain", strings.NewReader(q))
		var b []byte
		if err == nil {
			b, err = io.ReadAll(resp.Body)
			resp.Body.Close()
			if err == nil && resp.StatusCode != 200 {
				err = fmt.Errorf("status %d: %s", resp.StatusCode, bytes.TrimSpace(b))
			}
			if err == nil {
				lastSummary = resp.Header.Get("X-ClickHouse-Summary")
			}
		}
		d := time.Since(t)
		if err != nil {
			if i >= *warm {
				errs++
			}
			fmt.Fprintln(os.Stderr, *kind, err)
			continue
		}
		if i >= *warm {
			lat = append(lat, float64(d)/1e6)
			bytesIn += int64(len(b))
			rows += int64(bytes.Count(b, []byte("\n")))
		}
	}
	sort.Float64s(lat)
	mx := 0.0
	if len(lat) > 0 {
		mx = lat[len(lat)-1]
	}
	out, _ := json.Marshal(map[string]any{
		"kind": *kind, "count": *n, "errors": errs,
		"p50_ms": ms3(percentile(lat, 50)), "p95_ms": ms3(percentile(lat, 95)),
		"p99_ms": ms3(percentile(lat, 99)), "max_ms": ms3(mx),
		"bytes": bytesIn, "results": rows, "last_summary": json.RawMessage(orNull(lastSummary)),
	})
	fmt.Println(string(out))
}

func orNull(s string) string {
	if s == "" {
		return "null"
	}
	return s
}

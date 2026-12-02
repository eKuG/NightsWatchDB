package main

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// logParams are the filter values of the log kinds.
type logParams struct {
	Service  string   `json:"service"`
	TraceIDs []string `json:"trace_ids"`
	Word     string   `json:"word"`
	Phrase   string   `json:"phrase"`
}

// pagesDeep is how many pages logs_page10 follows; the last one is timed.
const pagesDeep = 10

// readLogsSummary takes what the log kinds need from the tracegen summary: the
// sampled trace ids, a word from the middle of the frequency list and the
// phrase.
func readLogsSummary(path string) (logParams, error) {
	var p logParams
	b, err := os.ReadFile(path)
	if err != nil {
		return p, err
	}
	var s struct {
		Logs *struct {
			Traces []struct {
				TraceID string `json:"trace_id"`
			} `json:"sample_traces"`
			Words []struct {
				Text string `json:"text"`
			} `json:"sample_words"`
			Phrase struct {
				Text string `json:"text"`
			} `json:"sample_phrase"`
		} `json:"logs"`
	}
	if err := json.Unmarshal(b, &s); err != nil {
		return p, fmt.Errorf("%s: %w", path, err)
	}
	if s.Logs == nil {
		return p, fmt.Errorf("%s has no logs object", path)
	}
	for _, t := range s.Logs.Traces {
		p.TraceIDs = append(p.TraceIDs, t.TraceID)
	}
	if n := len(s.Logs.Words); n > 0 {
		p.Word = s.Logs.Words[n/2].Text
	}
	p.Phrase = s.Logs.Phrase.Text
	return p, nil
}

// logInputs combines the summary file with the flags; a flag wins.
func logInputs(summary, service, traces, word, phrase string) (logParams, error) {
	var p logParams
	if summary != "" {
		var err error
		if p, err = readLogsSummary(summary); err != nil {
			return p, err
		}
	}
	if service != "" {
		p.Service = service
	}
	if traces != "" {
		p.TraceIDs = strings.Split(traces, ",")
	}
	if word != "" {
		p.Word = word
	}
	if phrase != "" {
		p.Phrase = phrase
	}
	if p.Word == "" || p.Phrase == "" {
		return p, fmt.Errorf("-logs needs a word and a phrase: give -log-word and -log-phrase or -tracegen-summary")
	}
	return p, nil
}

// logPage is the part of the answer the benchmark reads.
type logPage struct {
	Logs []struct {
		Service string `json:"service_name"`
	} `json:"logs"`
	Next string `json:"next"`
}

func parseLogPage(b []byte) (logPage, error) {
	var p logPage
	err := json.Unmarshal(b, &p)
	return p, err
}

func countLogs(b []byte) int {
	p, err := parseLogPage(b)
	if err != nil {
		return 0
	}
	return len(p.Logs)
}

// busiestLogService is the most frequent service among the newest 1000 logs.
func (c *client) busiestLogService(from, to int64) (string, error) {
	b, err := c.get("/api/v1/logs", url.Values{"from": {strconv.FormatInt(from, 10)}, "to": {strconv.FormatInt(to, 10)}, "limit": {"1000"}})
	if err != nil {
		return "", fmt.Errorf("finding a log service: %w", err)
	}
	p, err := parseLogPage(b)
	if err != nil {
		return "", err
	}
	m := map[string]int{}
	for _, l := range p.Logs {
		m[l.Service]++
	}
	if s := busiest(m); s != "" {
		return s, nil
	}
	return "", fmt.Errorf("the newest logs have no service name; give -log-service")
}

// runLogs times the log kinds. Every query covers [from, to).
func runLogs(c *client, in logParams, from, to int64, warm, n, conc int) []kindResult {
	ns := func(v int64) string { return strconv.FormatInt(v, 10) }
	query := func(limit string, extra url.Values) url.Values {
		q := url.Values{"from": {ns(from)}, "to": {ns(to)}, "limit": {limit}}
		for k, v := range extra {
			q[k] = v
		}
		return q
	}
	var out []kindResult
	add := func(kind string, req func(i int) url.Values) {
		out = append(out, runWith(kind, warm, n, conc, countLogs, func(i int) (time.Duration, []byte, error) {
			t := time.Now()
			b, err := c.get("/api/v1/logs", req(i))
			return time.Since(t), b, err
		}))
	}
	fixed := func(q url.Values) func(int) url.Values { return func(int) url.Values { return q } }
	add("logs_newest", fixed(query("100", nil)))
	add("logs_service", fixed(query("100", url.Values{"service": {in.Service}})))
	add("logs_errors", fixed(query("100", url.Values{"severity_min": {"ERROR"}})))
	add("logs_trace", func(i int) url.Values {
		return query("100", url.Values{"trace_id": {in.TraceIDs[i%len(in.TraceIDs)]}})
	})
	add("logs_word", fixed(query("100", url.Values{"q": {in.Word}})))
	add("logs_phrase", fixed(query("100", url.Values{"q": {`"` + in.Phrase + `"`}})))

	// Ten pages deep: page after page with `before`, timing the last one
	// fetched (the tenth, or earlier if the cursor runs out).
	out = append(out, runWith("logs_page10", warm, n, conc, countLogs, func(int) (time.Duration, []byte, error) {
		q := query("100", nil)
		for page := 1; ; page++ {
			t := time.Now()
			b, err := c.get("/api/v1/logs", q)
			d := time.Since(t)
			if err != nil || page == pagesDeep {
				return d, b, err
			}
			p, err := parseLogPage(b)
			if err != nil || p.Next == "" {
				return d, b, err
			}
			q.Set("before", p.Next)
		}
	}))
	return out
}

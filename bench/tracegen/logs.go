package main

import (
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
)

// Log records are encoded once, as a ready-to-concatenate ScopeLogs.log_records
// entry (field 2), the same way spans are, so the batcher serves both signals.

var logScope = encodeScope("tracegen.logs", "0.1.0")

// OTLP severity numbers used here.
const (
	sevDebug = 5
	sevInfo  = 9
	sevWarn  = 13
	sevError = 17
)

var sevText = map[int]string{sevDebug: "DEBUG", sevInfo: "INFO", sevWarn: "WARN", sevError: "ERROR"}

type logRec struct {
	b        []byte
	sev      int
	svc      string
	body     string
	trace    [16]byte
	hasTrace bool
	zeroTime bool
}

// encodeLog returns the LogRecord as a ScopeLogs.log_records entry. A zero
// time is left out, as proto3 does.
func encodeLog(ts, obs int64, sev int, body string, attrs []attr, trace *[16]byte, spanID *[8]byte) []byte {
	var p []byte
	if ts != 0 {
		p = append(p, 0x09)
		p = appendFixed64(p, uint64(ts))
	}
	st := sevText[sev]
	p = append(p, 0x10, byte(sev), 0x1A, byte(len(st)))
	p = append(p, st...)
	p = append(p, 0x2A)
	p = appendVarint(p, uint64(1+varintLen(uint64(len(body)))+len(body)))
	p = append(p, 0x0A)
	p = appendVarint(p, uint64(len(body)))
	p = append(p, body...)
	for i := range attrs {
		p = appendAttr(p, 0x32, &attrs[i])
	}
	if trace != nil {
		p = append(p, 0x4A, 16)
		p = append(p, trace[:]...)
		p = append(p, 0x52, 8)
		p = append(p, spanID[:]...)
	}
	p = append(p, 0x59)
	p = appendFixed64(p, uint64(obs))
	b := append(make([]byte, 0, len(p)+4), 0x12)
	b = appendVarint(b, uint64(len(p)))
	return append(b, p...)
}

var (
	spanInfoTpl  = []string{"starting %s", "%s step %d ok", "%s used %d tokens", "finished %s in %d ms"}
	spanErrorTpl = []string{"%s failed after %d ms", "error in %s code %d", "%s aborted retry %d"}
)

// spanLogs appends n records for the span, evenly spaced strictly between its
// start and end. Spans with error status get ERROR, others INFO.
func spanLogs(dst []logRec, r *rand.Rand, s *span, service string, n int) []logRec {
	name := strings.ToLower(strings.ReplaceAll(s.name, "_", " "))
	tpls, sev := spanInfoTpl, sevInfo
	if s.isErr {
		tpls, sev = spanErrorTpl, sevError
	}
	dur := s.end - s.start
	for k := 0; k < n; k++ {
		ts := s.start + int64(k+1)*dur/int64(n+1)
		tpl := tpls[r.IntN(len(tpls))]
		var body string
		if strings.Count(tpl, "%") == 2 {
			body = fmt.Sprintf(tpl, name, 1+r.IntN(900))
		} else {
			body = fmt.Sprintf(tpl, name)
		}
		dst = append(dst, logRec{b: encodeLog(ts, ts, sev, body, nil, &s.traceID, &s.id),
			sev: sev, svc: service, body: body, trace: s.traceID, hasTrace: true})
	}
	return dst
}

var logServices = []string{"checkout-api", "orders-svc", "auth-gateway", "inventory-worker", "billing-svc"}

var logSubjects = strings.Fields(`cache queue session invoice order payment inventory search auth profile upload
export webhook scheduler billing notification catalog shipment report ledger`)

type logPattern struct {
	tpl string
	sev int
}

// Ten patterns over twenty subjects give 200 templates.
var logPatterns = []logPattern{
	{"{S} lookup finished for id {id} in {ms} ms", sevInfo},
	{"{S} request handled {path} status {n}", sevInfo},
	{"{S} updated record {id}", sevInfo},
	{"{S} background job {id} completed", sevInfo},
	{"{S} client connected from pool {n}", sevInfo},
	{"{S} pool size {n} in use {m}", sevDebug},
	{"{S} retry {n} scheduled after {ms} ms", sevWarn},
	{"{S} slow operation took {ms} ms", sevWarn},
	{"{S} validation failed for id {id}", sevWarn},
	{"{S} timeout waiting for upstream after {ms} ms", sevError},
}

var logPaths = []string{"/v1/orders/", "/v1/users/", "/v1/items/", "/v1/carts/", "/health/", "/v1/search/", "/v1/pay/", "/v1/ship/"}

// serviceLogGen draws service logs; templates are grouped by severity and
// drawn Zipf-like within the group, so a few lines dominate.
type serviceLogGen struct {
	r     *rand.Rand
	bySev map[int][]string
	zipf  map[int]*rand.Zipf
	sess  []*session
}

func newServiceLogGen(seed uint64) *serviceLogGen {
	g := &serviceLogGen{r: rand.New(rand.NewPCG(seed, 0x5e771c3)), bySev: map[int][]string{}, zipf: map[int]*rand.Zipf{}}
	for _, p := range logPatterns {
		for _, s := range logSubjects {
			g.bySev[p.sev] = append(g.bySev[p.sev], strings.ReplaceAll(p.tpl, "{S}", s))
		}
	}
	for _, sev := range []int{sevDebug, sevInfo, sevWarn, sevError} {
		g.zipf[sev] = rand.NewZipf(g.r, 1.2, 1, uint64(len(g.bySev[sev])-1))
	}
	for i, name := range logServices {
		g.sess = append(g.sess, &session{service: name, resource: encodeResource([]attr{
			str("service.name", name), str("service.version", versions[i%len(versions)]),
			str("deployment.environment.name", "production"), str("host.name", hostNames[i%len(hostNames)]),
		})})
	}
	return g
}

func (g *serviceLogGen) severity() int {
	switch x := g.r.Float64(); {
	case x < 0.80:
		return sevInfo
	case x < 0.88:
		return sevDebug
	case x < 0.96:
		return sevWarn
	}
	return sevError
}

func (g *serviceLogGen) fill(tpl string) string {
	r := g.r
	if strings.Contains(tpl, "{id}") {
		id := 10000 + r.IntN(900000)
		if r.IntN(2) == 0 {
			id = 1000 + r.IntN(10) // some ids come back
		}
		tpl = strings.ReplaceAll(tpl, "{id}", fmt.Sprint(id))
	}
	if strings.Contains(tpl, "{ms}") {
		tpl = strings.ReplaceAll(tpl, "{ms}", fmt.Sprint(1+int(r.ExpFloat64()*8)))
	}
	if strings.Contains(tpl, "{path}") {
		tpl = strings.ReplaceAll(tpl, "{path}", logPaths[r.IntN(len(logPaths))]+fmt.Sprint(r.IntN(20)))
	}
	tpl = strings.ReplaceAll(tpl, "{n}", fmt.Sprint(1+r.IntN(8)))
	return strings.ReplaceAll(tpl, "{m}", fmt.Sprint(r.IntN(8)))
}

// next returns a record, with its resource, filed at ts.
func (g *serviceLogGen) next(ts int64) (*session, logRec) {
	r := g.r
	sev := g.severity()
	t := g.bySev[sev]
	body := g.fill(t[g.zipf[sev].Uint64()])
	sess := g.sess[r.IntN(len(g.sess))]
	status := int64(200)
	switch sev {
	case sevWarn:
		status = []int64{404, 429, 408}[r.IntN(3)]
	case sevError:
		status = []int64{500, 502, 503}[r.IntN(3)]
	}
	attrs := []attr{
		str("http.method", []string{"GET", "GET", "GET", "POST", "PUT", "DELETE"}[r.IntN(6)]),
		num("http.status_code", status), num("thread.id", int64(1+r.IntN(64))),
	}
	rec := logRec{sev: sev, svc: sess.service, body: body}
	obs := ts + int64(r.IntN(2_000_000))
	if r.Float64() < 0.02 {
		rec.zeroTime = true
		ts, obs = 0, ts
	}
	rec.b = encodeLog(ts, obs, sev, body, attrs, nil, nil)
	return sess, rec
}

// genServiceLogs sends c.serviceLogs records spread over the window. Records
// come in bursts that share one millisecond.
func genServiceLogs(c *config, lb *batcher, ls *logStats) error {
	g := newServiceLogGen(c.seed)
	var ts int64
	left := 0
	for i := 0; i < c.serviceLogs; i++ {
		if left == 0 {
			left = 1 + g.r.IntN(6)
			ms := c.start.UnixNano() + int64(float64(c.window.Nanoseconds())*float64(i)/float64(c.serviceLogs))
			ts = ms - ms%1_000_000
		}
		left--
		sess, rec := g.next(ts)
		if err := lb.add(sess, rec.b); err != nil {
			return err
		}
		ls.tally(&rec)
	}
	return nil
}

// logStats is what the generator knows about the records it produced.
type logStats struct {
	records, rejected, wire uint64
	reqs                    int
	withTrace, zeroTime     uint64
	sev                     map[int]uint64
	svc                     map[string]uint64
	traces                  []traceLogCount
	words, pairs            map[string]uint64
	seen                    map[string]bool
}

type traceLogCount struct {
	trace [16]byte
	n     uint64
}

func newLogStats() *logStats {
	return &logStats{sev: map[int]uint64{}, svc: map[string]uint64{}, words: map[string]uint64{},
		pairs: map[string]uint64{}, seen: map[string]bool{}}
}

func (s *logStats) traceLogs(r *logRec, t *traceLogCount) {
	if r.hasTrace {
		t.trace = r.trace
		t.n++
	}
}

func (s *logStats) endTrace(t *traceLogCount) {
	if t.n > 0 && len(s.traces) < 5 {
		s.traces = append(s.traces, *t)
	}
}

func isWord(w string) bool {
	if len(w) < 3 {
		return false
	}
	for i := 0; i < len(w); i++ {
		if w[i] < 'a' || w[i] > 'z' {
			return false
		}
	}
	return true
}

// tally counts the record, and the words and two-word phrases in its body once
// per record. Words are runs of letters (3 or more, no digits) between
// non-alphanumerics, with the case folded.
func (s *logStats) tally(r *logRec) {
	s.records++
	s.sev[r.sev]++
	s.svc[r.svc]++
	if r.hasTrace {
		s.withTrace++
	}
	if r.zeroTime {
		s.zeroTime++
	}
	clear(s.seen)
	// The search folds ASCII case and splits on every byte that is not a letter
	// or a digit, so the words are counted the same way: a phrase is two words
	// next to each other, whatever separates them.
	toks := strings.FieldsFunc(strings.ToLower(r.body), func(c rune) bool {
		return !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9')
	})
	for i, t := range toks {
		if !isWord(t) {
			continue
		}
		if !s.seen[t] {
			s.seen[t] = true
			s.words[t]++
		}
		if i+1 < len(toks) && isWord(toks[i+1]) {
			p := t + " " + toks[i+1]
			if !s.seen[" "+p] {
				s.seen[" "+p] = true
				s.pairs[p]++
			}
		}
	}
}

// pickSamples returns entries at the given fractions of the list ordered by
// count, most frequent first, without repeats.
func pickSamples(m map[string]uint64, fracs ...float64) []map[string]any {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if m[keys[i]] != m[keys[j]] {
			return m[keys[i]] > m[keys[j]]
		}
		return keys[i] < keys[j]
	})
	var out []map[string]any
	last := -1
	for _, f := range fracs {
		i := int(f * float64(len(keys)))
		if i <= last {
			i = last + 1
		}
		if i >= len(keys) {
			break
		}
		last = i
		out = append(out, map[string]any{"text": keys[i], "records": m[keys[i]]})
	}
	return out
}

func (s *logStats) summary() map[string]any {
	sev := map[string]uint64{}
	for k, v := range s.sev {
		sev[sevText[k]] = v
	}
	var traces []map[string]any
	for _, t := range s.traces {
		traces = append(traces, map[string]any{"trace_id": hex.EncodeToString(t.trace[:]), "logs": t.n})
	}
	out := map[string]any{
		"records": s.records, "rejected": s.rejected, "requests": s.reqs, "wire_bytes": s.wire,
		"by_severity": sev, "by_service": s.svc, "with_trace_id": s.withTrace,
		"zero_time_unix_nano": s.zeroTime, "error_records": s.sev[sevError],
		"sample_traces": traces,
		"sample_words":  pickSamples(s.words, 0.3, 0.6, 0.9),
	}
	if p := pickSamples(s.pairs, 0.5); len(p) > 0 {
		out["sample_phrase"] = p[0]
	}
	return out
}

package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"google.golang.org/grpc"
)

// generateLogs runs the generator with the log flags in c, writing traces and
// logs to files.
func generateLogs(t *testing.T, c *config) (tracePath, logPath string, sum *summary) {
	dir := t.TempDir()
	tracePath, logPath = filepath.Join(dir, "t.bin"), filepath.Join(dir, "l.bin")
	tf, err := os.Create(tracePath)
	if err != nil {
		t.Fatal(err)
	}
	lf, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	c.sinks = []sink{newBufFileSink(tf)}
	c.logSinks = []sink{newBufFileSink(lf)}
	c.batchLogs = 100
	if sum, err = run(c); err != nil {
		t.Fatal(err)
	}
	for _, s := range append(c.sinks, c.logSinks...) {
		if err := s.close(); err != nil {
			t.Fatal(err)
		}
	}
	return
}

func readLogs(t *testing.T, path string) []plog.Logs {
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out []plog.Logs
	for len(b) > 0 {
		n := int(b[0])<<24 | int(b[1])<<16 | int(b[2])<<8 | int(b[3])
		ld, err := (&plog.ProtoUnmarshaler{}).UnmarshalLogs(b[4 : 4+n])
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, ld)
		b = b[4+n:]
	}
	return out
}

func eachLog(batches []plog.Logs, f func(service string, lr plog.LogRecord)) {
	for _, ld := range batches {
		rls := ld.ResourceLogs()
		for i := 0; i < rls.Len(); i++ {
			svc, _ := rls.At(i).Resource().Attributes().Get("service.name")
			for j := 0; j < rls.At(i).ScopeLogs().Len(); j++ {
				lrs := rls.At(i).ScopeLogs().At(j).LogRecords()
				for k := 0; k < lrs.Len(); k++ {
					f(svc.Str(), lrs.At(k))
				}
			}
		}
	}
}

func TestNoLogsOutputUnchanged(t *testing.T) {
	for _, g := range []struct {
		mix    string
		traces int
		seed   uint64
		want   string
	}{
		{"chat=0.5,task=0.5", 40, 5, "5b4cb78cba191b7b1c845e31c244470aa99043192413053529e19597402873b3"},
		{"simple=1", 30, 9, "938f725b9955707fbe7fb4ed814e8562f7beb2171ecaddaafe2b6939b4a87762"},
	} {
		p, sum := generate(t, testConfig(t, g.mix, g.traces, g.seed))
		h := sha(t, p)
		if hex.EncodeToString(h[:]) != g.want {
			t.Errorf("%s seed %d: output differs from the output before logs existed", g.mix, g.seed)
		}
		if sum.logs != nil || strings.Contains(string(sum.json()), `"logs"`) {
			t.Error("summary has a logs object with logs off")
		}
	}
}

func TestLogsDeterministic(t *testing.T) {
	mk := func(seed uint64) *config {
		c := testConfig(t, "chat=0.5,task=0.5", 20, seed)
		c.logsPerSpan, c.serviceLogs = 2, 500
		return c
	}
	_, l1, s1 := generateLogs(t, mk(5))
	_, l2, s2 := generateLogs(t, mk(5))
	_, l3, _ := generateLogs(t, mk(6))
	if sha(t, l1) != sha(t, l2) {
		t.Error("same seed produced different log bytes")
	}
	if sha(t, l1) == sha(t, l3) {
		t.Error("different seed produced identical log bytes")
	}
	if string(mustJSON(s1.logs.summary())) != string(mustJSON(s2.logs.summary())) {
		t.Error("same seed produced different summaries")
	}
	// Logs do not change the traces.
	c := testConfig(t, "chat=0.5,task=0.5", 20, 5)
	tp, _ := generate(t, c)
	tp2, _, _ := generateLogs(t, mk(5))
	if sha(t, tp) != sha(t, tp2) {
		t.Error("logs changed the trace bytes")
	}
}

func mustJSON(v any) []byte { b, _ := json.Marshal(v); return b }

func TestLogsPerSpan(t *testing.T) {
	const n = 3
	c := testConfig(t, "chat=0.5,task=0.5", 60, 1)
	c.logsPerSpan = n
	tp, lp, sum := generateLogs(t, c)

	type sp struct {
		start, end uint64
		err        bool
		trace      string
		svc        string
		logs       int
	}
	spans := map[string]*sp{}
	tb, _ := readBatches(t, tp)
	for _, td := range tb {
		rss := td.ResourceSpans()
		for i := 0; i < rss.Len(); i++ {
			svc, _ := rss.At(i).Resource().Attributes().Get("service.name")
			for j := 0; j < rss.At(i).ScopeSpans().Len(); j++ {
				ss := rss.At(i).ScopeSpans().At(j).Spans()
				for k := 0; k < ss.Len(); k++ {
					s := ss.At(k)
					spans[s.SpanID().String()] = &sp{uint64(s.StartTimestamp()), uint64(s.EndTimestamp()),
						s.Status().Code() == ptrace.StatusCodeError, s.TraceID().String(), svc.Str(), 0}
				}
			}
		}
	}
	var total, errs, withTrace uint64
	sevs := map[string]uint64{}
	svcs := map[string]uint64{}
	eachLog(readLogs(t, lp), func(svc string, lr plog.LogRecord) {
		s := spans[lr.SpanID().String()]
		if s == nil {
			t.Fatal("log for an unknown span")
		}
		s.logs++
		total++
		withTrace++
		ts := uint64(lr.Timestamp())
		if ts <= s.start || ts >= s.end {
			t.Errorf("log time %d outside span (%d, %d)", ts, s.start, s.end)
		}
		if lr.TraceID().String() != s.trace || svc != s.svc {
			t.Error("log does not carry its span's trace or resource")
		}
		if s.err {
			errs++
			if lr.SeverityNumber() != plog.SeverityNumberError || lr.SeverityText() != "ERROR" {
				t.Errorf("error span got severity %v %q", lr.SeverityNumber(), lr.SeverityText())
			}
		} else if lr.SeverityNumber() != plog.SeverityNumberInfo || lr.SeverityText() != "INFO" {
			t.Errorf("span got severity %v %q", lr.SeverityNumber(), lr.SeverityText())
		}
		if lr.Body().Str() == "" {
			t.Error("empty body")
		}
		sevs[lr.SeverityText()]++
		svcs[svc]++
	})
	if errs == 0 {
		t.Fatal("no error spans; test is not exercising ERROR logs")
	}
	for id, s := range spans {
		if s.logs != n {
			t.Errorf("span %s has %d logs, want %d", id, s.logs, n)
		}
	}
	l := sum.logs
	if l.records != uint64(len(spans))*n || l.records != total || l.withTrace != withTrace || l.zeroTime != 0 {
		t.Errorf("summary records %d, withTrace %d; decoded %d for %d spans", l.records, l.withTrace, total, len(spans))
	}
	if l.sev[sevError] != errs || l.sev[sevInfo] != total-errs || l.sev[sevInfo] != sevs["INFO"] {
		t.Errorf("summary severities %v, decoded errors %d", l.sev, errs)
	}
	for k, v := range svcs {
		if l.svc[k] != v {
			t.Errorf("service %s: summary %d, decoded %d", k, l.svc[k], v)
		}
	}
	if len(l.traces) != 5 {
		t.Fatalf("%d sample traces", len(l.traces))
	}
	for _, st := range l.traces {
		var want uint64
		for _, s := range spans {
			if s.trace == hex.EncodeToString(st.trace[:]) {
				want += n
			}
		}
		if st.n != want {
			t.Errorf("sample trace has %d logs in the summary, %d expected", st.n, want)
		}
	}
}

func TestServiceLogs(t *testing.T) {
	const n = 20000
	c := testConfig(t, "simple=1", 5, 3)
	c.serviceLogs = n
	_, lp, sum := generateLogs(t, c)
	l := sum.logs

	var total, zero, withTrace uint64
	sevs, svcs := map[string]uint64{}, map[string]uint64{}
	times := map[uint64]int{}
	bodies := map[string]int{}
	var all []string
	lo, hi := uint64(c.start.UnixNano()), uint64(c.start.Add(c.window).UnixNano())
	eachLog(readLogs(t, lp), func(svc string, lr plog.LogRecord) {
		total++
		sevs[lr.SeverityText()]++
		svcs[svc]++
		if !lr.TraceID().IsEmpty() {
			withTrace++
		}
		if lr.Timestamp() == 0 {
			zero++
			if lr.ObservedTimestamp() == 0 {
				t.Error("zero time and no observed time")
			}
		} else {
			times[uint64(lr.Timestamp())]++
			if uint64(lr.Timestamp()) < lo || uint64(lr.Timestamp()) > hi {
				t.Error("time outside the window")
			}
		}
		if lr.Attributes().Len() != 3 {
			t.Error("expected three attributes")
		}
		bodies[lr.Body().Str()]++
		all = append(all, lr.Body().Str())
	})
	if total != n || l.records != n {
		t.Fatalf("decoded %d, summary %d, want %d", total, l.records, n)
	}
	if withTrace != 0 || l.withTrace != 0 || zero != l.zeroTime {
		t.Errorf("trace/zero counts: %d %d, zero %d vs %d", withTrace, l.withTrace, zero, l.zeroTime)
	}
	if f := float64(zero) / n; f < 0.01 || f > 0.03 {
		t.Errorf("zero-time share %.3f", f)
	}
	if len(svcs) != 5 {
		t.Errorf("%d services", len(svcs))
	}
	for k, v := range svcs {
		if l.svc[k] != v {
			t.Errorf("service %s: summary %d, decoded %d", k, l.svc[k], v)
		}
	}
	for _, s := range []int{sevDebug, sevInfo, sevWarn, sevError} {
		if l.sev[s] != sevs[sevText[s]] || l.sev[s] == 0 {
			t.Errorf("severity %s: summary %d, decoded %d", sevText[s], l.sev[s], sevs[sevText[s]])
		}
	}
	if sevs["INFO"] < n*7/10 || sevs["ERROR"] > n/10 {
		t.Errorf("severity mix %v", sevs)
	}
	shared := 0
	for _, k := range times {
		if k > 1 {
			shared += k
		}
	}
	if shared < n/2 {
		t.Errorf("only %d records share a timestamp", shared)
	}
	if len(bodies) < 1000 || len(bodies) > n*9/10 {
		t.Errorf("%d distinct bodies in %d records", len(bodies), n)
	}
	shapes := map[string]int{}
	for b, k := range bodies {
		shapes[strings.Map(func(r rune) rune {
			if r >= '0' && r <= '9' {
				return '#'
			}
			return r
		}, b)] += k
	}
	top := 0
	for _, k := range shapes {
		top = max(top, k)
	}
	if top < n/50 || len(shapes) < 50 {
		t.Errorf("%d templates, most repeated %d times; want Zipf-like repetition over many templates", len(shapes), top)
	}
	if l.wire == 0 || l.reqs == 0 {
		t.Error("no wire bytes")
	}
	if l.sev[sevError] != sevs["ERROR"] {
		t.Error("error count")
	}

	// Sample words and phrase: recount over the decoded bodies.
	sw := l.summary()["sample_words"].([]map[string]any)
	if len(sw) != 3 {
		t.Fatalf("%d sample words", len(sw))
	}
	count := func(text string, phrase bool) (k uint64) {
		for _, b := range all {
			toks := strings.FieldsFunc(strings.ToLower(b), func(r rune) bool { return !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9') })
			if phrase {
				if strings.Contains(" "+strings.Join(toks, " ")+" ", " "+text+" ") {
					k++
				}
				continue
			}
			for _, w := range toks {
				if w == text {
					k++
					break
				}
			}
		}
		return
	}
	for _, w := range sw {
		if got := count(w["text"].(string), false); got != w["records"].(uint64) || got == 0 {
			t.Errorf("word %v: summary %v, recount %d", w["text"], w["records"], got)
		}
	}
	ph := l.summary()["sample_phrase"].(map[string]any)
	if got := count(ph["text"].(string), true); got != ph["records"].(uint64) || got == 0 {
		t.Errorf("phrase %v: summary %v, recount %d", ph["text"], ph["records"], got)
	}
}

type logServer struct {
	plogotlp.UnimplementedGRPCServer
	records  atomic.Int64
	rejectOf int // reject this many records of every request
}

func (s *logServer) Export(_ context.Context, r plogotlp.ExportRequest) (plogotlp.ExportResponse, error) {
	s.records.Add(int64(r.Logs().LogRecordCount()))
	resp := plogotlp.NewExportResponse()
	if s.rejectOf > 0 {
		resp.PartialSuccess().SetRejectedLogRecords(int64(s.rejectOf))
		resp.PartialSuccess().SetErrorMessage("no time")
	}
	return resp, nil
}

func TestLogsGRPC(t *testing.T) {
	for _, reject := range []int{0, 1} {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		srv, ls := grpc.NewServer(), &logServer{rejectOf: reject}
		plogotlp.RegisterGRPCServer(srv, ls)
		go srv.Serve(lis)

		gs, err := newGRPCSink(lis.Addr().String(), 0, "gzip")
		if err != nil {
			t.Fatal(err)
		}
		gs.logs = true
		c := testConfig(t, "simple=1", 3, 3)
		c.logsPerSpan, c.serviceLogs, c.batchLogs = 1, 1000, 100
		c.sinks = []sink{newBufFileSink(mustCreate(t))}
		c.logSinks = []sink{gs}
		sum, err := run(c)
		if err != nil {
			t.Fatal(err)
		}
		gs.close()
		srv.Stop()
		if uint64(ls.records.Load()) != sum.logs.records {
			t.Errorf("server got %d, generated %d", ls.records.Load(), sum.logs.records)
		}
		if want := uint64(reject) * uint64(sum.logs.reqs); gs.rejected != want {
			t.Errorf("rejected %d, want %d", gs.rejected, want)
		}
	}
}

func mustCreate(t *testing.T) *os.File {
	f, err := os.Create(filepath.Join(t.TempDir(), "x"))
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// The server's search folds case and splits on every byte that is not a letter
// or a digit; the counts of the sample words and phrase must agree with that.
func TestTallyFollowsSearchTokens(t *testing.T) {
	l := newLogStats()
	for _, b := range []string{"Retry scheduled", "retry scheduled", "handled /health/3 ok", "gpt-4o retry-scheduled"} {
		l.tally(&logRec{body: b})
	}
	if l.words["retry"] != 3 || l.words["scheduled"] != 3 {
		t.Errorf("words: retry %d, scheduled %d, want 3 and 3", l.words["retry"], l.words["scheduled"])
	}
	if l.pairs["retry scheduled"] != 3 {
		t.Errorf("phrase retry scheduled: %d, want 3", l.pairs["retry scheduled"])
	}
	if l.pairs["handled health"] != 1 {
		t.Errorf("phrase handled health: %d, want 1", l.pairs["handled health"])
	}
	if l.words["gpt"] != 1 || l.pairs["gpt retry"] != 0 {
		t.Errorf("gpt %d, gpt retry %d", l.words["gpt"], l.pairs["gpt retry"])
	}
}

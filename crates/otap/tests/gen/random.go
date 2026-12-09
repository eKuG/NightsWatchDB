package main

// Random mode: `go run . -random <dir> [streams per signal] [first seed]`
// writes small streams of random shape, one directory per stream, in the
// layout of the fixtures. Seeds are fixed, so a run writes the same bytes
// every time. A message the reference consumer refuses gets a
// `refused-<n>.txt` instead of `expected-<n>.otlp`, and the stream ends there;
// a stream the reference producer refuses is not written.

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	colarspb "github.com/open-telemetry/otel-arrow/go/api/experimental/arrow/v1"
	cfg "github.com/open-telemetry/otel-arrow/go/pkg/config"
	arrowrecord "github.com/open-telemetry/otel-arrow/go/pkg/otel/arrow_record"
	"github.com/open-telemetry/otel-arrow/go/pkg/record_message"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/protobuf/proto"
)

type gen struct {
	r *rand.Rand
	// pool of strings shared by a stream, so dictionaries are reused
	pool []string
	// wide makes values unique and many, to push dictionary indexes past 16 bits
	wide int
	uniq int
	// big multiplies the number of items of a message
	big int
	// huge allows times at and past 2^63
	huge bool
}

func (g *gen) n(max int) int  { return g.r.IntN(max + 1) }
func (g *gen) p(pct int) bool { return g.r.IntN(100) < pct }

var odd = []string{"", "ü", "日本語", "😀", "a\x00b", "tab\tnew\nline", "é́", "x"}

func (g *gen) str() string {
	if g.wide > 0 {
		g.uniq++
		return fmt.Sprintf("w%07d", g.uniq)
	}
	switch g.r.IntN(10) {
	case 0:
		return odd[g.r.IntN(len(odd))]
	case 1:
		return strings.Repeat(string(rune('a'+g.r.IntN(26))), g.r.IntN(100))
	case 2, 3:
		return fmt.Sprintf("u-%d", g.r.Uint64())
	default:
		return g.pool[g.r.IntN(len(g.pool))]
	}
}

func (g *gen) key() string {
	if g.p(5) {
		return ""
	}
	return g.pool[g.r.IntN(len(g.pool))]
}

var ints = []int64{0, 1, -1, math.MaxInt64, math.MinInt64, math.MaxInt32, math.MinInt32, 255, 256, 65535, 65536}

func (g *gen) int() int64 {
	if g.p(50) {
		return ints[g.r.IntN(len(ints))]
	}
	return int64(g.r.Uint64())
}

var doubles = []float64{0, math.Copysign(0, -1), 1, -1, 0.5, math.NaN(), math.Inf(1), math.Inf(-1),
	math.MaxFloat64, math.SmallestNonzeroFloat64, -math.MaxFloat64, 1e-310, 65504, 3.4028234663852886e38}

func (g *gen) double() float64 {
	v := math.Float64frombits(g.r.Uint64())
	if g.p(50) {
		v = doubles[g.r.IntN(len(doubles))]
	}
	if avoidKnown && math.IsNaN(v) {
		v = 2.5
	}
	return v
}

// avoidKnown leaves out the inputs whose differences are already known
// (empty bytes, NaN, exemplars without a value, times past 2^63), so that a
// run can look for others: OTAPGEN_AVOID_KNOWN=1.
var avoidKnown = os.Getenv("OTAPGEN_AVOID_KNOWN") == "1"

func (g *gen) bytes() []byte {
	n := g.n(40)
	if avoidKnown {
		n++
	}
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(g.r.IntN(256))
	}
	return b
}

var times = []uint64{0, 1, math.MaxUint64, math.MaxInt64, math.MaxInt64 + 1, 1 << 62, t0}

func (g *gen) time() pcommon.Timestamp {
	if g.p(40) {
		t := times[g.r.IntN(len(times))]
		if t > math.MaxInt64 && !g.huge {
			t = 0
		}
		return pcommon.Timestamp(t)
	}
	return pcommon.Timestamp(t0 + g.r.Uint64N(1<<40))
}

func (g *gen) id16() pcommon.TraceID {
	var b [16]byte
	if !g.p(10) {
		for i := range b {
			b[i] = byte(g.r.IntN(256))
		}
	}
	return b
}

func (g *gen) id8() pcommon.SpanID {
	var b [8]byte
	if !g.p(10) {
		for i := range b {
			b[i] = byte(g.r.IntN(256))
		}
	}
	return b
}

// value sets v to a random value; depth bounds nesting.
func (g *gen) value(v pcommon.Value, depth int) {
	k := g.r.IntN(9)
	if depth <= 0 && k >= 5 && k <= 6 {
		k = 0
	}
	switch k {
	case 0:
		v.SetStr(g.str())
	case 1:
		v.SetInt(g.int())
	case 2:
		v.SetDouble(g.double())
	case 3:
		v.SetBool(g.p(50))
	case 4:
		v.SetEmptyBytes().FromRaw(g.bytes())
	case 5:
		m := v.SetEmptyMap()
		for i, n := 0, g.n(4); i < n; i++ {
			g.value(m.PutEmpty(g.key()), depth-1)
		}
	case 6:
		s := v.SetEmptySlice()
		for i, n := 0, g.n(4); i < n; i++ {
			g.value(s.AppendEmpty(), depth-1)
		}
	case 7:
		// Empty
	default:
		v.SetStr(g.pool[g.r.IntN(len(g.pool))])
	}
}

func (g *gen) attrs(m pcommon.Map, max int) {
	depth := 3
	if g.p(3) {
		depth = 12
	}
	for i, n := 0, g.n(max); i < n; i++ {
		g.value(m.PutEmpty(g.key()), depth)
	}
}

func (g *gen) resource(r pcommon.Resource) {
	g.attrs(r.Attributes(), 4)
	if g.p(20) {
		r.SetDroppedAttributesCount(uint32(g.n(5)))
	}
}

func (g *gen) scope(s pcommon.InstrumentationScope) {
	if g.p(70) {
		s.SetName(g.str())
	}
	if g.p(50) {
		s.SetVersion(g.str())
	}
	g.attrs(s.Attributes(), 3)
	if g.p(20) {
		s.SetDroppedAttributesCount(uint32(g.n(5)))
	}
}

func (g *gen) url() string {
	if g.p(50) {
		return ""
	}
	return "https://opentelemetry.io/schemas/" + g.pool[g.r.IntN(4)]
}

func (g *gen) traces() ptrace.Traces {
	td := ptrace.NewTraces()
	for i, n := 0, g.n(3); i < n; i++ {
		rs := td.ResourceSpans().AppendEmpty()
		rs.SetSchemaUrl(g.url())
		g.resource(rs.Resource())
		for j, m := 0, 1+g.n(2); j < m; j++ {
			ss := rs.ScopeSpans().AppendEmpty()
			ss.SetSchemaUrl(g.url())
			g.scope(ss.Scope())
			for k, c := 0, g.n(12*g.big); k < c; k++ {
				g.span(ss.Spans().AppendEmpty())
			}
		}
	}
	return td
}

func (g *gen) span(sp ptrace.Span) {
	sp.SetTraceID(g.id16())
	sp.SetSpanID(g.id8())
	if g.p(60) {
		sp.SetParentSpanID(g.id8())
	}
	if g.p(90) {
		sp.SetName(g.str())
	}
	sp.SetKind(ptrace.SpanKind(g.n(5)))
	sp.SetStartTimestamp(g.time())
	sp.SetEndTimestamp(g.time())
	if g.p(30) {
		sp.TraceState().FromRaw(g.str())
	}
	if g.p(30) {
		sp.SetFlags(uint32(g.r.Uint32()))
	}
	if g.p(20) {
		sp.SetDroppedAttributesCount(uint32(g.n(9)))
		sp.SetDroppedEventsCount(uint32(g.n(9)))
		sp.SetDroppedLinksCount(uint32(g.n(9)))
	}
	if g.p(40) {
		sp.Status().SetCode(ptrace.StatusCode(g.n(2)))
		if g.p(50) {
			sp.Status().SetMessage(g.str())
		}
	}
	g.attrs(sp.Attributes(), 6)
	for i, n := 0, g.n(3); i < n; i++ {
		ev := sp.Events().AppendEmpty()
		ev.SetTimestamp(g.time())
		if g.p(80) {
			ev.SetName(g.str())
		}
		g.attrs(ev.Attributes(), 3)
		if g.p(20) {
			ev.SetDroppedAttributesCount(uint32(g.n(9)))
		}
	}
	for i, n := 0, g.n(3); i < n; i++ {
		l := sp.Links().AppendEmpty()
		l.SetTraceID(g.id16())
		l.SetSpanID(g.id8())
		if g.p(30) {
			l.TraceState().FromRaw(g.str())
		}
		if g.p(30) {
			l.SetFlags(uint32(g.r.Uint32()))
		}
		g.attrs(l.Attributes(), 3)
		if g.p(20) {
			l.SetDroppedAttributesCount(uint32(g.n(9)))
		}
	}
}

func (g *gen) logs() plog.Logs {
	ld := plog.NewLogs()
	for i, n := 0, g.n(3); i < n; i++ {
		rl := ld.ResourceLogs().AppendEmpty()
		rl.SetSchemaUrl(g.url())
		g.resource(rl.Resource())
		for j, m := 0, 1+g.n(2); j < m; j++ {
			sl := rl.ScopeLogs().AppendEmpty()
			sl.SetSchemaUrl(g.url())
			g.scope(sl.Scope())
			for k, c := 0, g.n(12*g.big); k < c; k++ {
				lr := sl.LogRecords().AppendEmpty()
				lr.SetTimestamp(g.time())
				lr.SetObservedTimestamp(g.time())
				if g.p(50) {
					lr.SetSeverityNumber(plog.SeverityNumber(g.n(24)))
				}
				if g.p(50) {
					lr.SetSeverityText(g.str())
				}
				if g.p(85) {
					g.value(lr.Body(), 4)
				}
				g.attrs(lr.Attributes(), 6)
				if g.p(20) {
					lr.SetDroppedAttributesCount(uint32(g.n(9)))
				}
				if g.p(30) {
					lr.SetFlags(plog.LogRecordFlags(g.r.Uint32()))
				}
				if g.p(50) {
					lr.SetTraceID(g.id16())
					lr.SetSpanID(g.id8())
				}
				if g.p(20) {
					lr.SetEventName(g.str())
				}
			}
		}
	}
	return ld
}

func (g *gen) exemplars(es pmetric.ExemplarSlice) {
	for i, n := 0, g.n(3); i < n; i++ {
		e := es.AppendEmpty()
		e.SetTimestamp(g.time())
		switch g.r.IntN(5) {
		case 0, 1:
			e.SetIntValue(ints[g.r.IntN(3)])
		case 2, 3:
			v := doubles[g.r.IntN(6)]
			if avoidKnown && math.IsNaN(v) {
				v = 2.5
			}
			e.SetDoubleValue(v)
		default:
			if avoidKnown {
				e.SetIntValue(7)
			}
		}
		if g.p(50) {
			e.SetTraceID(g.id16())
			e.SetSpanID(g.id8())
		}
		g.attrs(e.FilteredAttributes(), 2)
	}
}

func (g *gen) counts(n int) []uint64 {
	c := make([]uint64, n)
	for i := range c {
		if g.p(30) {
			c[i] = g.r.Uint64()
		} else {
			c[i] = uint64(g.n(3))
		}
	}
	return c
}

func (g *gen) bounds(n int) []float64 {
	b := make([]float64, n)
	for i := range b {
		b[i] = g.double()
	}
	return b
}

func (g *gen) metrics() pmetric.Metrics {
	md := pmetric.NewMetrics()
	for i, n := 0, g.n(3); i < n; i++ {
		rm := md.ResourceMetrics().AppendEmpty()
		rm.SetSchemaUrl(g.url())
		g.resource(rm.Resource())
		for j, m := 0, 1+g.n(2); j < m; j++ {
			sm := rm.ScopeMetrics().AppendEmpty()
			sm.SetSchemaUrl(g.url())
			g.scope(sm.Scope())
			for k, c := 0, g.n(6*g.big); k < c; k++ {
				g.metric(sm.Metrics().AppendEmpty())
			}
		}
	}
	return md
}

func (g *gen) temporality() pmetric.AggregationTemporality {
	return pmetric.AggregationTemporality(g.n(2))
}

func (g *gen) metric(m pmetric.Metric) {
	if g.p(90) {
		m.SetName(g.str())
	}
	if g.p(40) {
		m.SetDescription(g.str())
	}
	if g.p(40) {
		m.SetUnit(g.str())
	}
	if g.p(10) {
		g.attrs(m.Metadata(), 2)
	}
	points := g.n(5)
	switch g.r.IntN(6) {
	case 0, 1:
		var dps pmetric.NumberDataPointSlice
		if g.p(50) {
			dps = m.SetEmptyGauge().DataPoints()
		} else {
			s := m.SetEmptySum()
			s.SetAggregationTemporality(g.temporality())
			s.SetIsMonotonic(g.p(50))
			dps = s.DataPoints()
		}
		for i := 0; i < points; i++ {
			dp := dps.AppendEmpty()
			g.attrs(dp.Attributes(), 3)
			dp.SetStartTimestamp(g.time())
			dp.SetTimestamp(g.time())
			switch g.r.IntN(5) {
			case 0, 1:
				dp.SetIntValue(g.int())
			case 2, 3:
				dp.SetDoubleValue(g.double())
			}
			if g.p(20) {
				dp.SetFlags(pmetric.DataPointFlags(g.r.Uint32()))
			}
			g.exemplars(dp.Exemplars())
		}
	case 2:
		h := m.SetEmptyHistogram()
		h.SetAggregationTemporality(g.temporality())
		for i := 0; i < points; i++ {
			dp := h.DataPoints().AppendEmpty()
			g.attrs(dp.Attributes(), 3)
			dp.SetStartTimestamp(g.time())
			dp.SetTimestamp(g.time())
			dp.SetCount(uint64(g.int()))
			if g.p(70) {
				dp.SetSum(g.double())
			}
			if g.p(50) {
				dp.SetMin(g.double())
			}
			if g.p(50) {
				dp.SetMax(g.double())
			}
			nb := g.n(6)
			dp.BucketCounts().FromRaw(g.counts(nb))
			if g.p(80) && nb > 0 {
				dp.ExplicitBounds().FromRaw(g.bounds(nb - 1))
			} else {
				dp.ExplicitBounds().FromRaw(g.bounds(g.n(3)))
			}
			if g.p(20) {
				dp.SetFlags(pmetric.DataPointFlags(g.r.Uint32()))
			}
			g.exemplars(dp.Exemplars())
		}
	case 3:
		h := m.SetEmptyExponentialHistogram()
		h.SetAggregationTemporality(g.temporality())
		for i := 0; i < points; i++ {
			dp := h.DataPoints().AppendEmpty()
			g.attrs(dp.Attributes(), 3)
			dp.SetStartTimestamp(g.time())
			dp.SetTimestamp(g.time())
			dp.SetCount(uint64(g.int()))
			if g.p(70) {
				dp.SetSum(g.double())
			}
			if g.p(50) {
				dp.SetMin(g.double())
			}
			if g.p(50) {
				dp.SetMax(g.double())
			}
			dp.SetScale(int32(g.int()))
			dp.SetZeroCount(uint64(g.n(9)))
			if g.p(50) {
				dp.SetZeroThreshold(g.double())
			}
			if g.p(70) {
				dp.Positive().SetOffset(int32(g.int()))
				dp.Positive().BucketCounts().FromRaw(g.counts(g.n(6)))
			}
			if g.p(50) {
				dp.Negative().SetOffset(int32(g.int()))
				dp.Negative().BucketCounts().FromRaw(g.counts(g.n(6)))
			}
			if g.p(20) {
				dp.SetFlags(pmetric.DataPointFlags(g.r.Uint32()))
			}
			g.exemplars(dp.Exemplars())
		}
	case 4:
		s := m.SetEmptySummary()
		for i := 0; i < points; i++ {
			dp := s.DataPoints().AppendEmpty()
			g.attrs(dp.Attributes(), 3)
			dp.SetStartTimestamp(g.time())
			dp.SetTimestamp(g.time())
			dp.SetCount(uint64(g.int()))
			dp.SetSum(g.double())
			for q, nq := 0, g.n(4); q < nq; q++ {
				qv := dp.QuantileValues().AppendEmpty()
				qv.SetQuantile(doubles[g.r.IntN(5)])
				qv.SetValue(g.double())
			}
			if g.p(20) {
				dp.SetFlags(pmetric.DataPointFlags(g.r.Uint32()))
			}
		}
	default:
		// no data
	}
}

// wideLogs is one message of n log records, each with an attribute whose
// value is new, so a string dictionary grows by n entries.
func (g *gen) wideLogs(n int) plog.Logs {
	ld := plog.NewLogs()
	sl := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
	for i := 0; i < n; i++ {
		lr := sl.LogRecords().AppendEmpty()
		lr.SetTimestamp(pcommon.Timestamp(t0 + uint64(i)))
		lr.Attributes().PutStr("k", g.str())
	}
	return ld
}

func (g *gen) options() ([]cfg.Option, string) {
	var o []cfg.Option
	var d []string
	if g.p(50) {
		o = append(o, cfg.WithNoZstd())
		d = append(d, "zstd off")
	}
	switch g.r.IntN(7) {
	case 0:
		o = append(o, cfg.WithNoDictionary())
		d = append(d, "no dictionary")
	case 1:
		o = append(o, cfg.WithUint8InitDictIndex(), cfg.WithUint8LimitDictIndex())
		d = append(d, "dictionary index u8, limit u8")
	case 2:
		o = append(o, cfg.WithUint8InitDictIndex(), cfg.WithUint32LimitDictIndex())
		d = append(d, "dictionary index u8, limit u32")
	case 3:
		o = append(o, cfg.WithUint8InitDictIndex(), cfg.WithUint16LimitDictIndex(), cfg.WithDictResetThreshold(0.9))
		d = append(d, "dictionary index u8, limit u16, reset threshold 0.9")
	case 4:
		o = append(o, cfg.WithUint8InitDictIndex(), cfg.WithUint8LimitDictIndex(), cfg.WithDictResetThreshold(1))
		d = append(d, "dictionary index u8, limit u8, reset threshold 1")
	}
	if g.p(30) {
		o = append(o, cfg.WithOrderSpanBy(cfg.OrderSpanBy(g.n(6))))
		d = append(d, "span order varied")
	}
	return o, strings.Join(d, ", ")
}

type randomJSON struct {
	Signal   string   `json:"signal"`
	Seed     uint64   `json:"seed"`
	Options  string   `json:"options"`
	Messages int      `json:"messages"`
	Events   []string `json:"events"`
}

func randomCase(signal string, seed uint64) (Case, *gen) {
	g := &gen{r: rand.New(rand.NewPCG(seed, uint64(len(signal)))), big: 1}
	for i := 0; i < 40; i++ {
		g.pool = append(g.pool, fmt.Sprintf("p%d", i))
	}
	opts, desc := g.options()
	g.huge = g.p(15) && !avoidKnown
	c := Case{Name: fmt.Sprintf("%s-r%05d", signal, seed), Signal: signal, Desc: desc, Opts: opts}
	for i, n := 0, 1+g.n(4); i < n; i++ {
		// A message of many new values: dictionary overflows, upgrades and resets.
		g.big, g.wide = 1, 0
		if g.p(25) {
			g.big, g.wide = 8, 1
		}
		switch signal {
		case "traces":
			c.Msgs = append(c.Msgs, g.traces())
		case "logs":
			c.Msgs = append(c.Msgs, g.logs())
		case "metrics":
			c.Msgs = append(c.Msgs, g.metrics())
		}
	}
	return c, g
}

// randomRoundTrip is roundTrip that keeps the produced batch when the
// consumer refuses it.
func randomRoundTrip(signal string, m any, prod *arrowrecord.Producer, cons *arrowrecord.Consumer) (bar *colarspb.BatchArrowRecords, exp []byte, refused, err error) {
	switch signal {
	case "traces":
		td := m.(ptrace.Traces)
		if bar, err = prod.BatchArrowRecordsFromTraces(td); err != nil {
			return
		}
		got, cerr := cons.TracesFrom(bar)
		if cerr != nil {
			return bar, nil, cerr, nil
		}
		o := ptrace.NewTraces()
		if len(got) > 0 {
			o = got[0]
		}
		canonTraces(o)
		exp, err = ptraceotlp.NewExportRequestFromTraces(o).MarshalProto()
	case "logs":
		ld := m.(plog.Logs)
		if bar, err = prod.BatchArrowRecordsFromLogs(ld); err != nil {
			return
		}
		got, cerr := cons.LogsFrom(bar)
		if cerr != nil {
			return bar, nil, cerr, nil
		}
		o := plog.NewLogs()
		if len(got) > 0 {
			o = got[0]
		}
		canonLogs(o)
		exp, err = plogotlp.NewExportRequestFromLogs(o).MarshalProto()
	case "metrics":
		md := m.(pmetric.Metrics)
		if bar, err = prod.BatchArrowRecordsFromMetrics(md); err != nil {
			return
		}
		got, cerr := cons.MetricsFrom(bar)
		if cerr != nil {
			return bar, nil, cerr, nil
		}
		o := pmetric.NewMetrics()
		if len(got) > 0 {
			o = got[0]
		}
		canonMetrics(o)
		exp, err = pmetricotlp.NewExportRequestFromMetrics(o).MarshalProto()
	}
	return
}

func runRandom(out string, c Case) (status string) {
	dir := filepath.Join(out, c.Name)
	defer func() {
		if r := recover(); r != nil {
			os.RemoveAll(dir)
			status = fmt.Sprintf("reference panicked: %v", r)
		}
	}()
	must(os.MkdirAll(dir, 0o755))
	obs := &observer{}
	prod := arrowrecord.NewProducerWithOptions(append(append([]cfg.Option{}, c.Opts...), cfg.WithObserver(obs))...)
	defer prod.Close()
	cons := arrowrecord.NewConsumer()
	defer cons.Close()
	var stream bytes.Buffer
	var events []string
	n := 0
	for i, m := range c.Msgs {
		bar, exp, refused, err := randomRoundTrip(c.Signal, m, prod, cons)
		if err != nil {
			os.RemoveAll(dir)
			return fmt.Sprintf("message %d not produced: %v", i, err)
		}
		for _, e := range obs.events {
			if !strings.HasPrefix(e, "new field") {
				events = append(events, fmt.Sprintf("message %d: %s", i, e))
			}
		}
		obs.events = nil
		raw, err := proto.Marshal(bar)
		must(err)
		stream.Write(binary.LittleEndian.AppendUint32(nil, uint32(len(raw))))
		stream.Write(raw)
		n++
		var in []byte
		switch c.Signal {
		case "traces":
			in, err = ptraceotlp.NewExportRequestFromTraces(m.(ptrace.Traces)).MarshalProto()
		case "logs":
			in, err = plogotlp.NewExportRequestFromLogs(m.(plog.Logs)).MarshalProto()
		case "metrics":
			in, err = pmetricotlp.NewExportRequestFromMetrics(m.(pmetric.Metrics)).MarshalProto()
		}
		must(err)
		must(os.WriteFile(filepath.Join(dir, fmt.Sprintf("input-%d.otlp", i)), in, 0o644))
		if refused != nil {
			must(os.WriteFile(filepath.Join(dir, fmt.Sprintf("refused-%d.txt", i)), []byte(refused.Error()+"\n"), 0o644))
			status = "refused at message " + strconv.Itoa(i)
			break
		}
		must(os.WriteFile(filepath.Join(dir, fmt.Sprintf("expected-%d.otlp", i)), exp, 0o644))
	}
	must(os.WriteFile(filepath.Join(dir, "stream.bin"), stream.Bytes(), 0o644))
	if events == nil {
		events = []string{}
	}
	js, err := json.MarshalIndent(randomJSON{c.Signal, 0, c.Desc, n, events}, "", "  ")
	must(err)
	must(os.WriteFile(filepath.Join(dir, "case.json"), append(js, '\n'), 0o644))
	return status
}

func randomMain(args []string) {
	out, count, first := "../corpus", 100, uint64(1)
	if len(args) > 0 {
		out = args[0]
	}
	if len(args) > 1 {
		count, _ = strconv.Atoi(args[1])
	}
	if len(args) > 2 {
		first, _ = strconv.ParseUint(args[2], 10, 64)
	}
	must(os.MkdirAll(out, 0o755))
	tally := map[string]int{}
	for _, signal := range []string{"traces", "logs", "metrics"} {
		for s := first; s < first+uint64(count); s++ {
			c, _ := randomCase(signal, s)
			st := runRandom(out, c)
			if st != "" {
				fmt.Printf("%s: %s\n", c.Name, st)
				tally[signal+" "+strings.SplitN(st, ":", 2)[0]]++
			}
			tally[signal]++
		}
	}
	// Streams whose string dictionaries pass 65536 entries: u8 to u16 to u32
	// key upgrades, and a fallback to plain values at a u16 limit.
	wide := []struct {
		name string
		opts []cfg.Option
	}{
		{"logs-wide-u32", []cfg.Option{cfg.WithUint8InitDictIndex(), cfg.WithUint32LimitDictIndex()}},
		{"logs-wide-u16-fallback", []cfg.Option{cfg.WithUint8InitDictIndex(), cfg.WithUint16LimitDictIndex()}},
	}
	for _, w := range wide {
		g := &gen{r: rand.New(rand.NewPCG(7, 7)), wide: 1, big: 1}
		c := Case{Name: w.name, Signal: "logs", Desc: w.name, Opts: w.opts}
		for _, n := range []int{200, 33000, 33000, 300} {
			c.Msgs = append(c.Msgs, g.wideLogs(n))
		}
		if st := runRandom(out, c); st != "" {
			fmt.Printf("%s: %s\n", c.Name, st)
		}
	}
	fmt.Println(tally)
}

// wrapWatch records whether a produced record of one payload type has a
// parent id at or above `over`: a difference that only wraps back to the
// right parent in unsigned arithmetic.
type wrapWatch struct {
	observer
	ty    colarspb.ArrowPayloadType
	over  uint64
	found bool
}

func (w *wrapWatch) OnRecord(r arrow.Record, t record_message.PayloadType) {
	if t != w.ty {
		return
	}
	for i, f := range r.Schema().Fields() {
		if f.Name != "parent_id" {
			continue
		}
		switch a := r.Column(i).(type) {
		case *array.Uint16:
			for j := 0; j < a.Len(); j++ {
				w.found = w.found || a.IsValid(j) && uint64(a.Value(j)) >= w.over
			}
		case *array.Uint32:
			for j := 0; j < a.Len(); j++ {
				w.found = w.found || a.IsValid(j) && uint64(a.Value(j)) >= w.over
			}
		}
	}
}

// wraps reports whether producing m makes a parent id of payload type ty
// wrap around.
func wraps(signal string, m any, ty colarspb.ArrowPayloadType, over uint64) bool {
	w := &wrapWatch{ty: ty, over: over}
	prod := arrowrecord.NewProducerWithOptions(cfg.WithNoZstd(), cfg.WithObserver(w))
	defer prod.Close()
	var err error
	switch signal {
	case "traces":
		_, err = prod.BatchArrowRecordsFromTraces(m.(ptrace.Traces))
	case "metrics":
		_, err = prod.BatchArrowRecordsFromMetrics(m.(pmetric.Metrics))
	}
	return err == nil && w.found
}

// exemplarValues is a gauge with one point per value, each point with one
// exemplar of that value ("" is an exemplar without a value).
func exemplarValues(vals []string) pmetric.Metrics {
	md := pmetric.NewMetrics()
	m := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	m.SetName("g")
	dps := m.SetEmptyGauge().DataPoints()
	for i, v := range vals {
		dp := dps.AppendEmpty()
		dp.SetTimestamp(pcommon.Timestamp(t0 + uint64(i)))
		dp.SetIntValue(int64(i))
		e := dp.Exemplars().AppendEmpty()
		switch v {
		case "nan":
			e.SetDoubleValue(math.NaN())
		case "1":
			e.SetDoubleValue(1)
		}
	}
	return md
}

// spanDoubles is one span per value, each with attribute "k" of that value.
func spanDoubles(vals []float64) ptrace.Traces {
	td := ptrace.NewTraces()
	ss := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty()
	for i, v := range vals {
		sp := ss.Spans().AppendEmpty()
		sp.SetTraceID(tid(1))
		sp.SetSpanID(sid(i + 1))
		sp.SetName("s")
		sp.Attributes().PutDouble("k", v)
	}
	return td
}

// smallest finds, over growing sizes and fixed seeds, the first value list
// for which build makes a parent id wrap.
func smallest[T any](choices []T, wrapsFor func([]T) bool) []T {
	for n := 2; n <= 40; n++ {
		r := rand.New(rand.NewPCG(uint64(n), 3))
		for try := 0; try < 3000; try++ {
			vals := make([]T, n)
			for i := range vals {
				vals[i] = choices[r.IntN(len(choices))]
			}
			if wrapsFor(vals) {
				return vals
			}
		}
	}
	return nil
}

// minimalCases are the smallest streams that show one behaviour each of the
// reference that a decoder must mirror, with the producer options of the
// Collector's exporter (no IPC compression). They are written with the
// fixtures.
func minimalCases() []Case {
	opts := []cfg.Option{cfg.WithNoZstd()}
	cases := []Case{}
	// Three spans and three log records whose attribute "k" is empty bytes.
	bytesTraces := ptrace.NewTraces()
	ss := bytesTraces.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty()
	for i := 0; i < 3; i++ {
		sp := ss.Spans().AppendEmpty()
		sp.SetTraceID(tid(1))
		sp.SetSpanID(sid(i + 1))
		sp.SetName("s")
		sp.Attributes().PutEmptyBytes("k")
	}
	cases = append(cases, Case{Name: "min-traces-empty-bytes", Signal: "traces", Desc: "three spans whose attribute k is empty bytes, which the producer writes as null; parent ids are differences between equal nulls", Opts: opts, Msgs: []any{bytesTraces}})
	bytesLogs := plog.NewLogs()
	sl := bytesLogs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
	for i := 0; i < 3; i++ {
		lr := sl.LogRecords().AppendEmpty()
		lr.SetTimestamp(pcommon.Timestamp(t0 + uint64(i)))
		lr.Attributes().PutEmptyBytes("k")
	}
	cases = append(cases, Case{Name: "min-logs-empty-bytes", Signal: "logs", Desc: "three log records whose attribute k is empty bytes, which the producer writes as null; parent ids are differences between equal nulls", Opts: opts, Msgs: []any{bytesLogs}})
	// Times at and past 2^63, which OTLP carries as unsigned numbers.
	big := pcommon.Timestamp(uint64(math.MaxInt64) + 2)
	timeTraces := ptrace.NewTraces()
	sp := timeTraces.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	sp.SetTraceID(tid(1))
	sp.SetSpanID(sid(1))
	sp.SetName("s")
	sp.SetStartTimestamp(big)
	sp.SetEndTimestamp(big + 5)
	cases = append(cases, Case{Name: "min-traces-time-past-i64", Signal: "traces", Desc: "a span that starts at 2^63 + 1 and ends 5 ns later; the producer writes int64(t)", Opts: opts, Msgs: []any{timeTraces}})
	timeLogs := plog.NewLogs()
	lr := timeLogs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	lr.SetTimestamp(pcommon.Timestamp(math.MaxUint64))
	lr.Body().SetStr("b")
	cases = append(cases, Case{Name: "min-logs-time-past-i64", Signal: "logs", Desc: "a log record at time 2^64 - 1; the producer writes int64(t)", Opts: opts, Msgs: []any{timeLogs}})
	timeMetrics := pmetric.NewMetrics()
	tm := timeMetrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	tm.SetName("g")
	tdp := tm.SetEmptyGauge().DataPoints().AppendEmpty()
	tdp.SetTimestamp(big)
	tdp.SetIntValue(1)
	cases = append(cases, Case{Name: "min-metrics-time-past-i64", Signal: "metrics", Desc: "a gauge point at time 2^63 + 1; the producer writes int64(t)", Opts: opts, Msgs: []any{timeMetrics}})
	// A span that ends before it starts, both times below 2^63.
	backTraces := ptrace.NewTraces()
	bsp := backTraces.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	bsp.SetTraceID(tid(1))
	bsp.SetSpanID(sid(1))
	bsp.SetName("s")
	bsp.SetStartTimestamp(pcommon.Timestamp(t0 + 10))
	bsp.SetEndTimestamp(pcommon.Timestamp(1))
	cases = append(cases, Case{Name: "min-traces-end-before-start", Signal: "traces", Desc: "a span that ends before it starts: a negative duration", Opts: opts, Msgs: []any{backTraces}})
	// The smallest lists whose producer order wraps a parent id.
	if vals := smallest([]string{"", "nan", "1"}, func(v []string) bool {
		return wraps("metrics", exemplarValues(v), colarspb.ArrowPayloadType_NUMBER_DP_EXEMPLARS, 1<<31)
	}); vals != nil {
		fmt.Printf("min-metrics-exemplar-wrap: %q\n", vals)
		cases = append(cases, Case{Name: "min-metrics-exemplar-wrap", Signal: "metrics", Desc: "the smallest list of exemplar values (none, NaN, 1) whose producer order makes an exemplar parent id difference wrap in 32 bits", Opts: opts, Msgs: []any{exemplarValues(vals)}})
	}
	if vals := smallest([]float64{1, math.NaN(), 2}, func(v []float64) bool {
		return wraps("traces", spanDoubles(v), colarspb.ArrowPayloadType_SPAN_ATTRS, 1<<15)
	}); vals != nil {
		fmt.Printf("min-traces-attr-wrap: %v\n", vals)
		cases = append(cases, Case{Name: "min-traces-attr-wrap", Signal: "traces", Desc: "the smallest list of double attribute values (1, NaN, 2) whose producer order makes a span attribute parent id difference wrap in 16 bits", Opts: opts, Msgs: []any{spanDoubles(vals)}})
	}
	return cases
}

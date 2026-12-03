package main

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sort"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

// Metric names, attribute keys and units. Change them here only.
const (
	mTokenUsage = "gen_ai.client.token.usage"
	mDuration   = "gen_ai.client.operation.duration"
	mCPU        = "system.cpu.time"
	mMemory     = "system.memory.usage"
	mNetIO      = "system.network.io"
	mFSUsage    = "system.filesystem.usage"

	unitToken = "{token}"
	unitSec   = "s"
	unitBytes = "By"

	aOperation = "gen_ai.operation.name"
	aReqModel  = "gen_ai.request.model"
	aRespModel = "gen_ai.response.model"
	aTokenType = "gen_ai.token.type"
	aCPU       = "cpu"
	aState     = "state"
	aDevice    = "device"
	aDirection = "network.io.direction"
	aMount     = "mountpoint"
	aFSType    = "type"

	hostScope = "tracegen.host"
	genScope  = "tracegen.genai"

	maxRequestPoints = 2000 // data points per export request
	expScale         = 3    // scale of the exponential duration histogram
	seriesPerHost    = 50
)

// Advisory explicit bucket bounds from the GenAI semantic conventions.
var (
	tokenBounds = []float64{1, 4, 16, 64, 256, 1024, 4096, 16384, 65536, 262144, 1048576, 4194304, 16777216, 67108864}
	durBounds   = []float64{0.01, 0.02, 0.04, 0.08, 0.16, 0.32, 0.64, 1.28, 2.56, 5.12, 10.24, 20.48, 40.96, 81.92}
)

// Host shape: 8 cpus x 4 states, 4 memory states, 3 devices x 2 directions,
// 4 mounts x 2 states = 50 series.
var (
	cpuStates = []string{"user", "system", "wait", "idle"}
	memStates = []string{"used", "free", "cached", "buffered"}
	netDevs   = []string{"eth0", "eth1", "lo"}
	netDirs   = []string{"receive", "transmit"}
	fsMounts  = []struct {
		dev, mount string
		size       int64
	}{{"/dev/sda1", "/", 100 << 30}, {"/dev/sda2", "/var", 200 << 30}, {"/dev/sdb1", "/data", 1 << 40}, {"/dev/sda3", "/boot", 1 << 30}}
	fsStates = []string{"used", "free"}
)

const (
	nCPU     = 8
	memTotal = 16 << 30
	cpuTick  = 1024 // cpu time is counted in 1/1024 s so sums of deltas are exact
)

// genObs is what one chat span tells the metrics: when it ended, how long it
// took, its model and token counts, and its ids for exemplars.
type genObs struct {
	end, durNs int64
	model      string
	in, out    int64
	trace      [16]byte
	span       [8]byte
}

type exemplar struct {
	t     int64
	v     float64
	trace [16]byte
	span  [8]byte
}

// cell is one series in one interval (or the running total of a series).
type cell struct {
	count    uint64
	sum      float64
	min, max float64
	buckets  []uint64         // explicit
	exp      map[int32]uint64 // exponential
	zero     uint64
	ex       []exemplar
}

// add records one value. Exemplars keep the first value of the interval and
// the largest of the later ones.
func (c *cell) add(v float64, bounds []float64, exp bool, e exemplar) {
	if c.count == 0 || v < c.min {
		c.min = v
	}
	if c.count == 0 || v > c.max {
		c.max = v
	}
	c.count++
	c.sum += v
	switch {
	case exp && v <= 0:
		c.zero++
	case exp:
		c.exp[int32(math.Ceil(math.Log2(v)*(1<<expScale)))-1]++
	default:
		c.buckets[sort.SearchFloat64s(bounds, v)]++
	}
	switch {
	case len(c.ex) < 2:
		c.ex = append(c.ex, e)
	case v > c.ex[1].v:
		c.ex[1] = e
	}
}

func (c *cell) merge(o *cell) {
	if o.count == 0 {
		return
	}
	if c.count == 0 || o.min < c.min {
		c.min = o.min
	}
	if c.count == 0 || o.max > c.max {
		c.max = o.max
	}
	c.count += o.count
	c.sum += o.sum
	c.zero += o.zero
	for i, n := range o.buckets {
		c.buckets[i] += n
	}
	for k, n := range o.exp {
		c.exp[k] += n
	}
}

type serKey struct {
	metric string
	model  string
	token  string // token usage only
}

type metricStats struct {
	number, hist, expHist uint64
	series, exemplars     uint64
	requests              int
	wire                  uint64
	rejected              uint64
}

func (m *metricStats) total() uint64 { return m.number + m.hist + m.expHist }

func (m *metricStats) summary() map[string]any {
	return map[string]any{
		"points":    map[string]uint64{"number": m.number, "histogram": m.hist, "exponential_histogram": m.expHist},
		"series":    m.series,
		"exemplars": m.exemplars, "rejected": m.rejected,
		"requests": m.requests, "wire_bytes": m.wire,
	}
}

type metricsGen struct {
	c        *config
	n        int   // intervals
	interval int64 // ns
	maxEnd   int64
	cells    map[serKey]map[int]*cell
	st       metricStats
}

func newMetricsGen(c *config) *metricsGen {
	iv := c.metricsInterval.Nanoseconds()
	n := int((c.window.Nanoseconds() + iv - 1) / iv)
	return &metricsGen{c: c, n: max(n, 1), interval: iv, cells: map[serKey]map[int]*cell{}}
}

// tick is the time of the export that closes interval k.
func (g *metricsGen) tick(k int) int64 {
	start := g.c.start.UnixNano()
	if k == g.n-1 {
		return max(start+g.c.window.Nanoseconds(), g.maxEnd)
	}
	return start + int64(k+1)*g.interval
}

func (g *metricsGen) index(end int64) int {
	d := end - g.c.start.UnixNano()
	if d <= 0 {
		return 0
	}
	return min(int((d-1)/g.interval), g.n-1)
}

func newCell(bounds []float64, exp bool) *cell {
	c := &cell{}
	if exp {
		c.exp = map[int32]uint64{}
	} else {
		c.buckets = make([]uint64, len(bounds)+1)
	}
	return c
}

func (g *metricsGen) put(k serKey, i int, v float64, bounds []float64, exp bool, e exemplar) {
	byI := g.cells[k]
	if byI == nil {
		byI = map[int]*cell{}
		g.cells[k] = byI
	}
	c := byI[i]
	if c == nil {
		c = newCell(bounds, exp)
		byI[i] = c
	}
	c.add(v, bounds, exp, e)
}

// observe is called for every chat span, in the fixed order of the traces.
func (g *metricsGen) observe(o *genObs) {
	g.maxEnd = max(g.maxEnd, o.end)
	i := g.index(o.end)
	e := exemplar{t: o.end, trace: o.trace, span: o.span}
	e.v = float64(o.durNs) / 1e9
	g.put(serKey{metric: mDuration, model: o.model}, i, e.v, durBounds, g.c.metricsExp, e)
	for _, t := range []struct {
		typ string
		n   int64
	}{{"input", o.in}, {"output", o.out}} {
		e.v = float64(t.n)
		g.put(serKey{metric: mTokenUsage, model: o.model, token: t.typ}, i, e.v, tokenBounds, false, e)
	}
}

type reqBuilder struct {
	g   *metricsGen
	md  pmetric.Metrics
	n   int
	buf []byte
}

// block starts a ResourceMetrics for about pts points, closing the request
// first when it would grow past the limit.
func (b *reqBuilder) block(pts int, scope string, attrs ...string) (pmetric.MetricSlice, error) {
	if b.n > 0 && b.n+pts > maxRequestPoints {
		if err := b.flush(); err != nil {
			return pmetric.MetricSlice{}, err
		}
	}
	b.n += pts
	rm := b.md.ResourceMetrics().AppendEmpty()
	for i := 0; i < len(attrs); i += 2 {
		rm.Resource().Attributes().PutStr(attrs[i], attrs[i+1])
	}
	sm := rm.ScopeMetrics().AppendEmpty()
	sm.Scope().SetName(scope)
	sm.Scope().SetVersion("0.1.0")
	return sm.Metrics(), nil
}

func (b *reqBuilder) flush() error {
	if b.n == 0 {
		return nil
	}
	data, err := (&pmetric.ProtoMarshaler{}).MarshalMetrics(b.md)
	if err != nil {
		return err
	}
	frame := append(b.buf[:0], 0, 0, 0, 0)
	frame = append(frame, data...)
	frame[0], frame[1], frame[2], frame[3] = byte(len(data)>>24), byte(len(data)>>16), byte(len(data)>>8), byte(len(data))
	b.buf = frame
	for _, s := range b.g.c.metricSinks {
		if err := s.write(frame, b.n); err != nil {
			return err
		}
	}
	b.g.st.requests++
	b.g.st.wire += uint64(len(data))
	b.md, b.n = pmetric.NewMetrics(), 0
	return nil
}

func ts(ns int64) pcommon.Timestamp { return pcommon.Timestamp(ns) }

// emit sends every interval's export requests and returns the totals.
func (g *metricsGen) emit() (*metricStats, error) {
	c := g.c
	rb := &reqBuilder{g: g, md: pmetric.NewMetrics()}
	keys := make([]serKey, 0, len(g.cells))
	for k := range g.cells {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b serKey) int {
		return slices.Compare([]string{a.metric, a.model, a.token}, []string{b.metric, b.model, b.token})
	})
	hosts := make([]*hostState, c.hostMetrics)
	for h := range hosts {
		hosts[h] = newHost(c.seed, h)
	}
	cum := map[serKey]*cell{}
	for _, k := range keys {
		b, exp := tokenBounds, false
		if k.metric == mDuration {
			b, exp = durBounds, c.metricsExp
		}
		cum[k] = newCell(b, exp)
	}
	g.st.series = uint64(len(keys) + len(hosts)*seriesPerHost)
	start := c.start.UnixNano()
	prev := start
	for k := 0; k < g.n; k++ {
		now := g.tick(k)
		pstart := start // cumulative start
		if c.metricsDelta {
			pstart = prev
		}
		if g.anyPoint(keys, k) {
			ms, err := rb.block(len(keys), genScope, "service.name", "tracegen.genai")
			if err != nil {
				return nil, err
			}
			g.genBlock(ms, keys, cum, k, pstart, now)
		}
		for h, hs := range hosts {
			ms, err := rb.block(seriesPerHost, hostScope, "host.name", fmt.Sprintf("host-%04d", h), "os.type", "linux")
			if err != nil {
				return nil, err
			}
			hs.step(now - prev)
			g.hostBlock(ms, hs, pstart, now)
		}
		prev = now
	}
	return &g.st, rb.flush()
}

func (g *metricsGen) genBlock(ms pmetric.MetricSlice, keys []serKey, cum map[serKey]*cell, k int, pstart, now int64) {
	var tok, dur pmetric.Metric
	for _, key := range keys {
		d := g.cells[key][k]
		c := d
		if !g.c.metricsDelta {
			if d != nil {
				cum[key].merge(d)
			}
			c = cum[key]
		} else if d == nil || d.count == 0 {
			continue
		}
		var m *pmetric.Metric
		if key.metric == mDuration {
			if dur == (pmetric.Metric{}) {
				dur = ms.AppendEmpty()
				dur.SetName(mDuration)
				dur.SetUnit(unitSec)
				dur.SetDescription("GenAI operation duration")
				if g.c.metricsExp {
					dur.SetEmptyExponentialHistogram().SetAggregationTemporality(g.temporality())
				} else {
					dur.SetEmptyHistogram().SetAggregationTemporality(g.temporality())
				}
			}
			m = &dur
		} else {
			if tok == (pmetric.Metric{}) {
				tok = ms.AppendEmpty()
				tok.SetName(mTokenUsage)
				tok.SetUnit(unitToken)
				tok.SetDescription("Number of input and output tokens used")
				tok.SetEmptyHistogram().SetAggregationTemporality(g.temporality())
			}
			m = &tok
		}
		exp := key.metric == mDuration && g.c.metricsExp
		var attrs pcommon.Map
		var exs pmetric.ExemplarSlice
		if exp {
			dp := m.ExponentialHistogram().DataPoints().AppendEmpty()
			dp.SetStartTimestamp(ts(pstart))
			dp.SetTimestamp(ts(now))
			g.expPoint(dp, c)
			attrs, exs = dp.Attributes(), dp.Exemplars()
			g.st.expHist++
		} else {
			dp := m.Histogram().DataPoints().AppendEmpty()
			dp.SetStartTimestamp(ts(pstart))
			dp.SetTimestamp(ts(now))
			dp.SetCount(c.count)
			dp.SetSum(c.sum)
			if c.count > 0 {
				dp.SetMin(c.min)
				dp.SetMax(c.max)
			}
			b := tokenBounds
			if key.metric == mDuration {
				b = durBounds
			}
			dp.ExplicitBounds().FromRaw(b)
			dp.BucketCounts().FromRaw(c.buckets)
			attrs, exs = dp.Attributes(), dp.Exemplars()
			g.st.hist++
		}
		attrs.PutStr(aOperation, "chat")
		attrs.PutStr(aReqModel, key.model)
		attrs.PutStr(aRespModel, key.model)
		if key.token != "" {
			attrs.PutStr(aTokenType, key.token)
		}
		if d != nil {
			for _, e := range d.ex {
				x := exs.AppendEmpty()
				x.SetTimestamp(ts(e.t))
				x.SetDoubleValue(e.v)
				x.SetTraceID(pcommon.TraceID(e.trace))
				x.SetSpanID(pcommon.SpanID(e.span))
				g.st.exemplars++
			}
		}
	}
}

// anyPoint reports whether interval k sends any GenAI point.
func (g *metricsGen) anyPoint(keys []serKey, k int) bool {
	if !g.c.metricsDelta {
		return len(keys) > 0
	}
	for _, key := range keys {
		if d := g.cells[key][k]; d != nil && d.count > 0 {
			return true
		}
	}
	return false
}

func (g *metricsGen) temporality() pmetric.AggregationTemporality {
	if g.c.metricsDelta {
		return pmetric.AggregationTemporalityDelta
	}
	return pmetric.AggregationTemporalityCumulative
}

func (g *metricsGen) expPoint(dp pmetric.ExponentialHistogramDataPoint, c *cell) {
	dp.SetCount(c.count)
	dp.SetSum(c.sum)
	if c.count > 0 {
		dp.SetMin(c.min)
		dp.SetMax(c.max)
	}
	dp.SetScale(expScale)
	dp.SetZeroCount(c.zero)
	if len(c.exp) == 0 {
		return
	}
	lo, hi := int32(math.MaxInt32), int32(math.MinInt32)
	for k := range c.exp {
		lo, hi = min(lo, k), max(hi, k)
	}
	counts := make([]uint64, hi-lo+1)
	for k, n := range c.exp {
		counts[k-lo] = n
	}
	dp.Positive().SetOffset(lo)
	dp.Positive().BucketCounts().FromRaw(counts)
}

// hostState holds one host's counters and gauges. Counters are cumulative
// totals; step also remembers the increase of the last interval.
type hostState struct {
	rng      *rand.Rand
	cpu, dcp [nCPU][4]int64 // 1/1024 s
	net, dnt [3][2]int64
	mem      [4]int64
	fsUsed   [4]int64
}

func newHost(seed uint64, h int) *hostState {
	r := rand.New(rand.NewPCG(seed, 0x4057<<32|uint64(h)))
	s := &hostState{rng: r}
	s.mem = [4]int64{(2 + int64(r.IntN(6))) << 30, 0, (1 + int64(r.IntN(2))) << 30, 200 << 20}
	for i, m := range fsMounts {
		s.fsUsed[i] = m.size / 10 * int64(1+r.IntN(5))
	}
	return s
}

// step moves the host forward by dt ns.
func (s *hostState) step(dt int64) {
	r := s.rng
	sec := max(dt/1e9, 1)
	ticks := dt * cpuTick / 1e9
	for c := range s.cpu {
		u := ticks * int64(5+r.IntN(40)) / 100
		sy := ticks * int64(2+r.IntN(15)) / 100
		w := ticks * int64(r.IntN(5)) / 100
		s.dcp[c] = [4]int64{u, sy, w, ticks - u - sy - w}
		for i, d := range s.dcp[c] {
			s.cpu[c][i] += d
		}
	}
	for d := range s.net {
		for dir := range s.net[d] {
			inc := r.Int64N(1_000_000) * sec
			s.dnt[d][dir] = inc
			s.net[d][dir] += inc
		}
	}
	walk := func(v *int64, step, lo, hi int64) { *v = min(max(*v+r.Int64N(2*step+1)-step, lo), hi) }
	walk(&s.mem[0], 64<<20, 1<<30, 12<<30)
	walk(&s.mem[2], 16<<20, 512<<20, 3<<30)
	walk(&s.mem[3], 4<<20, 50<<20, 500<<20)
	s.mem[1] = memTotal - s.mem[0] - s.mem[2] - s.mem[3]
	for i, m := range fsMounts {
		walk(&s.fsUsed[i], 40<<20, 0, m.size)
	}
}

func (g *metricsGen) hostBlock(ms pmetric.MetricSlice, s *hostState, pstart, now int64) {
	delta := g.c.metricsDelta
	sum := func(m pmetric.Metric, name, unit string) pmetric.NumberDataPointSlice {
		m.SetName(name)
		m.SetUnit(unit)
		x := m.SetEmptySum()
		x.SetIsMonotonic(true)
		x.SetAggregationTemporality(g.temporality())
		return x.DataPoints()
	}
	point := func(dps pmetric.NumberDataPointSlice, start int64) pmetric.NumberDataPoint {
		dp := dps.AppendEmpty()
		if start != 0 {
			dp.SetStartTimestamp(ts(start))
		}
		dp.SetTimestamp(ts(now))
		return dp
	}
	dps := sum(ms.AppendEmpty(), mCPU, unitSec)
	for c := 0; c < nCPU; c++ {
		for i, st := range cpuStates {
			v := s.cpu[c][i]
			if delta {
				v = s.dcp[c][i]
			}
			dp := point(dps, pstart)
			dp.SetDoubleValue(float64(v) / cpuTick)
			dp.Attributes().PutInt(aCPU, int64(c))
			dp.Attributes().PutStr(aState, st)
		}
	}
	mm := ms.AppendEmpty()
	mm.SetName(mMemory)
	mm.SetUnit(unitBytes)
	gd := mm.SetEmptyGauge().DataPoints()
	for i, st := range memStates {
		dp := point(gd, 0)
		dp.SetIntValue(s.mem[i])
		dp.Attributes().PutStr(aState, st)
	}
	dps = sum(ms.AppendEmpty(), mNetIO, unitBytes)
	for d, dev := range netDevs {
		for i, dir := range netDirs {
			v := s.net[d][i]
			if delta {
				v = s.dnt[d][i]
			}
			dp := point(dps, pstart)
			dp.SetIntValue(v)
			dp.Attributes().PutStr(aDevice, dev)
			dp.Attributes().PutStr(aDirection, dir)
		}
	}
	fm := ms.AppendEmpty()
	fm.SetName(mFSUsage)
	fm.SetUnit(unitBytes)
	gd = fm.SetEmptyGauge().DataPoints()
	for i, m := range fsMounts {
		for j, st := range fsStates {
			dp := point(gd, 0)
			v := s.fsUsed[i]
			if j == 1 {
				v = m.size - v
			}
			dp.SetIntValue(v)
			dp.Attributes().PutStr(aDevice, m.dev)
			dp.Attributes().PutStr(aMount, m.mount)
			dp.Attributes().PutStr(aFSType, "ext4")
			dp.Attributes().PutStr(aState, st)
		}
	}
	g.st.number += seriesPerHost
}

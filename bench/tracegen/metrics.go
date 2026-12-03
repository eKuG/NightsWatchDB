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
	rng      *rand.Rand       // GenAI export clock
	phase    int64            // offset of the GenAI exports inside an interval
	boot     int64            // GenAI process start
	last     int64            // time of the previous GenAI export
	prevPt   map[serKey]int64 // time of the previous point of each GenAI series
	instance string           // service.instance.id of the GenAI resource
}

func newMetricsGen(c *config) *metricsGen {
	iv := c.metricsInterval.Nanoseconds()
	n := int((c.window.Nanoseconds() + iv - 1) / iv)
	r := rand.New(rand.NewPCG(c.seed, 0x6e41))
	g := &metricsGen{c: c, n: max(n, 1), interval: iv, cells: map[serKey]map[int]*cell{}, rng: r, prevPt: map[serKey]int64{}}
	g.phase = r.Int64N(iv)
	g.boot = c.start.UnixNano() - bootAge(r)
	g.instance = hexID(r, 16)
	return g
}

// bootAge is how long ago a process or host started: 1 hour to 30 days.
func bootAge(r *rand.Rand) int64 { return (3600 + r.Int64N(30*86400-3600)) * 1e9 }

// jitter is uniform in +-5 ms at nanosecond resolution.
func jitter(r *rand.Rand) int64 { return r.Int64N(10_000_001) - 5_000_000 }

// genTime is the time of the GenAI export for interval k. It is never before
// the interval's end, so no exemplar is newer than its point.
func (g *metricsGen) genTime(k int) int64 {
	t := g.c.start.UnixNano() + g.phase + int64(k+1)*g.interval + jitter(g.rng)
	t = max(t, g.tick(k), g.last+1)
	g.last = t
	return t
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
		hosts[h] = newHost(c.seed, h, c.start.UnixNano())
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
	type export struct {
		t    int64
		host int // -1 for the GenAI resource
	}
	rs := make([]export, 0, len(hosts)+1)
	for k := 0; k < g.n; k++ {
		rs = append(rs[:0], export{g.genTime(k), -1})
		for h, hs := range hosts {
			rs = append(rs, export{hs.exportTime(k, g), h})
		}
		slices.SortStableFunc(rs, func(a, b export) int { return cmpInt(a.t, b.t) })
		for _, e := range rs {
			if e.host < 0 {
				if !g.anyPoint(keys, k) {
					continue
				}
				ms, err := rb.block(len(keys), genScope, g.resource()...)
				if err != nil {
					return nil, err
				}
				g.genBlock(ms, keys, cum, k, e.t)
				continue
			}
			hs := hosts[e.host]
			ms, err := rb.block(seriesPerHost, hostScope, hs.attrs...)
			if err != nil {
				return nil, err
			}
			hs.step(hs.dt)
			g.hostBlock(ms, hs, e.t)
		}
	}
	return &g.st, rb.flush()
}

func cmpInt(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func (g *metricsGen) resource() []string {
	return []string{"service.name", "tracegen.genai", "service.instance.id", g.instance, "deployment.environment.name", "prod"}
}

func (g *metricsGen) genBlock(ms pmetric.MetricSlice, keys []serKey, cum map[serKey]*cell, k int, now int64) {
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
		pstart := g.boot
		if g.c.metricsDelta {
			if pstart = g.prevPt[key]; pstart == 0 {
				pstart = now - g.interval
			}
			g.prevPt[key] = now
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

var clouds = []struct {
	provider, region string
	zones            []string
}{
	{"aws", "us-east-1", []string{"us-east-1a", "us-east-1b", "us-east-1c"}},
	{"aws", "eu-west-1", []string{"eu-west-1a", "eu-west-1b", "eu-west-1c"}},
	{"gcp", "us-central1", []string{"us-central1-a", "us-central1-b", "us-central1-f"}},
	{"azure", "westeurope", []string{"westeurope-1", "westeurope-2", "westeurope-3"}},
}

// hostState holds one host's counters, gauges and export clock. Counters are
// cumulative totals; step also remembers the increase of the last interval.
type hostState struct {
	rng      *rand.Rand
	attrs    []string       // resource attributes, key and value pairs
	phase    int64          // offset of the exports inside an interval
	boot     int64          // start time of the cumulative series
	last, dt int64          // previous export time, and time since it
	prevFT   [4]int64       // previous point time of each family
	cpu, dcp [nCPU][4]int64 // 1/1024 s
	net, dnt [3][2]int64
	mem      [4]int64
	fsUsed   [4]int64
}

const page = 4096

func newHost(seed uint64, h int, start int64) *hostState {
	r := rand.New(rand.NewPCG(seed, 0x4057<<32|uint64(h)))
	s := &hostState{rng: r}
	cl := clouds[r.IntN(len(clouds))]
	arch, env := []string{"amd64", "arm64"}[r.IntN(2)], []string{"prod", "staging"}[r.IntN(2)]
	s.attrs = []string{"host.name", fmt.Sprintf("host-%04d", h), "host.id", hexID(r, 16), "host.arch", arch, "os.type", "linux",
		"cloud.provider", cl.provider, "cloud.region", cl.region, "cloud.availability_zone", cl.zones[r.IntN(len(cl.zones))],
		"deployment.environment.name", env}
	s.phase = r.Int64N(1 << 62) // reduced to the interval in exportTime
	age := bootAge(r)
	s.boot = start - age
	up := age / 1e9
	for c := range s.cpu {
		t := up * cpuTick
		u, sy, w := t*int64(15+r.IntN(20))/100, t*int64(3+r.IntN(8))/100, t*int64(r.IntN(3))/100
		s.cpu[c] = [4]int64{u, sy, w, t - u - sy - w}
	}
	for d := range s.net {
		for dir := range s.net[d] {
			s.net[d][dir] = up * (100_000 + r.Int64N(400_000)) / int64(1+4*b2i(d == 2)) // lo carries less
		}
	}
	s.mem = [4]int64{(2 + int64(r.IntN(6))) << 30, 0, (1 + int64(r.IntN(2))) << 30, 200 << 20}
	for i, m := range fsMounts {
		s.fsUsed[i] = m.size / 10 * int64(1+r.IntN(5)) &^ (page - 1)
	}
	return s
}

// exportTime draws the time of export k: the host's phase, the interval and
// a jitter, always after the previous export.
func (s *hostState) exportTime(k int, g *metricsGen) int64 {
	t := g.c.start.UnixNano() + s.phase%g.interval + int64(k+1)*g.interval + jitter(s.rng)
	t = max(t, s.last+1)
	s.dt = g.interval
	if k > 0 {
		s.dt = t - s.last
	}
	s.last = t
	return t
}

// step moves the host forward by dt ns.
func (s *hostState) step(dt int64) {
	r := s.rng
	sec := max(dt/1e9, 1)
	ticks := dt * cpuTick / 1e9
	for c := range s.cpu {
		u := ticks * int64(5+r.IntN(40)) / 100
		sy := ticks * int64(2+r.IntN(15)) / 100
		var w int64
		if r.IntN(10) == 0 {
			w = ticks * int64(1+r.IntN(4)) / 100
		}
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
	// Gauges walk in whole pages. The last mount is read-only and never changes.
	walk := func(v *int64, step, lo, hi int64) {
		*v = min(max(*v+(r.Int64N(2*(step/page)+1)-step/page)*page, lo), hi)
	}
	walk(&s.mem[0], 64<<20, 1<<30, 12<<30)
	walk(&s.mem[2], 16<<20, 512<<20, 3<<30)
	walk(&s.mem[3], 4<<20, 50<<20, 500<<20)
	s.mem[1] = memTotal - s.mem[0] - s.mem[2] - s.mem[3]
	for i, m := range fsMounts[:len(fsMounts)-1] {
		walk(&s.fsUsed[i], 40<<20, 0, m.size)
	}
}

func (g *metricsGen) hostBlock(ms pmetric.MetricSlice, s *hostState, export int64) {
	delta := g.c.metricsDelta
	// Each family is stamped by its own scraper, a little after the export.
	var ft [4]int64
	off := int64(0)
	for f := range ft {
		off += 20_000 + s.rng.Int64N(180_001)
		ft[f] = export + off
	}
	fam := 0
	pstart := func() int64 {
		if !delta {
			return s.boot
		}
		if p := s.prevFT[fam]; p != 0 {
			return p
		}
		return ft[fam] - g.interval
	}
	sum := func(m pmetric.Metric, name, unit string) pmetric.NumberDataPointSlice {
		m.SetName(name)
		m.SetUnit(unit)
		x := m.SetEmptySum()
		x.SetIsMonotonic(true)
		x.SetAggregationTemporality(g.temporality())
		return x.DataPoints()
	}
	point := func(dps pmetric.NumberDataPointSlice, counter bool) pmetric.NumberDataPoint {
		dp := dps.AppendEmpty()
		if counter {
			dp.SetStartTimestamp(ts(pstart()))
		}
		dp.SetTimestamp(ts(ft[fam]))
		return dp
	}
	dps := sum(ms.AppendEmpty(), mCPU, unitSec)
	for c := 0; c < nCPU; c++ {
		for i, st := range cpuStates {
			v := s.cpu[c][i]
			if delta {
				v = s.dcp[c][i]
			}
			dp := point(dps, true)
			dp.SetDoubleValue(float64(v) / cpuTick)
			dp.Attributes().PutInt(aCPU, int64(c))
			dp.Attributes().PutStr(aState, st)
		}
	}
	fam = 1
	mm := ms.AppendEmpty()
	mm.SetName(mMemory)
	mm.SetUnit(unitBytes)
	gd := mm.SetEmptyGauge().DataPoints()
	for i, st := range memStates {
		dp := point(gd, false)
		dp.SetIntValue(s.mem[i])
		dp.Attributes().PutStr(aState, st)
	}
	fam = 2
	dps = sum(ms.AppendEmpty(), mNetIO, unitBytes)
	for d, dev := range netDevs {
		for i, dir := range netDirs {
			v := s.net[d][i]
			if delta {
				v = s.dnt[d][i]
			}
			dp := point(dps, true)
			dp.SetIntValue(v)
			dp.Attributes().PutStr(aDevice, dev)
			dp.Attributes().PutStr(aDirection, dir)
		}
	}
	fam = 3
	fm := ms.AppendEmpty()
	fm.SetName(mFSUsage)
	fm.SetUnit(unitBytes)
	gd = fm.SetEmptyGauge().DataPoints()
	for i, m := range fsMounts {
		for j, st := range fsStates {
			dp := point(gd, false)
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
	s.prevFT = ft
	g.st.number += seriesPerHost
}

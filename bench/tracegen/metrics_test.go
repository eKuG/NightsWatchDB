package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"google.golang.org/grpc"
)

func metricsConfig(t *testing.T, seed uint64) *config {
	c := testConfig(t, "chat=0.5,task=0.5", 30, seed)
	c.metrics, c.metricsInterval, c.hostMetrics = true, time.Hour, 3
	return c
}

// generateMetrics writes traces and metrics to files.
func generateMetrics(t *testing.T, c *config) (tracePath, metricPath string, sum *summary) {
	dir := t.TempDir()
	tracePath, metricPath = filepath.Join(dir, "t.bin"), filepath.Join(dir, "m.bin")
	tf, err := os.Create(tracePath)
	if err != nil {
		t.Fatal(err)
	}
	mf, err := os.Create(metricPath)
	if err != nil {
		t.Fatal(err)
	}
	c.sinks = []sink{newBufFileSink(tf)}
	c.metricSinks = []sink{newBufFileSink(mf)}
	if sum, err = run(c); err != nil {
		t.Fatal(err)
	}
	for _, s := range append(c.sinks, c.metricSinks...) {
		if err := s.close(); err != nil {
			t.Fatal(err)
		}
	}
	return
}

func readMetrics(t *testing.T, path string) []pmetric.Metrics {
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out []pmetric.Metrics
	for len(b) > 0 {
		n := int(b[0])<<24 | int(b[1])<<16 | int(b[2])<<8 | int(b[3])
		md, err := (&pmetric.ProtoUnmarshaler{}).UnmarshalMetrics(b[4 : 4+n])
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, md)
		b = b[4+n:]
	}
	return out
}

// eachNumber calls f for every number point with its series identity
// (resource, name, attributes).
func eachNumber(reqs []pmetric.Metrics, f func(id string, m pmetric.Metric, dp pmetric.NumberDataPoint)) {
	for _, md := range reqs {
		for i := 0; i < md.ResourceMetrics().Len(); i++ {
			rm := md.ResourceMetrics().At(i)
			res := fmt.Sprint(rm.Resource().Attributes().AsRaw())
			for j := 0; j < rm.ScopeMetrics().At(0).Metrics().Len(); j++ {
				m := rm.ScopeMetrics().At(0).Metrics().At(j)
				var dps pmetric.NumberDataPointSlice
				switch m.Type() {
				case pmetric.MetricTypeSum:
					dps = m.Sum().DataPoints()
				case pmetric.MetricTypeGauge:
					dps = m.Gauge().DataPoints()
				default:
					continue
				}
				for k := 0; k < dps.Len(); k++ {
					f(res+m.Name()+fmt.Sprint(dps.At(k).Attributes().AsRaw()), m, dps.At(k))
				}
			}
		}
	}
}

func eachHist(reqs []pmetric.Metrics, f func(id string, dp pmetric.HistogramDataPoint)) {
	for _, md := range reqs {
		for i := 0; i < md.ResourceMetrics().Len(); i++ {
			ms := md.ResourceMetrics().At(i).ScopeMetrics().At(0).Metrics()
			for j := 0; j < ms.Len(); j++ {
				if ms.At(j).Type() != pmetric.MetricTypeHistogram {
					continue
				}
				dps := ms.At(j).Histogram().DataPoints()
				for k := 0; k < dps.Len(); k++ {
					f(ms.At(j).Name()+fmt.Sprint(dps.At(k).Attributes().AsRaw()), dps.At(k))
				}
			}
		}
	}
}

func TestMetricsDeterministic(t *testing.T) {
	for _, delta := range []bool{false, true} {
		mk := func(seed uint64) *config {
			c := metricsConfig(t, seed)
			c.metricsDelta, c.metricsExp = delta, delta
			return c
		}
		tp1, m1, s1 := generateMetrics(t, mk(5))
		_, m2, s2 := generateMetrics(t, mk(5))
		_, m3, _ := generateMetrics(t, mk(6))
		if sha(t, m1) != sha(t, m2) {
			t.Error("same seed produced different metric bytes")
		}
		if sha(t, m1) == sha(t, m3) {
			t.Error("different seed produced identical metric bytes")
		}
		if *s1.metrics != *s2.metrics {
			t.Error("same seed produced different metric summaries")
		}
		// Metrics do not change the traces.
		tp, _ := generate(t, testConfig(t, "chat=0.5,task=0.5", 30, 5))
		if sha(t, tp) != sha(t, tp1) {
			t.Error("metrics changed the trace bytes")
		}
	}
}

func TestMetricsDecodeWithPmetric(t *testing.T) {
	for _, exp := range []bool{false, true} {
		c := metricsConfig(t, 3)
		c.metricsExp = exp
		_, mp, sum := generateMetrics(t, c)
		reqs := readMetrics(t, mp)
		if len(reqs) != sum.metrics.requests {
			t.Errorf("%d requests, summary says %d", len(reqs), sum.metrics.requests)
		}
		var number, hist, expHist uint64
		names := map[string]string{}
		for _, md := range reqs {
			if md.DataPointCount() > maxRequestPoints {
				t.Errorf("request with %d points", md.DataPointCount())
			}
			for i := 0; i < md.ResourceMetrics().Len(); i++ {
				ms := md.ResourceMetrics().At(i).ScopeMetrics().At(0).Metrics()
				for j := 0; j < ms.Len(); j++ {
					m := ms.At(j)
					names[m.Name()] = m.Type().String() + " " + m.Unit()
					switch m.Type() {
					case pmetric.MetricTypeHistogram:
						hist += uint64(m.Histogram().DataPoints().Len())
						dp := m.Histogram().DataPoints().At(0)
						if dp.BucketCounts().Len() != dp.ExplicitBounds().Len()+1 {
							t.Error("bucket counts do not match bounds")
						}
					case pmetric.MetricTypeExponentialHistogram:
						expHist += uint64(m.ExponentialHistogram().DataPoints().Len())
					case pmetric.MetricTypeSum:
						number += uint64(m.Sum().DataPoints().Len())
					case pmetric.MetricTypeGauge:
						number += uint64(m.Gauge().DataPoints().Len())
					}
				}
			}
		}
		series := map[string]bool{}
		eachNumber(reqs, func(id string, _ pmetric.Metric, _ pmetric.NumberDataPoint) { series[id] = true })
		if got := sum.metrics; got.number != number || got.hist != hist || got.expHist != expHist {
			t.Errorf("summary %+v, decoded %d %d %d", got, number, hist, expHist)
		}
		if want := 3 * seriesPerHost * 24; number != uint64(want) {
			t.Errorf("number points %d, want %d", number, want)
		}
		if len(series) != 3*seriesPerHost {
			t.Errorf("%d host series, want %d", len(series), 3*seriesPerHost)
		}
		want := map[string]string{
			mCPU: "Sum s", mMemory: "Gauge By", mNetIO: "Sum By", mFSUsage: "Gauge By",
			mTokenUsage: "Histogram {token}", mDuration: "Histogram s",
		}
		if exp {
			want[mDuration] = "ExponentialHistogram s"
			if expHist == 0 {
				t.Error("no exponential points")
			}
		}
		for n, w := range want {
			if names[n] != w {
				t.Errorf("%s is %q, want %q", n, names[n], w)
			}
		}
		if sum.metrics.series <= 3*seriesPerHost {
			t.Errorf("series %d", sum.metrics.series)
		}
	}
}

type spanTimes struct{ start, end int64 }

func TestExemplarsPointAtGeneratedSpans(t *testing.T) {
	c := metricsConfig(t, 4)
	c.metricsInterval = 30 * time.Minute
	tp, mp, sum := generateMetrics(t, c)
	type key struct {
		t [16]byte
		s [8]byte
	}
	spans := map[key]spanTimes{}
	batches, _ := readBatches(t, tp)
	for _, b := range batches {
		for i := 0; i < b.ResourceSpans().Len(); i++ {
			ss := b.ResourceSpans().At(i).ScopeSpans()
			for j := 0; j < ss.Len(); j++ {
				for k := 0; k < ss.At(j).Spans().Len(); k++ {
					s := ss.At(j).Spans().At(k)
					spans[key{s.TraceID(), s.SpanID()}] = spanTimes{int64(s.StartTimestamp()), int64(s.EndTimestamp())}
				}
			}
		}
	}
	n := 0
	for _, md := range readMetrics(t, mp) {
		for i := 0; i < md.ResourceMetrics().Len(); i++ {
			ms := md.ResourceMetrics().At(i).ScopeMetrics().At(0).Metrics()
			for j := 0; j < ms.Len(); j++ {
				if ms.At(j).Type() != pmetric.MetricTypeHistogram {
					continue
				}
				dps := ms.At(j).Histogram().DataPoints()
				for k := 0; k < dps.Len(); k++ {
					dp := dps.At(k)
					for e := 0; e < dp.Exemplars().Len(); e++ {
						x := dp.Exemplars().At(e)
						n++
						s, ok := spans[key{x.TraceID(), x.SpanID()}]
						if !ok {
							t.Fatal("exemplar names a span that was not generated")
						}
						if int64(x.Timestamp()) != s.end || x.Timestamp() > dp.Timestamp() {
							t.Error("exemplar time is not the span end, or is after its point")
						}
						if ms.At(j).Name() == mDuration && x.DoubleValue() != float64(s.end-s.start)/1e9 {
							t.Errorf("exemplar value %v, span lasted %v s", x.DoubleValue(), float64(s.end-s.start)/1e9)
						}
					}
				}
			}
		}
	}
	if n == 0 || uint64(n) != sum.metrics.exemplars {
		t.Errorf("%d exemplars, summary says %d", n, sum.metrics.exemplars)
	}
}

func TestCumulativeCountersNeverDecrease(t *testing.T) {
	c := metricsConfig(t, 8)
	_, mp, _ := generateMetrics(t, c)
	reqs := readMetrics(t, mp)
	last := map[string]float64{}
	start := c.start.UnixNano()
	eachNumber(reqs, func(id string, m pmetric.Metric, dp pmetric.NumberDataPoint) {
		if m.Type() != pmetric.MetricTypeSum {
			return
		}
		v := dp.DoubleValue()
		if dp.ValueType() == pmetric.NumberDataPointValueTypeInt {
			v = float64(dp.IntValue())
		}
		if v < last[id] {
			t.Errorf("%s decreased from %v to %v", id, last[id], v)
		}
		if int64(dp.StartTimestamp()) != start {
			t.Errorf("cumulative start %d, want %d", dp.StartTimestamp(), start)
		}
		last[id] = v
	})
	hl := map[string]uint64{}
	eachHist(reqs, func(id string, dp pmetric.HistogramDataPoint) {
		if dp.Count() < hl[id] {
			t.Errorf("%s count decreased", id)
		}
		hl[id] = dp.Count()
	})
	if len(last) != 3*(nCPU*4+6) || len(hl) == 0 {
		t.Errorf("%d counters, %d histograms", len(last), len(hl))
	}
}

func TestDeltaSumsEqualCumulativeLast(t *testing.T) {
	cc := metricsConfig(t, 8)
	_, cp, _ := generateMetrics(t, cc)
	dc := metricsConfig(t, 8)
	dc.metricsDelta = true
	_, dp, _ := generateMetrics(t, dc)
	last := map[string]float64{}
	eachNumber(readMetrics(t, cp), func(id string, m pmetric.Metric, p pmetric.NumberDataPoint) {
		if m.Type() == pmetric.MetricTypeSum {
			last[id] = p.DoubleValue() + float64(p.IntValue())
		}
	})
	sum := map[string]float64{}
	prev := map[string]int64{}
	eachNumber(readMetrics(t, dp), func(id string, m pmetric.Metric, p pmetric.NumberDataPoint) {
		if m.Type() != pmetric.MetricTypeSum {
			return
		}
		if m.Sum().AggregationTemporality() != pmetric.AggregationTemporalityDelta {
			t.Fatal("not delta")
		}
		want, ok := prev[id]
		if !ok {
			want = dc.start.UnixNano()
		}
		if int64(p.StartTimestamp()) != want {
			t.Errorf("start %d, previous time %d", p.StartTimestamp(), want)
		}
		prev[id] = int64(p.Timestamp())
		sum[id] += p.DoubleValue() + float64(p.IntValue())
	})
	if len(last) == 0 {
		t.Fatal("no counters")
	}
	for id, v := range last {
		if sum[id] != v {
			t.Errorf("%s: deltas add to %v, cumulative ends at %v", id, sum[id], v)
		}
	}
	hc := map[string]uint64{}
	eachHist(readMetrics(t, cp), func(id string, p pmetric.HistogramDataPoint) { hc[id] = p.Count() })
	hd := map[string]uint64{}
	eachHist(readMetrics(t, dp), func(id string, p pmetric.HistogramDataPoint) { hd[id] += p.Count() })
	for id, v := range hc {
		if hd[id] != v {
			t.Errorf("%s: delta counts add to %d, cumulative ends at %d", id, hd[id], v)
		}
	}
}

type recSink struct{ frames [][]byte }

func (r *recSink) write(f []byte, _ int) error {
	r.frames = append(r.frames, append([]byte(nil), f...))
	return nil
}
func (r *recSink) close() error { return nil }

func TestTwoRunsWithOneSeedSendIdenticalRequests(t *testing.T) {
	var runs [2]*recSink
	for i := range runs {
		c := metricsConfig(t, 11)
		runs[i] = &recSink{}
		c.sinks = []sink{&recSink{}}
		c.metricSinks = []sink{runs[i]}
		if _, err := run(c); err != nil {
			t.Fatal(err)
		}
	}
	if len(runs[0].frames) == 0 || len(runs[0].frames) != len(runs[1].frames) {
		t.Fatalf("%d and %d requests", len(runs[0].frames), len(runs[1].frames))
	}
	for i := range runs[0].frames {
		if string(runs[0].frames[i]) != string(runs[1].frames[i]) {
			t.Fatalf("request %d differs", i)
		}
	}
}

type metricServer struct {
	pmetricotlp.UnimplementedGRPCServer
	points   atomic.Int64
	rejectOf int64
}

func (s *metricServer) Export(_ context.Context, r pmetricotlp.ExportRequest) (pmetricotlp.ExportResponse, error) {
	s.points.Add(int64(r.Metrics().DataPointCount()))
	resp := pmetricotlp.NewExportResponse()
	if s.rejectOf > 0 {
		resp.PartialSuccess().SetRejectedDataPoints(s.rejectOf)
		resp.PartialSuccess().SetErrorMessage("no")
	}
	return resp, nil
}

func TestMetricsGRPC(t *testing.T) {
	for _, reject := range []int64{0, 2} {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		srv, ms := grpc.NewServer(), &metricServer{rejectOf: reject}
		pmetricotlp.RegisterGRPCServer(srv, ms)
		go srv.Serve(lis)
		gs, err := newGRPCSink(lis.Addr().String(), 0, "gzip")
		if err != nil {
			t.Fatal(err)
		}
		gs.metrics = true
		c := metricsConfig(t, 2)
		c.sinks = []sink{newBufFileSink(mustCreate(t))}
		c.metricSinks = []sink{gs}
		sum, err := run(c)
		if err != nil {
			t.Fatal(err)
		}
		gs.close()
		srv.Stop()
		if uint64(ms.points.Load()) != sum.metrics.total() {
			t.Errorf("server got %d points, generated %d", ms.points.Load(), sum.metrics.total())
		}
		if want := uint64(reject) * uint64(sum.metrics.requests); gs.rejected != want {
			t.Errorf("rejected %d, want %d", gs.rejected, want)
		}
	}
}

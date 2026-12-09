package main

import (
	"fmt"

	cfg "github.com/open-telemetry/otel-arrow/go/pkg/config"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

func newScope(md pmetric.Metrics, svc string) pmetric.ScopeMetrics {
	rm := md.ResourceMetrics().AppendEmpty()
	rm.Resource().Attributes().PutStr("service.name", svc)
	sm := rm.ScopeMetrics().AppendEmpty()
	sm.Scope().SetName("meter.a")
	sm.Scope().SetVersion("1.0")
	return sm
}

func newMetric(sm pmetric.ScopeMetrics, name, unit, desc string) pmetric.Metric {
	m := sm.Metrics().AppendEmpty()
	m.SetName(name)
	m.SetUnit(unit)
	m.SetDescription(desc)
	return m
}

func exemplar(ex pmetric.Exemplar, n int, double bool) {
	ex.SetTimestamp(ts(n))
	if double {
		ex.SetDoubleValue(float64(n) + 0.5)
	} else {
		ex.SetIntValue(int64(n))
	}
	ex.SetTraceID(tid(n))
	ex.SetSpanID(sid(n))
	ex.FilteredAttributes().PutStr("ex.str", "e")
	ex.FilteredAttributes().PutInt("ex.int", int64(n))
}

func metricsNumber() pmetric.Metrics {
	md := pmetric.NewMetrics()
	sm := newScope(md, "numbers")
	sm.Scope().Attributes().PutStr("scope.attr", "sa")
	md.ResourceMetrics().At(0).SetSchemaUrl("https://opentelemetry.io/schemas/1.26.0")
	sm.SetSchemaUrl("https://opentelemetry.io/schemas/1.27.0")

	g := newMetric(sm, "gauge.int", "1", "int gauge")
	g.SetEmptyGauge()
	for i := 0; i < 3; i++ {
		dp := g.Gauge().DataPoints().AppendEmpty()
		dp.SetIntValue(int64(i * 10))
		dp.SetStartTimestamp(ts(i))
		dp.SetTimestamp(ts(i + 1))
		dp.Attributes().PutStr("host", fmt.Sprintf("h%d", i))
	}
	gd := newMetric(sm, "gauge.double", "By", "double gauge")
	gd.SetEmptyGauge()
	for i := 0; i < 2; i++ {
		dp := gd.Gauge().DataPoints().AppendEmpty()
		dp.SetDoubleValue(float64(i) + 0.25)
		dp.SetTimestamp(ts(i))
		allKinds(dp.Attributes())
	}
	for i, tc := range []struct {
		mono bool
		temp pmetric.AggregationTemporality
	}{
		{true, pmetric.AggregationTemporalityCumulative},
		{true, pmetric.AggregationTemporalityDelta},
		{false, pmetric.AggregationTemporalityCumulative},
		{false, pmetric.AggregationTemporalityDelta},
	} {
		m := newMetric(sm, fmt.Sprintf("sum.%d", i), "{requests}", "sum variant")
		s := m.SetEmptySum()
		s.SetIsMonotonic(tc.mono)
		s.SetAggregationTemporality(tc.temp)
		for j := 0; j < 2; j++ {
			dp := s.DataPoints().AppendEmpty()
			if i%2 == 0 {
				dp.SetIntValue(int64(100*i + j))
			} else {
				dp.SetDoubleValue(float64(100*i+j) + 0.5)
			}
			dp.SetStartTimestamp(ts(0))
			dp.SetTimestamp(ts(10 + j))
			dp.Attributes().PutInt("shard", int64(j))
		}
	}
	// Metric with no data type set and one with a metric but no points.
	newMetric(sm, "no.data", "", "")
	newMetric(sm, "empty.gauge", "", "").SetEmptyGauge()

	sm2 := newScope(md, "numbers-2")
	sm2.Scope().SetName("meter.b")
	m := newMetric(sm2, "gauge.other", "s", "")
	dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetIntValue(1)
	dp.SetTimestamp(ts(1))
	return md
}

func metricsHistogram() pmetric.Metrics {
	md := pmetric.NewMetrics()
	sm := newScope(md, "hist")
	type h struct {
		name          string
		count         uint64
		sum, min, max *float64
		bounds        []float64
		buckets       []uint64
		temp          pmetric.AggregationTemporality
	}
	f := func(v float64) *float64 { return &v }
	for _, c := range []h{
		{"hist.all", 10, f(55.5), f(0.5), f(20), []float64{1, 5, 10}, []uint64{1, 4, 3, 2}, pmetric.AggregationTemporalityCumulative},
		{"hist.nominmax", 6, f(12), nil, nil, []float64{2, 4}, []uint64{1, 2, 3}, pmetric.AggregationTemporalityDelta},
		{"hist.nosum", 4, nil, f(1), f(9), []float64{3}, []uint64{2, 2}, pmetric.AggregationTemporalityCumulative},
		{"hist.zeros", 3, f(0), f(0), f(0), []float64{1}, []uint64{3, 0}, pmetric.AggregationTemporalityDelta},
		{"hist.negative", 2, f(-7), f(-5), f(-2), []float64{-3}, []uint64{1, 1}, pmetric.AggregationTemporalityCumulative},
		{"hist.nobounds", 5, f(25), f(1), f(9), nil, []uint64{5}, pmetric.AggregationTemporalityCumulative},
		{"hist.nobounds.nobuckets", 0, nil, nil, nil, nil, nil, pmetric.AggregationTemporalityUnspecified},
	} {
		m := newMetric(sm, c.name, "ms", "histogram "+c.name)
		hh := m.SetEmptyHistogram()
		hh.SetAggregationTemporality(c.temp)
		for j := 0; j < 2; j++ {
			dp := hh.DataPoints().AppendEmpty()
			dp.SetStartTimestamp(ts(0))
			dp.SetTimestamp(ts(5 + j))
			dp.SetCount(c.count + uint64(j))
			if c.sum != nil {
				dp.SetSum(*c.sum)
			}
			if c.min != nil {
				dp.SetMin(*c.min)
			}
			if c.max != nil {
				dp.SetMax(*c.max)
			}
			dp.ExplicitBounds().FromRaw(c.bounds)
			dp.BucketCounts().FromRaw(c.buckets)
			dp.Attributes().PutStr("route", fmt.Sprintf("/r%d", j))
		}
	}
	return md
}

func metricsExpHistogram() pmetric.Metrics {
	md := pmetric.NewMetrics()
	sm := newScope(md, "exphist")
	for i, c := range []struct {
		name         string
		temp         pmetric.AggregationTemporality
		sum, min, mx bool
		neg, pos     bool
		zeroThr      float64
	}{
		{"exp.all", pmetric.AggregationTemporalityCumulative, true, true, true, true, true, 0.001},
		{"exp.positive.only", pmetric.AggregationTemporalityDelta, true, false, false, false, true, 0},
		{"exp.negative.only", pmetric.AggregationTemporalityCumulative, false, true, true, true, false, 0.5},
		{"exp.zero.only", pmetric.AggregationTemporalityDelta, false, false, false, false, false, 0.1},
	} {
		m := newMetric(sm, c.name, "s", "exponential histogram")
		eh := m.SetEmptyExponentialHistogram()
		eh.SetAggregationTemporality(c.temp)
		for j := 0; j < 2; j++ {
			dp := eh.DataPoints().AppendEmpty()
			dp.SetStartTimestamp(ts(0))
			dp.SetTimestamp(ts(5 + j))
			dp.SetScale(int32(3 - i - j))
			dp.SetZeroCount(uint64(2 + j))
			dp.SetZeroThreshold(c.zeroThr)
			count := uint64(2 + j)
			if c.pos {
				dp.Positive().SetOffset(int32(-2 + j))
				dp.Positive().BucketCounts().FromRaw([]uint64{1, 3, 0, 2})
				count += 6
			}
			if c.neg {
				dp.Negative().SetOffset(int32(4))
				dp.Negative().BucketCounts().FromRaw([]uint64{5, 1})
				count += 6
			}
			dp.SetCount(count)
			if c.sum {
				dp.SetSum(12.5)
			}
			if c.min {
				dp.SetMin(-3.5)
			}
			if c.mx {
				dp.SetMax(100)
			}
			dp.Attributes().PutBool("ok", j == 0)
		}
	}
	// Sum, min and max present but exactly zero.
	z := newMetric(sm, "exp.zeros", "s", "")
	zdp := z.SetEmptyExponentialHistogram().DataPoints().AppendEmpty()
	zdp.SetTimestamp(ts(5))
	zdp.SetCount(1)
	zdp.SetZeroCount(1)
	zdp.SetSum(0)
	zdp.SetMin(0)
	zdp.SetMax(0)
	return md
}

func metricsSummary() pmetric.Metrics {
	md := pmetric.NewMetrics()
	sm := newScope(md, "summary")
	m := newMetric(sm, "summary.latency", "ms", "summary")
	s := m.SetEmptySummary()
	for j := 0; j < 2; j++ {
		dp := s.DataPoints().AppendEmpty()
		dp.SetStartTimestamp(ts(0))
		dp.SetTimestamp(ts(5 + j))
		dp.SetCount(uint64(100 + j))
		dp.SetSum(1234.5)
		dp.Attributes().PutStr("svc", "s")
		for _, q := range []float64{0, 0.5, 0.9, 0.99, 1} {
			qv := dp.QuantileValues().AppendEmpty()
			qv.SetQuantile(q)
			qv.SetValue(q * 100)
		}
	}
	m2 := newMetric(sm, "summary.zero", "", "")
	dp := m2.SetEmptySummary().DataPoints().AppendEmpty()
	dp.SetTimestamp(ts(1))
	dp.QuantileValues().AppendEmpty() // quantile 0, value 0
	m3 := newMetric(sm, "summary.noquantiles", "", "")
	m3.SetEmptySummary().DataPoints().AppendEmpty().SetTimestamp(ts(2))
	return md
}

func metricsExemplarsFlagsMetadata() pmetric.Metrics {
	md := pmetric.NewMetrics()
	sm := newScope(md, "exemplars")
	g := newMetric(sm, "ex.gauge", "1", "gauge with exemplars")
	g.Metadata().PutStr("meta.str", "m")
	g.Metadata().PutInt("meta.int", 3)
	g.Metadata().PutBool("meta.bool", true)
	dp := g.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetIntValue(5)
	dp.SetTimestamp(ts(1))
	exemplar(dp.Exemplars().AppendEmpty(), 1, false)
	exemplar(dp.Exemplars().AppendEmpty(), 2, true)
	dp2 := g.Gauge().DataPoints().AppendEmpty()
	dp2.SetDoubleValue(6.5)
	dp2.SetTimestamp(ts(2))
	exemplar(dp2.Exemplars().AppendEmpty(), 3, true)

	s := newMetric(sm, "ex.sum", "1", "")
	s.Metadata().PutStr("meta.str", "m2")
	sum := s.SetEmptySum()
	sum.SetIsMonotonic(true)
	sum.SetAggregationTemporality(pmetric.AggregationTemporalityDelta)
	sdp := sum.DataPoints().AppendEmpty()
	sdp.SetIntValue(9)
	sdp.SetTimestamp(ts(3))
	exemplar(sdp.Exemplars().AppendEmpty(), 4, false)

	h := newMetric(sm, "ex.hist", "ms", "")
	hh := h.SetEmptyHistogram()
	hdp := hh.DataPoints().AppendEmpty()
	hdp.SetTimestamp(ts(4))
	hdp.SetCount(3)
	hdp.SetSum(9)
	hdp.ExplicitBounds().FromRaw([]float64{5})
	hdp.BucketCounts().FromRaw([]uint64{2, 1})
	exemplar(hdp.Exemplars().AppendEmpty(), 5, true)
	hex := hdp.Exemplars().AppendEmpty() // exemplar without trace/span ids and attributes
	hex.SetTimestamp(ts(6))
	hex.SetDoubleValue(0)

	e := newMetric(sm, "ex.exphist", "ms", "")
	edp := e.SetEmptyExponentialHistogram().DataPoints().AppendEmpty()
	edp.SetTimestamp(ts(5))
	edp.SetCount(2)
	edp.SetScale(0)
	edp.Positive().BucketCounts().FromRaw([]uint64{2})
	exemplar(edp.Exemplars().AppendEmpty(), 7, false)

	// Data point flags: no recorded value, on each point kind.
	nr := pmetric.DefaultDataPointFlags.WithNoRecordedValue(true)
	f := newMetric(sm, "flags.gauge", "", "")
	fdp := f.SetEmptyGauge().DataPoints().AppendEmpty()
	fdp.SetFlags(nr)
	fdp.SetTimestamp(ts(8))
	fdp = f.Gauge().DataPoints().AppendEmpty()
	fdp.SetDoubleValue(1)
	fdp.SetTimestamp(ts(9))
	fh := newMetric(sm, "flags.hist", "", "")
	fhdp := fh.SetEmptyHistogram().DataPoints().AppendEmpty()
	fhdp.SetFlags(nr)
	fhdp.SetTimestamp(ts(8))
	fe := newMetric(sm, "flags.exphist", "", "")
	fedp := fe.SetEmptyExponentialHistogram().DataPoints().AppendEmpty()
	fedp.SetFlags(nr)
	fedp.SetTimestamp(ts(8))
	fs := newMetric(sm, "flags.summary", "", "")
	fsdp := fs.SetEmptySummary().DataPoints().AppendEmpty()
	fsdp.SetFlags(nr)
	fsdp.SetTimestamp(ts(8))
	return md
}

func metricsEdge() pmetric.Metrics {
	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	edgeAttrs(rm.Resource().Attributes())
	sm := rm.ScopeMetrics().AppendEmpty()
	edgeAttrs(sm.Scope().Attributes())
	m := newMetric(sm, "", "", "")
	m.Metadata().PutStr("", "empty key")
	m.Metadata().PutEmpty("empty.value")
	dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetIntValue(0)
	edgeAttrs(dp.Attributes())
	ex := dp.Exemplars().AppendEmpty()
	edgeAttrs(ex.FilteredAttributes())
	// Zero start and end timestamps, zero values.
	z := newMetric(sm, "zero.double", "", "")
	zdp := z.SetEmptyGauge().DataPoints().AppendEmpty()
	zdp.SetDoubleValue(0)
	zi := newMetric(sm, "zero.int", "", "")
	zi.SetEmptyGauge().DataPoints().AppendEmpty().SetIntValue(0)
	return md
}

// metricsOrdering supplies metrics, points, attributes and exemplars in
// descending order.
func metricsOrdering() pmetric.Metrics {
	md := pmetric.NewMetrics()
	for r := 1; r >= 0; r-- {
		sm := newScope(md, fmt.Sprintf("res-%d", r))
		for k := 2; k >= 1; k-- {
			g := newMetric(sm, fmt.Sprintf("metric-%d", k), "1", "")
			gauge := g.SetEmptyGauge()
			for i := 3; i >= 1; i-- {
				dp := gauge.DataPoints().AppendEmpty()
				dp.SetIntValue(int64(i))
				dp.SetTimestamp(ts(i))
				dp.Attributes().PutInt("y.int", 1)
				dp.Attributes().PutStr("b.str", "b")
				dp.Attributes().PutStr("a.str", "a")
				for e := 3; e >= 1; e-- {
					exemplar(dp.Exemplars().AppendEmpty(), e, false)
				}
			}
		}
	}
	return md
}

func metricsResourceIDs() pmetric.Metrics {
	md := pmetric.NewMetrics()
	for i, f := range resourceVariants() {
		rm := md.ResourceMetrics().AppendEmpty()
		f(rm.Resource().Attributes())
		m := newMetric(rm.ScopeMetrics().AppendEmpty(), fmt.Sprintf("resource-variant-%02d", i), "", "")
		dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
		dp.SetIntValue(int64(i))
		dp.SetTimestamp(ts(i))
	}
	return md
}

func metricsWithNames(base int, names []string) pmetric.Metrics {
	md := pmetric.NewMetrics()
	sm := newScope(md, "dict")
	for i, n := range names {
		m := newMetric(sm, n, "1", "")
		dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
		dp.SetIntValue(int64(base + i))
		dp.SetTimestamp(ts(base + i))
		dp.Attributes().PutStr("host", n)
	}
	return md
}

func metricsCases() []Case {
	var growth []any
	for m := 0; m < 6; m++ {
		growth = append(growth, metricsWithNames(m*100, append([]string{"cpu", "mem"}, nameRange(fmt.Sprintf("m%d.", m), 0, 4)...)))
	}
	up := []any{
		metricsWithNames(0, nameRange("n", 0, 10)),
		metricsWithNames(100, nameRange("n", 5, 305)),
		metricsWithNames(500, nameRange("n", 0, 5)),
	}
	return []Case{
		{Name: "metrics-gauge-sum", Signal: "metrics", Desc: "Int and double gauges; sums monotonic and not, cumulative and delta; several points and metrics per scope; unit, description, schema URLs.", Loss: []string{lossEmptyValue}, Msgs: []any{metricsNumber()}},
		{Name: "metrics-histogram", Signal: "metrics", Desc: "Histograms with and without min, max and sum, zero-valued sum, min and max, negative values, empty bounds and empty buckets.", Loss: []string{lossZeroFloat}, Msgs: []any{metricsHistogram()}},
		{Name: "metrics-exp-histogram", Signal: "metrics", Desc: "Exponential histograms with positive and negative buckets, zero count and threshold, optional sum, min and max.", Loss: []string{lossZeroFloat}, Msgs: []any{metricsExpHistogram()}},
		{Name: "metrics-summary", Signal: "metrics", Desc: "Summaries with quantiles including 0.0, a zero-valued quantile point and a point with no quantiles.", Msgs: []any{metricsSummary()}},
		{Name: "metrics-exemplars-flags-metadata", Signal: "metrics", Desc: "Exemplars with attributes on number, histogram and exponential histogram points; no-recorded-value flags on every point kind; metric metadata.", Loss: []string{lossMetadata}, Msgs: []any{metricsExemplarsFlagsMetadata()}},
		{Name: "metrics-edge-attributes", Signal: "metrics", Desc: "Empty keys, Empty values, falsy values, empty containers and duplicate keys at every attribute level, in metadata and in exemplars; empty metric name.", Loss: []string{lossEmptyKey, lossEmptyValue, lossDup, lossNested, lossMetadata}, Msgs: []any{dupMetrics(metricsEdge())}},
		{Name: "metrics-edge-ordering", Signal: "metrics", Desc: "Resources, metrics, points, attributes and exemplars supplied in descending order, to show what the producer reorders.", Msgs: []any{metricsOrdering()}},
		{Name: "metrics-edge-resource-ids", Signal: "metrics", Desc: "Resources that differ only in value type, separators inside values or by being empty.", Loss: []string{lossResources}, Msgs: []any{metricsResourceIDs()}},
		{Name: "metrics-stream-dict-growth", Signal: "metrics", Desc: "Six messages with dictionaries that gain entries every message.", Msgs: growth},
		{Name: "metrics-stream-dict-upgrade-u16", Signal: "metrics", Desc: "A message with 300 distinct values moves dictionary indices from 8 to 16 bits mid-stream.", Msgs: up},
		{Name: "metrics-compression-none", Signal: "metrics", Desc: "IPC compression off (WithNoZstd); same data as metrics-gauge-sum.", Opts: []cfg.Option{cfg.WithNoZstd()}, Loss: []string{lossEmptyValue}, Msgs: []any{metricsNumber()}},
		{Name: "metrics-stream-zero-rows", Signal: "metrics", Desc: "A stream with an empty export request between two normal ones.", Loss: []string{"An empty export request produces a message with one zero-row metrics batch; the consumer returns no data and expected is an empty request."}, Msgs: []any{metricsWithNames(0, nameRange("n", 0, 3)), pmetric.NewMetrics(), metricsWithNames(10, nameRange("n", 3, 5))}},
	}
}

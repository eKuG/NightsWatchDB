package main

import (
	"sort"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// The reference consumer decodes map and slice attribute values from CBOR
// into Go maps, so the key order inside a nested map differs from run to run.
// The generator sorts the keys of every nested map in the consumer output
// (byte order) so the expected files are reproducible. Everything else in the
// consumer output is left as returned.

func canonValue(v pcommon.Value) {
	switch v.Type() {
	case pcommon.ValueTypeMap:
		m := v.Map()
		tmp := pcommon.NewMap()
		var keys []string
		m.Range(func(k string, val pcommon.Value) bool {
			keys = append(keys, k)
			val.CopyTo(tmp.PutEmpty(k))
			return true
		})
		sort.Strings(keys)
		m.Clear()
		for _, k := range keys {
			val, _ := tmp.Get(k)
			canonValue(val)
			val.CopyTo(m.PutEmpty(k))
		}
	case pcommon.ValueTypeSlice:
		for i := 0; i < v.Slice().Len(); i++ {
			canonValue(v.Slice().At(i))
		}
	}
}

// canonAttrs fixes nested values; the order of the list itself is kept.
func canonAttrs(m pcommon.Map) {
	m.Range(func(_ string, v pcommon.Value) bool { canonValue(v); return true })
}

func canonTraces(td ptrace.Traces) {
	for i := 0; i < td.ResourceSpans().Len(); i++ {
		rs := td.ResourceSpans().At(i)
		canonAttrs(rs.Resource().Attributes())
		for j := 0; j < rs.ScopeSpans().Len(); j++ {
			ss := rs.ScopeSpans().At(j)
			canonAttrs(ss.Scope().Attributes())
			for k := 0; k < ss.Spans().Len(); k++ {
				sp := ss.Spans().At(k)
				canonAttrs(sp.Attributes())
				for e := 0; e < sp.Events().Len(); e++ {
					canonAttrs(sp.Events().At(e).Attributes())
				}
				for l := 0; l < sp.Links().Len(); l++ {
					canonAttrs(sp.Links().At(l).Attributes())
				}
			}
		}
	}
}

func canonLogs(ld plog.Logs) {
	for i := 0; i < ld.ResourceLogs().Len(); i++ {
		rl := ld.ResourceLogs().At(i)
		canonAttrs(rl.Resource().Attributes())
		for j := 0; j < rl.ScopeLogs().Len(); j++ {
			sl := rl.ScopeLogs().At(j)
			canonAttrs(sl.Scope().Attributes())
			for k := 0; k < sl.LogRecords().Len(); k++ {
				lr := sl.LogRecords().At(k)
				canonAttrs(lr.Attributes())
				canonValue(lr.Body())
			}
		}
	}
}

func canonExemplars(es pmetric.ExemplarSlice) {
	for i := 0; i < es.Len(); i++ {
		canonAttrs(es.At(i).FilteredAttributes())
	}
}

func canonMetrics(md pmetric.Metrics) {
	for i := 0; i < md.ResourceMetrics().Len(); i++ {
		rm := md.ResourceMetrics().At(i)
		canonAttrs(rm.Resource().Attributes())
		for j := 0; j < rm.ScopeMetrics().Len(); j++ {
			sm := rm.ScopeMetrics().At(j)
			canonAttrs(sm.Scope().Attributes())
			for k := 0; k < sm.Metrics().Len(); k++ {
				m := sm.Metrics().At(k)
				canonAttrs(m.Metadata())
				switch m.Type() {
				case pmetric.MetricTypeGauge:
					dps := m.Gauge().DataPoints()
					for p := 0; p < dps.Len(); p++ {
						canonAttrs(dps.At(p).Attributes())
						canonExemplars(dps.At(p).Exemplars())
					}
				case pmetric.MetricTypeSum:
					dps := m.Sum().DataPoints()
					for p := 0; p < dps.Len(); p++ {
						canonAttrs(dps.At(p).Attributes())
						canonExemplars(dps.At(p).Exemplars())
					}
				case pmetric.MetricTypeHistogram:
					dps := m.Histogram().DataPoints()
					for p := 0; p < dps.Len(); p++ {
						canonAttrs(dps.At(p).Attributes())
						canonExemplars(dps.At(p).Exemplars())
					}
				case pmetric.MetricTypeExponentialHistogram:
					dps := m.ExponentialHistogram().DataPoints()
					for p := 0; p < dps.Len(); p++ {
						canonAttrs(dps.At(p).Attributes())
						canonExemplars(dps.At(p).Exemplars())
					}
				case pmetric.MetricTypeSummary:
					dps := m.Summary().DataPoints()
					for p := 0; p < dps.Len(); p++ {
						canonAttrs(dps.At(p).Attributes())
					}
				}
			}
		}
	}
}

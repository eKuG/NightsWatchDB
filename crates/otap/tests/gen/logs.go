package main

import (
	"fmt"

	cfg "github.com/open-telemetry/otel-arrow/go/pkg/config"
	"go.opentelemetry.io/collector/pdata/plog"
)

func logRec(sl plog.ScopeLogs, n int, body string) plog.LogRecord {
	lr := sl.LogRecords().AppendEmpty()
	lr.SetTimestamp(ts(n))
	lr.Body().SetStr(body)
	return lr
}

func logsBasic() plog.Logs {
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.SetSchemaUrl("https://opentelemetry.io/schemas/1.26.0")
	rl.Resource().Attributes().PutStr("service.name", "api")
	allKinds(rl.Resource().Attributes())
	rl.Resource().SetDroppedAttributesCount(2)
	sl := rl.ScopeLogs().AppendEmpty()
	sl.SetSchemaUrl("https://opentelemetry.io/schemas/1.27.0")
	sl.Scope().SetName("logger.a")
	sl.Scope().SetVersion("0.1")
	sl.Scope().Attributes().PutStr("scope.attr", "sa")
	sl.Scope().SetDroppedAttributesCount(3)

	// Every body kind.
	lr := logRec(sl, 1, "plain string body")
	lr.SetSeverityNumber(plog.SeverityNumberInfo)
	lr.SetSeverityText("INFO")
	lr.SetTraceID(tid(1))
	lr.SetSpanID(sid(1))
	lr.SetObservedTimestamp(ts(2))
	lr.SetFlags(plog.DefaultLogRecordFlags.WithIsSampled(true))
	lr.SetEventName("user.login")
	lr.SetDroppedAttributesCount(7)
	allKinds(lr.Attributes())

	lr = logRec(sl, 2, "")
	lr.Body().SetInt(-123456789)
	lr.SetSeverityNumber(plog.SeverityNumberWarn2)
	lr = logRec(sl, 3, "")
	lr.Body().SetDouble(2.75)
	lr.SetSeverityNumber(plog.SeverityNumberError)
	lr.SetSeverityText("ERR")
	lr = logRec(sl, 4, "")
	lr.Body().SetBool(true)
	lr = logRec(sl, 5, "")
	lr.Body().SetEmptyBytes().FromRaw([]byte{9, 8, 7, 0})
	lr = logRec(sl, 6, "")
	bm := lr.Body().SetEmptyMap()
	bm.PutStr("msg", "mapped")
	bm.PutInt("code", 5)
	bm.PutEmptySlice("tags").AppendEmpty().SetStr("t")
	lr = logRec(sl, 7, "")
	bs := lr.Body().SetEmptySlice()
	bs.AppendEmpty().SetStr("one")
	bs.AppendEmpty().SetInt(2)
	bs.AppendEmpty().SetEmptyMap().PutDouble("three", 3)
	lr = logRec(sl, 8, "")
	lr.Body().SetStr("")
	lr = sl.LogRecords().AppendEmpty() // empty body, no time, no severity
	lr.SetTimestamp(ts(9))

	// Trace id without span id, and span id without trace id.
	lr = logRec(sl, 10, "trace id only")
	lr.SetTraceID(tid(2))
	lr = logRec(sl, 11, "span id only")
	lr.SetSpanID(sid(2))
	lr = logRec(sl, 12, "observed only")
	lr.SetTimestamp(0)
	lr.SetObservedTimestamp(ts(12))
	for _, s := range []plog.SeverityNumber{plog.SeverityNumberTrace, plog.SeverityNumberDebug4, plog.SeverityNumberFatal4} {
		lr = logRec(sl, 20+int(s), "severity")
		lr.SetSeverityNumber(s)
	}

	sl2 := rl.ScopeLogs().AppendEmpty()
	sl2.Scope().SetName("logger.b")
	logRec(sl2, 30, "second scope")
	rl2 := ld.ResourceLogs().AppendEmpty()
	rl2.Resource().Attributes().PutStr("service.name", "worker")
	logRec(rl2.ScopeLogs().AppendEmpty(), 31, "second resource")
	return ld
}

func logsEdge() plog.Logs {
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	edgeAttrs(rl.Resource().Attributes())
	sl := rl.ScopeLogs().AppendEmpty()
	edgeAttrs(sl.Scope().Attributes())
	lr := logRec(sl, 1, "edge attrs")
	edgeAttrs(lr.Attributes())
	lr = logRec(sl, 2, "")
	lr.SetEventName("")
	lr = sl.LogRecords().AppendEmpty()
	lr.Body().SetEmptyMap()
	lr = sl.LogRecords().AppendEmpty()
	lr.Body().SetEmptySlice()
	lr = sl.LogRecords().AppendEmpty()
	lr.Body().SetEmptyBytes()
	lr = sl.LogRecords().AppendEmpty()
	lr.Body().SetInt(0)
	lr = sl.LogRecords().AppendEmpty()
	lr.Body().SetBool(false)
	lr = sl.LogRecords().AppendEmpty()
	lr.Body().SetDouble(0)
	return ld
}

// logsOrdering supplies records in descending time and attribute key order.
func logsOrdering() plog.Logs {
	ld := plog.NewLogs()
	for r := 1; r >= 0; r-- {
		rl := ld.ResourceLogs().AppendEmpty()
		rl.Resource().Attributes().PutStr("svc", fmt.Sprintf("res-%d", r))
		for s := 1; s >= 0; s-- {
			sl := rl.ScopeLogs().AppendEmpty()
			sl.Scope().SetName(fmt.Sprintf("scope-%d", s))
			for i := 3; i >= 1; i-- {
				lr := logRec(sl, 100*r+10*s+i, fmt.Sprintf("body-%d", i))
				lr.Attributes().PutBool("z.bool", true)
				lr.Attributes().PutInt("y.int", 1)
				lr.Attributes().PutStr("b.str", "b")
				lr.Attributes().PutStr("a.str", "a")
			}
		}
	}
	return ld
}

func logsResourceIDs() plog.Logs {
	ld := plog.NewLogs()
	for i, f := range resourceVariants() {
		rl := ld.ResourceLogs().AppendEmpty()
		f(rl.Resource().Attributes())
		logRec(rl.ScopeLogs().AppendEmpty(), i, fmt.Sprintf("resource-variant-%02d", i))
	}
	return ld
}

func logsWithBodies(base int, bodies []string) plog.Logs {
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("service.name", "dict")
	sl := rl.ScopeLogs().AppendEmpty()
	sl.Scope().SetName("dict.lib")
	for i, b := range bodies {
		lr := logRec(sl, base+i, b)
		lr.Attributes().PutStr("user", b)
		lr.SetSeverityText(b)
	}
	return ld
}

func logsCases() []Case {
	var growth []any
	for m := 0; m < 6; m++ {
		growth = append(growth, logsWithBodies(m*100, append([]string{"started", "stopped"}, nameRange(fmt.Sprintf("line-m%d-", m), 0, 4)...)))
	}
	up := []any{
		logsWithBodies(0, nameRange("n", 0, 10)),
		logsWithBodies(100, nameRange("n", 5, 305)),
		logsWithBodies(500, nameRange("n", 0, 5)),
	}
	return []Case{
		{Name: "logs-basic", Signal: "logs", Desc: "Every body kind, severity, event name, trace and span ids present and absent, observed time, flags, attributes at all three levels.", Loss: []string{lossEmptyValue}, Msgs: []any{logsBasic()}},
		{Name: "logs-edge-attributes", Signal: "logs", Desc: "Empty keys, Empty values, falsy values, empty containers, duplicate keys; empty bodies and falsy scalar bodies.", Loss: []string{lossEmptyKey, lossEmptyValue, lossDup, lossNested, "Every body kind including empty map, empty slice, empty bytes, 0, 0.0 and false comes back unchanged."}, Msgs: []any{dupLogs(logsEdge())}},
		{Name: "logs-edge-ordering", Signal: "logs", Desc: "Resources, scopes, records and attributes supplied in descending order, to show what the producer reorders.", Msgs: []any{logsOrdering()}},
		{Name: "logs-edge-resource-ids", Signal: "logs", Desc: "Resources that differ only in value type, separators inside values or by being empty.", Loss: []string{lossResources}, Msgs: []any{logsResourceIDs()}},
		{Name: "logs-stream-dict-growth", Signal: "logs", Desc: "Six messages with dictionaries that gain entries every message.", Msgs: growth},
		{Name: "logs-stream-dict-upgrade-u16", Signal: "logs", Desc: "A message with 300 distinct values moves dictionary indices from 8 to 16 bits mid-stream.", Msgs: up},
		{Name: "logs-compression-none", Signal: "logs", Desc: "IPC compression off (WithNoZstd); same data as logs-basic.", Opts: []cfg.Option{cfg.WithNoZstd()}, Loss: []string{lossEmptyValue}, Msgs: []any{logsBasic()}},
		{Name: "logs-stream-zero-rows", Signal: "logs", Desc: "A stream with an empty export request between two normal ones.", Loss: []string{"An empty export request produces a message with one zero-row log record batch; the consumer returns no data and expected is an empty request."}, Msgs: []any{logsWithBodies(0, nameRange("n", 0, 3)), plog.NewLogs(), logsWithBodies(10, nameRange("n", 3, 5))}},
	}
}

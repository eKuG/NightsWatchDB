package main

import (
	"bytes"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// dupKeys renames the dup~2 and dup~3 keys to dup~1 in marshalled OTLP. The
// names have equal length so no length prefix changes.
func dupKeys(b []byte) []byte {
	b = bytes.ReplaceAll(b, []byte("dup~2"), []byte("dup~1"))
	return bytes.ReplaceAll(b, []byte("dup~3"), []byte("dup~1"))
}

func dupTraces(td ptrace.Traces) ptrace.Traces {
	b, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(td)
	must(err)
	out, err := (&ptrace.ProtoUnmarshaler{}).UnmarshalTraces(dupKeys(b))
	must(err)
	return out
}

func dupLogs(ld plog.Logs) plog.Logs {
	b, err := (&plog.ProtoMarshaler{}).MarshalLogs(ld)
	must(err)
	out, err := (&plog.ProtoUnmarshaler{}).UnmarshalLogs(dupKeys(b))
	must(err)
	return out
}

func dupMetrics(md pmetric.Metrics) pmetric.Metrics {
	b, err := (&pmetric.ProtoMarshaler{}).MarshalMetrics(md)
	must(err)
	out, err := (&pmetric.ProtoUnmarshaler{}).UnmarshalMetrics(dupKeys(b))
	must(err)
	return out
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

const t0 = 1700000000000000000 // fixed base time in ns

func ts(sec int) pcommon.Timestamp { return pcommon.Timestamp(t0 + uint64(sec)*1_000_000_000) }

func tid(n int) pcommon.TraceID {
	var b [16]byte
	b[0], b[14], b[15] = 0xAB, byte(n>>8), byte(n)
	return b
}

func sid(n int) pcommon.SpanID {
	var b [8]byte
	b[0], b[6], b[7] = 0xCD, byte(n>>8), byte(n)
	return b
}

// allKinds sets one attribute of every value kind.
func allKinds(m pcommon.Map) {
	m.PutStr("k.str", "hello")
	m.PutInt("k.int", -42)
	m.PutDouble("k.double", 3.5)
	m.PutBool("k.bool", true)
	m.PutEmptyBytes("k.bytes").FromRaw([]byte{0, 1, 2, 0xFF})
	mm := m.PutEmptyMap("k.map")
	mm.PutStr("a", "x")
	mm.PutInt("b", 7)
	sl := m.PutEmptySlice("k.slice")
	sl.AppendEmpty().SetStr("s")
	sl.AppendEmpty().SetInt(9)
	sl.AppendEmpty().SetBool(false)
	nested := m.PutEmptySlice("k.map_in_slice")
	e := nested.AppendEmpty().SetEmptyMap()
	e.PutStr("inner", "v")
	e.PutEmptySlice("deep").AppendEmpty().SetDouble(1.25)
	nested.AppendEmpty().SetEmptyMap().PutBool("flag", true)
	m.PutEmpty("k.empty")
}

// edgeAttrs sets attributes the reference encoder may treat specially:
// empty key, Empty value, falsy values, duplicate keys.
func edgeAttrs(m pcommon.Map) {
	m.PutStr("", "value for empty key")
	m.PutEmpty("empty.value")
	m.PutStr("empty.string", "")
	m.PutInt("zero.int", 0)
	m.PutBool("false.bool", false)
	m.PutDouble("zero.double", 0)
	m.PutEmptyBytes("empty.bytes")
	m.PutEmptyMap("empty.map")
	m.PutEmptySlice("empty.slice")
	// Empty values and empty keys inside containers.
	sl := m.PutEmptySlice("slice.with.empty")
	sl.AppendEmpty()
	sl.AppendEmpty().SetStr("after")
	nm := m.PutEmptyMap("map.with.empty")
	nm.PutEmpty("e")
	nm.PutStr("", "nested empty key")
	// pdata cannot hold duplicate keys; the dup~ keys are rewritten to
	// "dup~1" on the wire by the dups* helpers.
	m.PutStr("dup~1", "first")
	m.PutStr("dup~2", "second")
	m.PutInt("dup~3", 3)
}

// resourceVariants returns resource attribute sets that differ only in ways a
// naive "key:value," resource-id string may not distinguish.
func resourceVariants() []func(pcommon.Map) {
	return []func(pcommon.Map){
		func(m pcommon.Map) { m.PutStr("k", "1") },
		func(m pcommon.Map) { m.PutInt("k", 1) },
		func(m pcommon.Map) { m.PutDouble("k", 1) },
		func(m pcommon.Map) { m.PutBool("k", true); m.PutStr("k2", "true") },
		func(m pcommon.Map) { m.PutStr("a", "x,y"); m.PutStr("b", "z") },
		func(m pcommon.Map) { m.PutStr("a", "x"); m.PutStr("b", "y,z") },
		func(m pcommon.Map) { m.PutStr("a", "x:y|b:z") },
		func(m pcommon.Map) { m.PutStr("a", "x"); m.PutStr("b", "z") },
		func(m pcommon.Map) { m.PutStr("k", "") },
		func(m pcommon.Map) { m.PutEmpty("k") },
		func(m pcommon.Map) {},
	}
}

// Round-trip changes observed in the reference producer and consumer.
const (
	lossEmptyValue = "Attributes whose value is Empty (no value set) are dropped by the producer; they are missing after the round trip."
	lossEmptyKey   = "Attributes whose key is the empty string are dropped by the producer; they are missing after the round trip."
	lossDup        = "Duplicate keys in one attribute list: the stream keeps every row, but the reference consumer returns one attribute per key, the last row of the attribute table (rows are ordered by value type, then key), so only dup~1 = int 3 comes back."
	lossNested     = "Empty values and empty keys inside nested map and slice values are kept."
	lossResources  = "Resources whose attributes differ only in an int 1 versus a string \"1\" are merged into one resource that carries the string (the int is lost); an Empty value versus an empty string likewise merge into the empty string; the same attributes in a different insertion order merge too. Values containing , : | and a double 1.0 stay separate."
	lossMetadata   = "Metric metadata is not carried by the reference producer; it is missing after the round trip."
	lossZeroFloat  = "A sum, min or max of exactly 0.0 is written as null by the producer and comes back as not set."
)

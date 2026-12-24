package main

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protowire"
)

// The profiles mode sends ExportProfilesServiceRequest messages of a small
// fixed world and writes a truth file that states what a server must answer.
// Three parts share nothing but the model types: the world builds requests,
// the encoder turns a request into protobuf bytes (by hand, so that it can
// also write indexes that point nowhere), and the truth reads the same request
// model and applies the server's rules to it.

const (
	profileVersionHeader = "otlp-profiles-development-version"
	maxStackFrames       = 1024
	keptRootFrames       = 512
	keptLeafFrames       = 511
	truncatedLabel       = "[truncated]"
	buildIDGNU           = "process.executable.build_id.gnu"
	buildIDHash          = "process.executable.build_id.htlhash"
	frameTypeKey         = "profile.frame.type"
)

// Reasons for which the one bad profile of a request must be rejected.
const (
	badStackIndex = "stack_index_out_of_range"
	badLengths    = "values_timestamps_length_mismatch"
	badType       = "empty_sample_type"
	badTime       = "no_time"
	badSum        = "value_sum_overflow"
)

var badReasons = []string{badStackIndex, badLengths, badType, badTime, badSum}

type profilesConfig struct {
	requests, perRequest, samples int
	duration, span                time.Duration // span 0: requests times duration
	bad                           bool
	truth, linkTruth, header      string
}

// ---- model ----

type pkv struct {
	key, str string
	num      int64
	isInt    bool
}

func ps(k, v string) pkv { return pkv{key: k, str: v} }

type pfunc struct {
	name, system, file string
	start              int64
}

type pmapping struct {
	file                 string
	start, limit, offset uint64
	attrs                []pkv
}

type pline struct {
	fn        *pfunc // nil: function index 0
	line, col int64
}

type ploc struct {
	mapping *pmapping
	addr    uint64
	lines   []pline // leaf of the inline chain first
	attrs   []pkv
}

type plink struct {
	trace [16]byte
	span  [8]byte
}

type psample struct {
	stack    []*ploc // leaf first
	badStack bool
	attrs    []pkv
	link     *plink
	values   []int64
	times    []uint64
}

type pproc struct {
	service string
	resRef  bool // service.name is sent as string references
	res     []pkv
	stacks  [][]*ploc
}

type pprofile struct {
	proc       *pproc
	typ, unit  string
	ptyp, punt string
	period     int64
	time, dur  uint64
	id         []byte
	samples    []psample
	bad        string // the reason the server must reject it, empty for a good one
}

type prequest struct{ profiles []*pprofile }

// ---- world ----

type pkind struct {
	proc            int
	typ, unit       string
	ptyp, punt      string
	period          int64
	snapshot, holes bool // holes: every second one is sent without a time, only timestamps
	negative        bool
}

const (
	pOrdersA = iota
	pOrdersB
	pInventory
	pBilling
	pAgent
)

var pkinds = []pkind{
	{proc: pOrdersA, typ: "cpu", unit: "nanoseconds", ptyp: "cpu", punt: "nanoseconds", period: 10_000_000},
	{proc: pOrdersB, typ: "cpu", unit: "nanoseconds", ptyp: "cpu", punt: "nanoseconds", period: 10_000_000},
	{proc: pInventory, typ: "samples", unit: "count", ptyp: "cpu", punt: "nanoseconds", period: 50_000_000},
	{proc: pBilling, typ: "samples", unit: "count", ptyp: "cpu", punt: "nanoseconds", period: 10_309_278, holes: true},
	{proc: pAgent, typ: "inuse_space", unit: "bytes", ptyp: "space", punt: "bytes", period: 524288, snapshot: true},
	{proc: pInventory, typ: "wall", unit: "nanoseconds", ptyp: "wall", punt: "nanoseconds", period: 10_000_000, negative: true},
	{proc: pBilling, typ: "alloc_space", unit: "bytes", ptyp: "space", punt: "bytes", period: 524288},
	{proc: pBilling, typ: "alloc_space", unit: "kilobytes", ptyp: "space", punt: "bytes", period: 524288},
}

type pworld struct {
	seed  uint64
	procs []*pproc
	links map[string][]plink // by service; nil: ids are generated
}

// deepFrames is the depth of the one stack that is over the server's limit.
const deepFrames = 1500

// ordersStacks builds the stacks of one process of the orders binary, loaded at
// base. Two processes get the same frames at different raw addresses, and list
// the mapping attributes in opposite order.
func ordersStacks(seed, base uint64, swap bool) [][]*ploc {
	ids := []pkv{ps(buildIDGNU, "6f1c0d9a5b7e4c21"), ps(buildIDHash, "9b2e11f04ac84d5e8f7a3c6d12e0b4a7")}
	if swap {
		ids[0], ids[1] = ids[1], ids[0]
	}
	const offset = 0x1000
	m := &pmapping{file: "/srv/bin/orders-server", start: base, limit: base + 0x200000, offset: offset, attrs: ids}
	at := func(norm uint64) uint64 { return base + norm - offset }
	sym := func(norm uint64, fns ...pline) *ploc {
		return &ploc{mapping: m, addr: at(norm), lines: fns, attrs: []pkv{ps(frameTypeKey, "go")}}
	}
	bare := func(norm uint64) *ploc {
		return &ploc{mapping: m, addr: at(norm), attrs: []pkv{ps(frameTypeKey, "native")}}
	}
	f := func(name, file string, start int64) *pfunc {
		return &pfunc{name: name, system: name, file: file, start: start}
	}
	main := sym(0x2000, pline{f("main.main", "main.go", 10), 14, 2})
	serve := sym(0x2100, pline{f("server.serve", "server.go", 30), 41, 0})
	walk := sym(0x2200, pline{f("tree.walk", "tree.go", 5), 9, 0})
	// an inline chain: one location with three lines
	inl := sym(0x2300, pline{f("codec.readByte", "codec.go", 3), 4, 0},
		pline{f("codec.readVarint", "codec.go", 12), 18, 0}, pline{f("codec.decode", "codec.go", 40), 52, 0})
	// one function name in two files
	hr := sym(0x2400, pline{f("handle", "read.go", 7), 11, 0})
	hw := sym(0x2500, pline{f("handle", "write.go", 7), 11, 0})
	system := &ploc{lines: []pline{{fn: &pfunc{system: "_ZN4zstd8compressEv", file: "zstd.cc"}, line: 3}}}
	interp := &ploc{lines: []pline{{line: 7}}, attrs: []pkv{ps(frameTypeKey, "cpython")}}
	unknown := &ploc{lines: []pline{{line: 42}}}
	k1, k2, k3 := bare(0x8a10), bare(0x8b24), bare(0x9c00)

	out := [][]*ploc{
		{inl, serve, main},
		{hr, serve, main},
		{hw, serve, main},
		{k1, k2, serve, main},
		{k3, k1, inl, serve, main},
		{system, serve, main},
		{interp, serve, main},
		{unknown, hr, serve, main},
		{main},
	}
	for depth := 1; depth <= 12; depth += 1 + int(seed%2) {
		s := []*ploc{k2}
		for range depth {
			s = append(s, walk)
		}
		out = append(out, append(s, serve, main))
	}
	// The last one is over the depth limit; its root and leaf ends differ so a
	// wrong cut shows.
	deep := []*ploc{k3, inl}
	for len(deep) < deepFrames-2 {
		deep = append(deep, walk)
	}
	return append(out, append(deep, serve, main))
}

// treeStacks builds a symbolised function tree for one service.
func treeStacks(r *rand.Rand, service string) [][]*ploc {
	var locs []*ploc
	for i := range 16 {
		fn := &pfunc{name: fmt.Sprintf("%s.fn%02d", service, i), file: fmt.Sprintf("%s%d.go", service, i%3), start: int64(10 * i)}
		locs = append(locs, &ploc{lines: []pline{{fn: fn, line: int64(10*i + 3)}}})
	}
	root := &ploc{lines: []pline{{fn: &pfunc{name: service + ".main", file: "main.go"}, line: 1}}}
	var out [][]*ploc
	for range 24 {
		s := []*ploc{root}
		at := 0
		for depth := 1 + r.IntN(8); depth > 0; depth-- {
			at = min(at+r.IntN(4), len(locs)-1)
			for n := 1 + r.IntN(3)*r.IntN(2); n > 0; n-- { // recursion
				s = append(s, locs[at])
			}
		}
		slices.Reverse(s)
		out = append(out, s)
	}
	return out
}

func newProfileWorld(seed uint64) *pworld {
	r := rand.New(rand.NewPCG(seed, 0x9f07))
	w := &pworld{seed: seed}
	add := func(service string, ref bool, pid int64, stacks [][]*ploc) {
		w.procs = append(w.procs, &pproc{service: service, resRef: ref, stacks: stacks,
			res: []pkv{ps("deployment.environment.name", "production"), {key: "process.pid", num: pid, isInt: true}}})
	}
	add("orders", true, 101, ordersStacks(seed, 0x400000, false))
	add("orders", false, 202, ordersStacks(seed, 0x7f2200000000, true))
	add("inventory", true, 303, treeStacks(r, "inventory"))
	add("billing", false, 404, treeStacks(r, "billing"))
	add("agent", false, 505, treeStacks(r, "agent"))
	return w
}

// topologyLinks rebuilds the spans of a topology run from the seed and trace
// count its truth file records: the file itself holds no ids.
func topologyLinks(file string) (map[string][]plink, error) {
	b, err := os.ReadFile(file)
	if err != nil {
		return nil, fmt.Errorf("--profiles-link-truth: %w", err)
	}
	var doc struct {
		Seed  uint64 `json:"seed"`
		Flags struct {
			Traces int `json:"traces"`
		} `json:"flags"`
		Oddities struct {
			Spans int64 `json:"spans"`
		} `json:"oddities"`
	}
	if err := json.Unmarshal(b, &doc); err != nil || doc.Flags.Traces < 1 {
		return nil, fmt.Errorf("--profiles-link-truth: %s is not a topology truth file", file)
	}
	tr := &truth{shapes: map[string]*shapeCount{}}
	w := newWorld(doc.Seed)
	master := rand.New(rand.NewPCG(doc.Seed, 0x9e3779b97f4a7c15))
	out := map[string][]plink{}
	seq := 0
	for k := range doc.Flags.Traces {
		for _, s := range buildTrace(w, tr, master.Uint64(), k, doc.Flags.Traces, 0, &seq) {
			name := topoSvcs[s.loc.svc].name
			out[name] = append(out[name], plink{s.span.traceID, s.span.id})
		}
	}
	if tr.spans != doc.Oddities.Spans {
		return nil, fmt.Errorf("--profiles-link-truth: rebuilt %d spans, the file says %d (written by another version?)",
			tr.spans, doc.Oddities.Spans)
	}
	return out, nil
}

// request builds request i. It depends only on the seed, the settings and i.
func (w *pworld) request(pc *profilesConfig, start uint64, i int) *prequest {
	r := rand.New(rand.NewPCG(w.seed, 0x50f17e5+uint64(i)))
	dur := uint64(pc.duration)
	step := dur
	if pc.span > 0 {
		step = uint64(pc.span) / uint64(pc.requests)
	}
	end := start + dur + uint64(i)*step
	links := map[string][]plink{}
	link := func(service string) *plink {
		if w.links != nil {
			if l := w.links[service]; len(l) > 0 {
				return &l[r.IntN(len(l))]
			}
			return nil
		}
		// a few ids per request, so that rows share spans and traces
		l := links[service]
		if len(l) == 0 {
			for range 3 {
				var t plink
				binary.LittleEndian.PutUint64(t.trace[:], r.Uint64()|1)
				binary.LittleEndian.PutUint64(t.trace[8:], r.Uint64())
				for range 2 {
					binary.LittleEndian.PutUint64(t.span[:], r.Uint64()|1)
					l = append(l, t)
				}
			}
			links[service] = l
		}
		return &l[r.IntN(len(l))]
	}
	req := &prequest{}
	for p := range pc.perRequest {
		n := i*pc.perRequest + p
		k := pkinds[n%len(pkinds)]
		proc := w.procs[k.proc]
		pr := &pprofile{proc: proc, typ: k.typ, unit: k.unit, ptyp: k.ptyp, punt: k.punt, period: k.period,
			time: end - dur, dur: dur, id: make([]byte, 16)}
		binary.LittleEndian.PutUint64(pr.id, r.Uint64())
		binary.LittleEndian.PutUint64(pr.id[8:], r.Uint64())
		if k.snapshot { // the process start, and everything since
			pr.time = start - uint64(time.Hour)
			pr.dur = end - pr.time
		}
		noTime := k.holes && (n/len(pkinds))%2 == 1
		if noTime {
			pr.time, pr.dur = 0, 0
		}
		stamp := func() uint64 { return end - dur + r.Uint64N(dur) }
		for j := range pc.samples {
			s := psample{stack: proc.stacks[r.IntN(len(proc.stacks))]}
			if k.proc <= pOrdersB {
				switch j {
				case 0:
					s.stack = nil // the empty stack
				case 1:
					s.stack = proc.stacks[len(proc.stacks)-1] // the deep one
				}
			}
			s.attrs = []pkv{ps("thread.name", "worker-"+strconv.Itoa(r.IntN(4))), {key: "cpu.logical_number", num: int64(r.IntN(8)), isInt: true}}
			value := func() int64 {
				v := int64(1 + r.IntN(1000))
				if k.negative && j%5 == 4 {
					return -v
				}
				return v
			}
			shape := j % 3
			if noTime {
				shape = 2 * (j % 2) // timestamps only, or one value per timestamp
			}
			if k.negative && j%5 == 4 {
				shape = 1 // a negative value needs a shape that has values
			}
			switch shape {
			case 0:
				for range 1 + r.IntN(4) {
					s.times = append(s.times, stamp())
				}
			case 1:
				s.values = []int64{value()}
			case 2:
				for range 2 + r.IntN(3) {
					s.times = append(s.times, stamp())
					s.values = append(s.values, value())
				}
			}
			if j%2 == 0 {
				slices.Sort(s.times) // the others stay unsorted
			}
			// negative samples are never linked, so a span's sum has no sign mix
			if j%4 == 1 && !(k.negative && j%5 == 4) {
				s.link = link(proc.service)
			}
			pr.samples = append(pr.samples, s)
		}
		req.profiles = append(req.profiles, pr)
	}
	if pc.bad {
		req.profiles = append(req.profiles, w.badProfile(end-dur, dur, badReasons[i%len(badReasons)], r))
	}
	return req
}

// badProfile has good samples first, under a key that good profiles use too, so
// that a server which stores part of it gives different totals.
func (w *pworld) badProfile(at, dur uint64, reason string, r *rand.Rand) *pprofile {
	proc := w.procs[pOrdersA]
	k := pkinds[0]
	p := &pprofile{proc: proc, typ: k.typ, unit: k.unit, ptyp: k.ptyp, punt: k.punt, period: k.period,
		time: at, dur: dur, bad: reason}
	for range 3 {
		p.samples = append(p.samples, psample{stack: proc.stacks[r.IntN(4)], values: []int64{1_000_000}})
	}
	last := psample{stack: proc.stacks[0], values: []int64{1}}
	switch reason {
	case badStackIndex:
		last.badStack = true
	case badLengths:
		last.values, last.times = []int64{1, 2, 3}, []uint64{at, at + 1}
	case badType:
		p.typ = ""
	case badTime:
		p.time = 0
	case badSum:
		last.values, last.times = []int64{math.MaxInt64, 1}, []uint64{at, at + 1}
	}
	p.samples = append(p.samples, last)
	return p
}

// ---- encoder ----

// ptable is one dictionary table: entry 0 is the zero value.
type ptable struct {
	entries [][]byte
	index   map[string]int32
}

func newPtable(zero []byte) *ptable {
	return &ptable{entries: [][]byte{zero}, index: map[string]int32{}}
}

// put returns the index of the entry stored under key, adding it if needed.
func (t *ptable) put(key string, entry func() []byte) int32 {
	if i, ok := t.index[key]; ok {
		return i
	}
	b := entry()
	t.entries = append(t.entries, b)
	i := int32(len(t.entries) - 1)
	t.index[key] = i
	return i
}

type penc struct {
	mappings, locations, functions, links, strings, attrs, stacks *ptable
}

func newPenc() *penc {
	zeroLink := appendBytesField(appendBytesField(nil, 1, make([]byte, 16)), 2, make([]byte, 8))
	return &penc{mappings: newPtable(nil), locations: newPtable(nil), functions: newPtable(nil),
		links: newPtable(zeroLink), strings: newPtable(nil), attrs: newPtable(nil), stacks: newPtable(nil)}
}

func appendBytesField(b []byte, num protowire.Number, v []byte) []byte {
	b = protowire.AppendTag(b, num, protowire.BytesType)
	return protowire.AppendBytes(b, v)
}

// appendVarintField leaves a zero out, as proto3 does.
func appendVarintField(b []byte, num protowire.Number, v uint64) []byte {
	if v == 0 {
		return b
	}
	b = protowire.AppendTag(b, num, protowire.VarintType)
	return protowire.AppendVarint(b, v)
}

func appendPacked(b []byte, num protowire.Number, v []uint64) []byte {
	if len(v) == 0 {
		return b
	}
	var p []byte
	for _, x := range v {
		p = protowire.AppendVarint(p, x)
	}
	return appendBytesField(b, num, p)
}

// The dup argument of the functions below asks for a second entry with the same
// content: duplicates are legal and a reader has to compare by value.

func (e *penc) str(s string, dup bool) int32 {
	if s == "" {
		return 0
	}
	return e.strings.put(fmt.Sprint(dup, s), func() []byte { return []byte(s) })
}

func anyValue(v pkv) []byte {
	if v.isInt {
		b := protowire.AppendTag(nil, 3, protowire.VarintType)
		return protowire.AppendVarint(b, uint64(v.num))
	}
	return appendBytesField(nil, 1, []byte(v.str))
}

func (e *penc) attr(v pkv) int32 {
	return e.attrs.put(fmt.Sprintf("%q %q %d %t", v.key, v.str, v.num, v.isInt), func() []byte {
		b := appendVarintField(nil, 1, uint64(e.str(v.key, false)))
		return appendBytesField(b, 2, anyValue(v))
	})
}

func (e *penc) attrList(a []pkv) []uint64 {
	var out []uint64
	for _, v := range a {
		out = append(out, uint64(e.attr(v)))
	}
	return out
}

func (e *penc) function(f *pfunc, dup bool) int32 {
	if f == nil {
		return 0
	}
	return e.functions.put(fmt.Sprintf("%t %p", dup, f), func() []byte {
		b := appendVarintField(nil, 1, uint64(e.str(f.name, dup)))
		b = appendVarintField(b, 2, uint64(e.str(f.system, dup)))
		b = appendVarintField(b, 3, uint64(e.str(f.file, dup)))
		return appendVarintField(b, 4, uint64(f.start))
	})
}

func (e *penc) mapping(m *pmapping) int32 {
	if m == nil {
		return 0
	}
	return e.mappings.put(fmt.Sprintf("%p", m), func() []byte {
		b := appendVarintField(nil, 1, m.start)
		b = appendVarintField(b, 2, m.limit)
		b = appendVarintField(b, 3, m.offset)
		b = appendVarintField(b, 4, uint64(e.str(m.file, false)))
		return appendPacked(b, 5, e.attrList(m.attrs))
	})
}

func (e *penc) location(l *ploc, dup bool) int32 {
	return e.locations.put(fmt.Sprintf("%t %p", dup, l), func() []byte {
		b := appendVarintField(nil, 1, uint64(e.mapping(l.mapping)))
		b = appendVarintField(b, 2, l.addr)
		for _, ln := range l.lines {
			p := appendVarintField(nil, 1, uint64(e.function(ln.fn, dup)))
			p = appendVarintField(p, 2, uint64(ln.line))
			p = appendVarintField(p, 3, uint64(ln.col))
			b = appendBytesField(b, 3, p)
		}
		return appendPacked(b, 4, e.attrList(l.attrs))
	})
}

func (e *penc) stack(s []*ploc, dup bool) int32 {
	if len(s) == 0 {
		return 0
	}
	ix := make([]uint64, len(s))
	for i, l := range s {
		ix[i] = uint64(e.location(l, dup))
	}
	return e.stacks.put(fmt.Sprint(dup, ix), func() []byte { return appendPacked(nil, 1, ix) })
}

func (e *penc) link(l *plink) int32 {
	if l == nil {
		return 0
	}
	return e.links.put(string(l.trace[:])+string(l.span[:]), func() []byte {
		return appendBytesField(appendBytesField(nil, 1, l.trace[:]), 2, l.span[:])
	})
}

// orphans adds one entry to each table that nothing refers to.
func (e *penc) orphans() {
	e.str("orphan.string", false)
	e.function(&pfunc{name: "orphan.function"}, false)
	e.mapping(&pmapping{file: "orphan.so", start: 0x1000, limit: 0x2000})
	e.location(&ploc{addr: 0xdead}, false)
	e.stack([]*ploc{{addr: 0xbeef}}, false)
	e.link(&plink{trace: [16]byte{1}, span: [8]byte{1}})
	e.attr(ps("orphan.key", "orphan"))
}

func (e *penc) valueType(typ, unit string) []byte {
	b := appendVarintField(nil, 1, uint64(e.str(typ, false)))
	return appendVarintField(b, 2, uint64(e.str(unit, false)))
}

func (e *penc) profile(p *pprofile) []byte {
	b := appendBytesField(nil, 1, e.valueType(p.typ, p.unit))
	for j := range p.samples {
		s := &p.samples[j]
		ix := e.stack(s.stack, j%17 == 16)
		if s.badStack {
			ix = 1 << 30
		}
		m := appendVarintField(nil, 1, uint64(ix))
		m = appendPacked(m, 2, e.attrList(s.attrs))
		m = appendVarintField(m, 3, uint64(e.link(s.link)))
		var vals []uint64
		for _, v := range s.values {
			vals = append(vals, uint64(v))
		}
		m = appendPacked(m, 4, vals)
		if len(s.times) > 0 {
			var t []byte
			for _, v := range s.times {
				t = protowire.AppendFixed64(t, v)
			}
			m = appendBytesField(m, 5, t)
		}
		b = appendBytesField(b, 2, m)
	}
	if p.time != 0 {
		b = protowire.AppendTag(b, 3, protowire.Fixed64Type)
		b = protowire.AppendFixed64(b, p.time)
	}
	b = appendVarintField(b, 4, p.dur)
	b = appendBytesField(b, 5, e.valueType(p.ptyp, p.punt))
	b = appendVarintField(b, 6, uint64(p.period))
	if p.id != nil {
		b = appendBytesField(b, 7, p.id)
	}
	return b
}

// keyValue writes a resource attribute inline, or as two string references.
func (e *penc) keyValue(v pkv, ref bool) []byte {
	if !ref {
		return appendBytesField(appendBytesField(nil, 1, []byte(v.key)), 2, anyValue(v))
	}
	val := anyValue(v)
	if !v.isInt {
		val = appendVarintField(nil, 8, uint64(e.str(v.str, false)))
	}
	b := appendBytesField(nil, 2, val)
	return appendVarintField(b, 3, uint64(e.str(v.key, false)))
}

// encodeProfiles returns the ExportProfilesServiceRequest of req.
func encodeProfiles(req *prequest) []byte {
	e := newPenc()
	var out []byte
	scope := appendBytesField(nil, 1, []byte("tracegen.profiles"))
	scope = appendBytesField(scope, 2, []byte("0.1.0"))
	var procs []*pproc
	for _, p := range req.profiles {
		if !slices.Contains(procs, p.proc) {
			procs = append(procs, p.proc)
		}
	}
	for _, proc := range procs {
		res := appendBytesField(nil, 1, e.keyValue(ps("service.name", proc.service), proc.resRef))
		for i, v := range proc.res {
			// the first of these is a reference where service.name is inline, and the reverse
			res = appendBytesField(res, 1, e.keyValue(v, proc.resRef == (i%2 == 1)))
		}
		sp := appendBytesField(nil, 1, scope)
		for _, p := range req.profiles {
			if p.proc == proc {
				sp = appendBytesField(sp, 2, e.profile(p))
			}
		}
		rp := appendBytesField(nil, 1, res)
		rp = appendBytesField(rp, 2, sp)
		out = appendBytesField(out, 1, rp)
	}
	e.orphans()
	var dict []byte
	for i, t := range []*ptable{e.mappings, e.locations, e.functions, e.links, e.strings, e.attrs, e.stacks} {
		for _, entry := range t.entries {
			dict = appendBytesField(dict, protowire.Number(i+1), entry)
		}
	}
	return appendBytesField(out, 2, dict)
}

// ---- truth ----

// pframe is a frame as the server stores it.
type pframe struct {
	label string
	key   string // what siblings of the flame graph are merged by
	id    string // the whole content that makes two frames the same
}

func canonical(a []pkv) string {
	s := make([]string, len(a))
	for i, v := range a {
		s[i] = fmt.Sprintf("%q=%q/%d/%t", v.key, v.str, v.num, v.isInt)
	}
	sort.Strings(s)
	return strings.Join(s, ",")
}

func locFrames(l *ploc) []pframe {
	var mapID, mapFile string
	addr, normalised := l.addr, false
	if m := l.mapping; m != nil {
		mapFile = m.file
		mapID = fmt.Sprintf("%q{%s}", m.file, canonical(m.attrs))
		if l.addr >= m.start && l.addr < m.limit {
			addr, normalised = l.addr-m.start+m.offset, true
		}
	}
	frameType := ""
	for _, a := range l.attrs {
		if a.key == frameTypeKey {
			frameType = a.str
		}
	}
	lines := l.lines
	if len(lines) == 0 {
		lines = []pline{{}}
	}
	out := make([]pframe, len(lines))
	for i, ln := range lines {
		var fn pfunc
		if ln.fn != nil {
			fn = *ln.fn
		}
		f := &out[i]
		f.id = fmt.Sprintf("%q %q %q %d %d %d %t %s %d %t %s", fn.name, fn.system, fn.file, fn.start, ln.line, ln.col,
			i < len(lines)-1, mapID, addr, normalised, canonical(l.attrs))
		switch {
		case fn.name != "":
			f.label, f.key = fn.name, "f"+fn.name
		case fn.system != "":
			f.label, f.key = fn.system, "s"+fn.system
		case l.mapping != nil || l.addr != 0:
			f.label = fmt.Sprintf("%s+0x%x", path.Base(mapFile), addr)
			f.key = fmt.Sprintf("m%s %d", mapID, addr)
		case frameType != "":
			f.label, f.key = "["+frameType+"]", "t"+frameType
		default:
			f.label, f.key = "[unknown]", "u"
		}
	}
	return out
}

// stackFrames expands a stack, leaf first, and cuts it as the server does.
func stackFrames(s []*ploc) (out []pframe, cut bool) {
	for _, l := range s {
		out = append(out, locFrames(l)...)
	}
	if len(out) <= maxStackFrames {
		return out, false
	}
	marker := pframe{label: truncatedLabel, key: "x", id: truncatedLabel}
	kept := append(slices.Clone(out[:keptLeafFrames]), marker)
	return append(kept, out[len(out)-keptRootFrames:]...), true
}

type pkey struct {
	Service    string `json:"service"`
	SampleType string `json:"sample_type"`
	SampleUnit string `json:"sample_unit"`
	PeriodType string `json:"period_type"`
	PeriodUnit string `json:"period_unit"`
	Period     int64  `json:"period"`
}

type pnode struct {
	label       string
	total, self int64
	kids        map[string]*pnode
}

type plabel struct {
	Label string `json:"label"`
	Self  int64  `json:"self"`
	Total int64  `json:"total"`
}

type pkeyTruth struct {
	pkey
	Additive        bool     `json:"additive"`
	Rows            int64    `json:"rows"`
	Sum             int64    `json:"sum"`
	Observations    int64    `json:"observations"`
	FirstTime       uint64   `json:"first_time_ns"`
	LastTime        uint64   `json:"last_time_ns"`
	MinStart        uint64   `json:"min_profile_start_ns"`
	LargestDuration uint64   `json:"largest_duration_ns"`
	ProfileTimes    int      `json:"profile_times"`
	NegativeRows    int64    `json:"negative_rows"`
	NegativeTotal   int64    `json:"negative_total"`
	Labels          []plabel `json:"labels"`
	Tree            [][]any  `json:"tree"` // [parent, label, total, self]
	// Snapshots are the rows of each end time of a type that is not additive,
	// which a server may be asked for one time at a time.
	Snapshots []*psnap `json:"snapshots,omitempty"`

	times  map[uint64]*psnap
	labels map[string]*plabel
	root   pnode
}

type psnap struct {
	Time         uint64 `json:"time_ns"`
	Rows         int64  `json:"rows"`
	Sum          int64  `json:"sum"`
	Observations int64  `json:"observations"`
}

type pspanKey struct {
	trace, span string
	key         pkey
}

type pspanTruth struct {
	TraceID string `json:"trace_id"`
	SpanID  string `json:"span_id,omitempty"`
	Key     int    `json:"key"`
	Rows    int64  `json:"rows"`
	Sum     int64  `json:"sum"`
	Start   uint64 `json:"start_ns"`
	End     uint64 `json:"end_ns"`
}

type pcounts struct {
	Requests        int            `json:"requests"`
	Profiles        int            `json:"profiles"`
	Rejected        int            `json:"rejected_profiles"`
	RejectedBy      map[string]int `json:"rejected_by_reason"`
	Samples         int64          `json:"samples"`
	DistinctStacks  int            `json:"distinct_stacks"`
	DistinctFrames  int            `json:"distinct_frames"`
	TruncatedStacks int            `json:"truncated_stacks"`
}

type ptruth struct {
	counts       pcounts
	keys         map[pkey]*pkeyTruth
	spans        map[pspanKey]*pspanTruth
	stacks, cuts map[string]bool
	frames       map[string]bool
	cache        map[cachedStack]resolved
}

// cachedStack names one stack of the world: the pools never change.
type cachedStack struct {
	first **ploc
	n     int
}

type resolved struct {
	frames []pframe
	id     string // the frame ids in order
	cut    bool
}

func newPtruth() *ptruth {
	return &ptruth{counts: pcounts{RejectedBy: map[string]int{}}, keys: map[pkey]*pkeyTruth{},
		spans: map[pspanKey]*pspanTruth{}, stacks: map[string]bool{}, cuts: map[string]bool{}, frames: map[string]bool{}, cache: map[cachedStack]resolved{}}
}

// resolve expands a stack once and counts it and its frames as stored.
func (t *ptruth) resolve(s []*ploc) resolved {
	var c cachedStack
	if len(s) > 0 {
		c = cachedStack{&s[0], len(s)}
	}
	if r, ok := t.cache[c]; ok {
		return r
	}
	frames, cut := stackFrames(s)
	var id strings.Builder
	for _, f := range frames {
		t.frames[f.id] = true
		id.WriteString(f.id)
		id.WriteByte('\n')
	}
	r := resolved{frames, id.String(), cut}
	t.stacks[r.id] = true
	if cut {
		t.cuts[r.id] = true
	}
	t.cache[c] = r
	return r
}

func additiveType(typ, unit string) bool {
	switch typ {
	case "cpu", "off_cpu", "wall":
		return unit == "nanoseconds"
	case "samples", "events":
		return unit == "count"
	}
	return false
}

func (t *ptruth) add(req *prequest) {
	t.counts.Requests++
	for _, p := range req.profiles {
		t.counts.Profiles++
		if p.bad != "" {
			t.counts.Rejected++
			t.counts.RejectedBy[p.bad]++
			continue
		}
		t.addProfile(p)
	}
}

func (t *ptruth) addProfile(p *pprofile) {
	// time of a row: the end of collection, or the last timestamp when the
	// profile states no time
	end, start := p.time+p.dur, p.time
	if p.time == 0 {
		var all []uint64
		for i := range p.samples {
			all = append(all, p.samples[i].times...)
		}
		end, start = slices.Max(all), slices.Min(all)
	}
	key := pkey{p.proc.service, p.typ, p.unit, p.ptyp, p.punt, p.period}
	k := t.keys[key]
	if k == nil {
		k = &pkeyTruth{pkey: key, Additive: additiveType(p.typ, p.unit), FirstTime: math.MaxUint64,
			MinStart: math.MaxUint64, times: map[uint64]*psnap{}, labels: map[string]*plabel{}}
		t.keys[key] = k
	}
	for i := range p.samples {
		s := &p.samples[i]
		var v int64
		for _, x := range s.values {
			v += x
		}
		if len(s.values) == 0 {
			v = int64(len(s.times))
		}
		t.counts.Samples++
		k.Rows++
		k.Sum += v
		k.Observations += int64(max(len(s.times), 1))
		k.FirstTime, k.LastTime = min(k.FirstTime, end), max(k.LastTime, end)
		k.MinStart, k.LargestDuration = min(k.MinStart, start), max(k.LargestDuration, p.dur)
		at := k.times[end]
		if at == nil {
			at = &psnap{Time: end}
			k.times[end] = at
		}
		at.Rows++
		at.Sum += v
		at.Observations += int64(max(len(s.times), 1))

		frames := t.resolve(s.stack).frames

		if l := s.link; l != nil {
			tid, sid := hex.EncodeToString(l.trace[:]), hex.EncodeToString(l.span[:])
			for _, sk := range []pspanKey{{tid, "", key}, {tid, sid, key}} {
				a := t.spans[sk]
				if a == nil {
					a = &pspanTruth{TraceID: sk.trace, SpanID: sk.span, Start: start, End: end}
					t.spans[sk] = a
				}
				a.Rows++
				a.Sum += v
				a.Start, a.End = min(a.Start, start), max(a.End, end)
			}
		}

		if v < 0 {
			k.NegativeRows++
			k.NegativeTotal += v
			continue
		}
		n := &k.root
		n.total += v
		seen := map[string]bool{}
		for j := len(frames) - 1; j >= 0; j-- {
			f := frames[j]
			c := n.kids[f.key]
			if c == nil {
				if n.kids == nil {
					n.kids = map[string]*pnode{}
				}
				c = &pnode{label: f.label}
				n.kids[f.key] = c
			}
			n = c
			n.total += v
			a := k.labels[f.label]
			if a == nil {
				a = &plabel{Label: f.label}
				k.labels[f.label] = a
			}
			if !seen[f.label] {
				seen[f.label] = true
				a.Total += v
			}
			if j == 0 {
				a.Self += v
			}
		}
		n.self += v
	}
}

func (n *pnode) flatten(out [][]any, parent int) [][]any {
	me := len(out)
	out = append(out, []any{parent, n.label, n.total, n.self})
	keys := make([]string, 0, len(n.kids))
	for k := range n.kids {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := n.kids[keys[i]].label, n.kids[keys[j]].label
		if a != b {
			return a < b
		}
		return keys[i] < keys[j]
	})
	for _, k := range keys {
		out = n.kids[k].flatten(out, me)
	}
	return out
}

func (t *ptruth) doc(seed uint64, flags map[string]any) map[string]any {
	t.counts.DistinctStacks, t.counts.DistinctFrames, t.counts.TruncatedStacks = len(t.stacks), len(t.frames), len(t.cuts)
	keys := make([]*pkeyTruth, 0, len(t.keys))
	for _, k := range t.keys {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return fmt.Sprint(keys[i].pkey) < fmt.Sprint(keys[j].pkey) })
	index := map[pkey]int{}
	for i, k := range keys {
		index[k.pkey] = i
		k.ProfileTimes = len(k.times)
		if !k.Additive {
			for _, at := range k.times {
				k.Snapshots = append(k.Snapshots, at)
			}
			sort.Slice(k.Snapshots, func(i, j int) bool { return k.Snapshots[i].Time < k.Snapshots[j].Time })
		}
		k.Tree = k.root.flatten(nil, -1)
		k.Labels = []plabel{}
		for _, a := range k.labels {
			k.Labels = append(k.Labels, *a)
		}
		sort.Slice(k.Labels, func(i, j int) bool { return k.Labels[i].Label < k.Labels[j].Label })
	}
	traces, spans := []*pspanTruth{}, []*pspanTruth{}
	for sk, a := range t.spans {
		a.Key = index[sk.key]
		if sk.span == "" {
			traces = append(traces, a)
		} else {
			spans = append(spans, a)
		}
	}
	for _, l := range [][]*pspanTruth{traces, spans} {
		sort.Slice(l, func(i, j int) bool {
			a, b := l[i], l[j]
			if a.TraceID != b.TraceID {
				return a.TraceID < b.TraceID
			}
			if a.SpanID != b.SpanID {
				return a.SpanID < b.SpanID
			}
			return a.Key < b.Key
		})
	}
	return map[string]any{"seed": seed, "flags": flags, "counts": t.counts, "keys": keys, "traces": traces, "spans": spans}
}

// ---- run ----

func (pc *profilesConfig) validate() error {
	if pc.requests < 1 || pc.perRequest < 1 || pc.samples < 2 {
		return errors.New("--profiles-requests >= 1, --profiles-per-request >= 1 and --profiles-samples >= 2 required")
	}
	if pc.duration <= 0 || pc.span < 0 || (pc.span > 0 && pc.span < time.Duration(pc.requests)) {
		return errors.New("--profiles-duration must be positive and --profiles-span 0 or at least 1ns per request")
	}
	if pc.header == "" || strings.ContainsFunc(pc.header, func(r rune) bool { return r < ' ' || r > '~' }) {
		return errors.New(`--profiles-version-header must be "1", "absent" or other printable ASCII`)
	}
	return nil
}

func runProfiles(c *config) (*summary, error) {
	pc := c.prof
	begin := time.Now()
	w := newProfileWorld(c.seed)
	if pc.linkTruth != "" {
		l, err := topologyLinks(pc.linkTruth)
		if err != nil {
			return nil, err
		}
		w.links = l
	}
	t := newPtruth()
	var total int64
	for i := range pc.requests {
		req := w.request(pc, uint64(c.start.UnixNano()), i)
		msg := encodeProfiles(req)
		frame := append(binary.BigEndian.AppendUint32(nil, uint32(len(msg))), msg...)
		before := t.counts.Samples
		t.add(req)
		for _, s := range c.sinks {
			if err := s.write(frame, int(t.counts.Samples-before)); err != nil {
				return nil, err
			}
		}
		total += int64(len(frame))
	}
	flags := map[string]any{"requests": pc.requests, "profiles_per_request": pc.perRequest, "samples_per_profile": pc.samples,
		"duration_ns": int64(pc.duration), "span_ns": int64(pc.span), "start_unix_nano": c.start.UnixNano(), "bad": pc.bad}
	out, err := json.Marshal(t.doc(c.seed, flags))
	if err != nil {
		return nil, err
	}
	if pc.truth != "" {
		if err := os.WriteFile(pc.truth, append(out, '\n'), 0o644); err != nil {
			return nil, err
		}
	}
	return &summary{seed: c.seed, bytes: total, begin: begin, profiles: &t.counts,
		topoDoc: map[string]any{"mode": "profiles", "seed": c.seed, "requests": t.counts.Requests,
			"profiles": t.counts.Profiles, "expected_rejected_profiles": t.counts.Rejected, "samples": t.counts.Samples,
			"encoded_bytes": total, "truth_file": pc.truth}}, nil
}

// decodeProfilesResponse reads partial_success: rejected_profiles and the message.
func decodeProfilesResponse(b []byte) (rejected uint64, message string, err error) {
	fields := func(b []byte, f func(protowire.Number, protowire.Type, []byte)) error {
		for len(b) > 0 {
			num, typ, n := protowire.ConsumeTag(b)
			if n < 0 {
				return protowire.ParseError(n)
			}
			m := protowire.ConsumeFieldValue(num, typ, b[n:])
			if m < 0 {
				return protowire.ParseError(m)
			}
			f(num, typ, b[n:n+m])
			b = b[n+m:]
		}
		return nil
	}
	var inner error
	err = fields(b, func(num protowire.Number, typ protowire.Type, v []byte) {
		if num != 1 || typ != protowire.BytesType {
			return
		}
		p, _ := protowire.ConsumeBytes(v)
		inner = fields(p, func(num protowire.Number, typ protowire.Type, v []byte) {
			switch {
			case num == 1 && typ == protowire.VarintType:
				rejected, _ = protowire.ConsumeVarint(v)
			case num == 2 && typ == protowire.BytesType:
				s, _ := protowire.ConsumeBytes(v)
				message = string(s)
			}
		})
	})
	if err = errors.Join(err, inner); err != nil {
		err = fmt.Errorf("decode export response: %w", err)
	}
	return rejected, message, err
}

// profilesSink sends to ProfilesService over the connection of a grpcSink, with
// the version header. Rejected profiles are counted, not fatal here.
type profilesSink struct {
	*grpcSink
	header   string // "absent" sends none
	rejected uint64
	message  string // of the last partial success that had one
}

func (s *profilesSink) write(frame []byte, samples int) error {
	if s.rate > 0 {
		due := s.begin.Add(time.Duration(float64(s.sent) / s.rate * float64(time.Second)))
		time.Sleep(time.Until(due))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if s.header != "absent" {
		ctx = metadata.AppendToOutgoingContext(ctx, profileVersionHeader, s.header)
	}
	var resp []byte
	err := s.conn.Invoke(ctx, "/opentelemetry.proto.collector.profiles.v1development.ProfilesService/Export",
		frame[4:], &resp, grpc.ForceCodecV2(rawCodec{}))
	if err != nil {
		return fmt.Errorf("otlp export: %w", err)
	}
	rejected, message, err := decodeProfilesResponse(resp)
	if err != nil {
		return err
	}
	s.sent += uint64(samples)
	s.rejected += rejected
	if message != "" {
		s.message = message
	}
	return nil
}

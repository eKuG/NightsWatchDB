package main

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protowire"
)

// The decoder below reads the request bytes by field number and knows nothing
// of the generator's model, so that it checks both the encoder and the truth.

type pmsg map[protowire.Number][]any // uint64 for varint and fixed64, []byte for the rest

func parse(t *testing.T, b []byte, allowed ...protowire.Number) pmsg {
	t.Helper()
	m := pmsg{}
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 || !slices.Contains(allowed, num) {
			t.Fatalf("bad tag or unexpected field %d", num)
		}
		b = b[n:]
		var v any
		switch typ {
		case protowire.VarintType:
			v, n = protowire.ConsumeVarint(b)
		case protowire.Fixed64Type:
			v, n = protowire.ConsumeFixed64(b)
		case protowire.BytesType:
			v, n = protowire.ConsumeBytes(b)
		default:
			t.Fatalf("field %d has wire type %d", num, typ)
		}
		if n < 0 {
			t.Fatal(protowire.ParseError(n))
		}
		m[num] = append(m[num], v)
		b = b[n:]
	}
	return m
}

func (m pmsg) num(f protowire.Number) uint64 {
	if len(m[f]) == 0 {
		return 0
	}
	return m[f][0].(uint64)
}

func (m pmsg) raw(f protowire.Number) []byte {
	if len(m[f]) == 0 {
		return nil
	}
	return m[f][0].([]byte)
}

func (m pmsg) subs(f protowire.Number) (out [][]byte) {
	for _, v := range m[f] {
		out = append(out, v.([]byte))
	}
	return
}

func (m pmsg) packed(f protowire.Number) (out []uint64) {
	for _, b := range m.subs(f) {
		for len(b) > 0 {
			v, n := protowire.ConsumeVarint(b)
			out, b = append(out, v), b[n:]
		}
	}
	return
}

func (m pmsg) fixed(f protowire.Number) (out []uint64) {
	for _, b := range m.subs(f) {
		for ; len(b) >= 8; b = b[8:] {
			out = append(out, binary.LittleEndian.Uint64(b))
		}
	}
	return
}

type dict struct{ mappings, locations, functions, links, strings, attrs, stacks [][]byte }

type decSample struct {
	stack   int
	attrs   []uint64
	link    int
	values  []int64
	times   []uint64
	trace   string
	span    string
	profile *decProfile
}

type decProfile struct {
	service                    string
	typ, unit, ptyp, punit     string
	period                     int64
	time, dur                  uint64
	samples                    []decSample
	bad                        string
	resourceRefs, resourceKeys int
}

type decoded struct {
	d        dict
	profiles []*decProfile
}

func (d *dict) str(t *testing.T, i uint64) string {
	if i >= uint64(len(d.strings)) {
		t.Fatalf("string index %d of %d", i, len(d.strings))
	}
	return string(d.strings[i])
}

func decodeRequest(t *testing.T, b []byte) decoded {
	t.Helper()
	req := parse(t, b, 1, 2)
	dm := parse(t, req.raw(2), 1, 2, 3, 4, 5, 6, 7)
	out := decoded{d: dict{dm.subs(1), dm.subs(2), dm.subs(3), dm.subs(4), dm.subs(5), dm.subs(6), dm.subs(7)}}
	d := &out.d
	for _, rp := range req.subs(1) {
		r := parse(t, rp, 1, 2, 3)
		service, refs, keys := "", 0, 0
		for _, kv := range parse(t, r.raw(1), 1, 2).subs(1) {
			m := parse(t, kv, 1, 2, 3)
			key, val := string(m.raw(1)), parse(t, m.raw(2), 1, 3, 8)
			if m.num(3) != 0 {
				if key != "" {
					t.Fatal("a key and a key reference")
				}
				key, refs = d.str(t, m.num(3)), refs+1
			}
			keys++
			if key == "service.name" {
				service = string(val.raw(1))
				if len(val[8]) > 0 {
					service = d.str(t, val.num(8))
				}
			}
		}
		for _, sp := range r.subs(2) {
			s := parse(t, sp, 1, 2, 3)
			for _, pb := range s.subs(2) {
				p := parse(t, pb, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11)
				st, pt := parse(t, p.raw(1), 1, 2), parse(t, p.raw(5), 1, 2)
				dp := &decProfile{service: service, typ: d.str(t, st.num(1)), unit: d.str(t, st.num(2)),
					ptyp: d.str(t, pt.num(1)), punit: d.str(t, pt.num(2)), period: int64(p.num(6)),
					time: p.num(3), dur: p.num(4), resourceRefs: refs, resourceKeys: keys}
				for _, sb := range p.subs(2) {
					m := parse(t, sb, 1, 2, 3, 4, 5)
					sm := decSample{stack: int(m.num(1)), attrs: m.packed(2), link: int(m.num(3)), times: m.fixed(5), profile: dp}
					for _, v := range m.packed(4) {
						sm.values = append(sm.values, int64(v))
					}
					dp.samples = append(dp.samples, sm)
				}
				dp.bad = badness(dp, len(d.stacks))
				out.profiles = append(out.profiles, dp)
			}
		}
	}
	return out
}

// badness is the server's verdict on one profile, from the decoded fields.
func badness(p *decProfile, stacks int) string {
	if p.typ == "" {
		return badType
	}
	timed := p.time != 0
	for _, s := range p.samples {
		if s.stack >= stacks {
			return badStackIndex
		}
		if len(s.values) > 0 && len(s.times) > 0 && len(s.values) != len(s.times) {
			return badLengths
		}
		sum := int64(0)
		for _, v := range s.values {
			if v > 0 && sum > math.MaxInt64-v {
				return badSum
			}
			sum += v
		}
		timed = timed || len(s.times) > 0
	}
	if !timed {
		return badTime
	}
	return ""
}

func (d *dict) attrText(t *testing.T, ix []uint64) string {
	var out []string
	for _, i := range ix {
		if i >= uint64(len(d.attrs)) {
			t.Fatalf("attribute index %d", i)
		}
		a := parse(t, d.attrs[i], 1, 2, 3)
		v := parse(t, a.raw(2), 1, 3)
		out = append(out, fmt.Sprintf("%s=%s%d", d.str(t, a.num(1)), v.raw(1), v.num(3)))
	}
	sort.Strings(out)
	return strings.Join(out, ";")
}

type decFrame struct{ label, id string }

func (d *dict) frames(t *testing.T, stack int) (out []decFrame) {
	st := parse(t, d.stacks[stack], 1)
	for _, li := range st.packed(1) {
		if li >= uint64(len(d.locations)) {
			t.Fatalf("location index %d", li)
		}
		l := parse(t, d.locations[li], 1, 2, 3, 4)
		addr, mapping, base := l.num(2), "", ""
		if mi := l.num(1); mi != 0 {
			m := parse(t, d.mappings[mi], 1, 2, 3, 4, 5)
			base = path.Base(d.str(t, m.num(4)))
			mapping = d.str(t, m.num(4)) + "|" + d.attrText(t, m.packed(5))
			if addr >= m.num(1) && addr < m.num(2) {
				addr = addr - m.num(1) + m.num(3)
			}
		}
		attrs := d.attrText(t, l.packed(4))
		lines := l.subs(3)
		if len(lines) == 0 {
			lines = [][]byte{nil}
		}
		for i, lb := range lines {
			ln := parse(t, lb, 1, 2, 3)
			var name, system, file string
			var start uint64
			if fi := ln.num(1); fi != 0 {
				f := parse(t, d.functions[fi], 1, 2, 3, 4)
				name, system, file, start = d.str(t, f.num(1)), d.str(t, f.num(2)), d.str(t, f.num(3)), f.num(4)
			}
			label := "[unknown]"
			switch {
			case name != "":
				label = name
			case system != "":
				label = system
			case l.num(1) != 0 || l.num(2) != 0:
				label = fmt.Sprintf("%s+0x%x", base, addr)
			case strings.HasPrefix(attrs, frameTypeKey+"="):
				label = "[" + strings.TrimSuffix(strings.TrimPrefix(attrs, frameTypeKey+"="), "0") + "]"
			}
			out = append(out, decFrame{label, fmt.Sprint(name, "|", system, "|", file, start, ln.num(2), ln.num(3),
				i < len(lines)-1, mapping, addr, attrs)})
		}
	}
	if len(out) > 1024 {
		kept := append(slices.Clone(out[:511]), decFrame{"[truncated]", "[truncated]"})
		out = append(kept, out[len(out)-512:]...)
	}
	return out
}

func profilesTestConfig(seed uint64) *config {
	return &config{seed: seed, start: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		prof: &profilesConfig{requests: 5, perRequest: len(pkinds), samples: 40, duration: 5 * time.Second,
			bad: true, header: "1"}}
}

// generateRequests runs the mode into a file and returns the file, the requests
// in it and the truth file.
func generateRequests(t *testing.T, c *config) (file []byte, reqs [][]byte, truth []byte) {
	t.Helper()
	dir := t.TempDir()
	out := filepath.Join(dir, "p.bin")
	f, err := os.Create(out)
	if err != nil {
		t.Fatal(err)
	}
	c.sinks = []sink{newBufFileSink(f)}
	c.prof.truth = filepath.Join(dir, "truth.json")
	if _, err := runProfiles(c); err != nil {
		t.Fatal(err)
	}
	if err := c.sinks[0].close(); err != nil {
		t.Fatal(err)
	}
	file, _ = os.ReadFile(out)
	truth, _ = os.ReadFile(c.prof.truth)
	for b := file; len(b) > 0; {
		n := binary.BigEndian.Uint32(b)
		reqs = append(reqs, b[4:4+n])
		b = b[4+n:]
	}
	return file, reqs, truth
}

func TestProfilesDeterministic(t *testing.T) {
	a, _, ta := generateRequests(t, profilesTestConfig(5))
	b, _, tb := generateRequests(t, profilesTestConfig(5))
	c, _, _ := generateRequests(t, profilesTestConfig(6))
	if !bytes.Equal(a, b) || !bytes.Equal(ta, tb) {
		t.Error("one seed gave different requests or truth")
	}
	if bytes.Equal(a, c) {
		t.Error("two seeds gave the same requests")
	}
}

func TestProfilesRequestInvariants(t *testing.T) {
	_, reqs, _ := generateRequests(t, profilesTestConfig(3))
	if len(reqs) != 5 {
		t.Fatalf("%d requests", len(reqs))
	}
	var shapes [3]int
	var unsorted, negative, empty, deep, noTime, inline, refs, inline2 int
	starts := map[uint64]bool{}
	orders := map[string]bool{}
	for i, b := range reqs {
		r := decodeRequest(t, b)
		d := &r.d
		for name, table := range map[string][][]byte{"mapping": d.mappings, "location": d.locations,
			"function": d.functions, "string": d.strings, "attribute": d.attrs, "stack": d.stacks} {
			if len(table) < 2 || len(table[0]) != 0 {
				t.Fatalf("request %d: entry 0 of the %s table is not the zero value", i, name)
			}
		}
		zero := parse(t, d.links[0], 1, 2)
		if !bytes.Equal(zero.raw(1), make([]byte, 16)) || !bytes.Equal(zero.raw(2), make([]byte, 8)) {
			t.Fatalf("request %d: link 0 is not zero", i)
		}
		if !slices.ContainsFunc(d.strings, func(s []byte) bool { return string(s) == "orphan.string" }) {
			t.Error("no unused entry")
		}
		seen := map[string]bool{}
		dups := 0
		for _, s := range d.strings {
			if seen[string(s)] {
				dups++
			}
			seen[string(s)] = true
		}
		if dups == 0 {
			t.Error("no duplicate entry")
		}
		for _, mb := range d.mappings[1:] {
			m := parse(t, mb, 1, 2, 3, 4, 5)
			starts[m.num(1)] = true
			if ix := m.packed(5); len(ix) == 2 {
				orders[d.str(t, parse(t, d.attrs[ix[0]], 1, 2, 3).num(1))] = true
			}
		}
		bad := 0
		for _, p := range r.profiles {
			refs += p.resourceRefs
			inline2 += p.resourceKeys - p.resourceRefs
			if p.bad != "" {
				bad++
				if p.bad != badReasons[i%len(badReasons)] {
					t.Errorf("request %d: bad profile is %s", i, p.bad)
				}
				continue
			}
			if p.time == 0 {
				noTime++
			}
			for _, s := range p.samples {
				if s.stack >= len(d.stacks) || s.link >= len(d.links) {
					t.Fatalf("request %d: index out of range in a good profile", i)
				}
				d.attrText(t, s.attrs)
				switch {
				case len(s.values) == 0 && len(s.times) > 0:
					shapes[0]++
				case len(s.values) == 1 && len(s.times) == 0:
					shapes[1]++
				case len(s.values) == len(s.times) && len(s.times) > 0:
					shapes[2]++
				default:
					t.Fatalf("illegal shape: %d values, %d timestamps", len(s.values), len(s.times))
				}
				if !slices.IsSorted(s.times) {
					unsorted++
				}
				if len(s.values) > 0 && s.values[0] < 0 {
					negative++
				}
				if s.stack == 0 {
					empty++
					continue
				}
				n := 0
				for _, li := range parse(t, d.stacks[s.stack], 1).packed(1) {
					lines := len(parse(t, d.locations[li], 1, 2, 3, 4)[3])
					if lines > 1 {
						inline++
					}
					n += max(lines, 1)
				}
				if n > 1024 {
					deep++
				}
			}
		}
		if bad != 1 {
			t.Errorf("request %d: %d bad profiles", i, bad)
		}
	}
	for name, n := range map[string]int{"timestamps only": shapes[0], "one value": shapes[1], "value per timestamp": shapes[2],
		"unsorted": unsorted, "negative": negative, "empty stack": empty, "deep stack": deep, "no time": noTime,
		"inline chain": inline, "string reference": refs, "inline resource key": inline2} {
		if n == 0 {
			t.Errorf("no %s", name)
		}
	}
	if len(starts) < 2 || len(orders) != 2 {
		t.Errorf("want two load addresses and two attribute orders: %v %v", starts, orders)
	}
}

type recKey struct {
	rows, sum, obs, negRows, negSum, treeTotal int64
	first, last, largest, minStart             uint64
	times                                      map[uint64]bool
	paths                                      map[string][2]int64 // total, self
	labels                                     map[string][2]int64 // self, total
}

func TestProfilesTruthMatchesDecodedBytes(t *testing.T) {
	c := profilesTestConfig(11)
	// long enough that both forms of the profiles without a time occur
	c.prof.requests, c.prof.span = 4, 3*time.Hour
	_, reqs, raw := generateRequests(t, c)

	keys := map[pkey]*recKey{}
	links := map[string][2]int64{} // trace/span/key: rows, sum
	frames, stacks := map[string]bool{}, map[string]bool{}
	var profiles, rejected, samples int
	for _, b := range reqs {
		r := decodeRequest(t, b)
		for _, p := range r.profiles {
			profiles++
			if p.bad != "" {
				rejected++
				continue
			}
			end, start := p.time+p.dur, p.time
			if p.time == 0 {
				var all []uint64
				for _, s := range p.samples {
					all = append(all, s.times...)
				}
				end, start = slices.Max(all), slices.Min(all)
			}
			key := pkey{p.service, p.typ, p.unit, p.ptyp, p.punit, p.period}
			k := keys[key]
			if k == nil {
				k = &recKey{first: math.MaxUint64, minStart: math.MaxUint64, times: map[uint64]bool{},
					paths: map[string][2]int64{}, labels: map[string][2]int64{}}
				keys[key] = k
			}
			for _, s := range p.samples {
				samples++
				v := int64(len(s.times))
				if len(s.values) > 0 {
					v = 0
					for _, x := range s.values {
						v += x
					}
				}
				k.rows++
				k.sum += v
				k.obs += int64(max(1, len(s.times)))
				k.first, k.last = min(k.first, end), max(k.last, end)
				k.minStart, k.largest = min(k.minStart, start), max(k.largest, p.dur)
				k.times[end] = true
				var f []decFrame
				if s.stack != 0 {
					f = r.d.frames(t, s.stack)
				}
				id := ""
				for _, x := range f {
					frames[x.id] = true
					id += x.id + "\n"
				}
				stacks[id] = true
				if s.link != 0 {
					l := parse(t, r.d.links[s.link], 1, 2)
					for _, span := range []string{"", hex.EncodeToString(l.raw(2))} {
						lk := fmt.Sprint(hex.EncodeToString(l.raw(1)), "/", span, "/", key)
						links[lk] = [2]int64{links[lk][0] + 1, links[lk][1] + v}
					}
				}
				if v < 0 {
					k.negRows++
					k.negSum += v
					continue
				}
				k.treeTotal += v
				p, seen := "", map[string]bool{}
				add := func(self int64) {
					k.paths[p] = [2]int64{k.paths[p][0] + v, k.paths[p][1] + self}
				}
				if len(f) == 0 {
					add(v)
					continue
				}
				add(0)
				for i := len(f) - 1; i >= 0; i-- {
					p += "\n" + f[i].label
					self := int64(0)
					if i == 0 {
						self = v
					}
					add(self)
					l := k.labels[f[i].label]
					if !seen[f[i].label] {
						l[1] += v
						seen[f[i].label] = true
					}
					l[0] += self
					k.labels[f[i].label] = l
				}
			}
		}
	}

	var doc struct {
		Counts        pcounts
		Keys          []pkeyTruth
		Traces, Spans []pspanTruth
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	want := pcounts{Requests: len(reqs), Profiles: profiles, Rejected: rejected, Samples: int64(samples),
		DistinctStacks: len(stacks), DistinctFrames: len(frames)}
	got := doc.Counts
	got.RejectedBy, got.TruncatedStacks = nil, 0
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("counts %+v, the bytes say %+v", got, want)
	}
	if doc.Counts.TruncatedStacks != 1 { // one deep stack, equal in both processes
		t.Errorf("%d truncated stacks", doc.Counts.TruncatedStacks)
	}
	if len(doc.Keys) != len(keys) || len(keys) != 7 { // the two orders processes share one key
		t.Fatalf("%d keys in the truth, %d in the bytes", len(doc.Keys), len(keys))
	}
	for _, d := range doc.Keys {
		k := keys[d.pkey]
		if k == nil {
			t.Fatalf("key %+v is not in the bytes", d.pkey)
		}
		g := []any{d.Rows, d.Sum, d.Observations, d.NegativeRows, d.NegativeTotal, d.FirstTime, d.LastTime,
			d.LargestDuration, d.MinStart, d.ProfileTimes}
		w := []any{k.rows, k.sum, k.obs, k.negRows, k.negSum, k.first, k.last, k.largest, k.minStart, len(k.times)}
		if fmt.Sprint(g) != fmt.Sprint(w) {
			t.Errorf("%+v: truth %v, the bytes say %v", d.pkey, g, w)
		}
		paths, at := map[string][2]int64{}, []string{}
		for _, n := range d.Tree {
			parent, p := int(n[0].(float64)), ""
			if parent >= 0 {
				p = at[parent] + "\n" + n[1].(string)
			}
			at = append(at, p)
			old := paths[p] // two nodes may show one path: equal labels, different keys
			paths[p] = [2]int64{old[0] + int64(n[2].(float64)), old[1] + int64(n[3].(float64))}
		}
		if fmt.Sprint(paths) != fmt.Sprint(k.paths) || int64(d.Tree[0][2].(float64)) != k.treeTotal {
			t.Errorf("%+v: the tree differs from the bytes", d.pkey)
		}
		labels := map[string][2]int64{}
		for _, l := range d.Labels {
			labels[l.Label] = [2]int64{l.Self, l.Total}
		}
		if fmt.Sprint(labels) != fmt.Sprint(k.labels) {
			t.Errorf("%+v: the totals per label differ from the bytes", d.pkey)
		}
	}
	gotLinks := map[string][2]int64{}
	for _, l := range append(doc.Traces, doc.Spans...) {
		gotLinks[fmt.Sprint(l.TraceID, "/", l.SpanID, "/", doc.Keys[l.Key].pkey)] = [2]int64{l.Rows, l.Sum}
	}
	if len(links) == 0 || fmt.Sprint(gotLinks) != fmt.Sprint(links) {
		t.Errorf("totals per trace and span differ from the bytes (%d and %d entries)", len(gotLinks), len(links))
	}
}

func TestProfilesSpanCrossesWindows(t *testing.T) {
	c := profilesTestConfig(1)
	c.prof.requests, c.prof.span = 6, 3*time.Hour
	_, reqs, _ := generateRequests(t, c)
	first, last := decodeRequest(t, reqs[0]).profiles[0], decodeRequest(t, reqs[5]).profiles[0]
	window := uint64(2 * time.Hour)
	if (first.time+first.dur)/window == (last.time+last.dur)/window {
		t.Error("the end times stay in one 2 hour window")
	}
}

func TestProfilesLinksPointAtTopologySpans(t *testing.T) {
	truth := filepath.Join(t.TempDir(), "topo.json")
	topo := &config{seed: 4, traces: 30, batchSpans: 512, batchBytes: 3 << 20, start: time.Unix(0, 0),
		topo: &topoConfig{rate: 10, truth: truth, now: time.Now, sleep: time.Sleep}}
	rec := &recordSink{}
	topo.sinks = []sink{rec}
	if _, err := runTopology(topo); err != nil {
		t.Fatal(err)
	}
	sent := bytes.Join(rec.frames, nil)
	c := profilesTestConfig(1)
	c.prof.linkTruth = truth
	_, reqs, _ := generateRequests(t, c)
	linked := 0
	for _, b := range reqs {
		for _, l := range decodeRequest(t, b).d.links[2:] { // 0 is unset; the last one is unused
			m := parse(t, l, 1, 2)
			if bytes.Equal(m.raw(2), []byte{1, 0, 0, 0, 0, 0, 0, 0}) {
				continue
			}
			linked++
			if !bytes.Contains(sent, m.raw(1)) || !bytes.Contains(sent, m.raw(2)) {
				t.Fatal("a link names a span the topology run did not send")
			}
		}
	}
	if linked == 0 {
		t.Error("no links")
	}
}

type recordSink struct{ frames [][]byte }

func (r *recordSink) write(f []byte, _ int) error {
	r.frames = append(r.frames, slices.Clone(f))
	return nil
}
func (r *recordSink) close() error { return nil }

func TestProfilesGRPC(t *testing.T) {
	for _, header := range []string{"1", "absent", "2"} {
		for _, compression := range []string{"none", "gzip"} {
			var got []string
			var method string
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			srv := grpc.NewServer(grpc.ForceServerCodecV2(rawCodec{}), grpc.UnknownServiceHandler(func(_ any, s grpc.ServerStream) error {
				method, _ = grpc.MethodFromServerStream(s)
				md, _ := metadata.FromIncomingContext(s.Context())
				got = md.Get(profileVersionHeader)
				var in []byte
				if err := s.RecvMsg(&in); err != nil {
					return err
				}
				partial := appendVarintField(nil, 1, 1)
				partial = appendBytesField(partial, 2, []byte("no"))
				return s.SendMsg(appendBytesField(nil, 1, partial))
			}))
			go srv.Serve(lis)
			gs, err := newGRPCSink(lis.Addr().String(), 0, compression)
			if err != nil {
				t.Fatal(err)
			}
			ps := &profilesSink{grpcSink: gs, header: header}
			err = ps.write([]byte{0, 0, 0, 0}, 7)
			gs.close()
			srv.Stop()
			if err != nil {
				t.Fatal(err)
			}
			want := []string{header}
			if header == "absent" {
				want = nil
			}
			if !slices.Equal(got, want) || ps.rejected != 1 || ps.message != "no" ||
				method != "/opentelemetry.proto.collector.profiles.v1development.ProfilesService/Export" {
				t.Errorf("header %s: sent %v to %s, counted %d %q", header, got, method, ps.rejected, ps.message)
			}
		}
	}
}

func TestProfilesFlags(t *testing.T) {
	old, args, stdout := flag.CommandLine, os.Args, os.Stdout
	defer func() { flag.CommandLine, os.Args, os.Stdout = old, args, stdout }()
	devnull, _ := os.Open(os.DevNull)
	out := filepath.Join(t.TempDir(), "p.bin")
	run := func(a ...string) error {
		flag.CommandLine = flag.NewFlagSet("tracegen", flag.ContinueOnError)
		flag.CommandLine.SetOutput(io.Discard)
		os.Args = append([]string{"tracegen", "--out-file", out}, a...)
		os.Stdout = devnull
		defer func() { os.Stdout = stdout }()
		return realMain()
	}
	if err := run("--profiles", "--profiles-requests", "1", "--profiles-samples", "2", "--profiles-bad=false"); err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]string{
		{"--profiles-requests", "1"},
		{"--profiles", "--traces", "1"},
		{"--profiles", "--metrics"},
		{"--profiles", "--topology"},
		{"--profiles", "--profiles-requests", "0"},
		{"--profiles", "--profiles-samples", "1"},
		{"--profiles", "--profiles-duration", "0s"},
		{"--profiles", "--profiles-span", "-1s"},
		{"--profiles", "--profiles-version-header", ""},
		{"--profiles", "--profiles-version-header", "a\nb"},
		{"--profiles", "--profiles-link-truth", out},
	} {
		if run(bad...) == nil {
			t.Errorf("%v was accepted", bad)
		}
	}
}

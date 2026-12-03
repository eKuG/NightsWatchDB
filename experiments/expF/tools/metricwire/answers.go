package main

import (
	"encoding/json"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
)

func writeJSONL(path string, rows []map[string]any) {
	f, err := os.Create(path)
	if err != nil {
		panic(err)
	}
	defer f.Close()
	e := json.NewEncoder(f)
	for _, r := range rows {
		if err := e.Encode(r); err != nil {
			panic(err)
		}
	}
}

// quantileExplicit: the rule of the read API for explicit buckets (R16).
func quantileExplicit(bounds []float64, counts []int64, q float64) any {
	var total int64
	for _, c := range counts {
		total += c
	}
	if total == 0 {
		return nil
	}
	rank := q * float64(total)
	var run int64
	for i, c := range counts {
		if c > 0 && float64(run+c) >= rank {
			frac := (rank - float64(run)) / float64(c)
			switch {
			case i == len(bounds):
				return bounds[len(bounds)-1]
			case i == 0:
				if bounds[0] > 0 {
					return bounds[0] * frac
				}
				return bounds[0]
			}
			return bounds[i-1] + (bounds[i]-bounds[i-1])*frac
		}
		run += c
	}
	return nil
}

// quantileExp (R18): zero bucket first (negative buckets are not handled), then positive buckets ascending; inside a
// bucket 2^((index + frac) * 2^-scale).
func quantileExp(scale int, zero int64, pos map[int]int64, q float64) any {
	total := zero
	idx := make([]int, 0, len(pos))
	for i, c := range pos {
		total += c
		idx = append(idx, i)
	}
	if total == 0 {
		return nil
	}
	sort.Ints(idx)
	rank := q * float64(total)
	if zero > 0 && float64(zero) >= rank {
		return 0.0
	}
	run := zero
	for _, i := range idx {
		c := pos[i]
		if c > 0 && float64(run+c) >= rank {
			frac := (rank - float64(run)) / float64(c)
			return math.Exp2((float64(i) + frac) * math.Exp2(-float64(scale)))
		}
		run += c
	}
	return nil
}

func answers(P params, metas map[string]*meta, pts []point, out string) {
	step := P.Step
	// a: the list
	var a []map[string]any
	for k, m := range metas {
		a = append(a, map[string]any{"name": strings.Split(k, "|")[0], "kind": m.Kind, "temporality": m.Temporality, "monotonic": m.Monotonic,
			"unit": m.Unit, "points": m.Points, "series": len(m.series)})
	}
	sort.Slice(a, func(i, j int) bool {
		x, y := a[i], a[j]
		for _, k := range []string{"name", "kind", "temporality", "monotonic", "unit"} {
			if x[k].(string) != y[k].(string) {
				return x[k].(string) < y[k].(string)
			}
		}
		return false
	})
	writeJSONL(out+"/a.jsonl", a)

	// chains: the points of one series that share one start (a start of 0 or after the point's time counts as 0)
	allPts := pts
	bySeries := map[string][]point{}
	for _, p := range pts {
		if p.name == P.Duration && !(p.t > P.E[0]-lookBack(P) && p.t <= P.E[1]) {
			continue // read for the exemplars only
		}
		st := p.st
		if st > p.t {
			st = 0
		}
		k := p.name + "\x02" + p.series + "\x03" + strconv.FormatInt(st, 10)
		bySeries[k] = append(bySeries[k], p)
	}
	for k := range bySeries {
		s := bySeries[k]
		sort.SliceStable(s, func(i, j int) bool { return s[i].t < s[j].t })
	}
	bucket := func(t, from int64) int64 { return (t - from - 1) / step } // (from + i*step, from + (i+1)*step]
	// c: last of the gauge. Per series the latest point of the bucket, summed over the series.
	csum := map[int64]float64{}
	for k, s := range bySeries {
		if !strings.HasPrefix(k, P.Gauge+"\x02") {
			continue
		}
		perBucket := map[int64]point{}
		for _, p := range s {
			if p.t > P.C[0] && p.t <= P.C[1] {
				perBucket[bucket(p.t, P.C[0])] = p
			}
		}
		for b, p := range perBucket {
			csum[b] += p.v
		}
	}
	var rows []map[string]any
	for _, b := range sortedKeys(csum) {
		rows = append(rows, map[string]any{"bucket": b, "v": csum[b]})
	}
	writeJSONL(out+"/c.jsonl", rows)

	// d: rate of the counter by host
	rf := P.D[0] - lookBack(P)
	dsum := map[string]map[int64]float64{}
	for k, s := range bySeries {
		if !strings.HasPrefix(k, P.Counter+"\x02") {
			continue
		}
		var prev *point
		for i := range s {
			p := s[i]
			if math.IsNaN(p.v) || math.IsInf(p.v, 0) || (P.Region != "" && p.region != P.Region) {
				continue
			}
			var inc float64
			switch {
			case prev == nil:
				if p.t > P.D[0] && p.st > 0 && p.st < p.t && p.st >= rf {
					inc = p.v
				}
			case p.v < prev.v:
				inc = p.v
			default:
				inc = p.v - prev.v
			}
			if P.Temporality == "delta" {
				inc = p.v
			}
			prev = &s[i]
			if p.t > P.D[0] {
				if dsum[p.host] == nil {
					dsum[p.host] = map[int64]float64{}
				}
				dsum[p.host][bucket(p.t, P.D[0])] += inc
			}
		}
	}
	rows = nil
	hosts := make([]string, 0, len(dsum))
	for h := range dsum {
		hosts = append(hosts, h)
	}
	sort.Strings(hosts)
	for _, h := range hosts {
		for _, b := range sortedKeys(dsum[h]) {
			rows = append(rows, map[string]any{"host": h, "bucket": b, "v": dsum[h][b] / (float64(step) * float64(div) / 1e9)})
		}
	}
	writeJSONL(out+"/d.jsonl", rows)

	// e / g: quantile of the duration histogram by model
	type cell struct {
		counts []int64
		bounds []float64
		mixed  bool
		pos    map[int]int64
		zero   int64
		scale  int
	}
	cells := map[[2]any]*cell{}
	isExp := false
	for k, s := range bySeries {
		if !strings.HasPrefix(k, P.Duration+"\x02") {
			continue
		}
		for i, p := range s {
			exp := len(p.bounds) == 0
			isExp = exp
			var prev *point
			if i > 0 {
				prev = &s[i-1]
			}
			first := prev == nil
			var reset bool
			if !first {
				reset = p.count < prev.count
				if exp {
					reset = reset || p.scale != prev.scale || int64(p.zero) < int64(prev.zero)
					for j, v := range p.counts {
						if pj := p.offset + j - prev.offset; pj >= 0 && pj < len(prev.counts) && v < prev.counts[pj] {
							reset = true
						}
					}
				} else {
					reset = reset || !sameBounds(p.bounds, prev.bounds)
					if !reset {
						for j, v := range p.counts {
							if v < prev.counts[j] {
								reset = true
							}
						}
					}
				}
			}
			if p.t <= P.E[0] {
				continue
			}
			key := [2]any{p.model, bucket(p.t, P.E[0])}
			c := cells[key]
			if c == nil {
				c = &cell{pos: map[int]int64{}, scale: p.scale}
				cells[key] = c
			}
			whole := P.Temporality == "delta" || (first && p.st > 0 && p.st < p.t && p.st >= rf2(P)) || (!first && reset)
			if exp {
				if c.scale != p.scale {
					c.mixed = true
				}
				switch {
				case whole:
					c.zero += int64(p.zero)
					for j, v := range p.counts {
						c.pos[p.offset+j] += int64(v)
					}
				case first:
				default:
					c.zero += int64(p.zero) - int64(prev.zero)
					for j, v := range p.counts {
						c.pos[p.offset+j] += int64(v)
					}
					for j, v := range prev.counts {
						c.pos[prev.offset+j] -= int64(v)
					}
				}
				continue
			}
			inc := make([]int64, len(p.counts))
			switch {
			case whole:
				for j, v := range p.counts {
					inc[j] = int64(v)
				}
			case first:
			default:
				for j, v := range p.counts {
					inc[j] = int64(v) - int64(prev.counts[j])
				}
			}
			if c.bounds == nil {
				c.bounds, c.counts = p.bounds, make([]int64, len(inc))
			} else if !sameBounds(c.bounds, p.bounds) {
				c.mixed = true
			}
			if len(c.counts) == len(inc) {
				for j, v := range inc {
					c.counts[j] += v
				}
			}
		}
	}
	keys := make([][2]any, 0, len(cells))
	for k := range cells {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i][0].(string) != keys[j][0].(string) {
			return keys[i][0].(string) < keys[j][0].(string)
		}
		return keys[i][1].(int64) < keys[j][1].(int64)
	})
	rows = nil
	for _, k := range keys {
		c := cells[k]
		var v any
		switch {
		case c.mixed:
		case isExp:
			v = quantileExp(c.scale, c.zero, c.pos, P.Q)
		default:
			v = quantileExplicit(c.bounds, c.counts, P.Q)
		}
		rows = append(rows, map[string]any{"model": k[0], "bucket": k[1], "v": v})
	}
	name := "e.jsonl"
	if isExp {
		name = "g.jsonl"
	}
	writeJSONL(out+"/"+name, rows)

	// f: exemplars of the duration histogram, points of the last five minutes
	rows = nil
	seen := map[[2]string]bool{}
	for _, p := range allPts {
		if p.name == P.Duration && p.t > P.F[0] && p.t <= P.F[1] {
			for _, e := range p.ex {
				if !seen[e] {
					seen[e] = true
					rows = append(rows, map[string]any{"trace_id": e[0], "span_id": e[1]})
				}
			}
		}
	}
	writeJSONL(out+"/f.jsonl", rows)
}

func rf2(P params) int64 { return P.E[0] - lookBack(P) }

func sameBounds(a, b []float64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func sortedKeys[V any](m map[int64]V) []int64 {
	ks := make([]int64, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Slice(ks, func(i, j int) bool { return ks[i] < ks[j] })
	return ks
}

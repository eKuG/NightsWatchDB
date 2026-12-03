// metricwire reads a file of framed OTLP metric requests written by tracegen (4-byte big-endian length, then one
// ExportMetricsServiceRequest) and decodes the protobuf wire format with the standard library only. It is the ground
// truth the ClickHouse baseline is checked against.
//
//	metricwire stats FILE                  JSON: points, series, exemplars per metric; what whole-second storage loses
//	metricwire answers PARAMS.json FILE OUTDIR
//	    writes a.jsonl, c.jsonl, d.jsonl, e.jsonl, f.jsonl (and g.jsonl for an exponential duration histogram):
//	    the answers of the query kinds computed here from the wire data, in the row shape of the SQL answers.
//	    Times are truncated to whole seconds first (the ClickHouse columns are DateTime), buckets are
//	    [from + i*step, from + (i+1)*step). The rules are those of the SQL (see clickhouse-metrics/queries.sh).
package main

import (
	"bufio"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
)

// fields calls f for every field of message b: number, wire type, varint/fixed value, payload (wire type 2).
func fields(b []byte, f func(num, wt int, v uint64, p []byte)) {
	for len(b) > 0 {
		k, n := binary.Uvarint(b)
		if n <= 0 {
			panic("bad tag")
		}
		b = b[n:]
		num, wt := int(k>>3), int(k&7)
		switch wt {
		case 0:
			v, n := binary.Uvarint(b)
			f(num, wt, v, nil)
			b = b[n:]
		case 1:
			f(num, wt, binary.LittleEndian.Uint64(b), nil)
			b = b[8:]
		case 5:
			f(num, wt, uint64(binary.LittleEndian.Uint32(b)), nil)
			b = b[4:]
		case 2:
			l, n := binary.Uvarint(b)
			b = b[n:]
			f(num, wt, 0, b[:l])
			b = b[l:]
		default:
			panic("wire type")
		}
	}
}

func zig(v uint64) int64 { return int64(v>>1) ^ -int64(v&1) }

func kv(p []byte) (string, string) {
	var k, v string
	fields(p, func(num, wt int, x uint64, q []byte) {
		switch num {
		case 1:
			k = string(q)
		case 2:
			fields(q, func(n2, w2 int, y uint64, r []byte) {
				switch n2 {
				case 1:
					v = string(r)
				case 2:
					v = strconv.FormatBool(y != 0)
				case 3:
					v = strconv.FormatInt(int64(y), 10)
				case 4:
					v = strconv.FormatFloat(math.Float64frombits(y), 'g', -1, 64)
				default:
					v = "?"
				}
			})
		}
	})
	return k, v
}

func attrKey(m map[string]string) string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	var sb strings.Builder
	for _, k := range ks {
		sb.WriteString(k + "=" + m[k] + "\x00")
	}
	return sb.String()
}

// lookBack is how far before from a cumulative read goes for predecessors: the larger of one step and 10 minutes.
func lookBack(P params) int64 {
	if m := 600 * (1e9 / div); m > P.Step {
		return m
	}
	return P.Step
}

var div int64 = 1e9 // time unit of the answers: whole seconds (what ClickHouse stores) or 1 for nanoseconds

type point struct {
	name, series, host, model, region string
	t, st               int64 // whole seconds
	v                   float64
	count               uint64
	counts              []uint64 // explicit buckets, or positive buckets of an exponential histogram
	bounds              []float64
	scale               int
	offset              int
	zero                uint64
	neg                 uint64
	ex                  [][2]string // trace id, span id
}

type meta struct {
	Kind, Unit, Temporality, Monotonic string
	Points, Exemplars                  int
	series                             map[string]struct{}
}

type loss struct {
	Points, WithSubSecondTime, DistinctTimesNs, DistinctTimesSeconds int
	StartTimes, StartTimesWithSubSecond, DistinctStartNs, DistinctStartSeconds int
	ZeroStart, SamePointSecondInSeries, FlagsNonZero                     int
	ExemplarTimes, ExemplarTimesWithSubSecond, ExemplarFilteredAttrs     int
	IntValuesAbove2p53, ExpZeroThresholdNonZero, ExpNegativeCounts       int
	MinMaxPresent, HistogramSumPresent                                   int
}

type params struct {
	Temporality                                  string
	Step                                         int64 `json:"step_s"`
	Limit                                        int64
	Q                                            float64
	Gauge, Counter, Token, Duration              string
	Region                                       string
	HostKey                                      string `json:"host_key"`
	ModelKey                                     string `json:"model_key"`
	A, B, C, D, E, F                             [2]int64
}

func main() {
	if len(os.Args) < 3 {
		fmt.Fprintln(os.Stderr, "usage: metricwire stats FILE | metricwire answers PARAMS.json FILE OUTDIR")
		os.Exit(2)
	}
	var P params
	file := os.Args[2]
	mode := os.Args[1]
	if mode == "answers" {
		b, _ := os.ReadFile(os.Args[2])
		if err := json.Unmarshal(b, &P); err != nil {
			panic(err)
		}
		file = os.Args[3]
		if os.Getenv("METRICWIRE_EXACT") == "1" { // nanosecond times instead of whole seconds
			div = 1
		}
		u := 1e9 / div
		for _, w := range []*[2]int64{&P.A, &P.B, &P.C, &P.D, &P.E, &P.F} {
			w[0] *= u
			w[1] *= u
		}
		P.Step *= u
	}
	f, err := os.Open(file)
	if err != nil {
		panic(err)
	}
	r := bufio.NewReaderSize(f, 1<<20)
	metas := map[string]*meta{}
	var L loss
	var allNs, startNs []int64
	lastSec := map[string]int64{}
	var pts []point // only the points the answers need
	want := func(name string, t int64) bool {
		if mode != "answers" {
			return false
		}
		switch name {
		case P.Gauge:
			return t > P.C[0] && t <= P.C[1]
		case P.Counter:
			return t > P.D[0]-lookBack(P) && t <= P.D[1]
		case P.Duration:
			return (t > P.E[0]-lookBack(P) && t <= P.E[1]) || (t > P.F[0] && t <= P.F[1])
		}
		return false
	}
	var hdr [4]byte
	for {
		if _, err := io.ReadFull(r, hdr[:]); err == io.EOF {
			break
		} else if err != nil {
			panic(err)
		}
		buf := make([]byte, binary.BigEndian.Uint32(hdr[:]))
		if _, err := io.ReadFull(r, buf); err != nil {
			panic(err)
		}
		fields(buf, func(n1, _ int, _ uint64, rm []byte) { // ResourceMetrics
			if n1 != 1 {
				return
			}
			res := map[string]string{}
			var scopes [][]byte
			fields(rm, func(n2, _ int, _ uint64, p []byte) {
				if n2 == 1 {
					fields(p, func(n3, _ int, _ uint64, a []byte) {
						if n3 == 1 {
							k, v := kv(a)
							res[k] = v
						}
					})
				} else if n2 == 2 {
					scopes = append(scopes, p)
				}
			})
			rkey := attrKey(res)
			for _, sm := range scopes {
				var scopeName string
				var metrics [][]byte
				fields(sm, func(n3, _ int, _ uint64, p []byte) {
					if n3 == 1 {
						fields(p, func(n4, _ int, _ uint64, q []byte) {
							if n4 == 1 {
								scopeName = string(q)
							}
						})
					} else if n3 == 2 {
						metrics = append(metrics, p)
					}
				})
				for _, m := range metrics {
					var name, unit, kind, temp, mono string
					var body []byte
					fields(m, func(n4, _ int, x uint64, p []byte) {
						switch n4 {
						case 1:
							name = string(p)
						case 3:
							unit = string(p)
						case 5:
							kind, body = "gauge", p
						case 7:
							kind, body = "sum", p
						case 9:
							kind, body = "histogram", p
						case 10:
							kind, body = "exponential_histogram", p
						case 11:
							kind, body = "summary", p
						}
					})
					var dps [][]byte
					fields(body, func(n5, _ int, x uint64, p []byte) {
						switch {
						case n5 == 1:
							dps = append(dps, p)
						case n5 == 2 && kind != "gauge":
							temp = map[uint64]string{1: "delta", 2: "cumulative"}[x]
						case n5 == 3 && kind == "sum":
							mono = strconv.FormatBool(x != 0)
						}
					})
					mt := metas[name+"|"+kind]
					if mt == nil {
						mt = &meta{Kind: kind, Unit: unit, Temporality: temp, Monotonic: mono, series: map[string]struct{}{}}
						metas[name+"|"+kind] = mt
					}
					for _, dp := range dps {
						at := map[string]string{}
						var p point
						var tns, sns uint64
						var exs [][]byte
						var isInt bool
						var flags uint64
						var posBuckets, negBuckets []byte
						fields(dp, func(n6, wt int, x uint64, q []byte) {
							switch kind {
							case "gauge", "sum":
								switch n6 {
								case 7:
									k, v := kv(q)
									at[k] = v
								case 2:
									sns = x
								case 3:
									tns = x
								case 4:
									p.v = math.Float64frombits(x)
								case 6:
									isInt = true
									p.v = float64(int64(x))
									if int64(x) > 1<<53 || int64(x) < -(1<<53) {
										L.IntValuesAbove2p53++
									}
								case 5:
									exs = append(exs, q)
								case 8:
									flags = x
								}
							case "histogram":
								switch n6 {
								case 9:
									k, v := kv(q)
									at[k] = v
								case 2:
									sns = x
								case 3:
									tns = x
								case 4:
									p.count = x
								case 5:
									L.HistogramSumPresent++
								case 6:
									for i := 0; i+8 <= len(q); i += 8 {
										p.counts = append(p.counts, binary.LittleEndian.Uint64(q[i:]))
									}
								case 7:
									for i := 0; i+8 <= len(q); i += 8 {
										p.bounds = append(p.bounds, math.Float64frombits(binary.LittleEndian.Uint64(q[i:])))
									}
								case 8:
									exs = append(exs, q)
								case 10:
									flags = x
								case 11, 12:
									L.MinMaxPresent++
								}
							case "exponential_histogram":
								switch n6 {
								case 1:
									k, v := kv(q)
									at[k] = v
								case 2:
									sns = x
								case 3:
									tns = x
								case 4:
									p.count = x
								case 5:
									L.HistogramSumPresent++
								case 6:
									p.scale = int(zig(x))
								case 7:
									p.zero = x
								case 8:
									posBuckets = q
								case 9:
									negBuckets = q
								case 11:
									exs = append(exs, q)
								case 10:
									flags = x
								case 12, 13:
									L.MinMaxPresent++
								case 14:
									if x != 0 || wt == 1 {
										L.ExpZeroThresholdNonZero++
									}
								}
							}
						})
						_ = isInt
						fields(posBuckets, func(n7, wt int, x uint64, q []byte) {
							if n7 == 1 {
								p.offset = int(zig(x))
							} else if n7 == 2 {
								if wt == 2 {
									for len(q) > 0 {
										v, n := binary.Uvarint(q)
										p.counts = append(p.counts, v)
										q = q[n:]
									}
								} else {
									p.counts = append(p.counts, x)
								}
							}
						})
						fields(negBuckets, func(n7, wt int, x uint64, q []byte) {
							if n7 == 2 {
								for len(q) > 0 {
									v, n := binary.Uvarint(q)
									p.neg += v
									q = q[n:]
								}
							}
						})
						if p.neg > 0 {
							L.ExpNegativeCounts++
						}
						mt.Points++
						L.Points++
						if flags != 0 {
							L.FlagsNonZero++
						}
						allNs = append(allNs, int64(tns))
						if tns%1e9 != 0 {
							L.WithSubSecondTime++
						}
						if kind != "gauge" {
							L.StartTimes++
							startNs = append(startNs, int64(sns))
							if sns == 0 {
								L.ZeroStart++
							}
							if sns%1e9 != 0 {
								L.StartTimesWithSubSecond++
							}
						}
						p.t, p.st = int64(tns)/div, int64(sns)/div
						skey := rkey + "\x01" + scopeName + "\x01" + attrKey(at) + "\x01" + name
						mt.series[skey] = struct{}{}
						if ls, ok := lastSec[skey]; ok && ls == p.t {
							L.SamePointSecondInSeries++
						}
						lastSec[skey] = p.t
						for _, e := range exs {
							var tid, sid []byte
							fa := 0
							var etime uint64
							fields(e, func(n8, _ int, x uint64, q []byte) {
								switch n8 {
								case 2:
									etime = x
								case 4:
									sid = q
								case 5:
									tid = q
								case 7:
									fa++
								}
							})
							mt.Exemplars++
							L.ExemplarTimes++
							L.ExemplarFilteredAttrs += fa
							if etime%1e9 != 0 {
								L.ExemplarTimesWithSubSecond++
							}
							p.ex = append(p.ex, [2]string{hex.EncodeToString(tid), hex.EncodeToString(sid)})
						}
						if want(name, p.t) {
							p.name, p.series = name, skey
							p.host = firstOf(at[P.HostKey], res[P.HostKey])
							p.model = firstOf(at[P.ModelKey], res[P.ModelKey])
							p.region = res["cloud.region"]
							p.bounds = append([]float64(nil), p.bounds...)
							pts = append(pts, p)
						}
					}
				}
			}
		})
	}
	if mode == "stats" {
		sort.Slice(allNs, func(i, j int) bool { return allNs[i] < allNs[j] })
		for i, v := range allNs {
			if i == 0 || v != allNs[i-1] {
				L.DistinctTimesNs++
			}
			if i == 0 || v/1e9 != allNs[i-1]/1e9 {
				L.DistinctTimesSeconds++
			}
		}
		sort.Slice(startNs, func(i, j int) bool { return startNs[i] < startNs[j] })
		for i, v := range startNs {
			if i == 0 || v != startNs[i-1] {
				L.DistinctStartNs++
			}
			if i == 0 || v/1e9 != startNs[i-1]/1e9 {
				L.DistinctStartSeconds++
			}
		}
		out := map[string]any{"loss": L}
		list := []map[string]any{}
		for k, m := range metas {
			list = append(list, map[string]any{"name": strings.Split(k, "|")[0], "kind": m.Kind, "unit": m.Unit, "temporality": m.Temporality,
				"monotonic": m.Monotonic, "points": m.Points, "series": len(m.series), "exemplars": m.Exemplars})
		}
		sort.Slice(list, func(i, j int) bool { return list[i]["name"].(string) < list[j]["name"].(string) })
		out["metrics"] = list
		b, _ := json.MarshalIndent(out, "", " ")
		fmt.Println(string(b))
		return
	}
	answers(P, metas, pts, os.Args[4])
}

func firstOf(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

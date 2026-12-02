// wirecount reads a file of framed OTLP requests written by tracegen (4-byte big-endian length, then
// one request) and counts what is in it by decoding the protobuf wire format with the standard library
// only. It is the ground truth the Cassandra baselines are checked against.
//
//	wirecount -logs FILE    JSON: records, records with a span id, distinct (span id, severity number)
//	                        pairs, distinct keys in all, records per severity number, and the largest
//	                        number of records sharing one key
//	wirecount -traces FILE  TSV on stdout, one line per trace in order of first appearance:
//	                        trace id (hex), span count, earliest span start (ns), latest span start (ns),
//	                        service.name of the resource, true if any span has error status, request models
package main

import (
	"bufio"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
)

// fields calls f for every field of the message b: field number, wire type, varint or fixed value, and
// the payload for length-delimited fields.
func fields(b []byte, f func(num, wt int, v uint64, p []byte)) error {
	for len(b) > 0 {
		k, n := binary.Uvarint(b)
		if n <= 0 {
			return errors.New("bad tag")
		}
		b = b[n:]
		num, wt := int(k>>3), int(k&7)
		switch wt {
		case 0:
			v, n := binary.Uvarint(b)
			if n <= 0 {
				return errors.New("bad varint")
			}
			b = b[n:]
			f(num, wt, v, nil)
		case 1:
			if len(b) < 8 {
				return errors.New("short fixed64")
			}
			f(num, wt, binary.LittleEndian.Uint64(b), nil)
			b = b[8:]
		case 5:
			if len(b) < 4 {
				return errors.New("short fixed32")
			}
			f(num, wt, uint64(binary.LittleEndian.Uint32(b)), nil)
			b = b[4:]
		case 2:
			l, n := binary.Uvarint(b)
			if n <= 0 || uint64(len(b)-n) < l {
				return errors.New("bad length")
			}
			f(num, wt, 0, b[n:n+int(l)])
			b = b[n+int(l):]
		default:
			return fmt.Errorf("wire type %d", wt)
		}
	}
	return nil
}

// walk visits the messages at path (field numbers from the request down) and calls leaf on the last one.
func walk(b []byte, path []int, leaf func([]byte) error) error {
	if len(path) == 0 {
		return leaf(b)
	}
	var err error
	e := fields(b, func(num, wt int, _ uint64, p []byte) {
		if err == nil && num == path[0] && wt == 2 {
			err = walk(p, path[1:], leaf)
		}
	})
	if e != nil {
		return e
	}
	return err
}

func frames(name string, each func([]byte) error) error {
	fh, err := os.Open(name)
	if err != nil {
		return err
	}
	defer fh.Close()
	r := bufio.NewReaderSize(fh, 1<<20)
	var hdr [4]byte
	for {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		buf := make([]byte, binary.BigEndian.Uint32(hdr[:]))
		if _, err := io.ReadFull(r, buf); err != nil {
			return err
		}
		if err := each(buf); err != nil {
			return err
		}
	}
}

func main() {
	logs := flag.String("logs", "", "file of framed ExportLogsServiceRequest")
	traces := flag.String("traces", "", "file of framed ExportTraceServiceRequest")
	flag.Parse()
	var err error
	switch {
	case *logs != "":
		err = countLogs(*logs)
	case *traces != "":
		err = countTraces(*traces)
	default:
		err = errors.New("usage: wirecount -logs FILE | -traces FILE")
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "wirecount:", err)
		os.Exit(1)
	}
}

func countLogs(name string) error {
	type key struct {
		span string
		sev  uint64
	}
	keys := map[key]int{}
	bySev := map[uint64]int{}
	spanSev := map[uint64]int{} // records with a span id, per severity
	var records, withSpan int
	// request -> resource_logs (1) -> scope_logs (2) -> log_records (2)
	err := frames(name, func(req []byte) error {
		return walk(req, []int{1, 2, 2}, func(rec []byte) error {
			var sev uint64
			var span []byte
			if err := fields(rec, func(num, wt int, v uint64, p []byte) {
				switch {
				case num == 2 && wt == 0:
					sev = v
				case num == 10 && wt == 2:
					span = p
				}
			}); err != nil {
				return err
			}
			records++
			bySev[sev]++
			k := key{sev: sev}
			if len(span) > 0 {
				withSpan++
				spanSev[sev]++
				k.span = hex.EncodeToString(span)
			}
			keys[k]++
			return nil
		})
	})
	if err != nil {
		return err
	}
	distinctWithSpan, noSpanKeys, maxShare := 0, 0, 0
	for k, n := range keys {
		if k.span == "" {
			noSpanKeys++
		} else {
			distinctWithSpan++
		}
		maxShare = max(maxShare, n)
	}
	sevs := map[string]int{}
	var nosp []string
	for s, n := range bySev {
		sevs[fmt.Sprint(s)] = n
		if n > spanSev[s] {
			nosp = append(nosp, fmt.Sprint(s))
		}
	}
	sort.Strings(nosp)
	out := map[string]any{
		"records": records, "with_span_id": withSpan, "without_span_id": records - withSpan,
		"distinct_span_id_severity_pairs":       distinctWithSpan,
		"severities_of_records_without_span_id": nosp, "distinct_keys_without_span_id": noSpanKeys,
		"distinct_primary_keys": len(keys), "records_per_severity_number": sevs,
		"largest_number_of_records_sharing_one_key": maxShare,
	}
	return json.NewEncoder(os.Stdout).Encode(out)
}

// kv reads a KeyValue message: key and string value (empty for other value types).
func kv(b []byte) (key, val string) {
	_ = fields(b, func(num, wt int, _ uint64, p []byte) {
		switch {
		case num == 1 && wt == 2:
			key = string(p)
		case num == 2 && wt == 2:
			_ = fields(p, func(n2, w2 int, _ uint64, q []byte) {
				if n2 == 1 && w2 == 2 {
					val = string(q)
				}
			})
		}
	})
	return
}

func countTraces(name string) error {
	type tr struct {
		n          int
		start, end uint64
		service    string
		err        bool
		models     map[string]bool
	}
	m := map[string]*tr{}
	var order []string
	// request -> resource_spans (1) -> { resource (1) -> attributes (1); scope_spans (2) -> spans (2) }
	err := frames(name, func(req []byte) error {
		return walk(req, []int{1}, func(rs []byte) error {
			service := ""
			_ = walk(rs, []int{1, 1}, func(a []byte) error {
				if k, v := kv(a); k == "service.name" {
					service = v
				}
				return nil
			})
			return walk(rs, []int{2, 2}, func(sp []byte) error {
				var id []byte
				var start uint64
				isErr := false
				model := ""
				if err := fields(sp, func(num, wt int, v uint64, p []byte) {
					switch {
					case num == 1 && wt == 2:
						id = p
					case num == 7 && wt == 1:
						start = v
					case num == 9 && wt == 2:
						if k, val := kv(p); k == "gen_ai.request.model" {
							model = val
						}
					case num == 15 && wt == 2:
						_ = fields(p, func(n2, w2 int, c uint64, _ []byte) {
							if n2 == 3 && w2 == 0 && c == 2 {
								isErr = true
							}
						})
					}
				}); err != nil {
					return err
				}
				h := hex.EncodeToString(id)
				t := m[h]
				if t == nil {
					t = &tr{start: start, service: service, models: map[string]bool{}}
					m[h] = t
					order = append(order, h)
				}
				t.n++
				t.start = min(t.start, start)
				t.end = max(t.end, start)
				t.err = t.err || isErr
				if model != "" {
					t.models[model] = true
				}
				return nil
			})
		})
	})
	if err != nil {
		return err
	}
	w := bufio.NewWriter(os.Stdout)
	defer w.Flush()
	for _, h := range order {
		t := m[h]
		var ms []string
		for k := range t.models {
			ms = append(ms, k)
		}
		sort.Strings(ms)
		fmt.Fprintf(w, "%s\t%d\t%d\t%d\t%s\t%t\t%s\n", h, t.n, t.start, t.end, t.service, t.err, strings.Join(ms, ","))
	}
	return nil
}

// compare has three modes.
//
// With --a and --b it reads the spans, logs and metrics of two servers through
// their SQL port and checks that the same data reads back equal. See
// scripts/README.md (compare-doors.sh) for the definition of equal.
//
// With --graph-api and --truth it reads /api/v1/graph and /api/v1/entities of
// one server and checks them against the truth file of the load generator's
// topology profile (graph.go; scripts/graph-check.sh).
//
// With --profiles-api, --sql and --truth it checks the profile routes and the
// SQL table of one server against the truth file of the load generator's
// profiles mode (profiles.go; scripts/profiles-check.sh).
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

// The normalisations. Each is applied only while it is not switched off with
// --off, and counts what it changed on each side.
const (
	nNullEmpty     = "null-empty"           // a NULL text or JSON column equals ""
	nEmptyResScope = "empty-resource-scope" // an empty resource or scope equals {} and NULL
	nAttrMaps      = "attr-maps"            // objects compared as multisets of key and value, order ignored
	nSortedLists   = "sorted-lists"         // events, links and exemplars compared as sorted lists
	nDropEmptyA    = "drop-empty-attrs-a"   // side A: attributes with an empty key or an unset value are removed
	nDropMetadataA = "drop-metadata-a"      // side A: metric metadata is removed
	nNaN           = "nan-equal"            // NaN equals NaN
	nDupKeys       = "dup-keys"             // info only: objects that repeat a key
	lZeroStat      = "zero-stat-loss"       // upstream loss: sum, min or max of 0 on A and absent on B
	lResourceMerge = "resource-merge-loss"  // upstream loss: an int or an unset value in resource or scope became a string on B
)

var allSteps = []string{nNullEmpty, nEmptyResScope, nAttrMaps, nSortedLists, nDropEmptyA, nDropMetadataA, nNaN, lZeroStat, lResourceMerge}

var (
	off    = map[string]bool{}
	counts = map[string]*[2]int{}
)

func on(step string) bool { return !off[step] }

func hit(step string, side int) {
	if counts[step] == nil {
		counts[step] = &[2]int{}
	}
	counts[step][side]++
}

// curTable is the table being read; hitNull counts a NULL turned into an empty
// string, in total and for its column.
var curTable string

func hitNull(col string, side int) {
	hit(nNullEmpty, side)
	hit(nNullEmpty+" "+curTable+"."+col, side)
}

// Columns that are derived twins or arrival bookkeeping, not data.
var skip = map[string]bool{"start_time": true, "end_time": true, "time": true, "observed_time": true, "arrival": true, "seq": true}

const textOID = 25

type row struct {
	key  string
	cols map[string]string
}

type table struct {
	cols []string
	rows []row
}

const capLen = 2048

// short keeps a value whole when it is small, and otherwise its start with
// its length and hash, so that two values compare equal exactly when their
// short forms do, at a small cost in memory.
func short(s string) string {
	if len(s) <= capLen {
		return s
	}
	h := sha256.Sum256([]byte(s))
	return s[:capLen-100] + "...[" + strconv.Itoa(len(s)) + " bytes sha256 " + hex.EncodeToString(h[:8]) + "]"
}

// ---- JSON values ----

type pair struct {
	k string
	v any
}
type object []pair

func parse(s string) (any, error) {
	d := json.NewDecoder(strings.NewReader(s))
	d.UseNumber()
	return value(d)
}

func value(d *json.Decoder) (any, error) {
	t, err := d.Token()
	if err != nil {
		return nil, err
	}
	if x, ok := t.(json.Delim); ok {
		if x == '{' {
			o := object{}
			for d.More() {
				k, err := d.Token()
				if err != nil {
					return nil, err
				}
				v, err := value(d)
				if err != nil {
					return nil, err
				}
				o = append(o, pair{k.(string), v})
			}
			_, err := d.Token()
			return o, err
		}
		a := []any{}
		for d.More() {
			v, err := value(d)
			if err != nil {
				return nil, err
			}
			a = append(a, v)
		}
		_, err := d.Token()
		return a, err
	}
	return t, nil
}

func quote(s string) string { b, _ := json.Marshal(s); return string(b) }

// The levels of an object in canon: an attribute list (what an encoder may
// drop empty keys and unset values from), a record of events, links or
// exemplars (whose "attributes" member is an attribute list) and a value nested
// in an attribute or a body (kept whole by every encoder).
const (
	lvlAttrs = iota
	lvlRecord
	lvlValue
)

// canon writes v in canonical form. asStr writes integer numbers as strings
// and unset values as empty strings (used for the loose key and the
// resource-merge check).
func canon(v any, side int, asStr bool, lvl int) string {
	switch x := v.(type) {
	case nil:
		if asStr {
			return `""`
		}
		return "null"
	case string:
		return quote(x)
	case bool:
		return strconv.FormatBool(x)
	case json.Number:
		if asStr && !strings.ContainsAny(string(x), ".eE") {
			return quote(string(x))
		}
		return string(x)
	case []any:
		parts := make([]string, len(x))
		for i, e := range x {
			parts[i] = canon(e, side, asStr, lvlValue)
		}
		return "[" + strings.Join(parts, ",") + "]"
	case object:
		var ps []pair
		for _, p := range x {
			if lvl == lvlAttrs && side == 0 && on(nDropEmptyA) && (p.k == "" || (p.v == nil && !asStr)) {
				hit(nDropEmptyA, side)
				continue
			}
			ps = append(ps, p)
		}
		parts := make([]string, len(ps))
		seen := map[string]bool{}
		dup := false
		for i, p := range ps {
			child := lvlValue
			if lvl == lvlRecord && p.k == "attributes" {
				child = lvlAttrs
			}
			parts[i] = quote(p.k) + ":" + canon(p.v, side, asStr, child)
			dup = dup || seen[p.k]
			seen[p.k] = true
		}
		if dup && !asStr {
			hit(nDupKeys, side)
		}
		if on(nAttrMaps) {
			// a repeated key stays: the entries are compared as a multiset
			if !sort.StringsAreSorted(parts) {
				hit(nAttrMaps, side)
			}
			sort.Strings(parts)
		}
		return "{" + strings.Join(parts, ",") + "}"
	}
	return fmt.Sprint(v)
}

// canonList is canon for a column that holds a list of events, links or
// exemplars: sorted as a whole when the step is on.
func canonList(v any, side int) string {
	a, ok := v.([]any)
	if !ok || !on(nSortedLists) {
		return canon(v, side, false, lvlValue)
	}
	parts := make([]string, len(a))
	for i, e := range a {
		parts[i] = canon(e, side, false, lvlRecord)
	}
	if !sort.StringsAreSorted(parts) {
		hit(nSortedLists, side)
		sort.Strings(parts)
	}
	return "[" + strings.Join(parts, ",") + "]"
}

var jsonCols = map[string]bool{"attrs": true, "resource": true, "scope": true, "metadata": true, "events": true, "links": true, "exemplars": true, "body": true}

// jsonCol returns the canonical text of a JSON column, and for resource and
// scope also the loose form that writes integers as strings and unset values as empty strings.
func jsonCol(name string, v any, side int) (string, string) {
	s, _ := v.(string)
	rs := name == "resource" || name == "scope"
	if name == "metadata" && side == 0 && on(nDropMetadataA) {
		if s != "" && s != "{}" {
			hit(nDropMetadataA, side)
		}
		return "", ""
	}
	if v == nil || s == "" {
		if rs && on(nEmptyResScope) {
			hit(nEmptyResScope, side)
			return "{}", "{}"
		}
		if on(nNullEmpty) {
			if v == nil {
				hitNull(name, side)
			}
			return "", ""
		}
		if v == nil {
			return "NULL", "NULL"
		}
		return "", ""
	}
	t, err := parse(s)
	if err != nil {
		return "unparsable:" + s, "unparsable:" + s
	}
	if o, ok := t.(object); ok && len(o) == 0 && rs && on(nEmptyResScope) {
		return "{}", "{}"
	}
	if name == "events" || name == "links" || name == "exemplars" {
		return canonList(t, side), ""
	}
	lvl := lvlAttrs
	if name == "body" {
		lvl = lvlValue
	}
	return canon(t, side, false, lvl), canon(t, side, true, lvl)
}

func fmtVal(v any, side int) string {
	switch x := v.(type) {
	case float64:
		if math.IsNaN(x) {
			hit(nNaN, side)
			if on(nNaN) {
				return "NaN"
			}
			return "NaN@" + string("AB"[side])
		}
		return strconv.FormatFloat(x, 'g', -1, 64)
	case []any:
		p := make([]string, len(x))
		for i, e := range x {
			p[i] = fmtVal(e, side)
		}
		return "{" + strings.Join(p, ",") + "}"
	}
	return fmt.Sprint(v)
}

// ---- reading ----

func read(ctx context.Context, addr, name string, side int) (*table, error) {
	cfg, err := pgx.ParseConfig("postgres://any@" + addr + "/nwdb?sslmode=disable&connect_timeout=10")
	if err != nil {
		return nil, err
	}
	cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer conn.Close(ctx)
	curTable = name
	rs, err := conn.Query(ctx, "select * from "+name)
	if err != nil {
		return nil, err
	}
	defer rs.Close()
	t := &table{}
	fds := rs.FieldDescriptions()
	var idx []int
	for i, f := range fds {
		if !skip[f.Name] {
			t.cols = append(t.cols, f.Name)
			idx = append(idx, i)
		}
	}
	for rs.Next() {
		vals, err := rs.Values()
		if err != nil {
			return nil, err
		}
		r := row{cols: map[string]string{}}
		for j, i := range idx {
			n, v := t.cols[j], vals[i]
			switch {
			case jsonCols[n]:
				strict, loose := jsonCol(n, v, side)
				r.cols[n] = short(strict)
				if n == "resource" || n == "scope" {
					r.cols[n+"~"] = short(loose)
				}
			case v == nil:
				if fds[i].DataTypeOID == textOID && on(nNullEmpty) {
					hitNull(n, side)
					r.cols[n] = ""
				} else {
					r.cols[n] = "NULL"
				}
			default:
				r.cols[n] = short(fmtVal(v, side))
			}
		}
		t.rows = append(t.rows, r)
	}
	return t, rs.Err()
}

// ---- comparing ----

var maxDiff = 20

// the columns that make a series: its description, not its stored id
var identityCols = []string{"name", "unit", "kind", "temporality", "monotonic", "resource~", "scope~", "scope_name", "scope_version", "resource_schema_url", "scope_schema_url", "attrs"}

func identity(r row) string {
	p := make([]string, len(identityCols))
	for i, c := range identityCols {
		p[i] = r.cols[c]
	}
	return strings.Join(p, "\x1f")
}

func eq(a, b row, cols []string, losses map[string]int) []string {
	var diffs []string
	for _, c := range cols {
		av, bv := a.cols[c], b.cols[c]
		if av == bv {
			continue
		}
		if on(lZeroStat) && (c == "sum" || c == "min" || c == "max") && av == "0" && bv == "NULL" {
			losses[lZeroStat]++
			continue
		}
		if on(lResourceMerge) && (c == "resource" || c == "scope") && a.cols[c+"~"] == bv {
			losses[lResourceMerge]++
			continue
		}
		diffs = append(diffs, c)
	}
	return diffs
}

// cut returns at most n bytes of s.
func cut(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

// show prints the non-empty columns of a row, each cut short.
func show(r row) string {
	var names []string
	for c, v := range r.cols {
		if !strings.HasSuffix(c, "~") && v != "" && v != "NULL" {
			names = append(names, c)
		}
	}
	sort.Strings(names)
	p := make([]string, len(names))
	for i, c := range names {
		p[i] = c + "=" + cut(r.cols[c], 70)
	}
	return strings.Join(p, " ")
}

// around shows both values from just before the first byte where they differ.
func around(a, b string) (string, string) {
	p := 0
	for p < len(a) && p < len(b) && a[p] == b[p] {
		p++
	}
	from := max(0, p-40)
	return cut(a[min(from, len(a)):], 120), cut(b[min(from, len(b)):], 120)
}

// compareRows matches rows by key and reports what is left. It returns the
// number of failures.
func compareRows(name string, ra, rb []row, cols []string, display func(row) string) int {
	type g struct{ a, b []row }
	groups := map[string]*g{}
	var order []string
	add := func(rs []row, side int) {
		for _, r := range rs {
			x := groups[r.key]
			if x == nil {
				x = &g{}
				groups[r.key] = x
				order = append(order, r.key)
			}
			if side == 0 {
				x.a = append(x.a, r)
			} else {
				x.b = append(x.b, r)
			}
		}
	}
	add(ra, 0)
	add(rb, 1)
	sort.Strings(order)
	losses := map[string]int{}
	fails, shown, lossRows := 0, 0, 0
	var left struct{ a, b []row }
	report := func(format string, args ...any) {
		fails++
		if shown < maxDiff {
			shown++
			fmt.Printf(format, args...)
		}
	}
	// pairUp pairs rows of the two sides by the fewest differing columns and
	// reports each pair, so that a row that differs shows how; it stops when
	// the pairs to try exceed limit, and returns the rows not paired.
	pairUp := func(as, bs []row, limit int) ([]row, []row) {
		for len(as) > 0 && len(bs) > 0 && len(as)*len(bs) <= limit {
			bi, bj, best := 0, 0, len(cols)+1
			for i := range as {
				for j := range bs {
					if n := len(eq(as[i], bs[j], cols, map[string]int{})); n < best {
						bi, bj, best = i, j, n
					}
				}
			}
			l := map[string]int{}
			d := eq(as[bi], bs[bj], cols, l)
			if len(d) == 0 {
				// the pair differs only by upstream loss (the rows had different keys)
				lossRows++
				for k, n := range l {
					losses[k] += n
				}
				as = append(as[:bi], as[bi+1:]...)
				bs = append(bs[:bj], bs[bj+1:]...)
				continue
			}
			var sb strings.Builder
			for _, c := range d {
				av, bv := around(as[bi].cols[c], bs[bj].cols[c])
				fmt.Fprintf(&sb, "    %s (from the first difference)\n      A: %s\n      B: %s\n", c, av, bv)
			}
			report("  %s DIFFERS %s\n%s", name, display(as[bi]), sb.String())
			as = append(as[:bi], as[bi+1:]...)
			bs = append(bs[:bj], bs[bj+1:]...)
		}
		return as, bs
	}
	for _, k := range order {
		x := groups[k]
		// pairs without any difference first, then pairs that differ only by upstream loss
		for pass := 0; pass < 2; pass++ {
			for i := 0; i < len(x.a); i++ {
				for j := 0; j < len(x.b); j++ {
					l := map[string]int{}
					if d := eq(x.a[i], x.b[j], cols, l); len(d) == 0 && (len(l) == 0) == (pass == 0) {
						if pass == 1 {
							lossRows++
							for s, n := range l {
								losses[s] += n
							}
						}
						x.a = append(x.a[:i], x.a[i+1:]...)
						x.b = append(x.b[:j], x.b[j+1:]...)
						i--
						break
					}
				}
			}
		}
		x.a, x.b = pairUp(x.a, x.b, 1<<30)
		left.a = append(left.a, x.a...)
		left.b = append(left.b, x.b...)
	}
	left.a, left.b = pairUp(left.a, left.b, 10000)
	for _, r := range left.a {
		report("  %s ONLY IN A: %s\n", name, display(r))
	}
	for _, r := range left.b {
		report("  %s ONLY IN B: %s\n", name, display(r))
	}
	if fails > shown {
		fmt.Printf("  %s: ... %d more differing rows not shown\n", name, fails-shown)
	}
	fmt.Printf("%s: %d differing rows; upstream loss: %d rows (%s %d, %s %d)\n", name, fails, lossRows, lZeroStat, losses[lZeroStat], lResourceMerge, losses[lResourceMerge])
	return fails
}

func keyed(t *table, f func(row) string) []row {
	for i := range t.rows {
		t.rows[i].key = f(t.rows[i])
	}
	return t.rows
}

// dataCols are the columns compared: not the loose forms, not the ids named.
func dataCols(t *table, drop ...string) []string {
	var o []string
	for _, c := range t.cols {
		keep := true
		for _, d := range drop {
			keep = keep && c != d
		}
		if keep {
			o = append(o, c)
		}
	}
	return o
}

func main() {
	a := flag.String("a", "", "SQL address of server A, host:port")
	b := flag.String("b", "", "SQL address of server B, host:port")
	offFlag := flag.String("off", "", "comma separated normalisations to switch off: "+strings.Join(allSteps, ","))
	flag.IntVar(&maxDiff, "max-diff", 20, "differing rows shown per table")
	doorB := flag.String("door-b", "otelarrow", "how B was fed: otlp or otelarrow; for otlp nothing is lost upstream, so the upstream-loss steps are off")
	graphAPI := flag.String("graph-api", "", "graph mode: HTTP address of one server, host:port; needs --truth")
	truthFile := flag.String("truth", "", "graph and profiles mode: the truth file of the load generator")
	profilesAPI := flag.String("profiles-api", "", "profiles mode: HTTP address of one server, host:port; needs --sql and --truth")
	sqlAddr := flag.String("sql", "", "profiles mode: SQL address of the same server, host:port")
	graphFrom := flag.Int64("from", 0, "graph mode: start of the range, Unix nanoseconds (default: one second before the first span of the truth)")
	graphTo := flag.Int64("to", 0, "graph mode: end of the range, Unix nanoseconds (default: one second after the last span end of the truth)")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: compare --a HOST:PORT --b HOST:PORT [--off STEPS] [--door-b otlp|otelarrow] [--max-diff N]")
		fmt.Fprintln(os.Stderr, "       compare --graph-api HOST:PORT --truth FILE [--from NS] [--to NS]")
		fmt.Fprintln(os.Stderr, "       compare --profiles-api HOST:PORT --sql HOST:PORT --truth FILE")
		flag.PrintDefaults()
	}
	flag.Parse()
	if *profilesAPI != "" {
		if *truthFile == "" || *sqlAddr == "" {
			flag.Usage()
			os.Exit(2)
		}
		os.Exit(profilesMain(*profilesAPI, *sqlAddr, *truthFile))
	}
	if *graphAPI != "" {
		if *truthFile == "" {
			flag.Usage()
			os.Exit(2)
		}
		os.Exit(graphMain(*graphAPI, *truthFile, *graphFrom, *graphTo))
	}
	if *a == "" || *b == "" {
		flag.Usage()
		os.Exit(2)
	}
	if *doorB == "otlp" {
		for _, s := range []string{nDropEmptyA, nDropMetadataA, lZeroStat, lResourceMerge} {
			off[s] = true
		}
	}
	for _, s := range strings.Split(*offFlag, ",") {
		if s != "" {
			off[s] = true
		}
	}
	ctx := context.Background()
	rd := func(name string) (*table, *table) {
		ta, err := read(ctx, *a, name, 0)
		if err == nil {
			var tb *table
			if tb, err = read(ctx, *b, name, 1); err == nil {
				return ta, tb
			}
		}
		fmt.Fprintln(os.Stderr, "read", name+":", err)
		os.Exit(2)
		return nil, nil
	}

	sa, sb := rd("spans")
	logsA, logsB := rd("logs")
	serA, serB := rd("metric_series")
	ptA, ptB := rd("metric_points")
	fmt.Println("table                  A          B")
	for _, c := range []struct {
		n    string
		a, b *table
	}{{"spans", sa, sb}, {"logs", logsA, logsB}, {"metric_series", serA, serB}, {"metric_points", ptA, ptB}} {
		fmt.Printf("%-16s %9d  %9d\n", c.n, len(c.a.rows), len(c.b.rows))
	}
	fails := 0

	fmt.Println("== spans (matched by trace_id, span_id)")
	spanKey := func(r row) string { return r.cols["trace_id"] + "/" + r.cols["span_id"] }
	fails += compareRows("spans", keyed(sa, spanKey), keyed(sb, spanKey), dataCols(sa), func(r row) string { return "trace " + r.cols["trace_id"] + " span " + r.cols["span_id"] })

	fmt.Println("== logs (multiset of whole records)")
	logKey := func(r row) string {
		var names []string
		for c := range r.cols {
			if c != "resource" && c != "scope" && !strings.HasSuffix(c, "~") {
				names = append(names, c)
			}
		}
		sort.Strings(names)
		p := make([]string, len(names))
		for i, c := range names {
			p[i] = c + "=" + r.cols[c]
		}
		return strings.Join(p, "\x1f")
	}
	fails += compareRows("logs", keyed(logsA, logKey), keyed(logsB, logKey), dataCols(logsA), show)

	fmt.Println("== metric_series (matched by description)")
	idsA, idsB := map[string]string{}, map[string]string{}
	byIdentityA, byIdentityB := map[string]string{}, map[string]string{}
	for _, r := range serA.rows {
		idsA[r.cols["series_id"]] = identity(r)
		byIdentityA[identity(r)] = r.cols["series_id"]
	}
	for _, r := range serB.rows {
		idsB[r.cols["series_id"]] = identity(r)
		byIdentityB[identity(r)] = r.cols["series_id"]
	}
	idDiff := 0
	for k, id := range byIdentityA {
		if o, ok := byIdentityB[k]; ok && o != id {
			idDiff++
		}
	}
	fails += compareRows("metric_series", keyed(serA, identity), keyed(serB, identity), dataCols(serA, "series_id"), show)
	fmt.Printf("info (not a failure): series with an equal description and a different series_id: %d\n", idDiff)

	fmt.Println("== metric_points (matched by series description, time_ns)")
	ptKey := func(ids map[string]string) func(row) string {
		return func(r row) string { return ids[r.cols["series_id"]] + "\x1e" + r.cols["time_ns"] }
	}
	fails += compareRows("metric_points", keyed(ptA, ptKey(idsA)), keyed(ptB, ptKey(idsB)), dataCols(ptA, "series_id"),
		func(r row) string {
			return cut(strings.ReplaceAll(strings.ReplaceAll(r.key, "\x1f", " | "), "\x1e", " @ time_ns "), 400)
		})

	fmt.Println("== normalisations applied (rows or values changed on A, on B)")
	for _, s := range allSteps[:7] {
		c := counts[s]
		if c == nil {
			c = &[2]int{}
		}
		state := ""
		if off[s] {
			state = "  (switched off)"
		}
		fmt.Printf("  %-22s %9d %9d%s\n", s, c[0], c[1], state)
	}
	fmt.Println("== info (not a failure): objects with a repeated key, and NULLs per column (on A, on B)")
	var info []string
	for k := range counts {
		if k == nDupKeys || strings.HasPrefix(k, nNullEmpty+" ") {
			info = append(info, k)
		}
	}
	sort.Strings(info)
	for _, k := range info {
		fmt.Printf("  %-40s %9d %9d\n", k, counts[k][0], counts[k][1])
	}
	if fails > 0 {
		fmt.Printf("NOT EQUAL: %d differing rows in total\n", fails)
		os.Exit(1)
	}
	fmt.Println("EQUAL")
}

package main

import (
	"fmt"
	"sort"
)

// pair is one upstream rename: Old was renamed to New.
type pair struct{ Old, New string }

// excl is a rename the generator left out, with the reason.
type excl struct{ Old, New, Reason string }

// The reasons a rename can be left out, in the order the rules are applied.
const (
	reasonConditional = "conditional"
	reasonTemplate    = "template"
	reasonReused      = "reused"
	reasonSuperseded  = "superseded"
	reasonUnconfirmed = "unconfirmed"
	reasonConflict    = "conflict"
	reasonType        = "type"
	reasonUnit        = "unit"
	reasonInstrument  = "instrument"
	reasonOverride    = "override"
)

var allReasons = []string{reasonConditional, reasonTemplate, reasonReused, reasonSuperseded, reasonUnconfirmed, reasonConflict, reasonType, reasonUnit, reasonInstrument, reasonOverride}

// override is one line of the overrides file. Kind is '+' (add a rename), '-'
// (remove one), '>' (make a rename one-way) or '=' (make it two-way).
type override struct {
	Kind     byte
	Old, New string
	Reason   string
	Line     int
}

// cand is a rename found in the sources.
type cand struct {
	pair
	schemaVer  string // newest version of an unconditional schema listing, "" if none
	condSchema bool   // listed in a block with apply_to_metrics
	inReg      bool
}

// outcome is the result of the rules for one kind (attributes or metrics).
type outcome struct {
	accepted []pair
	excluded []excl
	implied  []pair // registry pairs that a longer schema chain already covers
	added    []override
	// oneWay holds the accepted pairs that are one-way, with why: "rule" for
	// a new name with two or more old names, "line" for a `>` line.
	oneWay map[pair]string
	// from where each accepted pair came: "schema", "registry", "both", "override"
	source map[pair]string
}

// input is everything the rules need for one kind.
type input struct {
	schema  []schemaPair
	reg     map[string]*regDef
	metrics bool
}

func versionLess(a, b string) bool {
	x, _ := parseVersion(a)
	y, _ := parseVersion(b)
	for i := range x {
		if x[i] != y[i] {
			return x[i] < y[i]
		}
	}
	return false
}

func parseVersion(v string) ([3]int, error) {
	var n [3]int
	if _, err := fmt.Sscanf(v, "%d.%d.%d", &n[0], &n[1], &n[2]); err != nil {
		return n, fmt.Errorf("unexpected schema version %q", v)
	}
	return n, nil
}

func sortExcl(e []excl) {
	sort.Slice(e, func(i, j int) bool {
		if e[i].Old != e[j].Old {
			return e[i].Old < e[j].Old
		}
		if e[i].New != e[j].New {
			return e[i].New < e[j].New
		}
		return e[i].Reason < e[j].Reason
	})
}

func sortPairs(p []pair) {
	sort.Slice(p, func(i, j int) bool {
		if p[i].Old != p[j].Old {
			return p[i].Old < p[j].Old
		}
		return p[i].New < p[j].New
	})
}

// decide applies the rules to the renames of one kind. Each rename that fails
// a rule is excluded with the first reason that applies:
//
//	conditional  the rename, or another one of the same old name, is in a
//	             schema block with apply_to_metrics
//	template     old or new is a template attribute
//	reused       the old name is live in the registry
//	superseded   a newer schema version renames the same old name again
//	unconfirmed  the registry deprecates the old name for another reason
//	             than a rename
//	conflict     the registry names a target that is not the schema's target
//	             and not a later name of it
//	type         (attributes) the registry gives a type for both names and
//	             the types differ
//	unit         (metrics) the units of old and new are not both known and equal
//	instrument   (metrics) the instruments are not both known and equal
//	override     removed by a `-` line
//
// A `+` line adds a rename after the rules; its old name must be in the
// registry. At the end every old name must have one target and there must be
// no cycle. Then each accepted pair is made one-way or two-way: one-way when
// its new name has two or more accepted old names, or when a `>` line says so;
// an `=` line makes such a pair two-way.
func decide(in input, ops []override) (outcome, error) {
	cands := map[pair]*cand{}
	get := func(p pair) *cand {
		c := cands[p]
		if c == nil {
			c = &cand{pair: p}
			cands[p] = c
		}
		return c
	}
	condOld := map[string]bool{}
	for _, s := range in.schema {
		if _, err := parseVersion(s.Ver); err != nil {
			return outcome{}, err
		}
		c := get(s.pair)
		if s.Cond {
			c.condSchema = true
			condOld[s.Old] = true
		} else if c.schemaVer == "" || versionLess(c.schemaVer, s.Ver) {
			c.schemaVer = s.Ver
		}
	}
	regTarget := map[string]string{}
	for name, d := range in.reg {
		if d.Dep != nil && d.Dep.Reason == "renamed" {
			get(pair{name, d.Dep.RenamedTo}).inReg = true
			regTarget[name] = d.Dep.RenamedTo
		}
	}

	var out outcome
	out.source = map[pair]string{}
	excluded := map[pair]string{}
	live := map[pair]*cand{}
	for p, c := range cands {
		live[p] = c
	}
	drop := func(p pair, reason string) {
		excluded[p] = reason
		delete(live, p)
	}
	sorted := func() []pair {
		ps := make([]pair, 0, len(live))
		for p := range live {
			ps = append(ps, p)
		}
		sortPairs(ps)
		return ps
	}
	def := func(n string) *regDef { return in.reg[n] }

	// rules 1 to 3
	for _, p := range sorted() {
		c := live[p]
		if c == nil {
			continue
		}
		switch {
		case c.condSchema || condOld[p.Old]:
			drop(p, reasonConditional)
		case (def(p.Old) != nil && def(p.Old).Template) || (def(p.New) != nil && def(p.New).Template):
			drop(p, reasonTemplate)
		case def(p.Old) != nil && def(p.Old).Live:
			drop(p, reasonReused)
		}
	}
	// rule 4: only the newest schema version of an old name stays, unless the
	// older target leads to the newer one through accepted pairs: then the
	// older pair stays (a chain) and the newer pair says nothing new.
	newest := map[string]string{}
	for _, c := range live {
		if c.schemaVer != "" && (newest[c.Old] == "" || versionLess(newest[c.Old], c.schemaVer)) {
			newest[c.Old] = c.schemaVer
		}
	}
	reaches := func(from, to string) bool { // is `to` reached from `from` by live pairs
		seen := map[string]bool{from: true}
		stack := []string{from}
		for len(stack) > 0 {
			cur := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			for p := range live {
				if p.Old != cur || seen[p.New] {
					continue
				}
				if p.New == to {
					return true
				}
				seen[p.New] = true
				stack = append(stack, p.New)
			}
		}
		return false
	}
	var older []pair
	for _, p := range sorted() {
		if c := live[p]; c != nil && c.schemaVer != "" && versionLess(c.schemaVer, newest[p.Old]) {
			older = append(older, p)
		}
	}
	var newer []pair
	for _, p := range sorted() {
		if c := live[p]; c != nil && c.schemaVer != "" && c.schemaVer == newest[p.Old] {
			newer = append(newer, p)
		}
	}
	for _, p := range older {
		chained := false
		for _, q := range newer {
			if q.Old == p.Old && reaches(p.New, q.New) {
				chained = true
			}
		}
		if !chained {
			drop(p, reasonSuperseded)
		}
	}
	var chainImplied []pair
	for _, q := range newer {
		for _, p := range older {
			if p.Old == q.Old && live[p] != nil && live[q] != nil && reaches(p.New, q.New) {
				out.implied = append(out.implied, q)
				chainImplied = append(chainImplied, q)
				delete(live, q)
			}
		}
	}
	// rule 5
	for _, p := range sorted() {
		if d := def(p.Old); d != nil && d.Dep != nil && d.Dep.Reason != "renamed" {
			drop(p, reasonUnconfirmed)
		}
	}
	// rule 6: the registry target must be the schema target or a later name of it
	later := func(from, to string) bool { // is `to` reached from `from` by live pairs
		seen := map[string]bool{from: true}
		stack := []string{from}
		for len(stack) > 0 {
			cur := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			for p := range live {
				if p.Old != cur || seen[p.New] {
					continue
				}
				if p.New == to {
					return true
				}
				seen[p.New] = true
				stack = append(stack, p.New)
			}
		}
		return false
	}
	// A drop can break the chain another check relied on, so repeat until stable.
	for changed := true; changed; {
		changed = false
		for _, p := range sorted() {
			c := live[p]
			if c == nil {
				continue
			}
			t, ok := regTarget[p.Old]
			if c.schemaVer == "" || !ok || t == p.New {
				continue
			}
			if later(p.New, t) {
				continue
			}
			changed = true
			drop(p, reasonConflict)
			if r := (pair{p.Old, t}); live[r] != nil {
				drop(r, reasonConflict)
			}
		}

	}
	// A registry rename that a longer schema chain already covers is implied.
	for _, p := range sorted() {
		c := live[p]
		if c == nil {
			continue
		}
		if c.schemaVer != "" || !c.inReg {
			continue
		}
		for q, qc := range live {
			if q.Old == p.Old && q != p && qc.schemaVer != "" && later(q.New, p.New) {
				out.implied = append(out.implied, p)
				delete(live, p)
				break
			}
		}
	}
	// rules 7 to 9: attribute types, metric units and instruments
	for _, p := range sorted() {
		o, n := def(p.Old), def(p.New)
		switch {
		case !in.metrics && o != nil && n != nil && o.Type != "" && n.Type != "" && o.Type != n.Type:
			drop(p, reasonType)
		case in.metrics && (o == nil || n == nil || !o.HasUnit || !n.HasUnit || o.Unit != n.Unit):
			drop(p, reasonUnit)
		case in.metrics && (o.Instrument == "" || o.Instrument != n.Instrument):
			drop(p, reasonInstrument)
		}
	}
	// `+` lines
	added := map[pair]bool{}
	for _, o := range ops {
		if o.Kind != '+' {
			continue
		}
		p := pair{o.Old, o.New}
		if def(o.Old) == nil {
			return outcome{}, fmt.Errorf("overrides line %d: %q is not in the registry", o.Line, o.Old)
		}
		if live[p] != nil || added[p] {
			return outcome{}, fmt.Errorf("overrides line %d: %q -> %q is already a rename", o.Line, o.Old, o.New)
		}
		if r, ok := excluded[p]; ok {
			if r != reasonUnconfirmed {
				return outcome{}, fmt.Errorf("overrides line %d: %q -> %q is left out for the reason %q, not unconfirmed", o.Line, o.Old, o.New, r)
			}
			delete(excluded, p)
		}
		added[p] = true
		live[p] = &cand{pair: p}
		out.added = append(out.added, o)
	}
	// rule 8
	for _, o := range ops {
		if o.Kind != '-' {
			continue
		}
		p := pair{o.Old, o.New}
		if live[p] == nil {
			return outcome{}, fmt.Errorf("overrides line %d: %q -> %q matches no accepted rename", o.Line, o.Old, o.New)
		}
		drop(p, reasonOverride)
	}

	for _, p := range sorted() {
		c := live[p]
		if c == nil {
			continue
		}
		switch {
		case added[p]:
			out.source[p] = "override"
		case c.schemaVer != "" && c.inReg:
			out.source[p] = "both"
		case c.schemaVer != "":
			out.source[p] = "schema"
		default:
			out.source[p] = "registry"
		}
		out.accepted = append(out.accepted, p)
	}
	for p, r := range excluded {
		out.excluded = append(out.excluded, excl{p.Old, p.New, r})
	}
	sortExcl(out.excluded)
	for _, q := range chainImplied {
		found := false
		for _, p := range out.accepted {
			found = found || p.Old == q.Old
		}
		if !found {
			return outcome{}, fmt.Errorf("%q -> %q was left out as implied by a chain, but the chain was dropped by a later rule", q.Old, q.New)
		}
	}
	if err := checkForest(out.accepted); err != nil {
		return outcome{}, err
	}
	// direction
	newCount := map[string]int{}
	for _, p := range out.accepted {
		newCount[p.New]++
	}
	out.oneWay = map[pair]string{}
	acceptedSet := map[pair]bool{}
	for _, p := range out.accepted {
		acceptedSet[p] = true
		if newCount[p.New] >= 2 {
			out.oneWay[p] = "rule"
		}
	}
	directed := map[pair]bool{}
	for _, o := range ops {
		p := pair{o.Old, o.New}
		switch o.Kind {
		case '>', '=':
			if directed[p] {
				return outcome{}, fmt.Errorf("overrides line %d: %q -> %q already has a > or = line", o.Line, o.Old, o.New)
			}
			directed[p] = true
			if !acceptedSet[p] {
				return outcome{}, fmt.Errorf("overrides line %d: %q -> %q is not an accepted rename", o.Line, o.Old, o.New)
			}
			_, one := out.oneWay[p]
			if (o.Kind == '>') == one {
				return outcome{}, fmt.Errorf("overrides line %d: %q -> %q is already %s", o.Line, o.Old, o.New, map[bool]string{true: "one-way", false: "two-way"}[one])
			}
			if o.Kind == '>' {
				out.oneWay[p] = "line"
			} else {
				delete(out.oneWay, p)
			}
		}
	}
	return out, nil
}

// checkForest fails when an old name has two targets or the renames go round
// in a circle.
func checkForest(pairs []pair) error {
	parent := map[string]string{}
	for _, p := range pairs {
		if p.Old == p.New {
			return fmt.Errorf("rename of %q to itself", p.Old)
		}
		if t, ok := parent[p.Old]; ok {
			return fmt.Errorf("%q has two targets: %q and %q", p.Old, t, p.New)
		}
		parent[p.Old] = p.New
	}
	for start := range parent {
		seen := map[string]bool{}
		for cur := start; ; {
			next, ok := parent[cur]
			if !ok {
				break
			}
			if seen[next] {
				return fmt.Errorf("the renames of %q go round in a circle", start)
			}
			seen[cur] = true
			cur = next
		}
	}
	return nil
}

// entry is one name of the table: the current name of its chain and the
// names that are the same as it.
type entry struct {
	Name    string
	Current string
	Names   []string // the name, its later names through two-way pairs (current-most first), then all its earlier names, nearest first
}

// forest turns accepted pairs into one entry per name, sorted by name. A
// name's later names are followed through two-way pairs only and stop at the
// first one-way pair; its earlier names are all names that lead to it through
// pairs of either kind. A name whose list is only itself and whose current
// name is itself is left out.
func forest(pairs []pair, oneWay map[pair]string) []entry {
	parent := map[string]string{}
	children := map[string][]string{}
	names := map[string]bool{}
	for _, p := range pairs {
		parent[p.Old] = p.New
		children[p.New] = append(children[p.New], p.Old)
		names[p.Old], names[p.New] = true, true
	}
	var out []entry
	for n := range names {
		current := n
		for {
			next, ok := parent[current]
			if !ok {
				break
			}
			current = next
		}
		var up []string // nearest first, through two-way pairs
		for cur := n; ; {
			next, ok := parent[cur]
			if !ok {
				break
			}
			if _, one := oneWay[pair{cur, next}]; one {
				break
			}
			up = append(up, next)
			cur = next
		}
		// earlier names, nearest first (by the number of renames between), ties in byte order
		var below []string
		for level := children[n]; len(level) > 0; {
			sort.Strings(level)
			below = append(below, level...)
			var next []string
			for _, x := range level {
				next = append(next, children[x]...)
			}
			level = next
		}
		list := []string{n}
		for i := len(up) - 1; i >= 0; i-- {
			list = append(list, up[i])
		}
		list = append(list, below...)
		if len(list) == 1 && current == n {
			continue
		}
		out = append(out, entry{n, current, list})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

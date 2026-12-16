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
	reasonUnit        = "unit"
	reasonOverride    = "override"
)

var allReasons = []string{reasonConditional, reasonTemplate, reasonReused, reasonSuperseded, reasonUnconfirmed, reasonConflict, reasonUnit, reasonOverride}

// override is one line of the overrides file.
type override struct {
	Add      bool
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
//	unit         (metrics) the units of old and new are not both known and equal
//	override     removed by a `-` line
//
// A `+` line adds a rename after the rules. At the end every old name must
// have one target and there must be no cycle.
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
	// rule 4: only the newest schema version of an old name stays
	newest := map[string]string{}
	for _, c := range live {
		if c.schemaVer != "" && (newest[c.Old] == "" || versionLess(newest[c.Old], c.schemaVer)) {
			newest[c.Old] = c.schemaVer
		}
	}
	for _, p := range sorted() {
		if c := live[p]; c != nil && c.schemaVer != "" && versionLess(c.schemaVer, newest[p.Old]) {
			drop(p, reasonSuperseded)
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
		seen := map[string]bool{}
		for cur := from; !seen[cur]; {
			seen[cur] = true
			next := ""
			for p := range live {
				if p.Old == cur && p.New != cur {
					if p.New == to {
						return true
					}
					next = p.New
				}
			}
			if next == "" {
				return false
			}
			cur = next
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
	// rule 7
	if in.metrics {
		for _, p := range sorted() {
			o, n := def(p.Old), def(p.New)
			if o == nil || n == nil || !o.HasUnit || !n.HasUnit || o.Unit != n.Unit {
				drop(p, reasonUnit)
			}
		}
	}
	// `+` lines
	added := map[pair]bool{}
	for _, o := range ops {
		if !o.Add {
			continue
		}
		p := pair{o.Old, o.New}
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
		if o.Add {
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
	if err := checkForest(out.accepted); err != nil {
		return outcome{}, err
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
	Names   []string // the name, its later names (current first), then its earlier names ascending
}

// forest turns accepted pairs into one entry per name, sorted by name.
func forest(pairs []pair) []entry {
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
		var up []string // nearest first
		for cur := n; ; {
			next, ok := parent[cur]
			if !ok {
				break
			}
			up = append(up, next)
			cur = next
		}
		cur := n
		if len(up) > 0 {
			cur = up[len(up)-1]
		}
		var below []string
		stack := append([]string(nil), children[n]...)
		for len(stack) > 0 {
			x := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			below = append(below, x)
			stack = append(stack, children[x]...)
		}
		sort.Strings(below)
		list := []string{n}
		for i := len(up) - 1; i >= 0; i-- {
			list = append(list, up[i])
		}
		out = append(out, entry{n, cur, append(list, below...)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

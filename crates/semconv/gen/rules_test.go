package main

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func p(o, n string) pair { return pair{o, n} }

func sp(o, n, ver string) schemaPair { return schemaPair{p(o, n), ver, "all", false} }

func cp(o, n string) schemaPair { return schemaPair{p(o, n), "1.0.0", "metrics", true} }

func renamed(to string) *regDef {
	return &regDef{Dep: &deprecation{Reason: "renamed", RenamedTo: to}}
}

func live() *regDef { return &regDef{Live: true} }

func decideOK(t *testing.T, in input, ops ...override) outcome {
	t.Helper()
	o, err := decide(in, ops)
	if err != nil {
		t.Fatal(err)
	}
	return o
}

func reasons(o outcome) map[pair]string {
	m := map[pair]string{}
	for _, e := range o.excluded {
		m[p(e.Old, e.New)] = e.Reason
	}
	return m
}

// A schema rename and the same rename in the registry are one accepted pair
// that both sources agree on.
func TestPairInBothSourcesIsAcceptedOnce(t *testing.T) {
	o := decideOK(t, input{[]schemaPair{sp("a", "b", "1.0.0")}, map[string]*regDef{"a": renamed("b"), "b": live()}, false})
	if !reflect.DeepEqual(o.accepted, []pair{p("a", "b")}) || o.source[p("a", "b")] != "both" {
		t.Fatalf("got %+v", o)
	}
}

// A chain a -> b -> c with x -> c: c has two old names, so b -> c and x -> c
// are one-way; a -> b stays two-way. The list of a runs up through two-way
// pairs and stops at the one-way pair; the list of c holds all earlier names;
// a name that only leads somewhere keeps an entry for its current name.
func TestForestFollowsTwoWayPairsUpAndListsAllEarlierNames(t *testing.T) {
	pairs := []pair{p("a", "b"), p("b", "c"), p("x", "c"), p("y", "z")}
	one := map[pair]string{p("b", "c"): "rule", p("x", "c"): "rule"}
	got := map[string]entry{}
	for _, e := range forest(pairs, one) {
		got[e.Name] = e
	}
	want := map[string]entry{
		"a": {"a", "c", []string{"a", "b"}},
		"b": {"b", "c", []string{"b", "a"}},
		"c": {"c", "c", []string{"c", "b", "x", "a"}},
		"x": {"x", "c", []string{"x"}},
		"y": {"y", "z", []string{"y", "z"}},
		"z": {"z", "z", []string{"z", "y"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v", got)
	}
}

// The earlier names of a name come nearest first (by the number of renames
// between), ties in byte order: here z -> y -> n, w -> n, a -> y.
func TestEarlierNamesComeNearestFirstTiesInByteOrder(t *testing.T) {
	pairs := []pair{p("z", "y"), p("y", "n"), p("w", "n"), p("a", "y"), p("zz", "z")}
	for _, e := range forest(pairs, nil) {
		if e.Name == "n" {
			want := []string{"n", "w", "y", "a", "z", "zz"}
			if !reflect.DeepEqual(e.Names, want) {
				t.Fatalf("got %v", e.Names)
			}
			return
		}
	}
	t.Fatal("no entry for n")
}

// A name in no pair has no entry.
func TestNameInNoPairHasNoEntry(t *testing.T) {
	if len(forest(nil, nil)) != 0 {
		t.Fatal("entries for no pairs")
	}
}

// A new name with two old names makes both pairs one-way; an `=` line makes one
// of them two-way, a `>` line makes any other pair one-way, and a line that
// changes nothing, or names a pair that is not accepted, is an error.
func TestDirectionRuleAndLines(t *testing.T) {
	in := input{[]schemaPair{sp("a", "n", "1.0.0"), sp("b", "n", "1.0.0"), sp("c", "d", "1.0.0")}, map[string]*regDef{}, false}
	o := decideOK(t, in)
	if !reflect.DeepEqual(o.oneWay, map[pair]string{p("a", "n"): "rule", p("b", "n"): "rule"}) {
		t.Fatalf("got %v", o.oneWay)
	}
	o = decideOK(t, in, override{Kind: '=', Old: "a", New: "n", Line: 1}, override{Kind: '>', Old: "c", New: "d", Line: 2})
	if !reflect.DeepEqual(o.oneWay, map[pair]string{p("b", "n"): "rule", p("c", "d"): "line"}) {
		t.Fatalf("got %v", o.oneWay)
	}
	for _, bad := range []override{
		{Kind: '>', Old: "a", New: "n", Line: 3}, // already one-way
		{Kind: '=', Old: "c", New: "d", Line: 4}, // already two-way
		{Kind: '>', Old: "x", New: "y", Line: 5}, // not accepted
		{Kind: '=', Old: "x", New: "y", Line: 6},
	} {
		if _, err := decide(in, []override{bad}); err == nil {
			t.Errorf("line %d: no error", bad.Line)
		}
	}
}

// A pair in a block with apply_to_metrics is left out as conditional, and so is
// any other pair, from either source, whose old name is the old name of one.
func TestConditionalOldNameIsLeftOutEverywhere(t *testing.T) {
	o := decideOK(t, input{
		[]schemaPair{cp("state", "m.state"), sp("state", "x.state", "1.5.0")},
		map[string]*regDef{"state": renamed("db.state")}, false})
	r := reasons(o)
	if len(o.accepted) != 0 || r[p("state", "m.state")] != "conditional" || r[p("state", "x.state")] != "conditional" || r[p("state", "db.state")] != "conditional" {
		t.Fatalf("got %+v", o)
	}
}

// A rename to or from a template attribute is left out.
func TestTemplateAttributeIsLeftOut(t *testing.T) {
	o := decideOK(t, input{nil, map[string]*regDef{"a": renamed("t"), "t": {Live: true, Template: true}}, false})
	if reasons(o)[p("a", "t")] != "template" {
		t.Fatalf("got %+v", o)
	}
}

// An old name that is live in the registry has been reused: its rename is left
// out, while a live new name is fine.
func TestLiveOldNameIsReused(t *testing.T) {
	o := decideOK(t, input{[]schemaPair{sp("a", "b", "1.0.0"), sp("x", "y", "1.0.0")},
		map[string]*regDef{"a": live(), "y": live()}, false})
	if !reflect.DeepEqual(o.accepted, []pair{p("x", "y")}) || reasons(o)[p("a", "b")] != "reused" {
		t.Fatalf("got %+v", o)
	}
}

// When a name is renamed in several schema versions only the newest version's
// pair stays; the older one is superseded.
func TestNewestSchemaVersionSupersedesOlderOnes(t *testing.T) {
	o := decideOK(t, input{[]schemaPair{sp("a", "b", "1.9.0"), sp("a", "c", "1.31.0")}, map[string]*regDef{}, false})
	if !reflect.DeepEqual(o.accepted, []pair{p("a", "c")}) || reasons(o)[p("a", "b")] != "superseded" {
		t.Fatalf("got %+v", o)
	}
	// versions compare as numbers, not as text
	o = decideOK(t, input{[]schemaPair{sp("a", "b", "1.9.0"), sp("a", "c", "1.10.0")}, map[string]*regDef{}, false})
	if !reflect.DeepEqual(o.accepted, []pair{p("a", "c")}) {
		t.Fatalf("got %+v", o)
	}
}

// When upstream lists the oldest name of a chain again straight to the newest
// name (a -> b in one version, b -> c, then a -> c in a later one), the chain
// stays and a -> c is implied by it; the three names are a chain, not two old
// names of one new name, so no pair is one-way.
func TestOldestNameListedAgainToTheNewestIsImpliedByTheChain(t *testing.T) {
	o := decideOK(t, input{[]schemaPair{sp("a", "b", "1.0.0"), sp("b", "c", "2.0.0"), sp("a", "c", "3.0.0"), sp("b", "c", "3.0.0")}, map[string]*regDef{}, false})
	if !reflect.DeepEqual(o.accepted, []pair{p("a", "b"), p("b", "c")}) || !reflect.DeepEqual(o.implied, []pair{p("a", "c")}) {
		t.Fatalf("got %+v", o)
	}
	if len(o.oneWay) != 0 || len(o.excluded) != 0 {
		t.Fatalf("one-way %v, excluded %v", o.oneWay, o.excluded)
	}
}

// When the older target does not lead to the newer one, the older pair is
// superseded and the newer pair stays.
func TestOlderTargetThatDoesNotReachTheNewerOneIsSuperseded(t *testing.T) {
	o := decideOK(t, input{[]schemaPair{sp("a", "b", "1.0.0"), sp("a", "c", "3.0.0"), sp("b", "d", "3.0.0")}, map[string]*regDef{}, false})
	if !reflect.DeepEqual(o.accepted, []pair{p("a", "c"), p("b", "d")}) || reasons(o)[p("a", "b")] != "superseded" || len(o.implied) != 0 {
		t.Fatalf("got %+v", o)
	}
}

// A `>` and an `=` line for the same pair, or two `>` lines, are an error.
func TestTwoDirectionLinesForOnePairAreAnError(t *testing.T) {
	in := input{[]schemaPair{sp("a", "n", "1.0.0"), sp("b", "n", "1.0.0")}, map[string]*regDef{}, false}
	_, err := decide(in, []override{{Kind: '=', Old: "a", New: "n", Line: 1}, {Kind: '>', Old: "a", New: "n", Line: 2}})
	if err == nil || !strings.Contains(err.Error(), "line 2") {
		t.Fatalf("got %v", err)
	}
}

// An old name the registry deprecates for a reason other than renaming is
// dropped as unconfirmed; a `+` override can add it back, and that line must
// then not be a rename already.
func TestUnconfirmedIsDroppedAndAnOverrideAddsItBack(t *testing.T) {
	in := input{[]schemaPair{sp("a", "b", "1.0.0")}, map[string]*regDef{"a": {Dep: &deprecation{Reason: "uncategorized"}}}, false}
	o := decideOK(t, in)
	if len(o.accepted) != 0 || reasons(o)[p("a", "b")] != "unconfirmed" {
		t.Fatalf("got %+v", o)
	}
	o = decideOK(t, in, override{Kind: '+', Old: "a", New: "b", Line: 1})
	if !reflect.DeepEqual(o.accepted, []pair{p("a", "b")}) || len(o.excluded) != 0 || o.source[p("a", "b")] != "override" {
		t.Fatalf("got %+v", o)
	}
	if _, err := decide(in, []override{{Kind: '+', Old: "a", New: "b", Line: 1}, {Kind: '+', Old: "a", New: "b", Line: 2}}); err == nil {
		t.Fatal("a second addition of the same pair did not fail")
	}
}

// A `+` line can add a rename the sources do not have; one for a pair left out
// for another reason than unconfirmed is an error.
func TestOverrideAddsNewPairButNotOneLeftOutForAnotherReason(t *testing.T) {
	o := decideOK(t, input{nil, map[string]*regDef{"a": {Dep: &deprecation{Reason: "uncategorized"}}}, false}, override{Kind: '+', Old: "a", New: "b", Line: 1})
	if !reflect.DeepEqual(o.accepted, []pair{p("a", "b")}) {
		t.Fatalf("got %+v", o)
	}
	_, err := decide(input{[]schemaPair{sp("a", "b", "1.0.0")}, map[string]*regDef{"a": live()}, false},
		[]override{{Kind: '+', Old: "a", New: "b", Line: 5}})
	if err == nil || !strings.Contains(err.Error(), "line 5") {
		t.Fatalf("got %v", err)
	}
}

// The registry target must be the schema target or a later name of it. A
// registry target further down the chain is fine and the registry pair is
// implied; a different one drops both pairs as a conflict.
func TestRegistryTargetMustAgreeWithTheSchema(t *testing.T) {
	// a -> b -> c in the schema, the registry sends a straight to c
	o := decideOK(t, input{[]schemaPair{sp("a", "b", "1.0.0"), sp("b", "c", "1.0.0")},
		map[string]*regDef{"a": renamed("c"), "b": renamed("c")}, false})
	if !reflect.DeepEqual(o.accepted, []pair{p("a", "b"), p("b", "c")}) || !reflect.DeepEqual(o.implied, []pair{p("a", "c")}) {
		t.Fatalf("got %+v", o)
	}
	// the registry sends a somewhere else
	o = decideOK(t, input{[]schemaPair{sp("a", "b", "1.0.0")}, map[string]*regDef{"a": renamed("z")}, false})
	r := reasons(o)
	if len(o.accepted) != 0 || r[p("a", "b")] != "conflict" || r[p("a", "z")] != "conflict" {
		t.Fatalf("got %+v", o)
	}
}

// Metric renames need a unit for both names and the units must be equal.
func TestMetricRenameNeedsEqualKnownUnits(t *testing.T) {
	unit := func(u string) *regDef { return &regDef{Live: true, Unit: u, HasUnit: true, Instrument: "counter"} }
	in := input{[]schemaPair{sp("a", "b", "1.0.0"), sp("c", "d", "1.0.0"), sp("e", "f", "1.0.0")},
		map[string]*regDef{"a": unit("ms"), "b": unit("s"), "c": unit("s"), "d": unit("s"), "e": unit("s")}, true}
	in.reg["a"].Live, in.reg["c"].Live, in.reg["e"].Live = false, false, false
	in.reg["a"].Dep = &deprecation{Reason: "renamed", RenamedTo: "b"}
	in.reg["c"].Dep = &deprecation{Reason: "renamed", RenamedTo: "d"}
	in.reg["e"].Dep = &deprecation{Reason: "renamed", RenamedTo: "f"}
	o := decideOK(t, in)
	r := reasons(o)
	if !reflect.DeepEqual(o.accepted, []pair{p("c", "d")}) || r[p("a", "b")] != "unit" || r[p("e", "f")] != "unit" {
		t.Fatalf("got %+v", o)
	}
}

// A `-` line removes an accepted pair with the reason override; one that
// matches no accepted pair is an error.
func TestMinusOverrideRemovesAnAcceptedPairOrFails(t *testing.T) {
	in := input{[]schemaPair{sp("a", "b", "1.0.0")}, map[string]*regDef{}, false}
	o := decideOK(t, in, override{Kind: '-', Old: "a", New: "b", Line: 1})
	if len(o.accepted) != 0 || reasons(o)[p("a", "b")] != "override" {
		t.Fatalf("got %+v", o)
	}
	if _, err := decide(in, []override{{Kind: '-', Old: "x", New: "y", Line: 3}}); err == nil || !strings.Contains(err.Error(), "line 3") {
		t.Fatalf("got %v", err)
	}
}

// Two targets for one old name that survive all rules, and a circle, make the
// generator fail.
func TestTwoTargetsAndCirclesFail(t *testing.T) {
	if _, err := decide(input{[]schemaPair{sp("a", "b", "1.0.0"), sp("a", "c", "1.0.0")}, map[string]*regDef{}, false}, nil); err == nil {
		t.Fatal("two targets accepted")
	}
	if _, err := decide(input{[]schemaPair{sp("a", "b", "1.0.0"), sp("b", "a", "1.0.0")}, map[string]*regDef{}, false}, nil); err == nil {
		t.Fatal("a circle accepted")
	}
}

func writeTree(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, body := range files {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

const goodSchema = `file_format: 1.1.0
schema_url: https://example.invalid/schemas/1.2.0
versions:
  1.2.0:
    all:
      changes:
        - rename_attributes:
            attribute_map:
              a.old: a.new
    metrics:
      changes:
        - rename_attributes:
            apply_to_metrics: [m.one]
            attribute_map:
              state: m.state
        - rename_metrics:
            m.old: m.new
  1.1.0:
`

// A block with apply_to_metrics is read as conditional, the others as plain
// attribute and metric renames; an empty version is accepted.
func TestSchemaReadsPlainAndConditionalBlocks(t *testing.T) {
	dir := writeTree(t, map[string]string{"schemas/1.2.0": goodSchema})
	ps := newSources()
	if err := ps.readSchema(filepath.Join(dir, "schemas/1.2.0"), "1.2.0"); err != nil {
		t.Fatal(err)
	}
	if len(ps.schemaAttrs) != 2 || len(ps.schemaMetrics) != 1 {
		t.Fatalf("got %+v", ps)
	}
	for _, s := range ps.schemaAttrs {
		if s.Cond != (s.Old == "state") || s.Ver != "1.2.0" {
			t.Fatalf("got %+v", s)
		}
	}
}

// Anything the reader does not know fails: an unknown transformation, an
// unknown section, a missing file, a wrong format version.
func TestSchemaFailsOnUnknownInput(t *testing.T) {
	cases := map[string]string{
		"kind":    strings.Replace(goodSchema, "rename_attributes:\n            attribute_map:\n              a.old: a.new", "rename_events:\n            event_map:\n              a.old: a.new", 1),
		"section": strings.Replace(goodSchema, "    all:\n", "    logs:\n", 1),
		"format":  strings.Replace(goodSchema, "1.1.0\nschema_url", "1.0.0\nschema_url", 1),
		"url":     strings.Replace(goodSchema, "schemas/1.2.0", "schemas/1.3.0", 1),
	}
	for name, body := range cases {
		dir := writeTree(t, map[string]string{"s": body})
		if err := newSources().readSchema(filepath.Join(dir, "s"), "1.2.0"); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	if err := newSources().readSchema(filepath.Join(t.TempDir(), "missing"), "1.2.0"); err == nil {
		t.Error("missing file: no error")
	}
}

const goodRegistry = `groups:
  - id: registry.x
    type: attribute_group
    attributes:
      - id: x.live
      - id: x.old
        deprecated:
          reason: renamed
          renamed_to: x.live
      - id: x.template
        type: template[string]
      - id: x.enum
        type:
          members:
            - id: a
      - ref: x.live
  - id: metric.m.old
    type: metric
    metric_name: m.old
    unit: "ms"
    deprecated:
      reason: renamed
      renamed_to: m.live
  - id: metric.m.live
    type: metric
    metric_name: m.live
    unit: "s"
`

// The registry gives, per name, whether it is live or deprecated, its type
// word (template or not) and the unit of a metric.
func TestRegistryGivesLiveDeprecatedTemplateAndUnit(t *testing.T) {
	dir := writeTree(t, map[string]string{"model/x/x.yaml": goodRegistry})
	ps := newSources()
	if err := ps.readRegistry(dir); err != nil {
		t.Fatal(err)
	}
	a, m := ps.regAttrs, ps.regMetrics
	if !a["x.live"].Live || a["x.old"].Dep.RenamedTo != "x.live" || !a["x.template"].Template || a["x.enum"].Template || len(a) != 4 {
		t.Fatalf("attributes %+v", a)
	}
	if m["m.old"].Unit != "ms" || !m["m.live"].Live || m["m.live"].Unit != "s" {
		t.Fatalf("metrics %+v", m)
	}
}

// A deprecated field of an unknown shape fails: free text, an unknown key, an
// unknown reason, renamed without a target; so does a name defined both live
// and deprecated, and a missing model directory.
func TestRegistryFailsOnUnknownShape(t *testing.T) {
	for name, dep := range map[string]string{
		"text":   "deprecated: use y instead",
		"key":    "deprecated: {reason: obsoleted, since: 1}",
		"reason": "deprecated: {reason: dropped}",
		"target": "deprecated: {reason: renamed}",
	} {
		dir := writeTree(t, map[string]string{"model/a.yaml": "groups:\n  - id: g\n    type: attribute_group\n    attributes:\n      - id: x.a\n        " + dep + "\n"})
		if err := newSources().readRegistry(dir); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	both := "groups:\n  - id: g\n    type: attribute_group\n    attributes:\n      - id: x.a\n      - id: x.a\n        deprecated: {reason: obsoleted}\n"
	if err := newSources().readRegistry(writeTree(t, map[string]string{"model/a.yaml": both})); err == nil {
		t.Error("live and deprecated: no error")
	}
	if err := newSources().readRegistry(t.TempDir()); err == nil {
		t.Error("missing model directory: no error")
	}
}

// The overrides file needs a header, a reason on each line and a known sign;
// comments and blank lines are ignored.
func TestOverridesFileParsing(t *testing.T) {
	dir := writeTree(t, map[string]string{
		"ok.txt":     "# c\n\n[attributes]\n- a b  # why\n+ c d # because\n[metrics]\n- e f # r\n",
		"noreason":   "[attributes]\n- a b\n",
		"noheader":   "- a b # r\n",
		"badsign":    "[attributes]\n* a b # r\n",
		"badcolumns": "[attributes]\n- a # r\n",
	})
	a, m, err := readOverrides(filepath.Join(dir, "ok.txt"))
	if err != nil || len(a) != 2 || len(m) != 1 || a[1].Kind != '+' || a[0].Line != 4 {
		t.Fatalf("got %v %v %v", a, m, err)
	}
	for _, f := range []string{"noreason", "noheader", "badsign", "badcolumns", "missing"} {
		if _, _, err := readOverrides(filepath.Join(dir, f)); err == nil {
			t.Errorf("%s: no error", f)
		}
	}
}

// The same input gives the same bytes: the Rust file is rendered from sorted
// data only.
func TestRenderIsDeterministicAndSorted(t *testing.T) {
	o := outcome{accepted: []pair{p("z.old", "a.new"), p("b.old", "a.new")}}
	one := render("1.0.0", o, outcome{})
	if one != render("1.0.0", o, outcome{}) {
		t.Fatal("two renders differ")
	}
	if strings.Index(one, `("a.new"`) > strings.Index(one, `("b.old"`) || strings.Index(one, `("b.old"`) > strings.Index(one, `("z.old"`) {
		t.Fatal("table is not sorted by name")
	}
}

// The same input always gives the same outcome. Here b has two live renames
// during the conflict rule (a registry one to d and a schema one to e, with
// e -> g -> d); whether a -> b passes must not depend on map order.
func TestOutcomeDoesNotDependOnMapOrderWhenANameHasTwoLiveRenames(t *testing.T) {
	in := input{
		[]schemaPair{sp("a", "b", "1.0.0"), sp("b", "e", "1.0.0"), sp("e", "g", "1.0.0"), sp("g", "d", "1.0.0")},
		map[string]*regDef{"a": renamed("g"), "b": renamed("d"), "d": live()},
		false,
	}
	seen := map[string]int{}
	for i := 0; i < 300; i++ {
		o, err := decide(in, nil)
		key := ""
		if err != nil {
			key = "error: " + err.Error()
		} else {
			key = fmt.Sprintf("accepted %v excluded %v implied %v", o.accepted, o.excluded, o.implied)
		}
		seen[key]++
	}
	if len(seen) > 1 {
		t.Fatalf("one input, %d different outcomes: %v", len(seen), seen)
	}
}

// A misspelt key next to an attribute or a metric in the registry is an error,
// so a deprecated name cannot be read as live because of a typo.
func TestRegistryFailsOnAnUnknownKeyOfAnAttributeOrMetric(t *testing.T) {
	for name, body := range map[string]string{
		"attribute": "groups:\n  - id: g\n    type: attribute_group\n    attributes:\n      - id: x.old\n        type: string\n        deprecatd: {reason: renamed, renamed_to: x.new}\n",
		"metric":    "groups:\n  - id: metric.m\n    type: metric\n    metric_name: m\n    unitt: s\n",
	} {
		dir := writeTree(t, map[string]string{"model/x/r.yaml": body})
		if err := newSources().readRegistry(dir); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

// A metric rename whose instrument changed (an up-down counter that became a
// counter) is left out, as is one with an instrument that is not known.
func TestMetricRenameNeedsTheSameKnownInstrument(t *testing.T) {
	reg := func(old, new string) map[string]*regDef {
		return map[string]*regDef{
			"m.old": {Dep: &deprecation{Reason: "renamed", RenamedTo: "m.new"}, Unit: "1", HasUnit: true, Instrument: old},
			"m.new": {Live: true, Unit: "1", HasUnit: true, Instrument: new},
		}
	}
	in := func(r map[string]*regDef) input {
		return input{[]schemaPair{{p("m.old", "m.new"), "1.0.0", "metrics", false}}, r, true}
	}
	if o := decideOK(t, in(reg("updowncounter", "counter"))); len(o.accepted) != 0 || reasons(o)[p("m.old", "m.new")] != "instrument" {
		t.Fatalf("got %+v", o)
	}
	if o := decideOK(t, in(reg("", ""))); len(o.accepted) != 0 {
		t.Fatalf("an unknown instrument was accepted: %+v", o)
	}
	if o := decideOK(t, in(reg("counter", "counter"))); len(o.accepted) != 1 {
		t.Fatalf("got %+v", o)
	}
}

// Attribute renames whose registry types differ are left out; a type missing
// for the old name does not block; an enum is a type of its own.
func TestAttributeRenameWithDifferentRegistryTypesIsLeftOut(t *testing.T) {
	ren := func(typ string) *regDef {
		return &regDef{Dep: &deprecation{Reason: "renamed", RenamedTo: "n"}, Type: typ}
	}
	run := func(old, new string) outcome {
		return decideOK(t, input{[]schemaPair{sp("o", "n", "1.0.0")}, map[string]*regDef{"o": ren(old), "n": {Live: true, Type: new}}, false})
	}
	if o := run("string", "string[]"); len(o.accepted) != 0 || reasons(o)[p("o", "n")] != "type" {
		t.Fatalf("got %+v", o)
	}
	if o := run("string", "string"); len(o.accepted) != 1 {
		t.Fatalf("got %+v", o)
	}
	if o := run("", "int"); len(o.accepted) != 1 {
		t.Fatalf("a missing type blocked: %+v", o)
	}
	if o := run("enum", "string"); len(o.accepted) != 0 {
		t.Fatalf("got %+v", o)
	}
}

// A `+` line whose old name is in no registry file is an error: a typo cannot
// make a rename.
func TestPlusOverrideForANameNotInTheRegistryIsAnError(t *testing.T) {
	in := input{nil, map[string]*regDef{"a": {Dep: &deprecation{Reason: "uncategorized"}}}, false}
	if _, err := decide(in, []override{{Kind: '+', Old: "x.old", New: "x.new", Line: 1}}); err == nil {
		t.Fatal("no error")
	}
}

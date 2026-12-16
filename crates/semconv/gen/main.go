// Command semconvgen writes crates/semconv/src/table.rs from a checkout of the
// OpenTelemetry semantic conventions at a tag.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

func main() {
	src := flag.String("src", "", "checkout of the semantic conventions at the tag")
	version := flag.String("version", "", "tag without the leading v, e.g. 1.46.0")
	overridesPath := flag.String("overrides", "", "overrides file")
	out := flag.String("out", "", "Rust file to write")
	flag.Parse()
	if *src == "" || *version == "" || *overridesPath == "" || *out == "" {
		flag.Usage()
		os.Exit(2)
	}
	if err := run(*src, *version, *overridesPath, *out); err != nil {
		fmt.Fprintln(os.Stderr, "semconvgen:", err)
		os.Exit(1)
	}
}

func run(src, version, overridesPath, out string) error {
	ps := newSources()
	if err := ps.readSchema(filepath.Join(src, "schemas", version), version); err != nil {
		return err
	}
	if err := ps.readRegistry(src); err != nil {
		return err
	}
	attrOps, metricOps, err := readOverrides(overridesPath)
	if err != nil {
		return err
	}
	var rawCounts []string
	for k, v := range ps.read {
		rawCounts = append(rawCounts, fmt.Sprintf("  %-46s %4d", k, v))
	}
	sort.Strings(rawCounts)
	fmt.Println("pairs read:")
	fmt.Println(strings.Join(rawCounts, "\n"))

	attrs, err := decide(input{ps.schemaAttrs, ps.regAttrs, false}, attrOps)
	if err != nil {
		return fmt.Errorf("attributes: %w", err)
	}
	metrics, err := decide(input{ps.schemaMetrics, ps.regMetrics, true}, metricOps)
	if err != nil {
		return fmt.Errorf("metrics: %w", err)
	}
	fmt.Println()
	if os.Getenv("SEMCONV_LIST") != "" {
		listPairs(attrs)
		listPairs(metrics)
	}
	report("attributes", attrs, ps.schemaAttrs, ps.regAttrs)
	report("metrics", metrics, ps.schemaMetrics, ps.regMetrics)
	return os.WriteFile(out, []byte(render(version, attrs, metrics)), 0o644)
}

func report(kind string, o outcome, schema []schemaPair, reg map[string]*regDef) {
	fmt.Printf("%s: %d renames accepted, %d left out, %d names\n", kind, len(o.accepted), len(o.excluded), len(forest(o.accepted, o.oneWay)))
	bySrc := map[string]int{}
	for _, s := range o.source {
		bySrc[s]++
	}
	fmt.Printf("  accepted from: schema only %d, registry only %d, both %d, overrides %d\n", bySrc["schema"], bySrc["registry"], bySrc["both"], bySrc["override"])
	fmt.Printf("  registry renames implied by a longer schema chain: %d\n", len(o.implied))
	for _, p := range o.implied {
		fmt.Printf("    %s -> %s\n", p.Old, p.New)
	}
	rc := map[string]int{}
	for _, e := range o.excluded {
		rc[e.Reason]++
	}
	for _, r := range allReasons {
		fmt.Printf("  left out %-12s %3d\n", r, rc[r])
		if r == reasonConditional || r == reasonTemplate {
			continue
		}
		for _, e := range o.excluded {
			if e.Reason == r {
				note := ""
				if r == reasonUnconfirmed {
					if d := reg[e.Old]; d != nil && d.Dep != nil {
						note = fmt.Sprintf("  [%s] %s", d.Dep.Reason, oneLine(d.Dep.Note))
					}
				}
				fmt.Printf("    %s -> %s%s\n", e.Old, e.New, note)
			}
		}
	}
	var one []pair
	for p := range o.oneWay {
		one = append(one, p)
	}
	sortPairs(one)
	fmt.Printf("  one-way renames: %d of %d\n", len(one), len(o.accepted))
	for _, p := range one {
		fmt.Printf("    %s -> %s (%s)\n", p.Old, p.New, o.oneWay[p])
	}
	fmt.Printf("  added by overrides: %d\n", len(o.added))
	for _, a := range o.added {
		fmt.Printf("    %s -> %s  # %s\n", a.Old, a.New, a.Reason)
	}
	fmt.Printf("  schema renames whose old name is not in the registry:\n")
	seen := map[pair]bool{}
	status := map[pair]string{}
	for _, p := range o.accepted {
		status[p] = "accepted"
	}
	for _, e := range o.excluded {
		status[pair{e.Old, e.New}] = "left out: " + e.Reason
	}
	for _, s := range schema {
		if reg[s.Old] == nil && !seen[s.pair] {
			seen[s.pair] = true
			st := status[s.pair]
			if st == "" {
				st = "dropped as implied"
			}
			fmt.Printf("    %s -> %s (%s)\n", s.Old, s.New, st)
		}
	}
}

func oneLine(s string) string { return strings.Join(strings.Fields(s), " ") }

// render writes the Rust source. It is laid out by hand and marked
// rustfmt::skip, so the same input always gives the same bytes.
func render(version string, attrs, metrics outcome) string {
	var b strings.Builder
	fmt.Fprintf(&b, "// Generated from open-telemetry/semantic-conventions, tag v%s. Do not edit.\n", version)
	fmt.Fprintf(&b, "// Regenerate with scripts/gen-semconv.sh; it runs, in crates/semconv/gen:\n")
	fmt.Fprintf(&b, "//   go run . -src <checkout at the tag> -version %s -overrides ../overrides.txt -out ../src/table.rs\n", version)
	fmt.Fprintf(&b, "// Attributes: %d renames, %d names, %d renames left out.\n", len(attrs.accepted), len(forest(attrs.accepted, attrs.oneWay)), len(attrs.excluded))
	fmt.Fprintf(&b, "// Metrics: %d renames, %d names, %d renames left out.\n\n", len(metrics.accepted), len(forest(metrics.accepted, metrics.oneWay)), len(metrics.excluded))
	fmt.Fprintf(&b, "/// The upstream tag the tables were generated from.\npub const VERSION: &str = %q;\n\n", version)
	renderTable(&b, "ATTR", "attribute keys", "EXCLUDED_ATTRS", attrs)
	b.WriteString("\n")
	renderTable(&b, "METRIC", "metric names", "EXCLUDED_METRICS", metrics)
	return b.String()
}

func renderTable(b *strings.Builder, prefix, what, excludedName string, o outcome) {
	fmt.Fprintf(b, "/// The names of %s that are renames of each other, sorted by name: the name,\n", what)
	b.WriteString("/// its current name, and the names a lookup of it matches: the name itself, its later\n")
	b.WriteString("/// names reached through two-way renames (current-most first), then all its earlier names, nearest first, ties in byte order.\n")
	fmt.Fprintf(b, "#[rustfmt::skip]\npub(crate) static %s_TABLE: &[(&str, &str, &[&str])] = &[\n", prefix)
	for _, e := range forest(o.accepted, o.oneWay) {
		q := make([]string, len(e.Names))
		for i, n := range e.Names {
			q[i] = fmt.Sprintf("%q", n)
		}
		fmt.Fprintf(b, "    (%q, %q, &[%s]),\n", e.Name, e.Current, strings.Join(q, ", "))
	}
	b.WriteString("];\n\n")
	fmt.Fprintf(b, "/// Renames of %s that upstream made and the table leaves out: (old name, new name, reason).\n", what)
	b.WriteString("/// The reason is one of `conditional`, `template`, `reused`, `superseded`, `unconfirmed`,\n")
	b.WriteString("/// `conflict`, `type`, `unit`, `instrument` or `override`.\n")
	fmt.Fprintf(b, "#[rustfmt::skip]\npub const %s: &[(&str, &str, &str)] = &[\n", excludedName)
	for _, e := range o.excluded {
		fmt.Fprintf(b, "    (%q, %q, %q),\n", e.Old, e.New, e.Reason)
	}
	b.WriteString("];\n")
}

// listPairs prints every accepted pair (used with -list).
func listPairs(o outcome) {
	for _, p := range o.accepted {
		fmt.Printf("%s -> %s [%s] %s\n", p.Old, p.New, o.oneWay[p], o.source[p])
	}
}

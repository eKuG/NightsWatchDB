package main

import (
	"bytes"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"
)

// counts of pairs read, keyed by a label such as "schema attributes/all".
type counts map[string]int

// schemaPair is a rename of the schema file with the version and section it
// is listed under; Cond marks a block with apply_to_metrics.
type schemaPair struct {
	pair
	Ver, Section string
	Cond         bool
}

// regDef is what the registry says about one attribute or metric name.
type regDef struct {
	Live     bool
	Dep      *deprecation
	Template bool   // an attribute of a template[...] type
	Type     string // attributes: the type word, "enum" for an enum; "" if unknown
	Unit     string // metrics only
	HasUnit  bool
	// Instrument is the instrument of a metric ("" if not given).
	Instrument string
}

// sources is everything read from the checkouts.
type sources struct {
	schemaAttrs, schemaMetrics []schemaPair
	regAttrs, regMetrics       map[string]*regDef
	read                       counts
}

func newSources() *sources {
	return &sources{regAttrs: map[string]*regDef{}, regMetrics: map[string]*regDef{}, read: counts{}}
}

var nameRE = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)

func checkName(n string) error {
	if !nameRE.MatchString(n) {
		return fmt.Errorf("unexpected name %q", n)
	}
	return nil
}

// ---- schema file ----

type schemaFile struct {
	FileFormat string                  `yaml:"file_format"`
	SchemaURL  string                  `yaml:"schema_url"`
	Versions   map[string]*versionBody `yaml:"versions"`
}

type versionBody struct {
	All       *section `yaml:"all"`
	Spans     *section `yaml:"spans"`
	Resources *section `yaml:"resources"`
	Metrics   *section `yaml:"metrics"`
}

type section struct {
	Changes []change `yaml:"changes"`
}

type change struct {
	RenameAttributes *renameAttributes `yaml:"rename_attributes"`
	RenameMetrics    map[string]string `yaml:"rename_metrics"`
}

type renameAttributes struct {
	AttributeMap   map[string]string `yaml:"attribute_map"`
	ApplyToMetrics []string          `yaml:"apply_to_metrics"`
}

// strictDecode decodes YAML and fails on keys the struct does not know.
func strictDecode(data []byte, v any) error {
	d := yaml.NewDecoder(bytes.NewReader(data))
	d.KnownFields(true)
	return d.Decode(v)
}

func (ps *sources) readSchema(path, version string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var f schemaFile
	if err := strictDecode(data, &f); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	if f.FileFormat != "1.1.0" {
		return fmt.Errorf("%s: file_format %q, expected 1.1.0", path, f.FileFormat)
	}
	if !strings.HasSuffix(f.SchemaURL, "/"+version) {
		return fmt.Errorf("%s: schema_url %q does not end in /%s", path, f.SchemaURL, version)
	}
	if _, ok := f.Versions[version]; !ok {
		return fmt.Errorf("%s: no section for version %s", path, version)
	}
	for ver, body := range f.Versions {
		if body == nil {
			continue
		}
		secs := map[string]*section{"all": body.All, "spans": body.Spans, "resources": body.Resources, "metrics": body.Metrics}
		for name, sec := range secs {
			if sec == nil {
				continue
			}
			if err := ps.schemaSection(ver, name, sec); err != nil {
				return fmt.Errorf("%s: version %s, section %s: %w", path, ver, name, err)
			}
		}
	}
	return nil
}

func (ps *sources) schemaSection(ver, name string, sec *section) error {
	for i, ch := range sec.Changes {
		switch {
		case ch.RenameAttributes != nil && ch.RenameMetrics != nil:
			return fmt.Errorf("change %d has two kinds", i)
		case ch.RenameAttributes != nil:
			ra := ch.RenameAttributes
			if len(ra.AttributeMap) == 0 {
				return fmt.Errorf("change %d: rename_attributes without attribute_map", i)
			}
			cond := false
			if ra.ApplyToMetrics != nil {
				cond = true
			}
			for o, n := range ra.AttributeMap {
				if err := checkPairNames(o, n); err != nil {
					return err
				}
				ps.schemaAttrs = append(ps.schemaAttrs, schemaPair{pair{o, n}, ver, name, cond})
				if cond {
					ps.read["schema attributes/"+name+" (conditional)"]++
				} else {
					ps.read["schema attributes/"+name]++
				}
			}
		case ch.RenameMetrics != nil:
			if name != "metrics" {
				return fmt.Errorf("change %d: rename_metrics outside section metrics", i)
			}
			for o, n := range ch.RenameMetrics {
				if err := checkPairNames(o, n); err != nil {
					return err
				}
				ps.schemaMetrics = append(ps.schemaMetrics, schemaPair{pair{o, n}, ver, name, false})
				ps.read["schema metrics/"+name]++
			}
		default:
			return fmt.Errorf("change %d: no known transformation (rename_attributes or rename_metrics)", i)
		}
	}
	return nil
}

func checkPairNames(o, n string) error {
	if err := checkName(o); err != nil {
		return err
	}
	return checkName(n)
}

// ---- registry ----

// regFile is a registry file. The older files hold `groups`; the files with
// file_format definition/2 hold `attributes` (by key) and `metrics` (by name).
type regFile struct {
	FileFormat string        `yaml:"file_format"`
	Groups     []regGroup    `yaml:"groups"`
	Attributes []regV2Attr   `yaml:"attributes"`
	Metrics    []regV2Metric `yaml:"metrics"`
}

type regV2Attr struct {
	Key        string       `yaml:"key"`
	Type       attrType     `yaml:"type"`
	Deprecated *deprecation `yaml:"deprecated"`
}

type regV2Metric struct {
	Name       string       `yaml:"name"`
	Unit       *string      `yaml:"unit"`
	Instrument string       `yaml:"instrument"`
	Deprecated *deprecation `yaml:"deprecated"`
}

type regGroup struct {
	Type       string       `yaml:"type"`
	MetricName string       `yaml:"metric_name"`
	Unit       *string      `yaml:"unit"`
	Instrument string       `yaml:"instrument"`
	Deprecated *deprecation `yaml:"deprecated"`
	Attributes []regAttr    `yaml:"attributes"`
}

type regAttr struct {
	ID         string       `yaml:"id"`
	Type       attrType     `yaml:"type"`
	Deprecated *deprecation `yaml:"deprecated"`
}

// The keys the registry at the pinned tag uses on an attribute with an id and
// on a metric group. Any other key there is an error, so that a misspelt
// `deprecated` cannot make a deprecated name look live and a new upstream key
// is looked at before it is ignored.
var (
	attrKeys     = keySet("annotations", "brief", "deprecated", "examples", "id", "note", "stability", "type")
	attrKeysV2   = keySet("annotations", "brief", "deprecated", "examples", "key", "note", "stability", "type")
	metricKeysV2 = keySet("annotations", "attributes", "brief", "deprecated", "instrument", "name", "note", "requirement_level", "stability", "unit")
	metricKeys   = keySet("annotations", "attributes", "brief", "deprecated", "entity_associations", "extends", "id", "instrument", "metric_name", "note", "stability", "type", "unit")
)

func keySet(k ...string) map[string]bool {
	m := map[string]bool{}
	for _, x := range k {
		m[x] = true
	}
	return m
}

func checkKeys(n *yaml.Node, known map[string]bool, what string) error {
	if n.Kind != yaml.MappingNode {
		return fmt.Errorf("line %d: %s is not a map", n.Line, what)
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		if k := n.Content[i].Value; !known[k] {
			return fmt.Errorf("line %d: unknown key %q in %s", n.Content[i].Line, k, what)
		}
	}
	return nil
}

func hasKey(n *yaml.Node, key string) bool {
	for i := 0; i+1 < len(n.Content); i += 2 {
		if n.Content[i].Value == key {
			return true
		}
	}
	return false
}

func (g *regGroup) UnmarshalYAML(n *yaml.Node) error {
	type plain regGroup
	if err := n.Decode((*plain)(g)); err != nil {
		return err
	}
	if g.Type == "metric" {
		return checkKeys(n, metricKeys, "metric group")
	}
	return nil
}

func (a *regV2Attr) UnmarshalYAML(n *yaml.Node) error {
	type plain regV2Attr
	if err := n.Decode((*plain)(a)); err != nil {
		return err
	}
	return checkKeys(n, attrKeysV2, "attribute")
}

func (m *regV2Metric) UnmarshalYAML(n *yaml.Node) error {
	type plain regV2Metric
	if err := n.Decode((*plain)(m)); err != nil {
		return err
	}
	return checkKeys(n, metricKeysV2, "metric")
}

func (a *regAttr) UnmarshalYAML(n *yaml.Node) error {
	type plain regAttr
	if err := n.Decode((*plain)(a)); err != nil {
		return err
	}
	if hasKey(n, "id") {
		return checkKeys(n, attrKeys, "attribute")
	}
	return nil
}

// attrType is the `type` of an attribute: a word, or a map for an enum.
type attrType struct{ Word string }

// UnmarshalYAML reads a word as it is. An enum (a map with members) is typed
// by its member values, "string" or "int" (the base type of the enum), so
// that a plain string attribute and a string enum are the same type; mixed
// values give "enum".
func (t *attrType) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.ScalarNode {
		t.Word = n.Value
		return nil
	}
	t.Word = "enum"
	var kinds = map[string]bool{}
	for i := 0; i+1 < len(n.Content); i += 2 {
		if n.Content[i].Value != "members" {
			continue
		}
		for _, m := range n.Content[i+1].Content {
			for j := 0; j+1 < len(m.Content); j += 2 {
				if m.Content[j].Value == "value" {
					switch m.Content[j+1].Tag {
					case "!!int":
						kinds["int"] = true
					case "!!str":
						kinds["string"] = true
					default:
						kinds["other"] = true
					}
				}
			}
		}
	}
	if len(kinds) == 1 {
		for k := range kinds {
			if k != "other" {
				t.Word = k
			}
		}
	}
	return nil
}

// deprecation is the `deprecated` field of an attribute or metric. Only the
// map form with the keys reason, note and renamed_to is known.
type deprecation struct {
	Reason, Note, RenamedTo string
}

func (d *deprecation) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.MappingNode {
		return fmt.Errorf("line %d: deprecated is not a map", n.Line)
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		k, v := n.Content[i].Value, n.Content[i+1]
		switch k {
		case "reason":
			d.Reason = v.Value
		case "note":
			d.Note = v.Value
		case "renamed_to":
			d.RenamedTo = v.Value
		default:
			return fmt.Errorf("line %d: unknown key %q in deprecated", v.Line, k)
		}
	}
	switch d.Reason {
	case "renamed":
		if d.RenamedTo == "" {
			return fmt.Errorf("line %d: reason renamed without renamed_to", n.Line)
		}
	case "obsoleted", "uncategorized":
		if d.RenamedTo != "" {
			return fmt.Errorf("line %d: renamed_to with reason %q", n.Line, d.Reason)
		}
	default:
		return fmt.Errorf("line %d: unknown deprecation reason %q", n.Line, d.Reason)
	}
	return nil
}

func (ps *sources) readRegistry(root string) error {
	var files []string
	err := filepath.WalkDir(filepath.Join(root, "model"), func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasSuffix(p, ".yaml") {
			files = append(files, p)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return fmt.Errorf("no registry files under %s/model", root)
	}
	sort.Strings(files)
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			return err
		}
		var rf regFile
		if err := yaml.Unmarshal(data, &rf); err != nil {
			return fmt.Errorf("%s: %w", f, err)
		}
		switch rf.FileFormat {
		case "":
		case "definition/2":
			for _, a := range rf.Attributes {
				if err := checkName(a.Key); err != nil {
					return fmt.Errorf("%s: %w", f, err)
				}
				d := &regDef{Dep: a.Deprecated, Live: a.Deprecated == nil, Template: strings.HasPrefix(a.Type.Word, "template["), Type: a.Type.Word}
				if err := ps.define(ps.regAttrs, a.Key, d, "registry attributes"); err != nil {
					return fmt.Errorf("%s: %w", f, err)
				}
			}
			for _, m := range rf.Metrics {
				if err := checkName(m.Name); err != nil {
					return fmt.Errorf("%s: %w", f, err)
				}
				d := &regDef{Dep: m.Deprecated, Live: m.Deprecated == nil, Instrument: m.Instrument}
				if m.Unit != nil {
					d.Unit, d.HasUnit = *m.Unit, true
				}
				if err := ps.define(ps.regMetrics, m.Name, d, "registry metrics"); err != nil {
					return fmt.Errorf("%s: %w", f, err)
				}
			}
		default:
			return fmt.Errorf("%s: unknown file_format %q", f, rf.FileFormat)
		}
		for _, g := range rf.Groups {
			if g.Type == "metric" {
				if err := checkName(g.MetricName); err != nil {
					return fmt.Errorf("%s: %w", f, err)
				}
				d := &regDef{Dep: g.Deprecated, Live: g.Deprecated == nil, Instrument: g.Instrument}
				if g.Unit != nil {
					d.Unit, d.HasUnit = *g.Unit, true
				}
				if err := ps.define(ps.regMetrics, g.MetricName, d, "registry metrics"); err != nil {
					return fmt.Errorf("%s: %w", f, err)
				}
			}
			for _, a := range g.Attributes {
				if a.ID == "" {
					continue // a reference to an attribute defined elsewhere
				}
				if err := checkName(a.ID); err != nil {
					return fmt.Errorf("%s: %w", f, err)
				}
				d := &regDef{Dep: a.Deprecated, Live: a.Deprecated == nil, Template: strings.HasPrefix(a.Type.Word, "template["), Type: a.Type.Word}
				if err := ps.define(ps.regAttrs, a.ID, d, "registry attributes"); err != nil {
					return fmt.Errorf("%s: %w", f, err)
				}
			}
		}
	}
	return nil
}

// define records one definition. A name defined twice must agree on being
// live or deprecated.
func (ps *sources) define(m map[string]*regDef, name string, d *regDef, label string) error {
	if old, ok := m[name]; ok {
		if old.Live != d.Live {
			return fmt.Errorf("%q is defined both live and deprecated", name)
		}
		return nil
	}
	m[name] = d
	if d.Dep != nil && d.Dep.Reason == "renamed" {
		ps.read[label+" renamed"]++
	}
	return nil
}

// ---- overrides ----

// readOverrides parses the overrides file into attribute and metric lines.
func readOverrides(path string) (attrs, metrics []override, err error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, err
	}
	var cur *[]override
	for i, line := range strings.Split(string(data), "\n") {
		no := i + 1
		text, reason, _ := strings.Cut(line, "#")
		text, reason = strings.TrimSpace(text), strings.TrimSpace(reason)
		switch {
		case text == "":
			continue
		case text == "[attributes]":
			cur = &attrs
		case text == "[metrics]":
			cur = &metrics
		default:
			f := strings.Fields(text)
			if len(f) != 3 || len(f[0]) != 1 || !strings.Contains("+->=", f[0]) {
				return nil, nil, fmt.Errorf("%s:%d: expected `+ old new # reason`, `- ...`, `> ...` or `= ...`", path, no)
			}
			if cur == nil {
				return nil, nil, fmt.Errorf("%s:%d: line before a [attributes] or [metrics] header", path, no)
			}
			if reason == "" {
				return nil, nil, fmt.Errorf("%s:%d: no reason after #", path, no)
			}
			if err := checkPairNames(f[1], f[2]); err != nil {
				return nil, nil, fmt.Errorf("%s:%d: %w", path, no, err)
			}
			*cur = append(*cur, override{f[0][0], f[1], f[2], reason, no})
		}
	}
	return attrs, metrics, nil
}

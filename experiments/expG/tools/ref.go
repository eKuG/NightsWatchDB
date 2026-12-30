// The expected answers, computed from the request files alone, so that every
// store is checked against the data that was sent and not against another store.
package main

import (
	"cmp"
	"encoding/json"
	"flag"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
)

const (
	listLimit = 50
	logLimit  = 100
	draws     = 51 // requests a kind: one after the restart and 50 that are timed
	second    = int64(1e9)
	step      = 60 * second
)

// textKeys are the span attributes that hold message text.
var textKeys = []string{"gen_ai.input.messages", "gen_ai.output.messages", "gen_ai.system_instructions",
	"gen_ai.tool.definitions", "gen_ai.tool.call.arguments", "gen_ai.tool.call.result"}

// params holds one value for each request of a kind, up to draws of them, or
// fewer when the data has no more. No request is sent twice unless a kind has
// only one.
type params struct {
	Set        string   `json:"set"`
	FromNs     int64    `json:"from_ns"` // of the data, inclusive
	ToNs       int64    `json:"to_ns"`   // exclusive
	Services   []string `json:"services,omitempty"`
	Models     []string `json:"models,omitempty"`
	Words      []string `json:"words,omitempty"`
	WordRows   []int    `json:"word_rows,omitempty"` // rows that hold each word
	Phrases    []string `json:"phrases,omitempty"`
	PhraseRows []int    `json:"phrase_rows,omitempty"`
	IDs        []string `json:"ids,omitempty"` // identifiers in the text, each in a few rows only
	IDRows     []int    `json:"id_rows,omitempty"`
	TraceIDs   []string `json:"trace_ids,omitempty"`
	Region     string   `json:"region,omitempty"`
	// the tenth page of logs holds rows older than this microsecond
	PageBeforeUs int64 `json:"page10_before_us,omitempty"`
	// metric ranges (from, from + span], one per request
	Last      []int64 `json:"last_from_ns,omitempty"`
	Rate      []int64 `json:"rate_from_ns,omitempty"`
	Quantile  []int64 `json:"quantile_from_ns,omitempty"`
	Exemplars []int64 `json:"exemplars_from_ns,omitempty"`
}

// reference is what ref writes: the parameters, the row counts a store must
// hold, and for every query the answer (one list of rows per request variant).
type reference struct {
	Params  params                `json:"params"`
	Counts  map[string]int64      `json:"counts"`
	Answers map[string][][]string `json:"answers"`
	// Cases says how often the data holds what a small set may not hold.
	Cases map[string]int `json:"cases"`
}

func row(v ...any) string {
	s := make([]string, len(v))
	for i, x := range v {
		if f, ok := x.(float64); ok {
			s[i] = num(f)
		} else {
			s[i] = fmt.Sprint(x)
		}
	}
	return strings.Join(s, "|")
}

// num writes a value with 9 significant digits: enough to tell answers apart,
// few enough that the order of a floating point sum does not.
func num(f float64) string { return strconv.FormatFloat(f, 'g', 9, 64) }

// canon is a text value in one spelling: JSON is parsed and written again.
func canon(s string) string {
	var v any
	if len(s) > 0 && (s[0] == '[' || s[0] == '{') && json.Unmarshal([]byte(s), &v) == nil {
		b, _ := json.Marshal(v)
		return string(b)
	}
	return s
}

// messages returns the texts of a message attribute that NightsWatchDB searches, each
// by itself: a phrase lies inside one of them. As in its splitter
// (crates/otlp/src/splitter.rs), a JSON array gives one text for each top-level
// element, be the element valid JSON or not, unless the elements are shorter than 32
// bytes on average; any other value is one text.
//
// What else decides there what is searched does not occur in the generated sets:
//   - Text under 8 bytes is not searched. The generator writes none.
//   - A part that holds 16,777,216 pieces of text takes no new one, and a value with a
//     piece of more than 1 GiB is not cut. The full set has 6.8 million messages, those
//     sent again included, in requests of a few MiB.
//   - Events, links and attributes that are long or under another content key are
//     searched too, and an array or a list leaf by leaf. The generator writes text
//     under textKeys alone, each value one string.
//   - Of a span that is sent twice only the first copy is found. The generator sends
//     one twice only in its topology mode.
func messages(s string) (out []string) {
	const space = " \t\n\r"
	in := strings.Trim(s, space)
	if in == "" || in[0] != '[' {
		return []string{searched(s)}
	}
	total := 0
	for more := true; more; {
		in = strings.TrimLeft(in[1:], space) // after the bracket or a comma
		n := valueEnd(in)
		if n < 0 {
			return []string{searched(s)}
		}
		out, total = append(out, in[:n]), total+n
		in = strings.TrimLeft(in[n:], space)
		more = in != "" && in[0] == ','
	}
	if in != "]" || total < 32*len(out) {
		return []string{searched(s)}
	}
	for i := range out {
		out[i] = searched(out[i])
	}
	return out
}

// valueEnd is the length of the JSON value that s begins with, or -1. It looks
// at strings and brackets only, not at what else makes JSON valid, and takes at
// most 256 levels (value_end of crates/payload/src/json.rs).
func valueEnd(s string) int {
	if s == "" || strings.IndexByte(`"[{`, s[0]) < 0 {
		n := strings.IndexAny(s, ",] \t\n\r\"[{}:")
		if n < 1 || strings.IndexByte("\"[{}:", s[n]) >= 0 {
			return -1
		}
		return n
	}
	var open []byte
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '"':
			for i++; i < len(s) && s[i] != '"'; i++ {
				if s[i] == '\\' {
					i++
				}
			}
			if i >= len(s) {
				return -1
			}
		case '[', '{':
			if len(open) == 256 {
				return -1
			}
			open = append(open, s[i]+2) // the closing bracket
		case ']', '}':
			if len(open) == 0 || open[len(open)-1] != s[i] {
				return -1
			}
			open = open[:len(open)-1]
		}
		if len(open) == 0 {
			return i + 1
		}
	}
	return -1
}

// searched is the text of one message as it is searched (json_search_text of
// crates/payload/src/json.rs): in a valid JSON object, array or string the escapes
// are decoded and everything else stays, quotes, colons and brackets included. So
// a key and the first word of its value follow each other like any two words. All
// other text stays as it was sent. The database makes a space of a line break;
// here it stays one, which parts words as well, but is not the single space that
// other stores want in a phrase.
func searched(s string) string {
	if !strings.Contains(s, `\`) || !json.Valid([]byte(s)) {
		return s
	}
	// Valid JSON with a backslash is a string or holds one, so what is left to
	// decide is the depth.
	if in := strings.Trim(s, " \t\n\r"); valueEnd(in) != len(in) {
		return s
	}
	unit := func(i int) rune { // of the escape \uXXXX at i, or -1
		if i+6 > len(s) || s[i:i+2] != `\u` {
			return -1
		}
		v, _ := strconv.ParseUint(s[i+2:i+6], 16, 16)
		return rune(v)
	}
	b := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		if s[i] != '\\' {
			b = append(b, s[i])
			continue
		}
		if r := unit(i); r < 0 {
			i++
			if k := strings.IndexByte("bfnrt", s[i]); k >= 0 {
				b = append(b, "\b\f\n\r\t"[k])
			} else {
				b = append(b, s[i])
			}
		} else if !utf16.IsSurrogate(r) {
			b = utf8.AppendRune(b, r)
			i += 5
		} else if r = utf16.DecodeRune(r, unit(i+6)); r != utf8.RuneError {
			b = utf8.AppendRune(b, r)
			i += 11
		} else { // half a pair stays as it was sent
			b = append(b, s[i:i+6]...)
			i += 5
		}
	}
	return string(b)
}

// cut returns where the words of s are: runs of ASCII letters and digits and,
// when wide, of all bytes outside ASCII. Wide is the rule of the expected
// answers. The narrow rule, applied to the text as it was sent, is that of the
// two other stores' text search.
func cut(s string, wide bool) (out [][2]int) {
	start := -1
	for i := 0; i <= len(s); i++ {
		in := i < len(s) && (s[i] >= 'a' && s[i] <= 'z' || s[i] >= 'A' && s[i] <= 'Z' || s[i] >= '0' && s[i] <= '9' || wide && s[i] >= utf8.RuneSelf)
		if in && start < 0 {
			start = i
		} else if !in && start >= 0 {
			out = append(out, [2]int{start, i})
			start = -1
		}
	}
	return out
}

// lower folds the case of ASCII letters alone, as NightsWatchDB does.
func lower(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] += 'a' - 'A'
		}
	}
	return string(b)
}

// eachWord calls f for every word of text and the word after it ("" at the end);
// oneSpace says that exactly one space is between the two.
func eachWord(text string, wide bool, f func(word, next string, oneSpace bool)) {
	if wide {
		text = lower(text)
	} else {
		text = strings.ToLower(text)
	}
	w := cut(text, wide)
	for i, x := range w {
		next, oneSpace := "", false
		if i+1 < len(w) {
			next = text[w[i+1][0]:w[i+1][1]]
			oneSpace = text[x[1]:w[i+1][0]] == " "
		}
		f(text[x[0]:x[1]], next, oneSpace)
	}
}

// indexedWords calls f for every word that OpenObserve's text index keeps of s:
// those of the narrow rule with 2 to 63 letters, in lower case, and beside a word
// in camel case its parts. A part starts at a capital that follows anything but
// a capital, or that stands before a small letter.
func indexedWords(s string, f func(word string)) {
	keep := func(w string) {
		if len(w) > 1 && len(w) < 64 {
			f(strings.ToLower(w))
		}
	}
	for _, x := range cut(s, false) {
		w := s[x[0]:x[1]]
		keep(w)
		if len(w) > 64 {
			continue
		}
		capital := func(i int) bool { return w[i] >= 'A' && w[i] <= 'Z' }
		start := 0
		for i := 1; i < len(w); i++ {
			if capital(i) && (!capital(i-1) || i+1 < len(w) && w[i+1] >= 'a' && w[i+1] <= 'z') {
				keep(w[start:i])
				start = i
			}
		}
		if start > 0 {
			keep(w[start:])
		}
	}
}

func plain(w string, n int) bool {
	if len(w) < n {
		return false
	}
	for i := range len(w) {
		if w[i] < 'a' || w[i] > 'z' {
			return false
		}
	}
	return true
}

// nearest returns up to n keys whose counts are closest to want, ties by name.
func nearest(m map[string]int, want, n int) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	far := func(k string) int { return max(m[k]-want, want-m[k]) }
	sort.Slice(keys, func(i, j int) bool {
		if a, b := far(keys[i]), far(keys[j]); a != b {
			return a < b
		}
		return keys[i] < keys[j]
	})
	return keys[:min(n, len(keys))]
}

func busiest(m map[string]int, n int) []string { return nearest(m, math.MaxInt32, n) }

// spread returns up to n of l at equal distances.
func spread(l []string, n int) []string {
	if len(l) <= n {
		return slices.Clone(l)
	}
	var out []string
	for i := range n {
		out = append(out, l[(2*i+1)*len(l)/(2*n)])
	}
	return out
}

// hit is one row of a page that is ordered newest first.
type hit struct {
	us int64 // the coarsest time of the three stores
	id string
}

// page is the rows of a page in one order. Rows of the same microsecond may
// come in any order. Of the rows that share the last microsecond of a full page
// any may be on it, so only their number counts; when skipped is set, the same
// holds for the first microsecond of the page.
func page(l []hit, limit int, skipped bool) []string {
	l = slices.Clone(l)
	var out []string
	if !slices.IsSortedFunc(l, func(a, b hit) int { return cmp.Compare(b.us, a.us) }) {
		out = append(out, "not newest first")
	}
	for i, x := range l {
		if len(l) == limit && x.us == l[len(l)-1].us || skipped && x.us == l[0].us {
			l[i].id = "-"
		}
	}
	slices.SortFunc(l, func(a, b hit) int { return cmp.Or(cmp.Compare(b.us, a.us), cmp.Compare(a.id, b.id)) })
	for _, x := range l {
		out = append(out, row(x.us, x.id))
	}
	return out
}

// newest is the page of the newest limit rows; times are nanoseconds here.
func newest(l []hit, limit int) []string {
	slices.SortFunc(l, func(a, b hit) int { return cmp.Compare(b.us, a.us) })
	l = slices.Clone(l[:min(len(l), limit)])
	for i := range l {
		l[i].us /= 1000
	}
	return page(l, limit, false)
}

func eachSpan(file string, f func(service string, s ptrace.Span)) error {
	return frames(file, func(b []byte) error {
		req := ptraceotlp.NewExportRequest()
		if err := req.UnmarshalProto(b); err != nil {
			return err
		}
		for _, rs := range req.Traces().ResourceSpans().All() {
			svc, _ := rs.Resource().Attributes().Get("service.name")
			for _, ss := range rs.ScopeSpans().All() {
				for _, s := range ss.Spans().All() {
					f(svc.AsString(), s)
				}
			}
		}
		return nil
	})
}

func attr(m pcommon.Map, k string) string {
	v, ok := m.Get(k)
	if !ok {
		return ""
	}
	return v.AsString()
}

func attrInt(m pcommon.Map, k string) int64 {
	v, _ := m.Get(k)
	return v.Int()
}

// eachTextWord calls f for every word of a span's message attributes and the word
// after it in the same message, as eachWord does.
func eachTextWord(attrs pcommon.Map, f func(word, next string, oneSpace bool)) {
	for _, k := range textKeys {
		for _, text := range messages(attr(attrs, k)) {
			eachWord(text, true, f)
		}
	}
}

func refTraces(file string, out *reference) error {
	type trace struct {
		id, root string
		call     string // the id of its first tool call, which its messages repeat
		start    int64
		spans    int
		err      bool
		models   uint64 // bit i: a span of model p.Models[i]
	}
	traces := map[string]*trace{}
	roots, models := map[string]int{}, map[string]int{}
	docs, pairs, apart := map[string]int{}, map[string]int{}, map[string]bool{} // of the first spans with text
	vocabulary := map[string]bool{}
	sampled := 0
	var order []string
	p := &out.Params
	err := eachSpan(file, func(svc string, s ptrace.Span) {
		id, start := s.TraceID().String(), int64(s.StartTimestamp())
		t := traces[id]
		if t == nil {
			t = &trace{id: id, start: start}
			traces[id] = t
			order = append(order, id)
		}
		t.start = min(t.start, start)
		t.spans++
		if s.ParentSpanID().IsEmpty() {
			t.root = svc
			roots[svc]++
		}
		if m := attr(s.Attributes(), "gen_ai.request.model"); m != "" {
			models[m]++
		}
		if p.FromNs == 0 || start < p.FromNs {
			p.FromNs = start
		}
		p.ToNs = max(p.ToNs, start+1)
		out.Counts["spans"]++
		if call := attr(s.Attributes(), "gen_ai.tool.call.id"); t.call == "" && attr(s.Attributes(), "gen_ai.tool.call.arguments") != "" {
			t.call = strings.TrimPrefix(call, "call_")
		}
		if sampled >= 2000 {
			return
		}
		seen, seenPair := map[string]bool{}, map[string]bool{}
		eachTextWord(s.Attributes(), func(a, b string, oneSpace bool) {
			if plain(a, 4) {
				vocabulary[a] = true
			}
			if plain(a, 6) {
				seen[a] = true
			}
			if plain(a, 5) && plain(b, 5) {
				seenPair[a+" "+b] = true
				if !oneSpace {
					apart[a+" "+b] = true
				}
			}
		})
		if len(seen) > 0 {
			sampled++
		}
		for w := range seen {
			docs[w]++
		}
		for w := range seenPair {
			pairs[w]++
		}
	})
	if err != nil {
		return err
	}
	out.Counts["traces"] = int64(len(traces))
	p.Services, p.Models = busiest(roots, draws), busiest(models, min(draws, 64))
	if sampled > 0 {
		for w := range apart {
			delete(pairs, w)
		}
		// Only words that the text has with and without an s at the end: names of
		// people, projects and classes are not to be drawn.
		rare := func(w string) bool {
			one, many := strings.CutSuffix(w, "s")
			return !vocabulary[w+"s"] && !(many && vocabulary[one])
		}
		maps.DeleteFunc(docs, func(w string, _ int) bool { return rare(w) })
		maps.DeleteFunc(pairs, func(w string, _ int) bool {
			a, b, _ := strings.Cut(w, " ")
			return rare(a) || rare(b)
		})
		p.Words, p.Phrases = nearest(docs, max(sampled/20, 1), draws), nearest(pairs, max(sampled/100, 2), draws)
	}
	// traces spread over the data by arrival, and the largest one
	p.TraceIDs = spread(order, draws)
	largest := order[0]
	for _, id := range order {
		if traces[id].spans > traces[largest].spans {
			largest = id
		}
	}
	if !slices.Contains(p.TraceIDs, largest) {
		p.TraceIDs[len(p.TraceIDs)-1] = largest
	}
	var calls []string
	for _, id := range order {
		if call := traces[id].call; call != "" {
			calls = append(calls, call)
		}
	}
	p.IDs = spread(calls, draws)

	open := map[string][]string{}
	for _, id := range p.TraceIDs {
		open[id] = nil
	}
	words := slices.Concat(p.Words, p.IDs)
	model, word, phrase := index(p.Models), index(words), index(p.Phrases)
	// Hits by our rule, and by the rules of the two other stores' text search,
	// which sees the JSON text as it was sent: there an escape such as \n in front
	// of a word is part of it. Raw is GreptimeDB's rule, a phrase being its exact
	// text; tokens is that of OpenObserve's index, a phrase being one of ours whose
	// two words are both in the index.
	wordHits, phraseHits := make([][]hit, len(word)), make([][]hit, len(phrase))
	rawWord, rawPhrase := make([][]hit, len(word)), make([][]hit, len(phrase))
	tokenWord, tokenPhrase := make([][]hit, len(word)), make([][]hit, len(phrase))
	wanted := map[string]bool{}
	for _, w := range strings.Fields(strings.Join(slices.Concat(words, p.Phrases), " ")) {
		wanted[w] = true
	}
	tok := map[string]*[3]int64{}
	err = eachSpan(file, func(svc string, s ptrace.Span) {
		a := s.Attributes()
		id, sid := s.TraceID().String(), s.SpanID().String()
		t := traces[id]
		t.err = t.err || s.Status().Code() == ptrace.StatusCodeError
		if m := attr(a, "gen_ai.request.model"); m != "" {
			if i, ok := model[m]; ok {
				t.models |= 1 << i
			}
			c := tok[m]
			if c == nil {
				c = &[3]int64{}
				tok[m] = c
			}
			c[0]++
			c[1] += attrInt(a, "gen_ai.usage.input_tokens")
			c[2] += attrInt(a, "gen_ai.usage.output_tokens")
		}
		if _, ok := open[id]; ok {
			open[id] = append(open[id], row(sid, int64(s.StartTimestamp())/1000, int64(s.EndTimestamp())/1000, s.Name(), svc,
				attrInt(a, "gen_ai.usage.input_tokens"), attrInt(a, "gen_ai.usage.output_tokens"),
				texts(func(k string) string { return attr(a, k) })))
		}
		if len(word) == 0 {
			return
		}
		w, ph, rw, rp, tokens := map[int]bool{}, map[int]bool{}, map[int]bool{}, map[int]bool{}, map[string]bool{}
		eachTextWord(a, func(a, b string, _ bool) {
			if i, ok := word[a]; ok {
				w[i] = true
			}
			if i, ok := phrase[a+" "+b]; ok {
				ph[i] = true
			}
		})
		for _, k := range textKeys {
			sent := attr(a, k)
			eachWord(sent, false, func(a, b string, oneSpace bool) {
				if i, ok := word[a]; ok {
					rw[i] = true
				}
				if i, ok := phrase[a+" "+b]; ok && oneSpace {
					rp[i] = true
				}
			})
			indexedWords(sent, func(w string) {
				if wanted[w] {
					tokens[w] = true
				}
			})
		}
		h := hit{int64(s.StartTimestamp()), id + "|" + sid}
		add := func(to [][]hit, found map[int]bool) {
			for i := range found {
				to[i] = append(to[i], h)
			}
		}
		add(wordHits, w)
		add(phraseHits, ph)
		add(rawWord, rw)
		add(rawPhrase, rp)
		for i := range ph {
			if a, b, _ := strings.Cut(p.Phrases[i], " "); !tokens[a] || !tokens[b] {
				delete(ph, i)
			}
		}
		add(tokenPhrase, ph)
		for a := range tokens {
			if i, ok := word[a]; ok {
				tokenWord[i] = append(tokenWord[i], h)
			}
		}
	})
	if err != nil {
		return err
	}
	for _, id := range p.TraceIDs {
		sort.Strings(open[id])
		out.Answers["open_trace"] = append(out.Answers["open_trace"], open[id])
	}
	list := func(kind string, keep func(*trace) bool) {
		var l []hit
		for _, t := range traces {
			if keep(t) {
				l = append(l, hit{t.start, t.id})
			}
		}
		out.Answers[kind] = append(out.Answers[kind], newest(l, listLimit))
	}
	for _, svc := range p.Services {
		list("list_service", func(t *trace) bool { return t.root == svc })
	}
	for i := range p.Models {
		list("list_error_model", func(t *trace) bool { return t.err && t.models>>i&1 == 1 })
	}
	var rows []string
	for m, c := range tok {
		rows = append(rows, row(m, c[0], c[1], c[2]))
	}
	sort.Strings(rows)
	out.Answers["tokens_by_model"] = [][]string{rows}
	for i := range words {
		kind, count := "search_word", &p.WordRows
		if i >= len(p.Words) {
			kind, count = "search_id", &p.IDRows
		}
		*count = append(*count, len(wordHits[i]))
		out.Answers[kind] = append(out.Answers[kind], newest(wordHits[i], listLimit))
		out.Answers[kind+"_raw"] = append(out.Answers[kind+"_raw"], newest(rawWord[i], listLimit))
		out.Answers[kind+"_tokens"] = append(out.Answers[kind+"_tokens"], newest(tokenWord[i], listLimit))
	}
	for i := range p.Phrases {
		p.PhraseRows = append(p.PhraseRows, len(phraseHits[i]))
		out.Answers["search_phrase"] = append(out.Answers["search_phrase"], newest(phraseHits[i], listLimit))
		out.Answers["search_phrase_raw"] = append(out.Answers["search_phrase_raw"], newest(rawPhrase[i], listLimit))
		out.Answers["search_phrase_tokens"] = append(out.Answers["search_phrase_tokens"], newest(tokenPhrase[i], listLimit))
	}
	return nil
}

func index(l []string) map[string]int {
	m := map[string]int{}
	for i, x := range l {
		m[x] = i
	}
	return m
}

type logRef struct {
	us                   int64
	service, body, trace string
	sev                  int
}

func refLogs(file string, out *reference) error {
	p := &out.Params
	var all []logRef
	var order []string
	seen, services := map[string]bool{}, map[string]int{}
	records, pairs, apart, ids := map[string]int{}, map[string]int{}, map[string]bool{}, map[string]int{}
	var inOrder []string
	err := frames(file, func(b []byte) error {
		req := plogotlp.NewExportRequest()
		if err := req.UnmarshalProto(b); err != nil {
			return err
		}
		for _, rl := range req.Logs().ResourceLogs().All() {
			svc := attr(rl.Resource().Attributes(), "service.name")
			for _, sl := range rl.ScopeLogs().All() {
				for _, r := range sl.LogRecords().All() {
					ns := int64(r.Timestamp())
					if ns == 0 {
						ns = int64(r.ObservedTimestamp())
					}
					if p.FromNs == 0 || ns < p.FromNs {
						p.FromNs = ns
					}
					p.ToNs = max(p.ToNs, ns+1)
					t := ""
					if !r.TraceID().IsEmpty() {
						t = r.TraceID().String()
						if !seen[t] {
							seen[t] = true
							order = append(order, t)
						}
					}
					x := logRef{ns / 1000, svc, r.Body().AsString(), t, int(r.SeverityNumber())}
					all = append(all, x)
					services[svc]++
					w, two := map[string]bool{}, map[string]bool{}
					eachWord(x.body, true, func(a, b string, oneSpace bool) {
						if plain(a, 4) {
							w[a] = true
						} else if len(a) > 4 && strings.Trim(a, "0123456789") == "" {
							if ids[a]++; ids[a] == 1 {
								inOrder = append(inOrder, a)
							}
						}
						if plain(a, 4) && plain(b, 4) {
							two[a+" "+b] = true
							if !oneSpace {
								apart[a+" "+b] = true
							}
						}
					})
					for k := range w {
						records[k]++
					}
					for k := range two {
						pairs[k]++
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	out.Counts["logs"] = int64(len(all))
	sort.SliceStable(all, func(i, j int) bool { return all[i].us > all[j].us })
	for k := range apart {
		delete(pairs, k)
	}
	p.Services, p.TraceIDs = busiest(services, draws), spread(order, draws)
	p.Words, p.Phrases = nearest(records, len(all)/200, draws), nearest(pairs, len(all)/1000, draws)
	for _, w := range p.Words {
		p.WordRows = append(p.WordRows, records[w])
	}
	for _, w := range p.Phrases {
		p.PhraseRows = append(p.PhraseRows, pairs[w])
	}
	p.IDs = spread(inOrder, draws)
	for _, w := range p.IDs {
		p.IDRows = append(p.IDRows, ids[w])
	}
	pick := func(kind string, skip int, keep func(logRef) bool) {
		var l []hit
		for _, r := range all {
			if !keep(r) {
				continue
			}
			if l = append(l, hit{r.us, r.service + "|" + r.body}); len(l) == skip+logLimit {
				break
			}
		}
		out.Answers[kind] = append(out.Answers[kind], page(l[min(skip, len(l)):], logLimit, skip > 0))
	}
	any_ := func(logRef) bool { return true }
	pick("logs_newest", 0, any_)
	for _, x := range p.Services {
		pick("logs_service", 0, func(r logRef) bool { return r.service == x })
	}
	pick("logs_errors", 0, func(r logRef) bool { return r.sev >= 17 })
	for _, id := range p.TraceIDs {
		pick("logs_trace", 0, func(r logRef) bool { return r.trace == id })
	}
	holds := func(phrase string) func(logRef) bool {
		return func(r logRef) (found bool) {
			eachWord(r.body, true, func(a, b string, _ bool) { found = found || a == phrase || a+" "+b == phrase })
			return found
		}
	}
	for _, w := range p.Words {
		pick("logs_word", 0, holds(w))
	}
	for _, w := range p.Phrases {
		pick("logs_phrase", 0, holds(w))
	}
	for _, w := range p.IDs {
		pick("logs_id", 0, holds(w))
	}
	// The tenth page: by position, as a cursor gives it, and as the rows older
	// than the last one of the ninth. The two are the same unless the two rows at
	// the edge share a microsecond.
	pick("logs_page10", 9*logLimit, any_)
	p.PageBeforeUs = all[min(9*logLimit, len(all))-1].us
	pick("logs_page10_keyset", 0, func(r logRef) bool { return r.us < p.PageBeforeUs })
	return nil
}

type point struct {
	t       int64
	v       float64
	bounds  []float64
	buckets []uint64
}

type series struct {
	attrs, res map[string]string
	pts        []point
}

type exemplar struct {
	point, at   int64
	value       float64
	trace, span string
}

func strMap(m pcommon.Map) map[string]string {
	out := map[string]string{}
	for k, v := range m.All() {
		out[k] = v.AsString()
	}
	return out
}

func refMetrics(file string, out *reference) error {
	byName := map[string]map[string]*series{}
	var ex []exemplar
	p := &out.Params
	err := frames(file, func(b []byte) error {
		req := pmetricotlp.NewExportRequest()
		if err := req.UnmarshalProto(b); err != nil {
			return err
		}
		for _, rm := range req.Metrics().ResourceMetrics().All() {
			res := rm.Resource().Attributes()
			rk := fmt.Sprint(strMap(res))
			for _, sm := range rm.ScopeMetrics().All() {
				for _, m := range sm.Metrics().All() {
					if byName[m.Name()] == nil {
						byName[m.Name()] = map[string]*series{}
					}
					at := func(a pcommon.Map, t pcommon.Timestamp, pt point) {
						k := rk + fmt.Sprint(strMap(a))
						s := byName[m.Name()][k]
						if s == nil {
							s = &series{attrs: strMap(a), res: strMap(res)}
							byName[m.Name()][k] = s
						}
						pt.t = int64(t)
						s.pts = append(s.pts, pt)
						if p.FromNs == 0 || pt.t < p.FromNs {
							p.FromNs = pt.t
						}
						p.ToNs = max(p.ToNs, pt.t+1)
					}
					switch m.Type() {
					case pmetric.MetricTypeHistogram:
						for _, d := range m.Histogram().DataPoints().All() {
							out.Counts["histogram_points"]++
							at(d.Attributes(), d.Timestamp(), point{bounds: d.ExplicitBounds().AsRaw(), buckets: d.BucketCounts().AsRaw()})
							if m.Name() == "gen_ai.client.operation.duration" {
								for _, e := range d.Exemplars().All() {
									v := e.DoubleValue()
									if e.ValueType() == pmetric.ExemplarValueTypeInt {
										v = float64(e.IntValue())
									}
									ex = append(ex, exemplar{int64(d.Timestamp()), int64(e.Timestamp()), v, e.TraceID().String(), e.SpanID().String()})
								}
							}
							out.Counts["exemplars"] += int64(d.Exemplars().Len())
						}
					case pmetric.MetricTypeGauge, pmetric.MetricTypeSum:
						var l pmetric.NumberDataPointSlice
						if m.Type() == pmetric.MetricTypeGauge {
							l = m.Gauge().DataPoints()
						} else {
							l = m.Sum().DataPoints()
						}
						for _, d := range l.All() {
							out.Counts["number_points"]++
							v := d.DoubleValue()
							if d.ValueType() == pmetric.NumberDataPointValueTypeInt {
								v = float64(d.IntValue())
							}
							at(d.Attributes(), d.Timestamp(), point{v: v})
						}
					default:
						return fmt.Errorf("metric %s: type %s is not handled", m.Name(), m.Type())
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, m := range byName {
		for _, s := range m {
			sort.Slice(s.pts, func(i, j int) bool { return s.pts[i].t < s.pts[j].t })
		}
	}
	var names, tokens []string
	for n := range byName {
		names = append(names, n)
	}
	answer(out, "metrics_list", names)
	for _, s := range byName["gen_ai.client.token.usage"] {
		tokens = append(tokens, row(s.attrs["gen_ai.operation.name"], s.attrs["gen_ai.request.model"], s.attrs["gen_ai.response.model"], s.attrs["gen_ai.token.type"]))
	}
	answer(out, "metrics_series", tokens)

	// The ranges: random hours (5 minutes for exemplars) that start on a whole
	// minute inside the data, no two the same, drawn once for every store.
	t0 := p.FromNs - p.FromNs%step
	draw := func(seed int64, span int64) []int64 {
		n := int(max((p.ToNs-t0-span)/step, 1))
		l := make([]int64, 0, draws)
		for _, i := range rand.New(rand.NewSource(seed)).Perm(n)[:min(n, draws)] {
			l = append(l, t0+step*int64(i))
		}
		return l
	}
	p.Last, p.Rate, p.Quantile, p.Exemplars = draw(11, hourNs), draw(12, hourNs), draw(13, hourNs), draw(14, fiveNs)
	regions := map[string]map[string]bool{}
	for _, s := range byName["system.network.io"] {
		r := s.res["cloud.region"]
		if regions[r] == nil {
			regions[r] = map[string]bool{}
		}
		regions[r][s.res["host.name"]] = true
	}
	p.Region = "us-east-1"
	if len(regions[p.Region]) == 0 || len(regions[p.Region]) > 100 {
		n := map[string]int{}
		for r, h := range regions {
			n[r] = len(h)
		}
		p.Region = busiest(n, 1)[0]
	}

	// The stores keep times in nanoseconds (no suffix), microseconds and
	// milliseconds. A point just after a whole minute falls into the bucket before
	// it when its time is cut, so each store is checked against the answer for the
	// times it can keep. The last two also get the answers of rate() and
	// histogram_quantile() of PromQL.
	for _, res := range []struct {
		ns     int64
		suffix string
	}{{1, ""}, {1000, "_us"}, {1_000_000, "_ms"}} {
		for _, m := range byName {
			for _, s := range m {
				for i := range s.pts {
					s.pts[i].t -= s.pts[i].t % res.ns
				}
			}
		}
		for _, from := range p.Last {
			answer(out, "metrics_last"+res.suffix, lastCells(byName["system.memory.usage"], from))
		}
		inRegion := map[string]*series{}
		for k, s := range byName["system.network.io"] {
			if s.res["cloud.region"] == p.Region {
				inRegion[k] = s
			}
		}
		for _, from := range p.Rate {
			answer(out, "metrics_rate"+res.suffix, rateCells(inRegion, from))
			if res.ns > 1 {
				answer(out, "metrics_rate_promql"+res.suffix, promCells(inRegion, from, false))
			}
		}
		for _, from := range p.Quantile {
			answer(out, "metrics_quantile"+res.suffix, quantileCells(byName["gen_ai.client.operation.duration"], from))
			if res.ns > 1 {
				answer(out, "metrics_quantile_promql"+res.suffix, promCells(byName["gen_ai.client.operation.duration"], from, true))
			}
		}
	}
	// Which 100 are returned depends on the order of series ids, which no two
	// stores share, so a window's answer is all its exemplars; a reply must be
	// min(100, that many) of them.
	for _, from := range p.Exemplars {
		var a, byTime []string
		for _, e := range ex {
			if e.point > from && e.point <= from+fiveNs {
				a = append(a, row(e.trace, e.span, e.value))
			}
			if at := e.at - e.at%1000; at > from && at <= from+fiveNs {
				byTime = append(byTime, row(e.trace, e.span, e.value))
			}
		}
		answer(out, "metrics_exemplars", a)
		answer(out, "metrics_exemplars_by_exemplar_time_us", byTime)
	}
	return nil
}

func answer(out *reference, kind string, rows []string) {
	sort.Strings(rows)
	out.Answers[kind] = append(out.Answers[kind], rows)
}

// bucket is the minute of a range (from, ...] that holds t.
func bucket(t, from int64) int64 { return (t - from - 1) / step }

// within returns the points of (from, to].
func within(l []point, from, to int64) []point {
	after := func(t int64) int { return sort.Search(len(l), func(i int) bool { return l[i].t > t }) }
	return l[after(from):max(after(from), after(to))]
}

func lastCells(l map[string]*series, from int64) (a []string) {
	sum := map[int64]float64{}
	for _, s := range l {
		latest := map[int64]float64{}
		for _, pt := range within(s.pts, from, from+hourNs) {
			latest[bucket(pt.t, from)] = pt.v
		}
		for b, v := range latest {
			sum[b] += v
		}
	}
	for b, v := range sum {
		a = append(a, row(b, v))
	}
	return a
}

// increases calls f for every point of (from, from+hour] that has a
// predecessor in the 10 minutes before the range or later.
func increases(s *series, from int64, f func(b int64, prev, cur point)) {
	l := within(s.pts, from-600*second, from+hourNs)
	for i := 1; i < len(l); i++ {
		if l[i].t > from {
			f(bucket(l[i].t, from), l[i-1], l[i])
		}
	}
}

func rateCells(l map[string]*series, from int64) (a []string) {
	sum := map[string]float64{}
	for _, s := range l {
		increases(s, from, func(b int64, prev, cur point) {
			d := cur.v - prev.v
			if d < 0 {
				d = cur.v
			}
			sum[row(s.res["host.name"], b)] += d
		})
	}
	for k, v := range sum {
		a = append(a, row(k, v/60))
	}
	return a
}

func quantileCells(l map[string]*series, from int64) (a []string) {
	cells := map[string][]float64{} // model|bucket -> counts per bound
	var bounds []float64
	for _, s := range l {
		increases(s, from, func(b int64, prev, cur point) {
			k := row(s.attrs["gen_ai.request.model"], b)
			if cells[k] == nil {
				cells[k] = make([]float64, len(cur.buckets))
			}
			bounds = cur.bounds
			reset := false
			for i := range cur.buckets {
				reset = reset || cur.buckets[i] < prev.buckets[i]
			}
			for i, n := range cur.buckets {
				if !reset {
					n -= prev.buckets[i]
				}
				cells[k][i] += float64(n)
			}
		})
	}
	for k, c := range cells {
		a = append(a, row(k, quantile(0.99, bounds, cumulative(c))))
	}
	return a
}

func cumulative(c []float64) []float64 {
	cum, total := make([]float64, len(c)), 0.0
	for i, n := range c {
		total += n
		cum[i] = total
	}
	return cum
}

// promRate is rate(x[2m]) at t as Prometheus defines it and both other stores
// compute it: the increase over the points of (t-2m, t], extended to the edges
// of the window, but not further back than where the counter would be zero. The
// window holds two points of a series that reports every minute, so the value is
// the increase of the last minute divided by the seconds between those two
// points, where our own rule divides by 60.
func promRate(l []point, value func(point) float64, t int64) (float64, bool) {
	l = within(l, t-120*second, t)
	if len(l) < 2 {
		return 0, false
	}
	first, last := l[0], l[len(l)-1]
	inc := value(last) - value(first)
	for i := 1; i < len(l); i++ {
		if prev := value(l[i-1]); value(l[i]) < prev {
			inc += prev
		}
	}
	sampled := float64(last.t-first.t) / 1e9
	between := sampled / float64(len(l)-1)
	start, end := float64(first.t-t+120*second)/1e9, float64(t-last.t)/1e9
	if start >= between*1.1 {
		start = between / 2
	}
	if v := value(first); inc > 0 && v >= 0 {
		start = min(start, sampled*(v/inc))
	}
	if end >= between*1.1 {
		end = between / 2
	}
	return inc * (sampled + start + end) / sampled / 120, true
}

// promCells is, for each minute of the hour, the sum by host of rate(x[2m]), or
// the 0.99 quantile by model of the sum of the rates of the buckets.
func promCells(l map[string]*series, from int64, quantiles bool) (a []string) {
	for b := range hourNs / step {
		t := from + (b+1)*step
		sums := map[string][]float64{}
		var bounds []float64
		for _, s := range l {
			key, n := s.res["host.name"], 1
			if quantiles {
				key, n = s.attrs["gen_ai.request.model"], len(s.pts[0].buckets)
				bounds = s.pts[0].bounds
			}
			for i := range n {
				v, ok := promRate(s.pts, func(p point) float64 {
					if !quantiles {
						return p.v
					}
					total := 0.0
					for _, c := range p.buckets[:i+1] {
						total += float64(c)
					}
					return total
				}, t)
				if !ok {
					break
				}
				if sums[key] == nil {
					sums[key] = make([]float64, n)
				}
				sums[key][i] += v
			}
		}
		for k, c := range sums {
			if !quantiles {
				a = append(a, row(k, b, c[0]))
				continue
			}
			for i := 1; i < len(c); i++ { // both repair a fall that rounding made
				c[i] = max(c[i], c[i-1])
			}
			a = append(a, row(k, b, quantile(0.99, bounds, c)))
		}
	}
	return a
}

// quantile is the rank rule with linear interpolation inside the bucket, from
// cumulative counts. The last count is the overflow bucket.
func quantile(q float64, bounds, cum []float64) string {
	total := cum[len(cum)-1]
	if total == 0 {
		return "NaN"
	}
	rank := q * total
	for i, c := range cum {
		if c < rank || c == 0 || i > 0 && c == cum[i-1] {
			continue
		}
		if i >= len(bounds) {
			return num(bounds[len(bounds)-1])
		}
		lo, below := 0.0, 0.0
		if i > 0 {
			lo, below = bounds[i-1], cum[i-1]
		}
		return num(lo + (bounds[i]-lo)*(rank-below)/(c-below))
	}
	return num(bounds[len(bounds)-1])
}

// cases counts the requests whose answer holds a rare case: rows of one time at
// the edge of a page, more exemplars than a reply holds, and an answer that is
// another one by a store's own rule (a word beside a character outside ASCII, a
// phrase with another separator than a space, a point just after a whole minute).
func cases(out *reference) {
	out.Cases = map[string]int{"spans of the largest trace asked for": 0}
	for kind, l := range out.Answers {
		own, main := false, ""
		for _, suffix := range []string{"_raw", "_tokens", "_us", "_ms", "_keyset"} {
			if m, ok := strings.CutSuffix(kind, suffix); ok && !strings.Contains(m, "_promql") && !strings.Contains(m, "_by_") {
				own, main = true, m
			}
		}
		for i, rows := range l {
			if kind == "open_trace" {
				out.Cases["spans of the largest trace asked for"] = max(out.Cases["spans of the largest trace asked for"], len(rows))
			}
			edge := map[string]int{}
			for _, r := range rows {
				if us, ok := strings.CutSuffix(r, "|-"); ok {
					edge[us]++
				}
			}
			if len(edge) > 0 && slices.Max(slices.Collect(maps.Values(edge))) > 1 {
				out.Cases[kind+": a tie at the edge of the page"]++
			}
			if strings.HasPrefix(kind, "metrics_exemplars") && len(rows) > logLimit {
				out.Cases[kind+": more than a reply holds"]++
			}
			if own && !slices.Equal(rows, out.Answers[main][i]) {
				out.Cases[kind+": another answer than "+main]++
			}
		}
	}
}

// texts is one digest per message attribute, in the order of textKeys.
func texts(get func(string) string) string {
	var d []string
	for _, k := range textKeys {
		d = append(d, digest(canon(get(k))))
	}
	return strings.Join(d, ",")
}

func digest(s string) string {
	var h uint64 = 14695981039346656037
	for i := range len(s) {
		h = (h ^ uint64(s[i])) * 1099511628211
	}
	return fmt.Sprintf("%d:%016x", len(s), h)
}

func ref(args []string) error {
	fs := flag.NewFlagSet("ref", flag.ExitOnError)
	set := fs.String("set", "", "traces, narrow, logs or metrics")
	file := fs.String("file", "", "request file")
	fs.Parse(args)
	out := &reference{Params: params{Set: *set}, Counts: map[string]int64{}, Answers: map[string][][]string{}}
	var err error
	switch *set {
	case "traces", "narrow":
		err = refTraces(*file, out)
	case "logs":
		err = refLogs(*file, out)
	case "metrics":
		err = refMetrics(*file, out)
	default:
		err = fmt.Errorf("unknown set %q", *set)
	}
	if err != nil {
		return err
	}
	cases(out)
	return json.NewEncoder(os.Stdout).Encode(out)
}

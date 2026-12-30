package main

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"io"
	"math"
	"math/rand"
	"net"
	"regexp"
	"slices"
	"strings"
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"
)

// The expression that the two other stores run over the text as it was sent must
// find what the rule of the expected answers finds in the decoded text.
func TestWordRegexIsTheRule(t *testing.T) {
	pieces := []string{"auth", "timeout", "Auth", "nauth", " ", "  ", "\n", "\t", `\`, `\n`, `"`, "/", "-", "\u001b", "é", "\u2019", "\u2014", "1", "x", "u001b", "."}
	r := rand.New(rand.NewSource(1))
	found := map[string]int{}
	for _, phrase := range []string{"auth", "auth timeout"} {
		re := regexp.MustCompile(wordRegex(phrase))
		for range 200_000 {
			s := ""
			for range 1 + r.Intn(7) {
				s += pieces[r.Intn(len(pieces))]
			}
			raw, _ := json.Marshal(map[string]string{"k": s})
			want := false
			for _, text := range messages(string(raw)) {
				eachWord(text, true, func(a, b string, _ bool) { want = want || a == phrase || a+" "+b == phrase })
			}
			if got := re.Match(raw); got != want {
				t.Fatalf("%q in %s: expression %v, rule %v", phrase, raw, got, want)
			}
			if want {
				found[phrase]++
			}
		}
	}
	if found["auth"] < 1000 || found["auth timeout"] < 300 {
		t.Fatal("too few hits to tell anything", found)
	}
}

// phraseIn says whether a span whose message attributes hold these texts has the
// phrase by the rule of the expected answers.
func phraseIn(phrase string, sent ...string) (found bool) {
	attrs := pcommon.NewMap()
	for i, x := range sent {
		attrs.PutStr(textKeys[i], x)
	}
	eachTextWord(attrs, func(a, b string, _ bool) { found = found || a+" "+b == phrase })
	return found
}

// Where a phrase is found: inside one message of one attribute. The expression reads
// an attribute as a whole and takes every backslash for an escape.
func TestPhraseInAMessage(t *testing.T) {
	nested := func(n int) string { return strings.Repeat("[", n) + `"alpha\nbeta"` + strings.Repeat("]", n) }
	for _, x := range []struct {
		name, phrase, sent string
		rule, expression   bool
	}{
		{"from a key into its value", "content starts", `[{"role":"user","content":"starts now, and some more text"}]`, true, true},
		{"inside one string", "starts now", `[{"role":"user","content":"starts now, and some more text"}]`, true, true},
		{"from a value into the next key", "user content", `[{"role":"user","content":"starts now, and some more text"}]`, true, true},
		{"the same with a number between", "user content", `[{"role":"user","n":1,"content":"starts now, and some more text"}]`, false, false},
		{"between two strings of an array", "alpha beta", `[{"role":"user","content":["some text and alpha","beta"]}]`, true, true},
		{"a line break between the words", "alpha beta", `[{"role":"user","content":"some text and alpha\nbeta"}]`, true, true},
		{"a line break as a code point", "alpha beta", `[{"role":"user","content":"some text and alpha\u000abeta"}]`, true, true},
		{"across elements too short to be cut", "alpha beta", `["alpha","beta"]`, true, true},
		{"in an object", "input alpha", `{"input":"alpha\nbeta"}`, true, true},
		{"in plain text", "alpha beta", `so alpha, beta`, true, true},
		{"beside an element that is not valid", "alpha beta", `[{"content":"the valid one: alpha\nbeta"},{"content":tru,"more":"some more text"}]`, true, true},
		{"in an array that does not end", "alpha second", `[{"content":"some text and alpha"},{"second":"some more text"}`, true, true},
		{"nested as deep as is decoded", "alpha beta", nested(257), true, true},
		// where the expression answers in another way
		{"across two messages", "alpha second", `[{"role":"user","content":"some text and alpha"},{"second":"some more text"}]`, false, true},
		{"the same with space between", "alpha second", " [ {\"content\":\"some more text and alpha\"} ,\n {\"second\":\"some more text\"} ] ", false, true},
		{"an escape in plain text", "alpha beta", `so alpha\nbeta`, false, true},
		{"in an element that is not valid", "alpha beta", `[{"content":"some text"},{"content":tru,"more":"this is not decoded: alpha\nbeta"}]`, false, true},
		{"nested too deep to be decoded", "alpha beta", nested(258), false, true},
		{"a letter as a code point", "alpha beta", `[{"role":"user","content":"some text and alph\u0061 beta"}]`, true, false},
		{"a code point outside ASCII beside a word", "alpha beta", `[{"role":"user","content":"some text and \u00e9alpha beta"}]`, false, true},
	} {
		rule, expression := phraseIn(x.phrase, x.sent), regexp.MustCompile(wordRegex(x.phrase)).MatchString(x.sent)
		if rule != x.rule || expression != x.expression {
			t.Errorf("%s: rule %v, expression %v", x.name, rule, expression)
		}
	}
	if phraseIn("alpha beta", "some text and alpha", "beta and some more") {
		t.Error("a phrase across two attributes")
	}
	for sent, want := range map[string]string{
		`"a\tb\u00e9\ud83d\ude00\ud83d x\\\"y\/"`: "\"a\tb\u00e9\U0001F600\\ud83d x\\\"y/\"",
		`{"a":"b\n" 1}`: `{"a":"b\n" 1}`,
		`\n`:            `\n`,
	} {
		if got := searched(sent); got != want {
			t.Errorf("%s: %q, expected %q", sent, got, want)
		}
	}
}

func TestIndexedWords(t *testing.T) {
	long := "Ab" + strings.Repeat("c", 62) // 64 letters: only its parts are short enough
	for text, want := range map[string]string{
		"parseHTTPResponse2xx, Hello INFO": "parsehttpresponse2xx parse http response2xx hello info",
		`\nFoo bar\u2019s x`:               "nfoo foo bar u2019s",
		"caf\u00e9 iPhone aB":              "caf iphone phone ab",
		"x" + long:                         "",
		"dE" + long[2:]:                    "e" + long[2:],
	} {
		var got []string
		indexedWords(text, func(w string) { got = append(got, w) })
		if strings.Join(got, " ") != want {
			t.Errorf("%q: %q, expected %q", text, strings.Join(got, " "), want)
		}
	}
}

func TestPage(t *testing.T) {
	l := []hit{{9, "b"}, {9, "a"}, {7, "c"}, {5, "d"}, {5, "e"}}
	if got := page(l, 5, false); !slices.Equal(got, []string{"9|a", "9|b", "7|c", "5|-", "5|-"}) {
		t.Fatal(got)
	}
	if got := page(l, 6, true); !slices.Equal(got, []string{"9|-", "9|-", "7|c", "5|d", "5|e"}) {
		t.Fatal(got)
	}
	if got := page([]hit{{1, "a"}, {2, "b"}}, 9, false); got[0] != "not newest first" {
		t.Fatal(got)
	}
}

func TestPromRate(t *testing.T) {
	v := func(p point) float64 { return p.v }
	at := func(s, v float64) point { return point{t: int64(s * 1e9), v: v} }
	for _, x := range []struct {
		l    []point
		want float64
	}{
		// two points a minute apart: the increase over their distance
		{[]point{at(20, 600), at(80, 660)}, 1},
		// 59.5 s apart: 60 / 59.5
		{[]point{at(20, 600), at(79.5, 660)}, 60 / 59.5},
		// a fall counts the value after it
		{[]point{at(20, 600), at(80, 60)}, 1},
		// not extended to before the counter was zero: 30 in 60 s would be zero 20 s
		// before the first point, exactly at the edge of the window, so 1 s less
		{[]point{at(20, 9.5), at(80, 39.5)}, 30 * (60 + 19 + 40) / 60.0 / 120},
	} {
		if got, ok := promRate(x.l, v, 120*second); !ok || math.Abs(got-x.want) > 1e-12 {
			t.Errorf("%v: %v, expected %v", x.l, got, x.want)
		}
	}
	if _, ok := promRate([]point{at(80, 1)}, v, 120*second); ok {
		t.Error("one point has a rate")
	}
}

func TestCompare(t *testing.T) {
	same, of, single, worst := compare([]string{"a|0|1.0005", "b|0|2", "c|0|NaN"}, []string{"a|0|1", "b|0|2", "d|0|3"}, 1e-3)
	if same != 2 || of != 3 || single != 1 || worst < 4e-4 || worst > 6e-4 {
		t.Fatal(same, of, single, worst)
	}
}

// A statement whose connection breaks fails alone: the next one gets a new connection.
// One that the server refuses gives its message and leaves the connection usable.
func TestPGAfterAnError(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		for first := true; ; first = false {
			c, err := l.Accept()
			if err != nil {
				return
			}
			r := bufio.NewReader(c)
			skip := func() {
				var n [4]byte
				io.ReadFull(r, n[:])
				io.CopyN(io.Discard, r, int64(binary.BigEndian.Uint32(n[:]))-4)
			}
			const ready, refusal = "Z\x00\x00\x00\x05I", "SERROR\x00C53200\x00Mtoo large\x00\x00"
			statement := func() {
				r.ReadByte()
				skip()
			}
			skip()
			io.WriteString(c, ready)
			statement()
			if !first {
				io.WriteString(c, "E\x00\x00\x00"+string(rune(len(refusal)+4))+refusal+ready)
				statement()
				io.WriteString(c, ready)
			}
			c.Close()
		}
	}()
	p, err := dialPG(l.Addr().String(), "public")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := p.query("SELECT 1"); err == nil {
		t.Error("the statement on the broken connection has no error")
	}
	if _, _, _, err := p.query("SELECT 2"); err == nil || err.Error() != "too large (code 53200)" {
		t.Errorf("the refused statement: %v", err)
	}
	if _, _, _, err := p.query("SELECT 3"); err != nil {
		t.Errorf("the statement after it: %v", err)
	}
}

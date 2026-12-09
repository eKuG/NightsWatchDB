package main

import "testing"

func canonOf(t *testing.T, s string) string {
	t.Helper()
	v, err := parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return canon(v, 1, false, lvlAttrs)
}

func TestCanon(t *testing.T) {
	// a repeated key is kept: the entries are a multiset, in any order
	if canonOf(t, `{"a":1,"b":2,"a":3}`) != canonOf(t, `{"a":3,"a":1,"b":2}`) {
		t.Error("the same entries in another order differ")
	}
	if canonOf(t, `{"a":1,"a":3}`) == canonOf(t, `{"a":3}`) {
		t.Error("a repeated key was reduced to its last value")
	}
	if canonOf(t, `{"a":1,"a":1}`) == canonOf(t, `{"a":1}`) {
		t.Error("a repeated entry was reduced to one")
	}
	// the JSON the server writes tells an int from a double by its text
	if canonOf(t, `{"a":1}`) == canonOf(t, `{"a":1.0}`) {
		t.Error("an int and a double look alike")
	}
}

func TestDropOnA(t *testing.T) {
	v, _ := parse(`{"":1,"b":null,"c":2,"m":{"":3,"n":null}}`)
	w, _ := parse(`{"c":2,"m":{"":3,"n":null}}`)
	// side A loses the empty key and the unset value of the attribute list,
	// not those nested in a value
	if canon(v, 0, false, lvlAttrs) != canon(w, 1, false, lvlAttrs) {
		t.Error("side A did not drop the empty key and unset value of the list, or dropped nested ones")
	}
	if canon(v, 1, false, lvlAttrs) == canon(w, 1, false, lvlAttrs) {
		t.Error("side B dropped something")
	}
}

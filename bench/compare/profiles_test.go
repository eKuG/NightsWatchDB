package main

import (
	"slices"
	"testing"
)

func TestNodePathsIgnoreSiblingOrderButNotPlace(t *testing.T) {
	type n struct {
		parent      int
		label       string
		total, self int64
	}
	paths := func(tree []n) []string {
		p, err := nodePaths(len(tree), func(i int) (int, string, int64, int64) {
			return tree[i].parent, tree[i].label, tree[i].total, tree[i].self
		})
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	a := paths([]n{{-1, "all", 3, 0}, {0, "a", 1, 1}, {0, "b", 2, 2}})
	if !slices.Equal(a, paths([]n{{-1, "all", 3, 0}, {0, "b", 2, 2}, {0, "a", 1, 1}})) {
		t.Error("the order of siblings must not matter")
	}
	if slices.Equal(a, paths([]n{{-1, "all", 3, 0}, {0, "a", 1, 1}, {1, "b", 2, 2}})) {
		t.Error("a node under another parent must differ")
	}
}

func TestTreeInvariantsNameACutThatLosesValue(t *testing.T) {
	good := &flame{Names: []string{"all", "a", "other"}, Nodes: [][4]int64{{-1, 0, 5, 0}, {0, 1, 3, 3}, {0, 2, 2, 2}}, Total: 5}
	if bad := treeInvariants(good, 2, 4, 5); bad != nil {
		t.Error(bad)
	}
	good.Nodes = good.Nodes[:2]
	if treeInvariants(good, 2, 4, 5) == nil {
		t.Error("a root whose children do not add up must be named")
	}
}

package policy

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestFilterKeys_FieldOnLogicalNodeIsNotConjunctive(t *testing.T) {
	eq := func(f string) core.FilterNode {
		return core.FilterNode{Op: core.FilterOpEq, Field: f, Values: []core.FilterValue{core.NewStringFilterValue("x")}}
	}
	for name, root := range map[string]core.FilterNode{
		"empty AND with field":  {Op: core.FilterOpAnd, Field: "region"},
		"OR with field":         {Op: core.FilterOpOr, Field: "region", Children: []core.FilterNode{eq("id"), eq("name")}},
		"unspecified under AND": {Op: core.FilterOpAnd, Children: []core.FilterNode{eq("id"), {Field: "region"}}},
		"NOT with field":        {Op: core.FilterOpNot, Field: "region", Children: []core.FilterNode{eq("id")}},
	} {
		if v, ok := FilterKeys(root)["region"]; ok && filterConstrains(v) {
			t.Errorf("%s: region counted as constraining (%q)", name, v)
		}
	}
	if v := FilterKeys(core.FilterNode{Op: core.FilterOpAnd, Children: []core.FilterNode{eq("region")}})["region"]; !filterConstrains(v) || v == "" {
		t.Fatalf("a real leaf under AND must count, got %q", v)
	}
}

package snowflake

import (
	"context"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func TestBuildOp_DefensivelyCopiesColumns(t *testing.T) {
	cols := []string{"a", "b"}
	op := buildOp(policy.VerbRead, "src", "sch", "tbl", cols, nil, 0)
	if &op.Columns[0] == &cols[0] {
		t.Fatalf("Columns slice shares backing array with caller")
	}
}

func TestBuildOp_DefensivelyCopiesFilters(t *testing.T) {
	in := map[string]string{"k": "v"}
	op := buildOp(policy.VerbRead, "src", "sch", "tbl", nil, in, 0)
	op.Filters["k"] = "mutated"
	if in["k"] == "mutated" {
		t.Fatalf("Filters map shares backing storage with caller")
	}
}

func TestBuildOp_AssignsAllFields(t *testing.T) {
	op := buildOp(policy.VerbWrite, "src1", "sch1", "tbl1", []string{"c1"}, map[string]string{"k": "v"}, 1.5)
	if op.Verb != policy.VerbWrite {
		t.Errorf("Verb = %v", op.Verb)
	}
	if op.Source != "src1" || op.Schema != "sch1" || op.Table != "tbl1" {
		t.Errorf("scope = %+v", op)
	}
	if op.EstCredits != 1.5 {
		t.Errorf("EstCredits = %v", op.EstCredits)
	}
}

func TestCostCapFromDirectives_NilCapZero(t *testing.T) {
	cap := costCapFromDirectives(gateDirectives{})
	if cap != (base.CostCap{}) {
		t.Errorf("CostCap = %+v, want zero", cap)
	}
}

func TestCostCapFromDirectives_CreditsBound(t *testing.T) {
	cap := costCapFromDirectives(gateDirectives{
		CostCaps: &policy.CostCaps{SnowflakeCreditsPerDay: 2.5},
	})
	if cap.CreditsMax != 2.5 {
		t.Errorf("CreditsMax = %v, want 2.5", cap.CreditsMax)
	}
	if cap.BytesMax != 0 {
		t.Errorf("BytesMax = %v, want 0 (Snowflake bills credits)", cap.BytesMax)
	}
}

func TestQueryFilterKeys_NoFilterReturnsNil(t *testing.T) {
	if got := queryFilterKeys(core.Query{}); got != nil {
		t.Errorf("got %v, want nil", got)
	}
}

func TestQueryFilterKeys_LeafField(t *testing.T) {
	q := core.Query{Filter: core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpEq, Field: "tenant"}}}
	got := queryFilterKeys(q)
	if got["tenant"] != "<present>" {
		t.Errorf("got %v", got)
	}
}

func TestQueryFilterKeys_NestedChildren(t *testing.T) {
	q := core.Query{Filter: core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpAnd,
		Children: []core.FilterNode{
			{Op: core.FilterOpEq, Field: "a"},
			{Op: core.FilterOpEq, Field: "b"},
		},
	}}}
	got := queryFilterKeys(q)
	if got["a"] != "<present>" || got["b"] != "<present>" {
		t.Errorf("got %v", got)
	}
}

func TestRunGate_NilGateAllows(t *testing.T) {
	a := &SnowflakeAdapter{}
	allow, dir, err := a.runGate(context.Background(), policy.VerbRead, "", "tbl", nil, nil, 0)
	if !allow {
		t.Errorf("allow = false")
	}
	if dir.RowFilter.Root.Op != core.FilterOpUnspecified || len(dir.RedactColumns) != 0 || dir.CostCaps != nil {
		t.Errorf("directives = %+v, want empty", dir)
	}
	if err != nil {
		t.Errorf("err = %v", err)
	}
}

func TestResolveDirectives_NilServiceReturnsEmpty(t *testing.T) {
	got, err := resolveDirectives(nil, policy.Caller{}, policy.Operation{})
	if got.RowFilter.Root.Op != core.FilterOpUnspecified || got.CostCaps != nil || len(got.RedactColumns) != 0 {
		t.Errorf("got %+v, want empty", got)
	}
	if err != nil {
		t.Errorf("err = %v, want nil", err)
	}
}

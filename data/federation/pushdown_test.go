package federation

import (
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestNarrow_PushesKnownFieldsResidualForeign(t *testing.T) {
	obj := core.SchemaObject{Name: "tickets", Columns: []core.SchemaColumn{{Name: "status"}, {Name: "cust_id"}}}
	tgt := Target{Source: "zendesk", Object: "tickets", Predicates: core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpAnd, Children: []core.FilterNode{
			{Op: core.FilterOpEq, Field: "status", Values: []core.FilterValue{core.NewStringFilterValue("open")}},
			{Op: core.FilterOpGt, Field: "meeting_date", Values: []core.FilterValue{core.NewStringFilterValue("2026-06-23")}},
		},
	}}}
	pushed, residual := narrow(tgt, obj)
	if pushed.Filter.Root.Op == core.FilterOpUnspecified {
		t.Fatal("known-field predicate must be pushed (not a full scan)")
	}
	if len(residual) != 1 || residual[0].Field != "meeting_date" {
		t.Fatalf("foreign-field predicate must be residual, got %+v", residual)
	}
	if pushed.Source != "zendesk" || pushed.Target != "tickets" || pushed.Operation != core.OperationSelect {
		t.Fatalf("pushed query mis-shaped: %+v", pushed)
	}
}

func TestNarrow_EmptyPredicates(t *testing.T) {
	obj := core.SchemaObject{Name: "tickets", Columns: []core.SchemaColumn{{Name: "status"}}}
	tgt := Target{Source: "zendesk", Object: "tickets"}
	pushed, residual := narrow(tgt, obj)
	if pushed.Filter.Root.Op != core.FilterOpUnspecified {
		t.Fatal("empty predicates must produce empty filter")
	}
	if len(residual) != 0 {
		t.Fatalf("empty predicates must produce no residual, got %+v", residual)
	}
	if pushed.Source != "zendesk" || pushed.Target != "tickets" || pushed.Operation != core.OperationSelect {
		t.Fatalf("pushed query mis-shaped: %+v", pushed)
	}
}

func TestNarrow_AllPushable_And(t *testing.T) {
	obj := core.SchemaObject{Name: "tickets", Columns: []core.SchemaColumn{{Name: "status"}, {Name: "cust_id"}}}
	tgt := Target{Source: "zendesk", Object: "tickets", Predicates: core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpAnd, Children: []core.FilterNode{
			{Op: core.FilterOpEq, Field: "status", Values: []core.FilterValue{core.NewStringFilterValue("open")}},
			{Op: core.FilterOpEq, Field: "cust_id", Values: []core.FilterValue{core.NewStringFilterValue("42")}},
		},
	}}}
	pushed, residual := narrow(tgt, obj)
	if pushed.Filter.Root.Op != core.FilterOpAnd || len(pushed.Filter.Root.Children) != 2 {
		t.Fatalf("all-known AND must be pushed intact (And root, 2 children), got %+v", pushed.Filter.Root)
	}
	if len(residual) != 0 {
		t.Fatalf("all-known AND must have no residual, got %+v", residual)
	}
}

func TestNarrow_OrWithForeign_WholeOrResidual(t *testing.T) {
	obj := core.SchemaObject{Name: "tickets", Columns: []core.SchemaColumn{{Name: "status"}}}
	tgt := Target{Source: "zendesk", Object: "tickets", Predicates: core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpOr, Children: []core.FilterNode{
			{Op: core.FilterOpEq, Field: "status", Values: []core.FilterValue{core.NewStringFilterValue("open")}},
			{Op: core.FilterOpEq, Field: "meeting_date", Values: []core.FilterValue{core.NewStringFilterValue("2026-06-23")}},
		},
	}}}
	pushed, residual := narrow(tgt, obj)
	if pushed.Filter.Root.Op != core.FilterOpUnspecified {
		t.Fatal("OR with a foreign child must not be pushed at all")
	}
	if len(residual) != 1 || residual[0].Op != core.FilterOpOr {
		t.Fatalf("whole OR node must be residual, got %+v", residual)
	}
}

func TestNarrow_NestedAnd_ForeignChildResidual(t *testing.T) {
	obj := core.SchemaObject{Name: "tickets", Columns: []core.SchemaColumn{{Name: "status"}}}
	tgt := Target{Source: "zendesk", Object: "tickets", Predicates: core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpAnd, Children: []core.FilterNode{
			{Op: core.FilterOpAnd, Children: []core.FilterNode{
				{Op: core.FilterOpEq, Field: "status", Values: []core.FilterValue{core.NewStringFilterValue("open")}},
			}},
			{Op: core.FilterOpGt, Field: "meeting_date", Values: []core.FilterValue{core.NewStringFilterValue("2026-06-23")}},
		},
	}}}
	pushed, residual := narrow(tgt, obj)
	if pushed.Filter.Root.Op != core.FilterOpEq || pushed.Filter.Root.Field != "status" {
		t.Fatalf("pushed root must collapse to the bare eq-status leaf, got %+v", pushed.Filter.Root)
	}
	if len(residual) != 1 || residual[0].Field != "meeting_date" {
		t.Fatalf("foreign leaf must be residual, got %+v", residual)
	}
}

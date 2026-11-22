package parcel

import (
	"reflect"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestNormalize_DoesNotMutateReceiver(t *testing.T) {
	original := AccessSet{
		{Source: "b"},
		{Source: "a"},
		{Source: "a"},
	}
	before := make(AccessSet, len(original))
	copy(before, original)

	normalized := original.Normalize()

	if !reflect.DeepEqual(original, before) {
		t.Fatalf("receiver mutated: got %+v, want %+v", original, before)
	}
	if len(normalized) != 2 {
		t.Fatalf("expected dedup to 2 entries, got %d: %+v", len(normalized), normalized)
	}
}

func TestUnion_OrderIndependentAndIdempotent(t *testing.T) {
	a := AccessSet{{Source: "a"}, {Source: "b"}}
	b := AccessSet{{Source: "b"}, {Source: "c"}}
	c := AccessSet{{Source: "c"}, {Source: "d"}}

	u1 := Union(a, b, c)
	u2 := Union(c, a, b)
	u3 := Union(b, c, a)

	if len(u1) != 4 {
		t.Fatalf("expected 4 distinct accesses after union+dedup, got %d: %+v", len(u1), u1)
	}
	if !reflect.DeepEqual(u1, u2) {
		t.Fatalf("union is not order-independent: %+v vs %+v", u1, u2)
	}
	if !reflect.DeepEqual(u1, u3) {
		t.Fatalf("union is not order-independent: %+v vs %+v", u1, u3)
	}

	if idempotent := Union(u1); !reflect.DeepEqual(u1, idempotent) {
		t.Fatalf("union is not idempotent: %+v vs %+v", u1, idempotent)
	}
}

func TestUnion_OrdersByFilterAndResidual(t *testing.T) {
	filterOpen := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpEq, Field: "status",
		Values: []core.FilterValue{core.NewStringFilterValue("open")},
	}}
	filterClosed := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpEq, Field: "status",
		Values: []core.FilterValue{core.NewStringFilterValue("closed")},
	}}

	t.Run("filter_only_difference", func(t *testing.T) {
		a1 := Access{Source: "s", Filter: filterOpen}
		a2 := Access{Source: "s", Filter: filterClosed}

		u1 := Union(AccessSet{a1, a2})
		u2 := Union(AccessSet{a2, a1})

		if len(u1) != 2 {
			t.Fatalf("expected 2 distinct accesses (differ only in Filter), got %d: %+v", len(u1), u1)
		}
		if !reflect.DeepEqual(u1, u2) {
			t.Fatalf("union ordering not deterministic across a Filter-only difference: %+v vs %+v", u1, u2)
		}
	})

	t.Run("residual_only_difference", func(t *testing.T) {
		residualGt := []core.FilterNode{{
			Op: core.FilterOpGt, Field: "total",
			Values: []core.FilterValue{core.NewInt64FilterValue(0)},
		}}
		residualLt := []core.FilterNode{{
			Op: core.FilterOpLt, Field: "total",
			Values: []core.FilterValue{core.NewInt64FilterValue(0)},
		}}

		a1 := Access{Source: "s", Residual: residualGt}
		a2 := Access{Source: "s", Residual: residualLt}

		u1 := Union(AccessSet{a1, a2})
		u2 := Union(AccessSet{a2, a1})

		if len(u1) != 2 {
			t.Fatalf("expected 2 distinct accesses (differ only in Residual), got %d: %+v", len(u1), u1)
		}
		if !reflect.DeepEqual(u1, u2) {
			t.Fatalf("union ordering not deterministic across a Residual-only difference: %+v vs %+v", u1, u2)
		}
	})
}

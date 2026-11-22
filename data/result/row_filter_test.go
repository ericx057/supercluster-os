package result

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestRowFilter_Name_IsCanonical(t *testing.T) {
	t.Parallel()
	if got := NewRowFilter().Name(); got != StageNameRowFilter {
		t.Fatalf("Name() = %q, want %q", got, StageNameRowFilter)
	}
}

func TestRowFilter_EmptyFilter_PassThrough(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	rows := []Row{
		{Columns: []Column{{Name: "n", Kind: KindString, Value: Value{StringVal: "a"}}}},
		{Columns: []Column{{Name: "n", Kind: KindString, Value: Value{StringVal: "b"}}}},
	}
	out, stats, err := f.Apply(context.Background(), rows, PolicyMeta{})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if !reflect.DeepEqual(out, rows) {
		t.Fatalf("rows mutated:\ngot=%#v\nwant=%#v", out, rows)
	}
	if stats.RowsDropped != 0 {
		t.Fatalf("RowsDropped = %d, want 0", stats.RowsDropped)
	}
}

func TestRowFilter_Apply_Eq_KeepsMatching(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	rows := stringRows("status", "open", "closed", "open")
	doc := core.FilterDoc{Root: core.FilterNode{
		Op:     core.FilterOpEq,
		Field:  "status",
		Values: []core.FilterValue{core.NewStringFilterValue("open")},
	}}
	out, stats, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("len(out) = %d, want 2", len(out))
	}
	if stats.RowsDropped != 1 {
		t.Fatalf("RowsDropped = %d, want 1", stats.RowsDropped)
	}
}

func TestRowFilter_Apply_Ne_DropsMatching(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	rows := stringRows("status", "open", "closed", "open")
	doc := core.FilterDoc{Root: core.FilterNode{
		Op:     core.FilterOpNe,
		Field:  "status",
		Values: []core.FilterValue{core.NewStringFilterValue("open")},
	}}
	out, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("len(out) = %d, want 1", len(out))
	}
}

func TestRowFilter_Apply_Int64_LtLeGtGe(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	makeRow := func(n int64) Row {
		return Row{Columns: []Column{{Name: "n", Kind: KindInt64, Value: Value{Int64Val: n}}}}
	}
	rows := []Row{makeRow(1), makeRow(2), makeRow(3)}
	cases := []struct {
		op   core.FilterOp
		v    int64
		want int
	}{
		{core.FilterOpLt, 3, 2},
		{core.FilterOpLe, 2, 2},
		{core.FilterOpGt, 1, 2},
		{core.FilterOpGe, 2, 2},
	}
	for _, c := range cases {
		c := c
		t.Run(c.op.String(), func(t *testing.T) {
			t.Parallel()
			doc := core.FilterDoc{Root: core.FilterNode{
				Op: c.op, Field: "n", Values: []core.FilterValue{core.NewInt64FilterValue(c.v)},
			}}
			out, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if len(out) != c.want {
				t.Fatalf("op %v -> len=%d, want %d", c.op, len(out), c.want)
			}
		})
	}
}

func TestRowFilter_Apply_Float64Comparisons(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	mk := func(x float64) Row {
		return Row{Columns: []Column{{Name: "x", Kind: KindFloat64, Value: Value{Float64Val: x}}}}
	}
	rows := []Row{mk(1.0), mk(2.5), mk(3.5)}
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpGt, Field: "x", Values: []core.FilterValue{core.NewFloat64FilterValue(2.0)},
	}}
	out, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("len(out) = %d, want 2", len(out))
	}
}

func TestRowFilter_Apply_TimeComparison(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	mk := func(d time.Duration) Row {
		return Row{Columns: []Column{{Name: "t", Kind: KindTime, Value: Value{TimeVal: base.Add(d)}}}}
	}
	rows := []Row{mk(0), mk(time.Hour), mk(2 * time.Hour)}
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpGe, Field: "t", Values: []core.FilterValue{core.NewTimeFilterValue(base.Add(time.Hour))},
	}}
	out, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("len(out) = %d, want 2", len(out))
	}
}

func TestRowFilter_Apply_In_KeepsMembers(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	rows := stringRows("k", "a", "b", "c", "d")
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpIn, Field: "k",
		Values: []core.FilterValue{
			core.NewStringFilterValue("a"),
			core.NewStringFilterValue("c"),
		},
	}}
	out, stats, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("len(out) = %d, want 2", len(out))
	}
	if stats.RowsDropped != 2 {
		t.Fatalf("RowsDropped = %d, want 2", stats.RowsDropped)
	}
}

func TestRowFilter_Apply_NotIn_DropsMembers(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	rows := stringRows("k", "a", "b", "c")
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpNotIn, Field: "k",
		Values: []core.FilterValue{core.NewStringFilterValue("b")},
	}}
	out, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("len(out) = %d, want 2", len(out))
	}
}

func TestRowFilter_Apply_And_AllMustHold(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	rows := []Row{
		{Columns: []Column{
			{Name: "a", Kind: KindInt64, Value: Value{Int64Val: 1}},
			{Name: "b", Kind: KindString, Value: Value{StringVal: "x"}},
		}},
		{Columns: []Column{
			{Name: "a", Kind: KindInt64, Value: Value{Int64Val: 1}},
			{Name: "b", Kind: KindString, Value: Value{StringVal: "y"}},
		}},
		{Columns: []Column{
			{Name: "a", Kind: KindInt64, Value: Value{Int64Val: 2}},
			{Name: "b", Kind: KindString, Value: Value{StringVal: "x"}},
		}},
	}
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpAnd,
		Children: []core.FilterNode{
			{Op: core.FilterOpEq, Field: "a", Values: []core.FilterValue{core.NewInt64FilterValue(1)}},
			{Op: core.FilterOpEq, Field: "b", Values: []core.FilterValue{core.NewStringFilterValue("x")}},
		},
	}}
	out, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("len(out) = %d, want 1", len(out))
	}
}

func TestRowFilter_Apply_Or_AnyMustHold(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	rows := stringRows("k", "a", "b", "c")
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpOr,
		Children: []core.FilterNode{
			{Op: core.FilterOpEq, Field: "k", Values: []core.FilterValue{core.NewStringFilterValue("a")}},
			{Op: core.FilterOpEq, Field: "k", Values: []core.FilterValue{core.NewStringFilterValue("c")}},
		},
	}}
	out, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("len(out) = %d, want 2", len(out))
	}
}

func TestRowFilter_Apply_Not_NegatesChild(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	rows := stringRows("k", "a", "b", "a")
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpNot,
		Children: []core.FilterNode{
			{Op: core.FilterOpEq, Field: "k", Values: []core.FilterValue{core.NewStringFilterValue("a")}},
		},
	}}
	out, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("len(out) = %d, want 1", len(out))
	}
}

func TestRowFilter_Apply_Exists_TruthOnNonNull(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	rows := []Row{
		{Columns: []Column{{Name: "x", Kind: KindString, Value: Value{StringVal: "v"}}}},
		{Columns: []Column{{Name: "x", Kind: KindNull, Value: Value{IsNull: true}}}},
		{Columns: []Column{{Name: "y", Kind: KindString, Value: Value{StringVal: "v"}}}},
	}
	doc := core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpExists, Field: "x"}}
	out, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("len(out) = %d, want 1", len(out))
	}
}

func TestRowFilter_Apply_Regex(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	rows := stringRows("k", "alice", "bob", "alex")
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpRegex, Field: "k", Values: []core.FilterValue{core.NewStringFilterValue("^al")},
	}}
	out, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("len(out) = %d, want 2", len(out))
	}
}

func TestRowFilter_Apply_Regex_InvalidPattern_ReturnsTypedError(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpRegex, Field: "k", Values: []core.FilterValue{core.NewStringFilterValue("(?<bad>")},
	}}
	_, _, err := f.Apply(context.Background(), stringRows("k", "x"), PolicyMeta{RowFilter: doc})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.INVALID_QUERY {
		t.Fatalf("err = %v, want INVALID_QUERY", err)
	}
}

func TestRowFilter_Apply_Between_InclusiveRange(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	mk := func(n int64) Row {
		return Row{Columns: []Column{{Name: "n", Kind: KindInt64, Value: Value{Int64Val: n}}}}
	}
	rows := []Row{mk(1), mk(2), mk(3), mk(4)}
	doc := core.FilterDoc{Root: core.FilterNode{
		Op:    core.FilterOpBetween,
		Field: "n",
		Values: []core.FilterValue{
			core.NewInt64FilterValue(2),
			core.NewInt64FilterValue(3),
		},
	}}
	out, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("len(out) = %d, want 2", len(out))
	}
}

func TestRowFilter_Apply_MissingField_DropsRow(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	rows := []Row{
		{Columns: []Column{{Name: "a", Kind: KindString, Value: Value{StringVal: "v"}}}},
	}
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpEq, Field: "missing", Values: []core.FilterValue{core.NewStringFilterValue("v")},
	}}
	out, stats, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 0 {
		t.Fatalf("len(out) = %d, want 0", len(out))
	}
	if stats.RowsDropped != 1 {
		t.Fatalf("RowsDropped = %d, want 1", stats.RowsDropped)
	}
}

func TestRowFilter_Apply_BytesProcessed_CountsIncomingRowBytes(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	rows := stringRows("k", "abc", "defg")
	_, stats, err := f.Apply(context.Background(), rows, PolicyMeta{})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if stats.BytesProcessed != 7 {
		t.Fatalf("BytesProcessed = %d, want 7", stats.BytesProcessed)
	}
}

func TestRowFilter_Apply_DoesNotMutateInputRows(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	rows := stringRows("k", "a", "b")
	snap := []Row{rows[0].Copy(), rows[1].Copy()}
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpEq, Field: "k", Values: []core.FilterValue{core.NewStringFilterValue("a")},
	}}
	if _, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if !reflect.DeepEqual(rows, snap) {
		t.Fatalf("input rows mutated")
	}
}

func TestRowFilter_Apply_UnknownOp_ReturnsTypedError(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	doc := core.FilterDoc{Root: core.FilterNode{Op: core.FilterOp(999), Field: "k"}}
	_, _, err := f.Apply(context.Background(), stringRows("k", "x"), PolicyMeta{RowFilter: doc})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.INVALID_QUERY {
		t.Fatalf("err = %v, want INVALID_QUERY", err)
	}
}

func TestRowFilter_Apply_ContextCancel_ReturnsContextErr(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err := f.Apply(ctx, stringRows("k", "x"), PolicyMeta{})
	if err == nil {
		t.Fatal("expected ctx error, got nil")
	}
}

func TestRowFilter_Apply_EmptyInput_NoError(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	out, stats, err := f.Apply(context.Background(), nil, PolicyMeta{})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 0 {
		t.Fatalf("out = %v, want empty", out)
	}
	if stats.RowsDropped != 0 || stats.BytesProcessed != 0 {
		t.Fatalf("stats = %+v, want zero", stats)
	}
}

func TestRowFilter_Apply_KindMismatch_TreatedAsFalse(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	rows := []Row{
		{Columns: []Column{{Name: "n", Kind: KindInt64, Value: Value{Int64Val: 1}}}},
	}
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpEq, Field: "n", Values: []core.FilterValue{core.NewStringFilterValue("1")},
	}}
	out, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 0 {
		t.Fatalf("kind-mismatch should not match; got %d rows", len(out))
	}
}

func TestRowFilter_Apply_BoolEq(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	rows := []Row{
		{Columns: []Column{{Name: "ok", Kind: KindBool, Value: Value{BoolVal: true}}}},
		{Columns: []Column{{Name: "ok", Kind: KindBool, Value: Value{BoolVal: false}}}},
	}
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpEq, Field: "ok", Values: []core.FilterValue{core.NewBoolFilterValue(true)},
	}}
	out, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 1 || !out[0].Columns[0].Value.BoolVal {
		t.Fatalf("bool filter wrong: %+v", out)
	}
}

func TestRowFilter_Apply_BytesEq(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	rows := []Row{
		{Columns: []Column{{Name: "b", Kind: KindBytes, Value: Value{BytesVal: []byte{1, 2, 3}}}}},
		{Columns: []Column{{Name: "b", Kind: KindBytes, Value: Value{BytesVal: []byte{4, 5}}}}},
	}
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpEq, Field: "b", Values: []core.FilterValue{core.NewBytesFilterValue([]byte{1, 2, 3})},
	}}
	out, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("len(out) = %d, want 1", len(out))
	}
}

func TestRowFilter_Apply_TimeEq(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	tA := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	tB := time.Date(2026, 5, 2, 0, 0, 0, 0, time.UTC)
	rows := []Row{
		{Columns: []Column{{Name: "t", Kind: KindTime, Value: Value{TimeVal: tA}}}},
		{Columns: []Column{{Name: "t", Kind: KindTime, Value: Value{TimeVal: tB}}}},
	}
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpEq, Field: "t", Values: []core.FilterValue{core.NewTimeFilterValue(tA)},
	}}
	out, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("len(out) = %d, want 1", len(out))
	}
}

func TestRowFilter_Apply_StringOrdering(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	rows := stringRows("k", "alpha", "beta", "gamma")
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpLt, Field: "k", Values: []core.FilterValue{core.NewStringFilterValue("gamma")},
	}}
	out, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("len(out) = %d, want 2", len(out))
	}
}

func TestRowFilter_Apply_FloatOrdering_AllOps(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	mk := func(x float64) Row {
		return Row{Columns: []Column{{Name: "x", Kind: KindFloat64, Value: Value{Float64Val: x}}}}
	}
	rows := []Row{mk(1.0), mk(2.0), mk(3.0)}
	for _, c := range []struct {
		op   core.FilterOp
		v    float64
		want int
	}{
		{core.FilterOpLt, 3.0, 2},
		{core.FilterOpLe, 2.0, 2},
		{core.FilterOpGe, 2.0, 2},
	} {
		c := c
		t.Run(c.op.String(), func(t *testing.T) {
			t.Parallel()
			doc := core.FilterDoc{Root: core.FilterNode{
				Op: c.op, Field: "x", Values: []core.FilterValue{core.NewFloat64FilterValue(c.v)},
			}}
			out, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if len(out) != c.want {
				t.Fatalf("len(out) = %d, want %d", len(out), c.want)
			}
		})
	}
}

func TestRowFilter_Apply_TimeOrdering_AllOps(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	mk := func(d time.Duration) Row {
		return Row{Columns: []Column{{Name: "t", Kind: KindTime, Value: Value{TimeVal: base.Add(d)}}}}
	}
	rows := []Row{mk(0), mk(time.Hour), mk(2 * time.Hour)}
	for _, c := range []struct {
		op   core.FilterOp
		off  time.Duration
		want int
	}{
		{core.FilterOpLt, 2 * time.Hour, 2},
		{core.FilterOpLe, time.Hour, 2},
		{core.FilterOpGt, 0, 2},
	} {
		c := c
		t.Run(c.op.String(), func(t *testing.T) {
			t.Parallel()
			doc := core.FilterDoc{Root: core.FilterNode{
				Op: c.op, Field: "t", Values: []core.FilterValue{core.NewTimeFilterValue(base.Add(c.off))},
			}}
			out, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if len(out) != c.want {
				t.Fatalf("len(out) = %d, want %d", len(out), c.want)
			}
		})
	}
}

func TestRowFilter_Apply_NullColumn_DropsRow(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	rows := []Row{
		{Columns: []Column{{Name: "v", Kind: KindNull, Value: Value{IsNull: true}}}},
	}
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpEq, Field: "v", Values: []core.FilterValue{core.NewStringFilterValue("x")},
	}}
	out, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 0 {
		t.Fatalf("len(out) = %d, want 0", len(out))
	}
}

func TestRowFilter_Apply_ArityErrors(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	rows := stringRows("k", "x")
	cases := []struct {
		name string
		doc  core.FilterDoc
	}{
		{"eq_arity", core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpEq, Field: "k"}}},
		{"ne_arity", core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpNe, Field: "k"}}},
		{"order_arity", core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpLt, Field: "k"}}},
		{"between_arity", core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpBetween, Field: "k", Values: []core.FilterValue{core.NewInt64FilterValue(1)}}}},
		{"regex_arity", core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpRegex, Field: "k"}}},
		{"not_arity", core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpNot}}},
	}
	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			_, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: c.doc})
			if err == nil {
				t.Fatal("expected arity error, got nil")
			}
			ce, ok := err.(*core.Error)
			if !ok || ce.Code != core.INVALID_QUERY {
				t.Fatalf("err = %v, want INVALID_QUERY", err)
			}
		})
	}
}

func TestRowFilter_Apply_NotChild_Errors_Propagates(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	rows := stringRows("k", "x")
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpNot,
		Children: []core.FilterNode{
			{Op: core.FilterOpEq, Field: "k"},
		},
	}}
	_, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
	if err == nil {
		t.Fatal("expected child arity error to propagate, got nil")
	}
}

func TestRowFilter_Apply_And_Or_ChildErrors_Propagate(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	rows := stringRows("k", "x")
	for _, op := range []core.FilterOp{core.FilterOpAnd, core.FilterOpOr} {
		op := op
		t.Run(op.String(), func(t *testing.T) {
			t.Parallel()
			doc := core.FilterDoc{Root: core.FilterNode{
				Op: op,
				Children: []core.FilterNode{
					{Op: core.FilterOpEq, Field: "k"},
				},
			}}
			_, _, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
			if err == nil {
				t.Fatal("expected child error to propagate, got nil")
			}
		})
	}
}

func TestRowFilter_Apply_RegexOperandKind_NonString_ReturnsError(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpRegex, Field: "k", Values: []core.FilterValue{core.NewInt64FilterValue(7)},
	}}
	_, _, err := f.Apply(context.Background(), stringRows("k", "x"), PolicyMeta{RowFilter: doc})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestRowFilter_Apply_FilterKindMapping_FullCoverage(t *testing.T) {
	t.Parallel()
	cases := []struct {
		k    core.FilterKind
		want ColumnKind
	}{
		{core.FilterKindUnspecified, KindNull},
		{core.FilterKindNull, KindNull},
		{core.FilterKindString, KindString},
		{core.FilterKindInt64, KindInt64},
		{core.FilterKindFloat64, KindFloat64},
		{core.FilterKindBool, KindBool},
		{core.FilterKindBytes, KindBytes},
		{core.FilterKindTime, KindTime},
	}
	for _, c := range cases {
		c := c
		t.Run(c.k.String(), func(t *testing.T) {
			t.Parallel()
			if got := filterKindToColumnKind(c.k); got != c.want {
				t.Fatalf("k=%v -> %v, want %v", c.k, got, c.want)
			}
		})
	}
}

func TestRowFilter_Apply_InWithNoOperands_Drops(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	doc := core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpIn, Field: "k"}}
	out, stats, err := f.Apply(context.Background(), stringRows("k", "x", "y"), PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 0 {
		t.Fatalf("expected all dropped, got %d", len(out))
	}
	if stats.RowsDropped != 2 {
		t.Fatalf("RowsDropped = %d, want 2", stats.RowsDropped)
	}
}

func stringRows(name string, values ...string) []Row {
	rows := make([]Row, len(values))
	for i, v := range values {
		rows[i] = Row{Columns: []Column{{Name: name, Kind: KindString, Value: Value{StringVal: v}}}}
	}
	return rows
}

func TestRowFilter_Regex_OversizePatternRejected(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	oversize := strings.Repeat("a", defaultMaxRegexPatternLen+1)
	doc := core.FilterDoc{Root: core.FilterNode{
		Op:     core.FilterOpRegex,
		Field:  "k",
		Values: []core.FilterValue{core.NewStringFilterValue(oversize)},
	}}
	_, _, err := f.Apply(context.Background(), stringRows("k", "x"), PolicyMeta{RowFilter: doc})
	if err == nil {
		t.Fatal("expected error for oversize pattern, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.INVALID_QUERY {
		t.Fatalf("err = %v, want INVALID_QUERY *core.Error", err)
	}
	if ce.Message != "filter_regex_too_long" {
		t.Errorf("Message = %q, want %q", ce.Message, "filter_regex_too_long")
	}

	atLimit := strings.Repeat("a", defaultMaxRegexPatternLen)
	docOK := core.FilterDoc{Root: core.FilterNode{
		Op:     core.FilterOpRegex,
		Field:  "k",
		Values: []core.FilterValue{core.NewStringFilterValue(atLimit)},
	}}
	if _, _, err := f.Apply(context.Background(), stringRows("k", "x"), PolicyMeta{RowFilter: docOK}); err != nil {
		t.Errorf("at-limit pattern rejected: %v", err)
	}
}

func TestRowFilter_Regex_CompiledOncePerApply(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	doc := core.FilterDoc{Root: core.FilterNode{
		Op:     core.FilterOpRegex,
		Field:  "k",
		Values: []core.FilterValue{core.NewStringFilterValue(`^a+$`)},
	}}
	rows := stringRows("k", "a", "aa", "aaa", "b", "aaaa")
	out, stats, err := f.Apply(context.Background(), rows, PolicyMeta{RowFilter: doc})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 4 {
		t.Errorf("len(out) = %d, want 4 (a, aa, aaa, aaaa)", len(out))
	}
	if stats.RowsDropped != 1 {
		t.Errorf("RowsDropped = %d, want 1", stats.RowsDropped)
	}
}

func TestRowFilter_Regex_InvalidPatternReturnsTypedError(t *testing.T) {
	t.Parallel()
	f := NewRowFilter()
	doc := core.FilterDoc{Root: core.FilterNode{
		Op:     core.FilterOpRegex,
		Field:  "k",
		Values: []core.FilterValue{core.NewStringFilterValue("[unclosed")},
	}}
	_, _, err := f.Apply(context.Background(), stringRows("k", "x"), PolicyMeta{RowFilter: doc})
	if err == nil {
		t.Fatal("expected error for invalid pattern, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.INVALID_QUERY {
		t.Fatalf("err = %v, want INVALID_QUERY *core.Error", err)
	}
	if ce.Message != "filter_regex_invalid" {
		t.Errorf("Message = %q, want %q", ce.Message, "filter_regex_invalid")
	}
}

func caseTwinRow(upper, lower string) Row {
	return Row{Columns: []Column{
		{Name: "Class", Kind: KindString, Value: Value{StringVal: upper}},
		{Name: "class", Kind: KindString, Value: Value{StringVal: lower}},
	}}
}

func TestRowFilter_Apply_ExactNameBeatsCaseVariant(t *testing.T) {
	t.Parallel()
	doc := core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpNot, Children: []core.FilterNode{{
		Op: core.FilterOpEq, Field: "class", Values: []core.FilterValue{core.NewStringFilterValue("restricted")},
	}}}}
	out, _, err := NewRowFilter().Apply(context.Background(), []Row{caseTwinRow("public", "restricted")}, PolicyMeta{RowFilter: doc})
	if err != nil || len(out) != 0 {
		t.Fatalf("out = %d rows, err = %v; want the exact-name column to decide and drop the row", len(out), err)
	}
	if out, _, _ := NewRowFilter().Apply(context.Background(), []Row{caseTwinRow("restricted", "public")}, PolicyMeta{RowFilter: doc}); len(out) != 1 {
		t.Fatalf("out = %d rows; the lowercase column says public, want the row kept", len(out))
	}
}

func TestRowFilter_Apply_AmbiguousCaseVariantsRefuse(t *testing.T) {
	t.Parallel()
	doc := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpEq, Field: "CLASS", Values: []core.FilterValue{core.NewStringFilterValue("public")},
	}}
	_, _, err := NewRowFilter().Apply(context.Background(), []Row{caseTwinRow("public", "restricted")}, PolicyMeta{RowFilter: doc})
	if ce, ok := err.(*core.Error); !ok || ce.Code != core.INVALID_QUERY {
		t.Fatalf("err = %v, want INVALID_QUERY ambiguous_column", err)
	}
}

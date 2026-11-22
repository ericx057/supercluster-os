package quality

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestEngineProfilePushdown(t *testing.T) {
	src := &fakeSource{
		mode: ModePushdown,
		aggs: []ColumnAgg{{Column: "email", TotalRows: 100, NullCount: 10, Distinct: 90, InvalidCount: 5}},
		groups: []TupleGroups{
			{Columns: []string{"email"}, TotalRows: 100, DistinctTuples: 90, DuplicateGroups: 5, DuplicateRows: 10},
		},
	}
	spec := ProfileSpec{
		Object:    "users",
		Columns:   []ColumnSpec{{Name: "email", Thresholds: Thresholds{MaxNullRate: 0.05, MaxInvalidRate: 0.01, MaxDuplicateRate: 0.05}}},
		KeyTuples: [][]string{{"email"}},
	}
	got, err := NewEngine().Profile(context.Background(), src, spec, nil)
	if err != nil {
		t.Fatalf("profile: %v", err)
	}
	if len(got) != 5 {
		t.Fatalf("metrics = %d, want 5", len(got))
	}
	for _, m := range got {
		if m.Estimated {
			t.Errorf("pushdown metric wrongly marked estimated: %+v", m)
		}
		if err := m.Validate(); err != nil {
			t.Errorf("invalid metric %+v: %v", m, err)
		}
	}
}

func TestEngineEstimateMarksEstimated(t *testing.T) {
	src := &fakeSource{
		mode: ModeEstimate,
		aggs: []ColumnAgg{{Column: "x", TotalRows: 100, NullCount: 1, Estimated: true, SampleSize: 100}},
	}
	got, err := NewEngine().Profile(context.Background(), src, ProfileSpec{Object: "o", Columns: []ColumnSpec{{Name: "x"}}}, nil)
	if err != nil {
		t.Fatalf("profile: %v", err)
	}
	for _, m := range got {
		if !m.Estimated {
			t.Errorf("estimate-mode metric not marked estimated: %+v", m)
		}
	}
}

func TestEngineRedactionGatesDistribution(t *testing.T) {
	src := &fakeSource{
		mode: ModePushdown,
		aggs: []ColumnAgg{{Column: "salary", TotalRows: 100, HasNumeric: true, Min: 1, Max: 9}},
	}
	red := map[string]core.RedactionRule{"salary": core.RedactionHash}
	got, err := NewEngine().Profile(context.Background(), src, ProfileSpec{Object: "o", Columns: []ColumnSpec{{Name: "salary"}}}, red)
	if err != nil {
		t.Fatalf("profile: %v", err)
	}
	for _, m := range got {
		if m.Family == FamilyDistribution {
			if _, ok := m.Detail["min"]; ok {
				t.Error("redacted column leaked min through engine")
			}
		}
	}
}

func TestEngineProfileConsistency(t *testing.T) {
	src := &fakeSource{
		mode: ModePushdown,
		invs: []InvariantViolation{{Invariant: "ship_date >= order_date", Violations: 3, TotalRows: 300}},
	}
	spec := ProfileSpec{Object: "orders", Invariants: []string{"ship_date >= order_date"}}
	got, err := NewEngine().Profile(context.Background(), src, spec, nil)
	if err != nil {
		t.Fatalf("profile: %v", err)
	}
	var found bool
	for _, m := range got {
		if m.Family == FamilyConsistency {
			found = true
			if m.Object != "orders" || m.Severity != SeverityFail || m.Label != "ship_date >= order_date" {
				t.Errorf("consistency metric = %+v", m)
			}
		}
	}
	if !found {
		t.Error("consistency family not produced from spec.Invariants")
	}
}

func TestWithMaxKeyArityOption(t *testing.T) {
	e := NewEngine(WithMaxKeyArity(5))
	if e.maxKeyArity != 5 {
		t.Errorf("maxKeyArity = %d, want 5", e.maxKeyArity)
	}
	e2 := NewEngine(WithMaxKeyArity(0))
	if e2.maxKeyArity != defaultMaxKeyArity {
		t.Errorf("zero arity: maxKeyArity = %d, want %d", e2.maxKeyArity, defaultMaxKeyArity)
	}
}

func TestNewEngineNilOption(t *testing.T) {
	e := NewEngine(nil)
	if e == nil {
		t.Fatal("NewEngine(nil) returned nil")
	}
}

func TestEngineProfileNilSrc(t *testing.T) {
	_, err := NewEngine().Profile(context.Background(), nil, ProfileSpec{Object: "o"}, nil)
	if err == nil {
		t.Fatal("nil source: Profile() = nil error, want INVALID_QUERY")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Errorf("want INVALID_QUERY, got %v", err)
	}
}

func TestEngineProfileEmptyObject(t *testing.T) {
	src := &fakeSource{mode: ModePushdown}
	_, err := NewEngine().Profile(context.Background(), src, ProfileSpec{Object: ""}, nil)
	if err == nil {
		t.Fatal("empty object: Profile() = nil error, want INVALID_QUERY")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Errorf("want INVALID_QUERY, got %v", err)
	}
}

func TestEngineProfileAggregateError(t *testing.T) {
	aggErr := core.New(core.INVALID_QUERY, "agg failed")
	src := &fakeSource{mode: ModePushdown, aggErr: aggErr}
	_, err := NewEngine().Profile(context.Background(), src, ProfileSpec{Object: "o", Columns: []ColumnSpec{{Name: "c"}}}, nil)
	if err == nil {
		t.Fatal("aggregate error must propagate")
	}
}

func TestEngineProfileGroupError(t *testing.T) {
	grpErr := core.New(core.INVALID_QUERY, "group failed")
	src := &fakeSource{
		mode:   ModePushdown,
		aggs:   []ColumnAgg{{Column: "c", TotalRows: 10}},
		grpErr: grpErr,
	}
	spec := ProfileSpec{Object: "o", Columns: []ColumnSpec{{Name: "c"}}, KeyTuples: [][]string{{"c"}}}
	_, err := NewEngine().Profile(context.Background(), src, spec, nil)
	if err == nil {
		t.Fatal("group error must propagate")
	}
}

func TestEngineProfileInvariantError(t *testing.T) {
	invErr := core.New(core.INVALID_QUERY, "inv failed")
	src := &fakeSource{mode: ModePushdown, invErr: invErr}
	spec := ProfileSpec{Object: "o", Invariants: []string{"a > b"}}
	_, err := NewEngine().Profile(context.Background(), src, spec, nil)
	if err == nil {
		t.Fatal("invariant error must propagate")
	}
}

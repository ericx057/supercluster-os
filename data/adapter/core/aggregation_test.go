package core_test

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestAggregationOp_String(t *testing.T) {
	t.Parallel()
	cases := []struct {
		op   core.AggregationOp
		want string
	}{
		{core.AggregationOpUnspecified, "unspecified"},
		{core.AggregationOpMatch, "match"},
		{core.AggregationOpProject, "project"},
		{core.AggregationOpGroup, "group"},
		{core.AggregationOpSort, "sort"},
		{core.AggregationOpLimit, "limit"},
		{core.AggregationOpSkip, "skip"},
		{core.AggregationOpUnwind, "unwind"},
		{core.AggregationOpAddFields, "add_fields"},
		{core.AggregationOpCount, "count"},
		{core.AggregationOp(9999), "unspecified"},
	}
	for _, c := range cases {
		got := c.op.String()
		if got != c.want {
			t.Errorf("AggregationOp(%d).String() = %q; want %q", int(c.op), got, c.want)
		}
	}
}

func TestAggregationStage_Zero_RedactsFilterValues(t *testing.T) {
	t.Parallel()
	stage := core.AggregationStage{
		Op:    core.AggregationOpMatch,
		Field: "user_id",
		Values: map[string]core.FilterValue{
			"user_id": core.NewStringFilterValue("super-secret-id"),
			"amount":  core.NewInt64FilterValue(42),
		},
	}
	b, err := json.Marshal(stage)
	if err != nil {
		t.Fatalf("json.Marshal(AggregationStage): %v", err)
	}
	js := string(b)
	if strings.Contains(js, "super-secret-id") {
		t.Errorf("plaintext string operand leaked into AggregationStage JSON: %s", js)
	}
	if strings.Contains(js, "42") {
		t.Errorf("plaintext int operand leaked into AggregationStage JSON: %s", js)
	}
	if !strings.Contains(js, `"op":"match"`) {
		t.Errorf("canonical operator name missing from JSON: %s", js)
	}
	if !strings.Contains(js, `"redacted":true`) {
		t.Errorf("FilterValue redaction marker missing from JSON: %s", js)
	}
}

func TestAggregation_JSONRoundTrip_PreservesMetadata(t *testing.T) {
	t.Parallel()
	orig := core.Aggregation{
		Source: "orders",
		Target: "orders_by_country",
		Stages: []core.AggregationStage{
			{
				Op:        core.AggregationOpSort,
				Field:     "amount",
				Direction: core.SortDesc,
			},
			{
				Op: core.AggregationOpLimit,
				N:  100,
			},
			{
				Op: core.AggregationOpMatch,
				Values: map[string]core.FilterValue{
					"country": core.NewStringFilterValue("CA"),
				},
			},
		},
		Deadline:    5 * time.Second,
		Consistency: core.ConsistencyStrong,
	}
	b, err := json.Marshal(orig)
	if err != nil {
		t.Fatalf("json.Marshal(Aggregation): %v", err)
	}
	var got core.Aggregation
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatalf("json.Unmarshal(Aggregation): %v", err)
	}
	if got.Source != orig.Source {
		t.Errorf("Source = %q; want %q", got.Source, orig.Source)
	}
	if got.Target != orig.Target {
		t.Errorf("Target = %q; want %q", got.Target, orig.Target)
	}
	if got.Deadline != orig.Deadline {
		t.Errorf("Deadline = %v; want %v", got.Deadline, orig.Deadline)
	}
	if got.Consistency != orig.Consistency {
		t.Errorf("Consistency = %v; want %v", got.Consistency, orig.Consistency)
	}
	if len(got.Stages) != len(orig.Stages) {
		t.Fatalf("Stages len = %d; want %d", len(got.Stages), len(orig.Stages))
	}
	if got.Stages[0].Op != core.AggregationOpSort {
		t.Errorf("Stages[0].Op = %v; want Sort", got.Stages[0].Op)
	}
	if got.Stages[0].Field != "amount" {
		t.Errorf("Stages[0].Field = %q; want amount", got.Stages[0].Field)
	}
	if got.Stages[0].Direction != core.SortDesc {
		t.Errorf("Stages[0].Direction = %v; want SortDesc", got.Stages[0].Direction)
	}
	if got.Stages[1].Op != core.AggregationOpLimit {
		t.Errorf("Stages[1].Op = %v; want Limit", got.Stages[1].Op)
	}
	if got.Stages[1].N != 100 {
		t.Errorf("Stages[1].N = %d; want 100", got.Stages[1].N)
	}
	matchStage := got.Stages[2]
	if matchStage.Op != core.AggregationOpMatch {
		t.Errorf("Stages[2].Op = %v; want Match", matchStage.Op)
	}
	if _, ok := matchStage.Values["country"]; !ok {
		t.Errorf("Stages[2].Values missing key %q", "country")
	}
	if val, ok := core.UnwrapPlaintext(matchStage.Values["country"]); ok && val != nil {
		t.Errorf("round-tripped FilterValue leaked plaintext: %v", val)
	}
}

func TestAggregator_InterfaceShape(t *testing.T) {
	t.Parallel()
	var agg core.Aggregator = stubAggregator{}
	if agg == nil {
		t.Fatal("typed nil should not be nil interface; assignment failed")
	}
	res, err := agg.Aggregate(context.Background(), nil, core.Aggregation{Source: "s"})
	if err != nil {
		t.Errorf("stub Aggregate returned err: %v", err)
	}
	if res.ResultID != "stub" {
		t.Errorf("stub Aggregate returned ResultID = %q; want stub", res.ResultID)
	}
}

type stubAggregator struct{}

func (stubAggregator) Aggregate(_ context.Context, _ core.Connection, _ core.Aggregation) (core.Result, error) {
	return core.Result{ResultID: "stub"}, nil
}

func TestAggregationStage_RedactionIsExplicit_NoUnwrappedAccess(t *testing.T) {
	t.Parallel()
	rt := reflect.TypeOf(core.AggregationStage{})
	f, ok := rt.FieldByName("Values")
	if !ok {
		t.Fatal("AggregationStage.Values missing")
	}
	if f.Type.Kind() != reflect.Map {
		t.Fatalf("AggregationStage.Values is %v; want map", f.Type.Kind())
	}
	if f.Type.Key().Kind() != reflect.String {
		t.Errorf("AggregationStage.Values key is %v; want string", f.Type.Key().Kind())
	}
	wantElem := reflect.TypeOf(core.FilterValue{})
	if f.Type.Elem() != wantElem {
		t.Errorf("AggregationStage.Values element is %v; want core.FilterValue", f.Type.Elem())
	}
	stageType := reflect.TypeOf(core.AggregationStage{})
	for i := 0; i < stageType.NumMethod(); i++ {
		m := stageType.Method(i)
		name := strings.ToLower(m.Name)
		if strings.Contains(name, "plaintext") || strings.Contains(name, "raw") || strings.Contains(name, "unwrap") {
			t.Errorf("AggregationStage exposes plaintext accessor %q; redaction seam must be core.UnwrapPlaintext", m.Name)
		}
	}
}

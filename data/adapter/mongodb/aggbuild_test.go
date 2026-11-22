package mongodb

import (
	"errors"
	"reflect"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestBuildAggregationPipelineBSON_Empty(t *testing.T) {
	got, err := BuildAggregationPipelineBSON(core.Aggregation{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("want empty pipeline, got %#v", got)
	}
}

func TestBuildAggregationPipelineBSON_Match(t *testing.T) {
	agg := core.Aggregation{
		Stages: []core.AggregationStage{
			{
				Op: core.AggregationOpMatch,
				Values: map[string]core.FilterValue{
					"status": core.NewStringFilterValue("active"),
				},
			},
		},
	}
	got, err := BuildAggregationPipelineBSON(agg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []map[string]any{
		{"$match": map[string]any{"status": "active"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("match mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func TestBuildAggregationPipelineBSON_Project_TrueFalse(t *testing.T) {
	agg := core.Aggregation{
		Stages: []core.AggregationStage{
			{
				Op: core.AggregationOpProject,
				Values: map[string]core.FilterValue{
					"name": core.NewBoolFilterValue(true),
					"ssn":  core.NewBoolFilterValue(false),
				},
			},
		},
	}
	got, err := BuildAggregationPipelineBSON(agg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []map[string]any{
		{"$project": map[string]any{
			"name": int32(1),
			"ssn":  int32(0),
		}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("project mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func TestBuildAggregationPipelineBSON_GroupCount(t *testing.T) {
	agg := core.Aggregation{
		Stages: []core.AggregationStage{
			{
				Op:    core.AggregationOpGroup,
				Field: "category",
				Values: map[string]core.FilterValue{
					"count": core.NewBoolFilterValue(true),
				},
			},
		},
	}
	got, err := BuildAggregationPipelineBSON(agg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []map[string]any{
		{"$group": map[string]any{
			"_id":   "$category",
			"count": map[string]any{"$sum": int32(1)},
		}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("group mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func TestBuildAggregationPipelineBSON_GroupOtherAccumulator_Rejected(t *testing.T) {
	agg := core.Aggregation{
		Stages: []core.AggregationStage{
			{
				Op:    core.AggregationOpGroup,
				Field: "category",
				Values: map[string]core.FilterValue{
					"sum": core.NewInt64FilterValue(5),
				},
			},
		},
	}
	_, err := BuildAggregationPipelineBSON(agg)
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if cerr.Code != core.INVALID_QUERY || cerr.Message != "aggregation_accumulator_unsupported" {
		t.Fatalf("want INVALID_QUERY/aggregation_accumulator_unsupported, got %v/%q", cerr.Code, cerr.Message)
	}
}

func TestBuildAggregationPipelineBSON_SortAsc(t *testing.T) {
	agg := core.Aggregation{
		Stages: []core.AggregationStage{
			{
				Op:        core.AggregationOpSort,
				Field:     "age",
				Direction: core.SortAsc,
			},
		},
	}
	got, err := BuildAggregationPipelineBSON(agg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []map[string]any{
		{"$sort": map[string]any{"age": int32(1)}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("sort asc mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func TestBuildAggregationPipelineBSON_SortDesc(t *testing.T) {
	agg := core.Aggregation{
		Stages: []core.AggregationStage{
			{
				Op:        core.AggregationOpSort,
				Field:     "age",
				Direction: core.SortDesc,
			},
		},
	}
	got, err := BuildAggregationPipelineBSON(agg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []map[string]any{
		{"$sort": map[string]any{"age": int32(-1)}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("sort desc mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func TestBuildAggregationPipelineBSON_Limit(t *testing.T) {
	agg := core.Aggregation{
		Stages: []core.AggregationStage{
			{Op: core.AggregationOpLimit, N: 25},
		},
	}
	got, err := BuildAggregationPipelineBSON(agg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []map[string]any{
		{"$limit": int64(25)},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("limit mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func TestBuildAggregationPipelineBSON_LimitNonPositive_Rejected(t *testing.T) {
	for _, n := range []int64{0, -1} {
		agg := core.Aggregation{
			Stages: []core.AggregationStage{
				{Op: core.AggregationOpLimit, N: n},
			},
		}
		_, err := BuildAggregationPipelineBSON(agg)
		var cerr *core.Error
		if !errors.As(err, &cerr) {
			t.Fatalf("n=%d: want *core.Error, got %T", n, err)
		}
		if cerr.Code != core.INVALID_QUERY || cerr.Message != "aggregation_limit_invalid" {
			t.Fatalf("n=%d: want aggregation_limit_invalid, got %v/%q", n, cerr.Code, cerr.Message)
		}
	}
}

func TestBuildAggregationPipelineBSON_Skip(t *testing.T) {
	agg := core.Aggregation{
		Stages: []core.AggregationStage{
			{Op: core.AggregationOpSkip, N: 5},
		},
	}
	got, err := BuildAggregationPipelineBSON(agg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []map[string]any{
		{"$skip": int64(5)},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("skip mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func TestBuildAggregationPipelineBSON_SkipNegative_Rejected(t *testing.T) {
	agg := core.Aggregation{
		Stages: []core.AggregationStage{
			{Op: core.AggregationOpSkip, N: -1},
		},
	}
	_, err := BuildAggregationPipelineBSON(agg)
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if cerr.Code != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY, got %v", cerr.Code)
	}
}

func TestBuildAggregationPipelineBSON_Unwind(t *testing.T) {
	agg := core.Aggregation{
		Stages: []core.AggregationStage{
			{Op: core.AggregationOpUnwind, Field: "tags"},
		},
	}
	got, err := BuildAggregationPipelineBSON(agg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []map[string]any{
		{"$unwind": "$tags"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("unwind mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func TestBuildAggregationPipelineBSON_Unwind_EmptyField_Rejected(t *testing.T) {
	agg := core.Aggregation{
		Stages: []core.AggregationStage{
			{Op: core.AggregationOpUnwind},
		},
	}
	_, err := BuildAggregationPipelineBSON(agg)
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if cerr.Code != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY, got %v", cerr.Code)
	}
}

func TestBuildAggregationPipelineBSON_AddFields_UnwrapsValues(t *testing.T) {
	agg := core.Aggregation{
		Stages: []core.AggregationStage{
			{
				Op: core.AggregationOpAddFields,
				Values: map[string]core.FilterValue{
					"flag":  core.NewBoolFilterValue(true),
					"count": core.NewInt64FilterValue(7),
				},
			},
		},
	}
	got, err := BuildAggregationPipelineBSON(agg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []map[string]any{
		{"$addFields": map[string]any{
			"flag":  true,
			"count": int64(7),
		}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("addFields mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func TestBuildAggregationPipelineBSON_Count(t *testing.T) {
	agg := core.Aggregation{
		Stages: []core.AggregationStage{
			{Op: core.AggregationOpCount, Field: "total"},
		},
	}
	got, err := BuildAggregationPipelineBSON(agg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []map[string]any{
		{"$count": "total"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("count mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func TestBuildAggregationPipelineBSON_Count_EmptyField_Rejected(t *testing.T) {
	agg := core.Aggregation{
		Stages: []core.AggregationStage{
			{Op: core.AggregationOpCount},
		},
	}
	_, err := BuildAggregationPipelineBSON(agg)
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if cerr.Code != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY, got %v", cerr.Code)
	}
}

func TestBuildAggregationPipelineBSON_Unspecified_Rejected(t *testing.T) {
	agg := core.Aggregation{
		Stages: []core.AggregationStage{{Op: core.AggregationOpUnspecified}},
	}
	_, err := BuildAggregationPipelineBSON(agg)
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if cerr.Code != core.INVALID_QUERY || cerr.Message != "aggregation_stage_unspecified" {
		t.Fatalf("want aggregation_stage_unspecified, got %v/%q", cerr.Code, cerr.Message)
	}
}

func TestBuildAggregationPipelineBSON_StagesOrderPreserved(t *testing.T) {
	agg := core.Aggregation{
		Stages: []core.AggregationStage{
			{
				Op: core.AggregationOpMatch,
				Values: map[string]core.FilterValue{
					"status": core.NewStringFilterValue("active"),
				},
			},
			{Op: core.AggregationOpSort, Field: "age", Direction: core.SortDesc},
			{Op: core.AggregationOpLimit, N: 10},
		},
	}
	got, err := BuildAggregationPipelineBSON(agg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("want 3 stages, got %d", len(got))
	}
	if _, ok := got[0]["$match"]; !ok {
		t.Fatalf("stage 0 should be $match, got %#v", got[0])
	}
	if _, ok := got[1]["$sort"]; !ok {
		t.Fatalf("stage 1 should be $sort, got %#v", got[1])
	}
	if _, ok := got[2]["$limit"]; !ok {
		t.Fatalf("stage 2 should be $limit, got %#v", got[2])
	}
}

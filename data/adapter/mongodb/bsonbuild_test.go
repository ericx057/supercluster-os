package mongodb

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestBuildFilterBSON_EmptyDocument_EmptyBSON(t *testing.T) {
	got, err := BuildFilterBSON(core.FilterDoc{})
	if err != nil {
		t.Fatalf("empty FilterDoc: unexpected error %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("empty FilterDoc: want empty map, got %#v", got)
	}
}

func TestBuildFilterBSON_TranslationTable(t *testing.T) {
	tcases := []struct {
		name string
		node core.FilterNode
		want map[string]any
	}{
		{
			name: "eq_implicit_field_value",
			node: core.FilterNode{
				Op:     core.FilterOpEq,
				Field:  "name",
				Values: []core.FilterValue{core.NewStringFilterValue("alice")},
			},
			want: map[string]any{"name": "alice"},
		},
		{
			name: "ne",
			node: core.FilterNode{
				Op:     core.FilterOpNe,
				Field:  "age",
				Values: []core.FilterValue{core.NewInt64FilterValue(42)},
			},
			want: map[string]any{"age": map[string]any{"$ne": int64(42)}},
		},
		{
			name: "lt",
			node: core.FilterNode{
				Op:     core.FilterOpLt,
				Field:  "age",
				Values: []core.FilterValue{core.NewInt64FilterValue(18)},
			},
			want: map[string]any{"age": map[string]any{"$lt": int64(18)}},
		},
		{
			name: "le",
			node: core.FilterNode{
				Op:     core.FilterOpLe,
				Field:  "age",
				Values: []core.FilterValue{core.NewInt64FilterValue(18)},
			},
			want: map[string]any{"age": map[string]any{"$lte": int64(18)}},
		},
		{
			name: "gt",
			node: core.FilterNode{
				Op:     core.FilterOpGt,
				Field:  "score",
				Values: []core.FilterValue{core.NewFloat64FilterValue(0.5)},
			},
			want: map[string]any{"score": map[string]any{"$gt": float64(0.5)}},
		},
		{
			name: "ge",
			node: core.FilterNode{
				Op:     core.FilterOpGe,
				Field:  "score",
				Values: []core.FilterValue{core.NewFloat64FilterValue(0.5)},
			},
			want: map[string]any{"score": map[string]any{"$gte": float64(0.5)}},
		},
		{
			name: "in",
			node: core.FilterNode{
				Op:    core.FilterOpIn,
				Field: "color",
				Values: []core.FilterValue{
					core.NewStringFilterValue("red"),
					core.NewStringFilterValue("green"),
				},
			},
			want: map[string]any{
				"color": map[string]any{"$in": []any{"red", "green"}},
			},
		},
		{
			name: "not_in",
			node: core.FilterNode{
				Op:    core.FilterOpNotIn,
				Field: "color",
				Values: []core.FilterValue{
					core.NewStringFilterValue("red"),
					core.NewStringFilterValue("green"),
				},
			},
			want: map[string]any{
				"color": map[string]any{"$nin": []any{"red", "green"}},
			},
		},
		{
			name: "exists_true",
			node: core.FilterNode{
				Op:     core.FilterOpExists,
				Field:  "email",
				Values: []core.FilterValue{core.NewBoolFilterValue(true)},
			},
			want: map[string]any{"email": map[string]any{"$exists": true}},
		},
		{
			name: "exists_false",
			node: core.FilterNode{
				Op:     core.FilterOpExists,
				Field:  "email",
				Values: []core.FilterValue{core.NewBoolFilterValue(false)},
			},
			want: map[string]any{"email": map[string]any{"$exists": false}},
		},
		{
			name: "regex_no_options",
			node: core.FilterNode{
				Op:     core.FilterOpRegex,
				Field:  "name",
				Values: []core.FilterValue{core.NewStringFilterValue("^a.*z$")},
			},
			want: map[string]any{
				"name": map[string]any{"$regex": "^a.*z$", "$options": ""},
			},
		},
		{
			name: "between_int64",
			node: core.FilterNode{
				Op:    core.FilterOpBetween,
				Field: "age",
				Values: []core.FilterValue{
					core.NewInt64FilterValue(10),
					core.NewInt64FilterValue(20),
				},
			},
			want: map[string]any{
				"age": map[string]any{
					"$gte": int64(10),
					"$lte": int64(20),
				},
			},
		},
		{
			name: "null_value_eq",
			node: core.FilterNode{
				Op:     core.FilterOpEq,
				Field:  "deleted_at",
				Values: []core.FilterValue{core.NewNullFilterValue()},
			},
			want: map[string]any{"deleted_at": nil},
		},
		{
			name: "bytes_value_eq",
			node: core.FilterNode{
				Op:     core.FilterOpEq,
				Field:  "hash",
				Values: []core.FilterValue{core.NewBytesFilterValue([]byte{0x01, 0x02})},
			},
			want: map[string]any{"hash": []byte{0x01, 0x02}},
		},
		{
			name: "time_value_eq",
			node: core.FilterNode{
				Op:     core.FilterOpEq,
				Field:  "created_at",
				Values: []core.FilterValue{core.NewTimeFilterValue(time.Unix(1700000000, 0).UTC())},
			},
			want: map[string]any{"created_at": time.Unix(1700000000, 0).UTC()},
		},
		{
			name: "bool_value_eq",
			node: core.FilterNode{
				Op:     core.FilterOpEq,
				Field:  "active",
				Values: []core.FilterValue{core.NewBoolFilterValue(true)},
			},
			want: map[string]any{"active": true},
		},
	}

	for _, tc := range tcases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			got, err := BuildFilterBSON(core.FilterDoc{Root: tc.node})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("BSON mismatch\n got: %#v\nwant: %#v", got, tc.want)
			}
		})
	}
}

func TestBuildFilterBSON_AndOr_Nested(t *testing.T) {
	root := core.FilterNode{
		Op: core.FilterOpOr,
		Children: []core.FilterNode{
			{
				Op: core.FilterOpAnd,
				Children: []core.FilterNode{
					{
						Op:     core.FilterOpGt,
						Field:  "a",
						Values: []core.FilterValue{core.NewInt64FilterValue(5)},
					},
					{
						Op:     core.FilterOpLt,
						Field:  "b",
						Values: []core.FilterValue{core.NewInt64FilterValue(10)},
					},
				},
			},
			{
				Op:     core.FilterOpEq,
				Field:  "c",
				Values: []core.FilterValue{core.NewStringFilterValue("x")},
			},
		},
	}

	got, err := BuildFilterBSON(core.FilterDoc{Root: root})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := map[string]any{
		"$or": []any{
			map[string]any{
				"$and": []any{
					map[string]any{"a": map[string]any{"$gt": int64(5)}},
					map[string]any{"b": map[string]any{"$lt": int64(10)}},
				},
			},
			map[string]any{"c": "x"},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("nested logical mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func TestBuildFilterBSON_Not_Recurses(t *testing.T) {
	root := core.FilterNode{
		Op: core.FilterOpNot,
		Children: []core.FilterNode{
			{
				Op:     core.FilterOpEq,
				Field:  "x",
				Values: []core.FilterValue{core.NewInt64FilterValue(5)},
			},
		},
	}

	got, err := BuildFilterBSON(core.FilterDoc{Root: root})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := map[string]any{
		"x": map[string]any{
			"$not": map[string]any{"$eq": int64(5)},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("NOT mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func TestBuildFilterBSON_Not_WrapsRangeInner(t *testing.T) {
	root := core.FilterNode{
		Op: core.FilterOpNot,
		Children: []core.FilterNode{
			{
				Op:     core.FilterOpGt,
				Field:  "x",
				Values: []core.FilterValue{core.NewInt64FilterValue(5)},
			},
		},
	}

	got, err := BuildFilterBSON(core.FilterDoc{Root: root})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := map[string]any{
		"x": map[string]any{
			"$not": map[string]any{"$gt": int64(5)},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("NOT(gt) mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func TestBuildFilterBSON_Regex_OptionsAccepted(t *testing.T) {
	root := core.FilterNode{
		Op:    core.FilterOpRegex,
		Field: "name",
		Values: []core.FilterValue{
			core.NewStringFilterValue("^foo"),
			core.NewStringFilterValue("imsx"),
		},
	}
	got, err := BuildFilterBSON(core.FilterDoc{Root: root})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := map[string]any{
		"name": map[string]any{"$regex": "^foo", "$options": "imsx"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("regex options mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func TestBuildFilterBSON_Regex_UnknownOption_Rejected(t *testing.T) {
	root := core.FilterNode{
		Op:    core.FilterOpRegex,
		Field: "name",
		Values: []core.FilterValue{
			core.NewStringFilterValue("^foo"),
			core.NewStringFilterValue("z"),
		},
	}
	_, err := BuildFilterBSON(core.FilterDoc{Root: root})
	assertInvalidQuery(t, err)
}

func TestBuildFilterBSON_Regex_InvalidPattern_Rejected(t *testing.T) {
	root := core.FilterNode{
		Op:     core.FilterOpRegex,
		Field:  "name",
		Values: []core.FilterValue{core.NewStringFilterValue("(?<=foo)bar")},
	}
	_, err := BuildFilterBSON(core.FilterDoc{Root: root})
	assertInvalidQuery(t, err)
}

func TestBuildFilterBSON_Regex_NonStringValue_Rejected(t *testing.T) {
	root := core.FilterNode{
		Op:     core.FilterOpRegex,
		Field:  "name",
		Values: []core.FilterValue{core.NewInt64FilterValue(7)},
	}
	_, err := BuildFilterBSON(core.FilterDoc{Root: root})
	assertInvalidQuery(t, err)
}

func TestBuildFilterBSON_Regex_NonStringOptions_Rejected(t *testing.T) {
	root := core.FilterNode{
		Op:    core.FilterOpRegex,
		Field: "name",
		Values: []core.FilterValue{
			core.NewStringFilterValue("^foo"),
			core.NewInt64FilterValue(7),
		},
	}
	_, err := BuildFilterBSON(core.FilterDoc{Root: root})
	assertInvalidQuery(t, err)
}

func TestBuildFilterBSON_Between_MissingHigh_Rejected(t *testing.T) {
	root := core.FilterNode{
		Op:     core.FilterOpBetween,
		Field:  "age",
		Values: []core.FilterValue{core.NewInt64FilterValue(10)},
	}
	_, err := BuildFilterBSON(core.FilterDoc{Root: root})
	assertInvalidQuery(t, err)
}

func TestBuildFilterBSON_FieldStartingWithDollar_Rejected(t *testing.T) {
	root := core.FilterNode{
		Op:     core.FilterOpEq,
		Field:  "$where",
		Values: []core.FilterValue{core.NewStringFilterValue("1 == 1")},
	}
	_, err := BuildFilterBSON(core.FilterDoc{Root: root})
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if cerr.Code != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY, got %v", cerr.Code)
	}
	if cerr.Message != "forbidden_field_prefix" {
		t.Fatalf("want forbidden_field_prefix, got %q", cerr.Message)
	}
}

func TestBuildFilterBSON_FilterValueUnspecified_Rejected(t *testing.T) {
	root := core.FilterNode{
		Op:     core.FilterOpEq,
		Field:  "x",
		Values: []core.FilterValue{{}},
	}
	_, err := BuildFilterBSON(core.FilterDoc{Root: root})
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if cerr.Code != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY, got %v", cerr.Code)
	}
	if cerr.Message != "filter_value_unspecified" {
		t.Fatalf("want filter_value_unspecified, got %q", cerr.Message)
	}
}

func TestBuildFilterBSON_ExistsRequiresBool(t *testing.T) {
	root := core.FilterNode{
		Op:     core.FilterOpExists,
		Field:  "email",
		Values: []core.FilterValue{core.NewStringFilterValue("yes")},
	}
	_, err := BuildFilterBSON(core.FilterDoc{Root: root})
	assertInvalidQuery(t, err)
}

func TestBuildFilterBSON_Not_MissingChild_Rejected(t *testing.T) {
	root := core.FilterNode{Op: core.FilterOpNot}
	_, err := BuildFilterBSON(core.FilterDoc{Root: root})
	assertInvalidQuery(t, err)
}

func TestBuildFilterBSON_In_MissingValues_Rejected(t *testing.T) {
	root := core.FilterNode{Op: core.FilterOpIn, Field: "x"}
	_, err := BuildFilterBSON(core.FilterDoc{Root: root})
	assertInvalidQuery(t, err)
}

func TestBuildFilterBSON_Eq_EmptyField_Rejected(t *testing.T) {
	root := core.FilterNode{
		Op:     core.FilterOpEq,
		Field:  "",
		Values: []core.FilterValue{core.NewInt64FilterValue(1)},
	}
	_, err := BuildFilterBSON(core.FilterDoc{Root: root})
	assertInvalidQuery(t, err)
}

func TestBuildFilterBSON_Eq_MissingValue_Rejected(t *testing.T) {
	root := core.FilterNode{Op: core.FilterOpEq, Field: "x"}
	_, err := BuildFilterBSON(core.FilterDoc{Root: root})
	assertInvalidQuery(t, err)
}

func TestBuildFilterBSON_Exists_MissingValue_Rejected(t *testing.T) {
	root := core.FilterNode{Op: core.FilterOpExists, Field: "x"}
	_, err := BuildFilterBSON(core.FilterDoc{Root: root})
	assertInvalidQuery(t, err)
}

func TestBuildFilterBSON_AndEmpty_EmptyMap(t *testing.T) {
	root := core.FilterNode{Op: core.FilterOpAnd}
	got, err := BuildFilterBSON(core.FilterDoc{Root: root})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := map[string]any{"$and": []any{}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("empty AND mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func assertInvalidQuery(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("want *core.Error, got %T (%v)", err, err)
	}
	if cerr.Code != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY, got %v", cerr.Code)
	}
}

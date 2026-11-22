package result

import (
	"reflect"
	"sort"
	"testing"
	"time"
)

func TestColumnKind_String_NamesEveryKind(t *testing.T) {
	t.Parallel()

	cases := []struct {
		kind ColumnKind
		want string
	}{
		{KindNull, "null"},
		{KindString, "string"},
		{KindInt64, "int64"},
		{KindFloat64, "float64"},
		{KindBool, "bool"},
		{KindBytes, "bytes"},
		{KindTime, "time"},
	}

	seen := map[string]struct{}{}
	for _, tc := range cases {
		got := tc.kind.String()
		if got != tc.want {
			t.Errorf("ColumnKind(%d).String() = %q, want %q", tc.kind, got, tc.want)
		}
		if _, dup := seen[got]; dup {
			t.Errorf("ColumnKind name %q appears twice", got)
		}
		seen[got] = struct{}{}
	}

	if got := ColumnKind(-1).String(); got != "unknown" {
		t.Errorf("ColumnKind(-1).String() = %q, want \"unknown\"", got)
	}
	if got := ColumnKind(99).String(); got != "unknown" {
		t.Errorf("ColumnKind(99).String() = %q, want \"unknown\"", got)
	}
}

func TestRedactionAction_String_NamesEveryAction(t *testing.T) {
	t.Parallel()

	cases := []struct {
		action RedactionAction
		want   string
	}{
		{ActionNone, "none"},
		{ActionHash, "hash"},
		{ActionMask, "mask"},
		{ActionNull, "null"},
		{ActionSummarise, "summarise"},
		{ActionDrop, "drop"},
	}

	seen := map[string]struct{}{}
	for _, tc := range cases {
		got := tc.action.String()
		if got != tc.want {
			t.Errorf("RedactionAction(%d).String() = %q, want %q", tc.action, got, tc.want)
		}
		if _, dup := seen[got]; dup {
			t.Errorf("RedactionAction name %q appears twice", got)
		}
		seen[got] = struct{}{}
	}

	if got := RedactionAction(-1).String(); got != "unknown" {
		t.Errorf("RedactionAction(-1).String() = %q, want \"unknown\"", got)
	}
	if got := RedactionAction(99).String(); got != "unknown" {
		t.Errorf("RedactionAction(99).String() = %q, want \"unknown\"", got)
	}
}

func TestValue_NoInterfaceFields(t *testing.T) {
	t.Parallel()

	typ := reflect.TypeOf(Value{})
	for i := 0; i < typ.NumField(); i++ {
		f := typ.Field(i)
		if !f.IsExported() {
			continue
		}
		if f.Type.Kind() == reflect.Interface {
			t.Errorf("Value.%s: interface field allows arbitrary value leak", f.Name)
		}
	}
}

func TestRow_Copy_DefensivelyCopiesBytes(t *testing.T) {
	t.Parallel()

	original := Row{
		Columns: []Column{
			{Name: "blob", Kind: KindBytes, Value: Value{BytesVal: []byte{1, 2, 3, 4}}},
		},
	}

	dup := original.Copy()
	if len(dup.Columns) != 1 {
		t.Fatalf("copy lost columns: got %d, want 1", len(dup.Columns))
	}
	dup.Columns[0].Value.BytesVal[0] = 0xFF

	if original.Columns[0].Value.BytesVal[0] != 1 {
		t.Errorf("original BytesVal[0] = %d, want 1 (aliased!)", original.Columns[0].Value.BytesVal[0])
	}
}

func TestRow_Copy_EmptyRow(t *testing.T) {
	t.Parallel()

	got := Row{}.Copy()
	if len(got.Columns) != 0 {
		t.Errorf("empty Row.Copy() produced %d columns, want 0", len(got.Columns))
	}
}

func TestStageStats_Merge_BothEmptyColumns(t *testing.T) {
	t.Parallel()

	got := StageStats{}.Merge(StageStats{})
	if got.ColumnsRedacted != nil {
		t.Errorf("Merge(zero, zero).ColumnsRedacted = %v, want nil", got.ColumnsRedacted)
	}
}

func TestRow_Copy_PreservesEveryColumn(t *testing.T) {
	t.Parallel()

	ts := time.Date(2026, 5, 22, 10, 30, 0, 0, time.UTC)
	in := Row{
		Columns: []Column{
			{Name: "n", Kind: KindNull, Value: Value{IsNull: true}},
			{Name: "s", Kind: KindString, Value: Value{StringVal: "hello"}},
			{Name: "i", Kind: KindInt64, Value: Value{Int64Val: 42}},
			{Name: "f", Kind: KindFloat64, Value: Value{Float64Val: 3.14}},
			{Name: "b", Kind: KindBool, Value: Value{BoolVal: true}},
			{Name: "y", Kind: KindBytes, Value: Value{BytesVal: []byte{0xAA, 0xBB}}},
			{Name: "t", Kind: KindTime, Value: Value{TimeVal: ts}},
		},
	}

	out := in.Copy()
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("Copy lost a field:\n in=%#v\nout=%#v", in, out)
	}
}

func TestLimitsConfig_WithDefaults_FillsZeroFields(t *testing.T) {
	t.Parallel()

	t.Run("zero in", func(t *testing.T) {
		t.Parallel()
		got := LimitsConfig{}.WithDefaults()
		want := LimitsConfig{
			MaxBytes:             4 * 1024 * 1024,
			MaxRows:              1000,
			StreamMaxBytes:       100 * 1024 * 1024,
			StreamMaxDuration:    5 * time.Minute,
			StreamIdleTimeout:    30 * time.Second,
			MaxConcurrentStreams: 100,
		}
		if got != want {
			t.Errorf("WithDefaults() = %+v, want %+v", got, want)
		}
	})

	t.Run("populated in", func(t *testing.T) {
		t.Parallel()
		in := LimitsConfig{
			MaxBytes:             1,
			MaxRows:              2,
			StreamMaxBytes:       3,
			StreamMaxDuration:    4 * time.Second,
			StreamIdleTimeout:    5 * time.Second,
			MaxConcurrentStreams: 6,
		}
		if got := in.WithDefaults(); got != in {
			t.Errorf("WithDefaults() overwrote non-zero fields:\n got=%+v\nwant=%+v", got, in)
		}
	})

	t.Run("partial in", func(t *testing.T) {
		t.Parallel()
		in := LimitsConfig{MaxBytes: 1, MaxRows: 2}
		got := in.WithDefaults()
		if got.MaxBytes != 1 {
			t.Errorf("MaxBytes overwritten: got %d", got.MaxBytes)
		}
		if got.MaxRows != 2 {
			t.Errorf("MaxRows overwritten: got %d", got.MaxRows)
		}
		if got.StreamMaxBytes != 100*1024*1024 {
			t.Errorf("StreamMaxBytes not defaulted: got %d", got.StreamMaxBytes)
		}
		if got.StreamMaxDuration != 5*time.Minute {
			t.Errorf("StreamMaxDuration not defaulted: got %v", got.StreamMaxDuration)
		}
		if got.StreamIdleTimeout != 30*time.Second {
			t.Errorf("StreamIdleTimeout not defaulted: got %v", got.StreamIdleTimeout)
		}
		if got.MaxConcurrentStreams != 100 {
			t.Errorf("MaxConcurrentStreams not defaulted: got %d", got.MaxConcurrentStreams)
		}
	})
}

func TestStageStats_Merge_IsAssociative(t *testing.T) {
	t.Parallel()

	a := StageStats{ColumnsRedacted: []string{"x"}, RowsDropped: 1, BytesProcessed: 10, RowsScrubbed: 2}
	b := StageStats{ColumnsRedacted: []string{"y"}, RowsDropped: 2, BytesProcessed: 20, RowsScrubbed: 3}
	c := StageStats{ColumnsRedacted: []string{"z"}, RowsDropped: 4, BytesProcessed: 40, RowsScrubbed: 5}

	left := a.Merge(b).Merge(c)
	right := a.Merge(b.Merge(c))

	if !reflect.DeepEqual(left, right) {
		t.Fatalf("Merge is not associative:\n left=%#v\nright=%#v", left, right)
	}
}

func TestStageStats_Merge_DeduplicatesColumns(t *testing.T) {
	t.Parallel()

	a := StageStats{ColumnsRedacted: []string{"a"}}
	b := StageStats{ColumnsRedacted: []string{"a", "b"}}

	got := a.Merge(b).ColumnsRedacted
	want := []string{"a", "b"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("ColumnsRedacted = %v, want %v", got, want)
	}
	if !sort.StringsAreSorted(got) {
		t.Errorf("ColumnsRedacted not sorted: %v", got)
	}
}

func TestStageStats_Merge_IdentityIsZeroValue(t *testing.T) {
	t.Parallel()

	s := StageStats{
		ColumnsRedacted: []string{"a", "b"},
		RowsDropped:     7,
		BytesProcessed:  77,
		RowsScrubbed:    777,
	}
	got := s.Merge(StageStats{})
	if !reflect.DeepEqual(got, s) {
		t.Errorf("Merge(zero) = %#v, want %#v", got, s)
	}
	got = StageStats{}.Merge(s)
	if !reflect.DeepEqual(got, s) {
		t.Errorf("zero.Merge(s) = %#v, want %#v", got, s)
	}
}

func TestPolicyMeta_HasNoAnyFields(t *testing.T) {
	t.Parallel()

	typ := reflect.TypeOf(PolicyMeta{})
	for i := 0; i < typ.NumField(); i++ {
		f := typ.Field(i)
		if !f.IsExported() {
			continue
		}
		if f.Type.Kind() == reflect.Interface {
			t.Errorf("PolicyMeta.%s: interface field allows arbitrary value leak", f.Name)
		}
	}
}

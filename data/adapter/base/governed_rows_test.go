package base

import (
	"context"
	"reflect"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type sliceRows struct {
	cols   []string
	rows   [][]any
	pos    int
	closed bool
}

func (s *sliceRows) Next(context.Context) bool { s.pos++; return s.pos <= len(s.rows) }
func (s *sliceRows) Err() error                { return nil }
func (s *sliceRows) Close() error              { s.closed = true; return nil }
func (s *sliceRows) Columns() []string         { return s.cols }
func (s *sliceRows) Row() []any                { return s.rows[s.pos-1] }

func tenantFilter(v string) core.FilterDoc {
	return core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpEq, Field: "tenant_id", Values: []core.FilterValue{core.NewStringFilterValue(v)}}}
}

func drain(t *testing.T, s core.ResultStream) ([]string, [][]any, error) {
	t.Helper()
	rr := s.(core.RowReader)
	var out [][]any
	for s.Next(context.Background()) {
		out = append(out, append([]any(nil), rr.Row()...))
	}
	return rr.Columns(), out, s.Err()
}

func TestGovernRows_NoDirectivesReturnsStreamUnchanged(t *testing.T) {
	in := &sliceRows{cols: []string{"a"}}
	out, err := GovernRows(in, core.FilterDoc{}, nil)
	if err != nil || out != core.ResultStream(in) {
		t.Fatalf("GovernRows = %v, %v; want the input stream", out, err)
	}
}

func TestGovernRows_TenantFilterYieldsOnlyMatchingRows(t *testing.T) {
	in := &sliceRows{cols: []string{"id", "tenant_id"}, rows: [][]any{
		{int64(1), "acme"}, {int64(2), "other"}, {int64(3), nil}, {int64(4), "acme"},
	}}
	s, err := GovernRows(in, tenantFilter("acme"), nil)
	if err != nil {
		t.Fatal(err)
	}
	cols, rows, err := drain(t, s)
	if err != nil {
		t.Fatal(err)
	}
	want := [][]any{{int64(1), "acme"}, {int64(4), "acme"}}
	if !reflect.DeepEqual(cols, []string{"id", "tenant_id"}) || !reflect.DeepEqual(rows, want) {
		t.Fatalf("got %v %v, want %v", cols, rows, want)
	}
}

func TestGovernRows_FilterColumnAbsentRefuses(t *testing.T) {
	in := &sliceRows{cols: []string{"id"}, rows: [][]any{{int64(1)}}}
	s, _ := GovernRows(in, tenantFilter("acme"), nil)
	_, rows, err := drain(t, s)
	assertCode(t, err, core.FEATURE_DISABLED)
	if len(rows) != 0 {
		t.Fatalf("rows leaked: %v", rows)
	}
}

func TestGovernRows_DroppedColumnNeverAppears(t *testing.T) {
	in := &sliceRows{cols: []string{"id", "SSN", "tenant_id"}, rows: [][]any{{int64(1), "123", "acme"}, {int64(2), "456", "x"}}}
	s, _ := GovernRows(in, tenantFilter("acme"), []string{"ssn", "tenant_id"})
	cols, rows, err := drain(t, s)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(cols, []string{"id"}) || !reflect.DeepEqual(rows, [][]any{{int64(1)}}) {
		t.Fatalf("got %v %v", cols, rows)
	}
}

func TestGovernRows_RedactionOverNestedValueRefuses(t *testing.T) {
	cases := map[string]*sliceRows{
		"dotted_path_under_column": {cols: []string{"id", "profile"}, rows: [][]any{{int64(1), "x"}}},
		"json_object_text":         {cols: []string{"id", "item"}, rows: [][]any{{int64(1), `{"ssn":"1"}`}}},
		"raw_value_fallback":       {cols: []string{"value"}, rows: [][]any{{"ssn=1"}}},
	}
	for name, in := range cases {
		t.Run(name, func(t *testing.T) {
			s, _ := GovernRows(in, core.FilterDoc{}, []string{"profile.ssn", "ssn"})
			_, rows, err := drain(t, s)
			assertCode(t, err, core.FEATURE_DISABLED)
			if len(rows) != 0 {
				t.Fatalf("rows leaked: %v", rows)
			}
		})
	}
}

func TestGovernRows_RefusesStreamWithoutRowReader(t *testing.T) {
	in := &plainStream{}
	_, err := GovernRows(in, tenantFilter("acme"), nil)
	assertCode(t, err, core.FEATURE_DISABLED)
	if !in.closed {
		t.Fatal("refused stream not closed")
	}
}

type plainStream struct{ closed bool }

func (p *plainStream) Next(context.Context) bool { return false }
func (p *plainStream) Err() error                { return nil }
func (p *plainStream) Close() error              { p.closed = true; return nil }

func assertCode(t *testing.T, err error, want core.ErrorCode) {
	t.Helper()
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != want {
		t.Fatalf("err = %v, want %v", err, want)
	}
}

func TestGovernRows_PassKeepsOnlyNamedDroppedColumns(t *testing.T) {
	in := &sliceRows{cols: []string{"id", "SSN", "tenant_id"}, rows: [][]any{{int64(1), "123", "acme"}, {int64(2), "456", "x"}}}
	s, _ := GovernRows(in, tenantFilter("acme"), []string{"ssn", "tenant_id"}, "TENANT_ID")
	cols, rows, err := drain(t, s)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(cols, []string{"id", "tenant_id"}) || !reflect.DeepEqual(rows, [][]any{{int64(1), "acme"}}) {
		t.Fatalf("got %v %v", cols, rows)
	}
	if n := s.(interface{ Scanned() int }).Scanned(); n != 2 {
		t.Fatalf("Scanned = %d, want 2 (pre-filter)", n)
	}
}

func TestDropColumns_FlatDropWithoutNestedRefusal(t *testing.T) {
	in := &sliceRows{cols: []string{"id", "SSN", "doc", "tenant_id"}, rows: [][]any{{int64(1), "123", `{"a":1}`, "acme"}}}
	s, _ := DropColumns(in, []string{"ssn", "tenant_id"}, "tenant_id")
	cols, rows, err := drain(t, s)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(cols, []string{"id", "doc", "tenant_id"}) || !reflect.DeepEqual(rows, [][]any{{int64(1), `{"a":1}`, "acme"}}) {
		t.Fatalf("got %v %v", cols, rows)
	}
}

func TestDropColumns_RefusesDroppedPathUnderColumn(t *testing.T) {
	for _, col := range []string{"meta", "META", "payload"} {
		in := &sliceRows{cols: []string{"id", col}, rows: [][]any{{int64(1), `{"class":"x"}`}}}
		s, _ := DropColumns(in, []string{"meta.Class", "PAYLOAD.ssn"}, "meta.Class")
		_, rows, err := drain(t, s)
		assertCode(t, err, core.FEATURE_DISABLED)
		if len(rows) != 0 {
			t.Fatalf("%s: rows leaked: %v", col, rows)
		}
	}
	if got := WithoutPass([]string{"meta.class", "ssn"}, []string{"meta.class", "ssn"}); !reflect.DeepEqual(got, []string{"meta.class"}) {
		t.Fatalf("WithoutPass = %v, a dotted entry must stay excluded", got)
	}
	in := &sliceRows{cols: []string{"id", "meta.class"}, rows: [][]any{{int64(1), "x"}}}
	s, _ := DropColumns(in, []string{"meta.class"}, "meta.class")
	if cols, _, err := drain(t, s); err != nil || !reflect.DeepEqual(cols, []string{"id"}) {
		t.Fatalf("a dotted pass entry passed through: %v %v", cols, err)
	}
}

func TestStripProjection(t *testing.T) {
	got, err := StripProjection([]string{"id", "SSN", "tenant_id"}, []string{"ssn", "tenant_id"}, []string{"tenant_id"})
	if err != nil || !reflect.DeepEqual(got, []string{"id", "tenant_id"}) {
		t.Fatalf("got %v %v", got, err)
	}
	if got, err := StripProjection(nil, []string{"ssn"}, nil); err != nil || got != nil {
		t.Fatalf("empty projection: got %v %v", got, err)
	}
	_, err = StripProjection([]string{"ssn"}, []string{"ssn"}, nil)
	assertCode(t, err, core.FEATURE_DISABLED)
	if got := WithoutPass([]string{"ssn", "tenant_id"}, []string{"TENANT_ID"}); !reflect.DeepEqual(got, []string{"ssn"}) {
		t.Fatalf("WithoutPass = %v", got)
	}
}

func TestGovernRows_DropMatchesUnicodeNormalizationVariant(t *testing.T) {
	in := &sliceRows{cols: []string{"id", "Café"}, rows: [][]any{{int64(1), "secret"}}}
	s, _ := GovernRows(in, core.FilterDoc{}, []string{"café"})
	cols, rows, err := drain(t, s)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(cols, []string{"id"}) || !reflect.DeepEqual(rows, [][]any{{int64(1)}}) {
		t.Fatalf("got %v %v", cols, rows)
	}
}

func TestGovernRows_RedactionOverBinaryOrListValueRefuses(t *testing.T) {
	cases := map[string]any{
		"json_bytes":  []byte(`{"ssn":"1"}`),
		"bytes_set":   [][]byte{[]byte("a")},
		"string_list": []string{"a"},
		"any_list":    []any{"a"},
		"map":         map[string]any{"ssn": "1"},
	}
	for name, v := range cases {
		t.Run(name, func(t *testing.T) {
			in := &sliceRows{cols: []string{"id", "item"}, rows: [][]any{{int64(1), v}}}
			s, _ := GovernRows(in, core.FilterDoc{}, []string{"ssn"})
			_, rows, err := drain(t, s)
			assertCode(t, err, core.FEATURE_DISABLED)
			if len(rows) != 0 {
				t.Fatalf("rows leaked: %v", rows)
			}
		})
	}
}

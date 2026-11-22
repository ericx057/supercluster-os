package core

import (
	"context"
	"encoding/json"
	"math"
	"reflect"
	"testing"
	"time"
)

type bareStream struct{}

func (bareStream) Next(context.Context) bool { return false }
func (bareStream) Err() error                { return nil }
func (bareStream) Close() error              { return nil }

type readerStream struct{ bareStream }

func (readerStream) Columns() []string { return []string{"id", "name"} }
func (readerStream) Row() []any        { return []any{int64(1), "ada"} }

func TestRowReader_TypeAssertion(t *testing.T) {
	var bare ResultStream = bareStream{}
	if _, ok := bare.(RowReader); ok {
		t.Fatal("bare ResultStream must NOT satisfy RowReader")
	}
	var rich ResultStream = readerStream{}
	rr, ok := rich.(RowReader)
	if !ok {
		t.Fatal("readerStream must satisfy RowReader")
	}
	if got := rr.Columns(); len(got) != 2 || got[0] != "id" {
		t.Fatalf("Columns() = %v", got)
	}
	if got := rr.Row(); len(got) != 2 || got[1] != "ada" {
		t.Fatalf("Row() = %v", got)
	}
}

func TestMapRow_FixedColumnsAndAlignment(t *testing.T) {
	var m MapRow
	m.Set(map[string]any{"b": "x", "a": 1})
	m.Set(map[string]any{"c": true, "a": int32(2)})
	if got := m.Columns(); !reflect.DeepEqual(got, []string{"a", "b"}) {
		t.Fatalf("Columns() = %v, want first record's sorted keys", got)
	}
	if got := m.Row(); !reflect.DeepEqual(got, []any{int64(2), nil}) {
		t.Fatalf("Row() = %#v: extra key must not shift, missing key must read nil", got)
	}

	p := MapRow{Projection: []string{"b", "", "z", "b"}}
	p.Set(map[string]any{})
	p.Set(map[string]any{"b": "y"})
	if got := p.Columns(); !reflect.DeepEqual(got, []string{"b", "z"}) {
		t.Fatalf("Columns() = %v, want deduped projection order", got)
	}

	var e MapRow
	e.Set(map[string]any{})
	e.Set(map[string]any{"a": 1})
	if got := e.Columns(); got == nil || len(got) != 0 {
		t.Fatalf("Columns() = %#v, an empty first record must still fix the columns", got)
	}
}

func TestJSONRecord(t *testing.T) {
	cases := []struct {
		in   string
		want map[string]any
	}{
		{`{"id":7,"f":1.5,"n":{"a":1}}` + "\n", map[string]any{"id": json.Number("7"), "f": json.Number("1.5"), "n": map[string]any{"a": json.Number("1")}}},
		{`"x"`, map[string]any{"value": "x"}},
		{"not json\n", map[string]any{"value": "not json"}},
	}
	for _, c := range cases {
		if got := JSONRecord([]byte(c.in)); !reflect.DeepEqual(got, c.want) {
			t.Errorf("JSONRecord(%q) = %#v, want %#v", c.in, got, c.want)
		}
	}
}

func TestRowValue_NativeScalarsAndNestedJSON(t *testing.T) {
	ts := time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("x", 3600))
	cases := []struct{ in, want any }{
		{nil, nil}, {"s", "s"}, {int64(1), int64(1)}, {int32(2), int64(2)}, {int(3), int64(3)},
		{uint32(4), int64(4)}, {uint64(5), int64(5)}, {uint64(math.MaxUint64), "18446744073709551615"},
		{float32(1.5), float64(1.5)}, {true, true}, {[]byte{1}, []byte{1}}, {ts, ts.UTC()},
		{json.Number("7"), int64(7)}, {json.Number("7.5"), float64(7.5)},
		{map[string]any{"z": 1, "a": "b"}, `{"a":"b","z":1}`}, {[]any{"p", 2}, `["p",2]`},
	}
	for _, c := range cases {
		if got := RowValue(c.in); !reflect.DeepEqual(got, c.want) {
			t.Errorf("RowValue(%#v) = %#v, want %#v", c.in, got, c.want)
		}
	}
}

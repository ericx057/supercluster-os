package federation

import (
	"reflect"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/result"
	"github.com/jackc/pgx/v5/pgtype"
)

func TestRecordKinds(t *testing.T) {
	col := func(name string, k result.ColumnKind) result.Column {
		return result.Column{Name: name, Kind: k}
	}
	null := result.Column{Name: "n", Kind: result.KindNull, Value: result.Value{IsNull: true}}
	legs := []legRows{
		{Source: "pg", Rows: []result.Row{{Columns: []result.Column{col("id", result.KindInt64), col("ok", result.KindBool), null}}}},
		{Source: "mongo", Rows: []result.Row{
			{Columns: []result.Column{col("id", result.KindInt64), col("v", result.KindFloat64)}},
			{Columns: []result.Column{col("v", result.KindString)}},
		}},
	}
	got := recordKinds(legs, "")
	want := map[string]result.ColumnKind{"id": result.KindInt64, "ok": result.KindBool, "v": result.KindString}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("union kinds = %v, want %v", got, want)
	}

	got = recordKinds(legs, "mongo")
	want = map[string]result.ColumnKind{"id": result.KindInt64, "ok": result.KindBool, "mongo__id": result.KindInt64, "mongo__v": result.KindString}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("join kinds = %v, want %v", got, want)
	}

	if got := recordKinds([]legRows{{Source: "pg"}, {Source: "pg"}}, "pg"); got != nil {
		t.Fatalf("a same-source join has ambiguous keys and must report no kinds, got %v", got)
	}
}

func TestOriginKinds(t *testing.T) {
	col := func(name string, k result.ColumnKind) result.Column { return result.Column{Name: name, Kind: k} }
	legs := []legRows{
		{Source: "pg", Object: "orders", Rows: []result.Row{{Columns: []result.Column{col("amount", result.KindString)}}}},
		{Source: "pg", Object: "invoices", Rows: []result.Row{{Columns: []result.Column{col("amount", result.KindInt64)}}}},
	}
	got := originKinds(legs, 0)
	want := map[RecordOrigin]map[string]result.ColumnKind{
		{Source: "pg", Object: "orders"}:   {"amount": result.KindString},
		{Source: "pg", Object: "invoices"}: {"amount": result.KindInt64},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("origin kinds = %v, want %v", got, want)
	}
	if originKinds(legs, 1) != nil || originKinds(legs[:1], 0) != nil {
		t.Fatal("joins and single targets carry no per-origin kinds")
	}
}

func TestKindOf_NarrowNumbers(t *testing.T) {
	for _, v := range []any{int32(7), int16(7), int8(7), int(7), uint32(7), uint16(7), uint8(7)} {
		if k, val := kindOf(v), valueOf(v); k != result.KindInt64 || val.Int64Val != 7 {
			t.Errorf("%T: kind=%v value=%+v", v, k, val)
		}
	}
	if k, val := kindOf(float32(1.5)), valueOf(float32(1.5)); k != result.KindFloat64 || val.Float64Val != 1.5 {
		t.Errorf("float32: kind=%v value=%+v", k, val)
	}
	if kindOf(uint64(1<<63)) != result.KindString {
		t.Error("a uint64 beyond int64 must stay text")
	}
}

func TestValueOf_DriverValuer(t *testing.T) {
	var n pgtype.Numeric
	if err := n.Scan("12345.678"); err != nil {
		t.Fatal(err)
	}
	if k, v := kindOf(n), valueOf(n); k != result.KindString || v.StringVal != "12345.678" {
		t.Fatalf("numeric: kind=%v value=%+v", k, v)
	}
	if v := valueOf(pgtype.Numeric{}); !v.IsNull {
		t.Fatalf("an invalid numeric is NULL, got %+v", v)
	}
}

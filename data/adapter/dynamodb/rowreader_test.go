package dynamodb_test

import (
	"context"
	"reflect"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	dyn "github.com/ericx057/supercluster-dataplane/data/adapter/dynamodb"
)

func TestStream_RowReader_NativeValuesAndStableColumns(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "pk", "sk", false)
	wc := fx.drv.lastClient(t)
	seed(t, wc, "Orders", dyn.Item{
		"pk": attrSV("a"), "sk": attrNV("0"), "price": attrNV("1.5"),
		"tags": {SS: []string{"x", "y"}},
		"meta": {M: map[string]dyn.AttrValue{"k": attrNV("2")}},
	})
	seed(t, wc, "Orders", dyn.Item{"pk": attrSV("a"), "sk": attrNV("1"), "extra": attrSV("e")})

	rs, err := fx.a.Stream(context.Background(), fx.conn, makeStreamQuery())
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer func() { _ = rs.Close() }()
	reader, ok := rs.(core.RowReader)
	if !ok {
		t.Fatalf("%T does not implement core.RowReader", rs)
	}
	var rows [][]any
	for rs.Next(context.Background()) {
		rows = append(rows, append([]any(nil), reader.Row()...))
	}
	if err := rs.Err(); err != nil {
		t.Fatalf("Err: %v", err)
	}
	if want := []string{"meta", "pk", "price", "sk", "tags"}; !reflect.DeepEqual(reader.Columns(), want) {
		t.Fatalf("Columns = %v, want %v", reader.Columns(), want)
	}
	want := [][]any{
		{`{"k":2}`, "a", 1.5, int64(0), `["x","y"]`},
		{nil, "a", nil, int64(1), nil},
	}
	if !reflect.DeepEqual(rows, want) {
		t.Fatalf("rows = %#v, want %#v", rows, want)
	}
}

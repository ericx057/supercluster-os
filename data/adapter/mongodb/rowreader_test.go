package mongodb

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type hexID string

func (h hexID) Hex() string { return string(h) }

type bsonDate int64

func (d bsonDate) Time() time.Time { return time.UnixMilli(int64(d)) }

func drainReader(t *testing.T, rs core.ResultStream) ([]string, [][]any) {
	t.Helper()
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
	return reader.Columns(), rows
}

func TestStream_RowReader_ProjectionOrderAndMissingFields(t *testing.T) {
	t.Parallel()
	fx := newStreamFixture(t)
	fx.coll.Seed(
		map[string]any{"_id": hexID("a1"), "b": "x", "a": int32(7)},
		map[string]any{"_id": hexID("a2"), "b": "y"},
	)
	q := makeSimpleEqQuery("orders", "b", core.NewStringFilterValue("x"))
	q.Projection = []string{"b", "a", "absent"}
	rs, err := fx.adapter.Stream(context.Background(), fx.conn, q)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer func() { _ = rs.Close() }()
	cols, rows := drainReader(t, rs)
	if !reflect.DeepEqual(cols, []string{"b", "a", "absent"}) {
		t.Fatalf("columns = %v, want projection order without _id", cols)
	}
	want := [][]any{{"x", int64(7), nil}, {"y", nil, nil}}
	if !reflect.DeepEqual(rows, want) {
		t.Fatalf("rows = %#v, want %#v", rows, want)
	}
}

func TestStream_RowReader_TypesAndSortedColumnsWithoutProjection(t *testing.T) {
	t.Parallel()
	fx := newStreamFixture(t)
	local := time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("x", 3600))
	fx.coll.Seed(map[string]any{
		"_id":     hexID("65a1"),
		"created": bsonDate(1700000000000),
		"seen":    local,
		"n":       int32(3),
		"f":       float32(1.5),
		"ok":      true,
		"nested":  map[string]any{"z": 1, "a": "b"},
		"tags":    []any{"p", int32(2)},
		"raw":     []byte{1, 2},
	})
	rs, err := fx.adapter.Stream(context.Background(), fx.conn, makeSimpleEqQuery("orders", "x", core.NewStringFilterValue("y")))
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer func() { _ = rs.Close() }()
	cols, rows := drainReader(t, rs)
	wantCols := []string{"_id", "created", "f", "n", "nested", "ok", "raw", "seen", "tags"}
	if !reflect.DeepEqual(cols, wantCols) {
		t.Fatalf("columns = %v, want %v", cols, wantCols)
	}
	want := []any{"65a1", time.UnixMilli(1700000000000).UTC(), float64(1.5), int64(3),
		`{"a":"b","z":1}`, true, []byte{1, 2}, local.UTC(), `["p",2]`}
	if len(rows) != 1 || !reflect.DeepEqual(rows[0], want) {
		t.Fatalf("row = %#v, want %#v", rows, want)
	}
}

func TestStream_EndOfStreamKeepsTerminalError(t *testing.T) {
	t.Parallel()
	boom := core.New(core.SOURCE_UNAVAILABLE, "boom")
	cur := newFakeCursor([]map[string]any{{"a": "1"}})
	cur.ErrAfter = boom
	out, errCh := base.StreamFromDocCursor(context.Background(), &mongoDocCursor{cur: cur}, base.DocStreamOptions{})
	rs := &mongoResultStream{out: out, errCh: errCh}
	for rs.Next(context.Background()) {
	}
	if rs.Next(context.Background()) {
		t.Fatal("Next after end of stream returned true")
	}
	if !errors.Is(rs.Err(), boom) {
		t.Fatalf("Err after repeated Next = %v, want %v", rs.Err(), boom)
	}
}

func TestStream_GatedRowFilterPushedIntoFind(t *testing.T) {
	t.Parallel()
	svc := mongoBuildService(t, mongoPolicyRowFilterYAML)
	a, conn := newGatedAdapter(t, svc)
	q := makeSimpleEqQuery("orders", "status", core.NewStringFilterValue("open"))
	rs, err := a.Stream(context.Background(), conn, q)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	_ = rs.Close()
	tape := conn.(*mongoConnection).db.(*fakeDatabase).Tape()
	if len(tape) == 0 || tape[0].Kind != "Find" {
		t.Fatalf("expected Find, got %+v", tape)
	}
	want := map[string]any{"$and": []any{
		map[string]any{"$and": []any{
			map[string]any{"status": "open"},
			map[string]any{"tenant_id": "acme"},
		}},
		map[string]any{"tenant_id": map[string]any{"$not": map[string]any{"$type": "array"}}},
	}}
	if !reflect.DeepEqual(tape[0].Filter, want) {
		t.Fatalf("Find filter = %v, want %v (tenant row filter + array guard ANDed in)", tape[0].Filter, want)
	}
}

func TestStream_GateDenyBlocksFind(t *testing.T) {
	t.Parallel()
	svc := mongoBuildService(t, mongoPolicyDenyYAML)
	a, conn := newGatedAdapter(t, svc)
	_, err := a.Stream(context.Background(), conn, makeSimpleEqQuery("orders", "x", core.NewStringFilterValue("y")))
	assertCoreCode(t, err, core.PERMISSION_DENIED)
	if tape := conn.(*mongoConnection).db.(*fakeDatabase).Tape(); len(tape) != 0 {
		t.Fatalf("denied stream reached the driver: %+v", tape)
	}
}

func TestGuardArrayFields_NotAndDottedPaths(t *testing.T) {
	t.Parallel()
	pf := core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpOr, Children: []core.FilterNode{
		{Op: core.FilterOpNot, Children: []core.FilterNode{
			{Op: core.FilterOpEq, Field: "org.tenant", Values: []core.FilterValue{core.NewStringFilterValue("globex")}},
		}},
		{Op: core.FilterOpIn, Field: "tenant", Values: []core.FilterValue{core.NewStringFilterValue("acme")}},
	}}}
	notArray := map[string]any{"$not": map[string]any{"$type": "array"}}
	got := guardArrayFields(map[string]any{"x": 1}, pf)
	want := map[string]any{"$and": []any{
		map[string]any{"x": 1},
		map[string]any{"org": notArray},
		map[string]any{"org.tenant": notArray},
		map[string]any{"tenant": notArray},
	}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("guardArrayFields = %v, want %v", got, want)
	}
	if got := guardArrayFields(map[string]any{"x": 1}, core.FilterDoc{}); !reflect.DeepEqual(got, map[string]any{"x": 1}) {
		t.Fatalf("no policy filter must leave the user filter untouched, got %v", got)
	}
}

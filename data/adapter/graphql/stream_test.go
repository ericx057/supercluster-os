package graphql

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestStream_SingleListFieldYieldsRowPerElement(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{
		Status: 200,
		Body:   []byte(`{"data":{"items":[{"id":"1"},{"id":"2"},{"id":"3"}]}}`),
	})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	s, err := a.Stream(context.Background(), conn, queryWithVars("GetItem", map[string]core.FilterValue{
		"id": core.NewStringFilterValue("x"),
	}))
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer s.Close()
	var n int
	for s.Next(context.Background()) {
		n++
	}
	if err := s.Err(); err != nil {
		t.Fatalf("Err=%v", err)
	}
	if n != 3 {
		t.Fatalf("expected 3 rows, got %d", n)
	}
}

func TestStream_NonListDataYieldsOneRow(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{
		Status: 200,
		Body:   []byte(`{"data":{"item":{"id":"42","name":"x"}}}`),
	})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	s, err := a.Stream(context.Background(), conn, queryWithVars("GetItem", map[string]core.FilterValue{
		"id": core.NewStringFilterValue("x"),
	}))
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer s.Close()
	var n int
	for s.Next(context.Background()) {
		n++
	}
	if n != 1 {
		t.Fatalf("expected 1 row, got %d", n)
	}
}

func TestStream_RowReaderExposesColumnsAndValues(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{
		Status: 200,
		Body:   []byte(`{"data":{"items":[{"id":"1","n":2,"tags":["a"]},{"id":"2","x":true}]}}`),
	})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	s, err := a.Stream(context.Background(), conn, queryWithVars("GetItem", map[string]core.FilterValue{
		"id": core.NewStringFilterValue("x"),
	}))
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer s.Close()
	r, ok := s.(core.RowReader)
	if !ok {
		t.Fatalf("%T does not implement core.RowReader", s)
	}
	var rows [][]any
	for s.Next(context.Background()) {
		rows = append(rows, append([]any(nil), r.Row()...))
	}
	if !reflect.DeepEqual(r.Columns(), []string{"id", "n", "tags"}) {
		t.Fatalf("columns=%v", r.Columns())
	}
	if want := [][]any{{"1", int64(2), `["a"]`}, {"2", nil, nil}}; !reflect.DeepEqual(rows, want) {
		t.Fatalf("rows=%#v want %#v", rows, want)
	}
}

func TestStream_NullDataYieldsNoRows(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{
		Status: 200,
		Body:   []byte(`{"data":null}`),
	})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	s, err := a.Stream(context.Background(), conn, queryWithVars("GetItem", map[string]core.FilterValue{
		"id": core.NewStringFilterValue("x"),
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.Next(context.Background()) {
		t.Fatal("expected no rows for null data")
	}
}

func TestStream_RejectsClosedConn(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	_ = a.Close(conn)
	_, err := a.Stream(context.Background(), conn, queryWithVars("GetItem", map[string]core.FilterValue{"id": core.NewStringFilterValue("x")}))
	if err == nil {
		t.Fatal("expected reject")
	}
}

func TestStream_RejectsWrongConnType(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	_, err := a.Stream(context.Background(), wrongConn{}, queryWithVars("GetItem", nil))
	if err == nil {
		t.Fatal("expected reject")
	}
}

func TestStream_RejectsUnknownOperation(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	_, err := a.Stream(context.Background(), conn, queryWithVars("DoesNotExist", nil))
	if err == nil {
		t.Fatal("expected reject")
	}
}

func TestStream_RejectsNonQueryKind(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	_, err := a.Stream(context.Background(), conn, queryWithVars("AddItem", nil))
	if err == nil {
		t.Fatal("expected reject for non-query operation")
	}
}

func TestStream_MapsHTTPError(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{Status: 500, Body: []byte("oops")})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	_, err := a.Stream(context.Background(), conn, queryWithVars("GetItem", map[string]core.FilterValue{"id": core.NewStringFilterValue("x")}))
	ce, _ := err.(*core.Error)
	if ce == nil || ce.Code != core.SOURCE_UNAVAILABLE {
		t.Fatalf("want SOURCE_UNAVAILABLE got %v", err)
	}
}

func TestStream_MapsGraphqlErrors(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{
		Status: 200,
		Body:   []byte(`{"errors":[{"message":"oops"}]}`),
	})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	_, err := a.Stream(context.Background(), conn, queryWithVars("GetItem", map[string]core.FilterValue{"id": core.NewStringFilterValue("x")}))
	ce, _ := err.(*core.Error)
	if ce == nil || ce.Code != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY got %v", err)
	}
	if !strings.Contains(ce.Error(), "graphql_response_errors") {
		t.Fatalf("expected graphql_response_errors token in %q", ce.Error())
	}
}

func TestStream_CloseIdempotent(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{
		Status: 200,
		Body:   []byte(`{"data":{"items":[{"id":"1"}]}}`),
	})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	s, _ := a.Stream(context.Background(), conn, queryWithVars("GetItem", map[string]core.FilterValue{"id": core.NewStringFilterValue("x")}))
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal("Close not idempotent")
	}
}

func TestStream_HonorsCtxCancellation(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{
		Status: 200,
		Body:   []byte(`{"data":{"items":[{"id":"1"},{"id":"2"}]}}`),
	})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	s, _ := a.Stream(context.Background(), conn, queryWithVars("GetItem", map[string]core.FilterValue{"id": core.NewStringFilterValue("x")}))
	defer s.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if s.Next(ctx) {
		t.Fatal("expected Next to bail on canceled ctx")
	}
	if err := s.Err(); err == nil {
		t.Fatal("expected Err to surface ctx cancellation")
	}
}

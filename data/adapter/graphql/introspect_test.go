package graphql

import (
	"context"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const introspectionResponse = `{
  "data": {
    "__schema": {
      "types": [
        {"name": "Query", "kind": "OBJECT", "fields": [
          {"name": "item", "type": {"name": "Item", "kind": "OBJECT"}}
        ]},
        {"name": "Item", "kind": "OBJECT", "fields": [
          {"name": "id", "type": {"name": "ID", "kind": "SCALAR"}},
          {"name": "name", "type": {"name": "String", "kind": "SCALAR"}}
        ]},
        {"name": "__Schema", "kind": "OBJECT", "fields": []}
      ]
    }
  }
}`

func TestIntrospect_LiveIntrospectionQuery(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{
		Status: 200,
		Body:   []byte(introspectionResponse),
	})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	sch, err := a.Introspect(context.Background(), conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if sch.AdapterID != "graphql" {
		t.Fatalf("AdapterID=%q", sch.AdapterID)
	}
	if len(sch.Objects) == 0 {
		t.Fatal("expected at least one object")
	}
	var seenItem bool
	for _, o := range sch.Objects {
		if strings.HasPrefix(o.Name, "__") {
			t.Fatalf("introspection-internal type %q leaked into schema", o.Name)
		}
		if o.Name == "Item" {
			seenItem = true
			if len(o.Columns) != 2 {
				t.Fatalf("Item columns=%d", len(o.Columns))
			}
		}
	}
	if !seenItem {
		t.Fatal("Item type missing")
	}
}

func TestIntrospect_DisabledRequiresSDL(t *testing.T) {
	fd := newFakeDriver()
	a := newGraphqlAdapter(t, fd)
	cfg := newConnConfig(map[string]string{
		"allow_introspection": "false",
		"schema_document":     "type Item { id: ID! name: String! } type Query { item(id: ID!): Item }",
	})
	conn, err := a.Connect(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close(conn)
	sch, err := a.Introspect(context.Background(), conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	var seenItem bool
	for _, o := range sch.Objects {
		if o.Name == "Item" {
			seenItem = true
			if len(o.Columns) < 2 {
				t.Fatalf("Item columns=%d", len(o.Columns))
			}
		}
	}
	if !seenItem {
		t.Fatal("Item missing from SDL-parsed schema")
	}
	if fd.Attempts() != 0 {
		t.Fatal("Introspect with allow_introspection=false must not hit the network")
	}
}

func TestIntrospect_SDLParseError(t *testing.T) {
	fd := newFakeDriver()
	a := newGraphqlAdapter(t, fd)
	cfg := newConnConfig(map[string]string{
		"allow_introspection": "false",
		"schema_document":     "this is not SDL { broken",
	})
	conn, err := a.Connect(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close(conn)
	_, err = a.Introspect(context.Background(), conn)
	if err == nil {
		t.Fatal("expected SDL parse error")
	}
	ce, _ := err.(*core.Error)
	if ce == nil || !strings.Contains(ce.Error(), "graphql_introspect_sdl_parse") {
		t.Fatalf("want graphql_introspect_sdl_parse, got %v", err)
	}
}

func TestIntrospect_RejectsClosedConn(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	_ = a.Close(conn)
	_, err := a.Introspect(context.Background(), conn)
	if err == nil {
		t.Fatal("expected reject on closed conn")
	}
}

func TestIntrospect_RejectsWrongConnType(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	_, err := a.Introspect(context.Background(), wrongConn{})
	if err == nil {
		t.Fatal("expected reject")
	}
}

func TestIntrospect_MapsHTTPError(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{Status: 500, Body: []byte("oops")})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	_, err := a.Introspect(context.Background(), conn)
	ce, _ := err.(*core.Error)
	if ce == nil || ce.Code != core.SOURCE_UNAVAILABLE {
		t.Fatalf("want SOURCE_UNAVAILABLE, got %v", err)
	}
}

func TestIntrospect_RejectsMalformedJSON(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{Status: 200, Body: []byte(`not-json`)})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	_, err := a.Introspect(context.Background(), conn)
	if err == nil {
		t.Fatal("expected parse error")
	}
	ce, _ := err.(*core.Error)
	if ce == nil || !strings.Contains(ce.Error(), "graphql_introspect_parse") {
		t.Fatalf("want graphql_introspect_parse, got %v", err)
	}
}

func TestIntrospect_MapsGraphqlErrors(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{
		Status: 200,
		Body:   []byte(`{"errors":[{"message":"introspection disabled by server"}]}`),
	})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	_, err := a.Introspect(context.Background(), conn)
	ce, _ := err.(*core.Error)
	if ce == nil || ce.Code != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY, got %v", err)
	}
}

package rest

import (
	"context"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestIntrospect_NoOpenAPIURL_ReturnsFreeForm(t *testing.T) {
	a, conn := connect(t, newFakeDriver())
	defer a.Close(conn)
	s, err := a.Introspect(context.Background(), conn)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Objects) != 1 || s.Objects[0].Name != "free-form" {
		t.Fatalf("objects=%+v", s.Objects)
	}
}

func TestIntrospect_OpenAPIURL_FetchesAndParses(t *testing.T) {
	const spec = `{
        "openapi": "3.0.0",
        "paths": {
            "/users": {
                "get": {
                    "parameters": [
                        {"name": "limit", "in": "query", "required": false},
                        {"name": "cursor", "in": "query", "required": false}
                    ]
                }
            },
            "/users/{id}": {
                "get": {
                    "parameters": [{"name": "id", "in": "path", "required": true}]
                }
            }
        }
    }`
	fd := newFakeDriver()
	fd.handle("GET", "https://api.example.test/openapi.json", fakeResponse{Status: 200, Body: []byte(spec)})
	a := newRestAdapter(t, fd)
	conn, err := a.Connect(context.Background(), newConnConfig(map[string]string{
		"openapi_url": "https://api.example.test/openapi.json",
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close(conn)
	s, err := a.Introspect(context.Background(), conn)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Objects) != 2 {
		t.Fatalf("objects=%d", len(s.Objects))
	}
	if s.AdapterID != "rest" {
		t.Fatalf("adapter=%s", s.AdapterID)
	}
}

func TestIntrospect_OpenAPIURL_NotInAllowlist_Rejected(t *testing.T) {
	a := newRestAdapter(t, newFakeDriver())
	_, err := a.Connect(context.Background(), newConnConfig(map[string]string{
		"openapi_url":   "https://other.test/openapi.json",
		"allowed_hosts": "api.example.test",
	}))
	if err == nil {
		t.Fatal("expected reject at Connect")
	}
}

func TestIntrospect_OpenAPIURL_4xx(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("GET", "https://api.example.test/openapi.json", fakeResponse{Status: 404})
	a := newRestAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(map[string]string{
		"openapi_url": "https://api.example.test/openapi.json",
	}))
	defer a.Close(conn)
	_, err := a.Introspect(context.Background(), conn)
	if err == nil {
		t.Fatal("expected error on 404")
	}
}

func TestIntrospect_OpenAPIURL_MalformedJSON(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("GET", "https://api.example.test/openapi.json", fakeResponse{Status: 200, Body: []byte("not json")})
	a := newRestAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(map[string]string{
		"openapi_url": "https://api.example.test/openapi.json",
	}))
	defer a.Close(conn)
	_, err := a.Introspect(context.Background(), conn)
	if err == nil {
		t.Fatal("expected parse error")
	}
	var ce *core.Error
	if asCoreErr(err, &ce) && ce.Code != core.INVALID_QUERY {
		t.Fatalf("expected INVALID_QUERY, got %s", ce.Code)
	}
}

func TestIntrospect_OpenAPIURL_MissingVersion(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("GET", "https://api.example.test/openapi.json", fakeResponse{Status: 200, Body: []byte(`{"paths":{}}`)})
	a := newRestAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(map[string]string{
		"openapi_url": "https://api.example.test/openapi.json",
	}))
	defer a.Close(conn)
	_, err := a.Introspect(context.Background(), conn)
	if err == nil {
		t.Fatal("expected version error")
	}
}

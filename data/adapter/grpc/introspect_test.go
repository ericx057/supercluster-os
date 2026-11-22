package grpc

import (
	"context"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestIntrospect_StaticHappyPath(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	conn, err := a.Connect(context.Background(), connectionConfigFromOpts(t))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer a.Close(conn)
	schema, err := a.Introspect(context.Background(), conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if schema.AdapterID != "grpc" {
		t.Errorf("Schema.AdapterID: got %q", schema.AdapterID)
	}
	if schema.AdapterVersion == "" {
		t.Error("Schema.AdapterVersion empty")
	}
	if schema.RefreshedAt.IsZero() {
		t.Error("Schema.RefreshedAt zero")
	}
	if len(schema.Objects) == 0 {
		t.Fatal("Schema.Objects empty")
	}
	var found bool
	for _, obj := range schema.Objects {
		if obj.Kind != "service" {
			t.Errorf("Object %q: Kind=%q, want service", obj.Name, obj.Kind)
		}
		if obj.Name == "test.v1.Echo" {
			found = true
			if len(obj.Columns) == 0 {
				t.Errorf("Echo service: no methods recorded")
			}
			for _, c := range obj.Columns {
				if c.Name == "Ping" {
					return
				}
			}
		}
	}
	if !found {
		t.Error("test.v1.Echo service missing from Schema")
	}
}

func TestIntrospect_ForeignConnectionRejected(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	_, err := a.Introspect(context.Background(), &fakeConnection{})
	assertGrpcError(t, err, core.INVALID_QUERY, "grpc_connection_foreign")
}

func TestIntrospect_ReflectionEnabledWithoutFetcherFails(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	cfg := connectionConfigFromOpts(t)
	cfg.Options["allow_reflection"] = "true"
	delete(cfg.Options, "descriptor_set_b64")
	_, err := a.Connect(context.Background(), cfg)
	if err == nil {
		t.Fatal("expected Connect to fail with a fetch-less ReflectionSource")
	}
}

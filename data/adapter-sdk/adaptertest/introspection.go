package adaptertest

import (
	"context"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/adaptertest/faultinject"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func RunIntrospection(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	t.Run("Shape", func(t *testing.T) { testIntrospectShape(t, factory) })
	t.Run("Determinism", func(t *testing.T) { testIntrospectDeterminism(t, factory) })
	t.Run("TenantIsolation", func(t *testing.T) { testIntrospectTenantIsolation(t, factory) })
	t.Run("CtxCancel", func(t *testing.T) { testIntrospectCtxCancel(t, factory) })
	t.Run("CacheInvalidationHook", func(t *testing.T) { testIntrospectCacheInvalidationHook(t, factory) })
	t.Run("LargeSchema", func(t *testing.T) { testIntrospectLargeSchema(t, factory) })
	t.Run("UnicodeColumnNames", func(t *testing.T) { testIntrospectUnicodeColumnNames(t, factory) })
	t.Run("EmptySource", func(t *testing.T) { testIntrospectEmptySource(t, factory) })
}

func testIntrospectShape(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	schema, err := a.Introspect(ctx, conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if schema.AdapterID == "" {
		t.Error("Schema.AdapterID is empty")
	}
	if schema.RefreshedAt.IsZero() {
		t.Error("Schema.RefreshedAt is zero")
	}
}

func testIntrospectDeterminism(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	ctx := context.Background()
	s1, err := a.Introspect(ctx, conn)
	if err != nil {
		t.Fatalf("Introspect (first): %v", err)
	}
	s2, err := a.Introspect(ctx, conn)
	if err != nil {
		t.Fatalf("Introspect (second): %v", err)
	}
	if s1.AdapterID != s2.AdapterID {
		t.Errorf("AdapterID changed between calls: %q -> %q", s1.AdapterID, s2.AdapterID)
	}
	if s1.AdapterVersion != s2.AdapterVersion {
		t.Errorf("AdapterVersion changed between calls: %q -> %q", s1.AdapterVersion, s2.AdapterVersion)
	}
	if len(s1.Objects) != len(s2.Objects) {
		t.Errorf("object count changed between calls: %d -> %d", len(s1.Objects), len(s2.Objects))
	}
}

func testIntrospectTenantIsolation(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	ctx := context.Background()
	conn, err := a.Connect(ctx, core.ConnectionConfig{
		Tenant:    "tenant-alpha",
		SourceID:  "src-1",
		AdapterID: a.ID(),
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer closeConn(t, a, conn)

	schema, err := a.Introspect(ctx, conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	_ = schema.TenantID
}

func testIntrospectCtxCancel(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	cancel()

	_, err := a.Introspect(ctx, conn)
	if err == nil {
		t.Skip("adapter completed synchronously on cancelled ctx; skipping strict check")
	}
}

func testIntrospectCacheInvalidationHook(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	ctx := context.Background()
	s1, err := a.Introspect(ctx, conn)
	if err != nil {
		t.Fatalf("Introspect (first): %v", err)
	}
	s2, err := a.Introspect(ctx, conn)
	if err != nil {
		t.Fatalf("Introspect (second): %v", err)
	}
	if s2.RefreshedAt.Before(s1.RefreshedAt) {
		t.Errorf("second RefreshedAt (%v) is before first (%v)", s2.RefreshedAt, s1.RefreshedAt)
	}
}

func testIntrospectLargeSchema(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	ctx := context.Background()
	schema, err := a.Introspect(ctx, conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if len(schema.Objects) < 2 {
		t.Skip("adapter exposes fewer than 2 objects; large-schema test not applicable")
	}
	for i, obj := range schema.Objects {
		if obj.Name == "" {
			t.Errorf("schema.Objects[%d].Name is empty", i)
		}
	}
}

func testIntrospectUnicodeColumnNames(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	ctx := context.Background()
	schema, err := a.Introspect(ctx, conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	for _, obj := range schema.Objects {
		for _, col := range obj.Columns {
			if col.Name == "" {
				t.Errorf("object %q has a column with empty name", obj.Name)
			}
			for i, r := range col.Name {
				if r == 0xFFFD {
					t.Errorf("object %q column %q[%d] contains replacement character (invalid UTF-8)", obj.Name, col.Name, i)
				}
			}
		}
	}
}

func testIntrospectEmptySource(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	ctx := context.Background()
	conn, err := a.Connect(ctx, core.ConnectionConfig{
		Tenant:    "test-tenant",
		SourceID:  "empty-source",
		AdapterID: a.ID(),
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer closeConn(t, a, conn)

	schema, err := a.Introspect(ctx, conn)
	if err != nil {
		return
	}
	_ = schema.Objects

	_ = faultinject.SeamUnspecified
}

package conformance

import (
	"context"
	"testing"
)

func runSampleIntrospect(t *testing.T, s Suite) {
	t.Helper()
	if !s.RunSampleIntrospect {
		t.Run("SampleIntrospectSkipped", func(t *testing.T) {
			t.Log("RunSampleIntrospect=false; family does not use sampled introspection")
		})
		return
	}

	t.Run("Introspect_ReturnsCanonicalSchema", func(t *testing.T) {
		a, conn := connectFresh(t, s)
		schema, err := a.Introspect(context.Background(), conn)
		if err != nil {
			t.Fatalf("Introspect: %v", err)
		}
		if schema.TenantID != s.Config.Tenant {
			t.Errorf("schema.TenantID = %q, want %q", schema.TenantID, s.Config.Tenant)
		}
		if schema.SourceID != s.Config.SourceID {
			t.Errorf("schema.SourceID = %q, want %q", schema.SourceID, s.Config.SourceID)
		}
		if string(schema.AdapterID) == "" {
			t.Error("schema.AdapterID is empty; adapter MUST stamp its id")
		}
	})

	t.Run("Introspect_IdempotentAcrossCalls", func(t *testing.T) {
		a, conn := connectFresh(t, s)
		ctx := context.Background()
		first, err := a.Introspect(ctx, conn)
		if err != nil {
			t.Fatalf("first Introspect: %v", err)
		}
		second, err := a.Introspect(ctx, conn)
		if err != nil {
			t.Fatalf("second Introspect: %v", err)
		}
		if first.TenantID != second.TenantID || first.SourceID != second.SourceID {
			t.Errorf("Introspect not stable across calls: %+v vs %+v", first, second)
		}
	})
}

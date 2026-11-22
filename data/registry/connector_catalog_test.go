package registry

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestConnectorCatalog_ListFourSources(t *testing.T) {
	cat := NewInMemoryConnectorCatalog()
	ctx := context.Background()

	entries := []ConnectorEntry{
		{
			SourceID:          "sf-acme",
			AdapterID:         core.AdapterID("salesforce"),
			Capabilities:      core.Capabilities{SupportsStreaming: true},
			AuthState:         AuthStateOK,
			LastSync:          time.Now(),
			RateCeilingPerMin: 100,
		},
		{
			SourceID:          "gcal-acme",
			AdapterID:         core.AdapterID("gcalendar"),
			Capabilities:      core.Capabilities{SupportsSubscriptions: true},
			AuthState:         AuthStateOK,
			LastSync:          time.Now(),
			RateCeilingPerMin: 200,
		},
		{
			SourceID:          "zd-acme",
			AdapterID:         core.AdapterID("zendesk"),
			Capabilities:      core.Capabilities{SupportsAggregation: true},
			AuthState:         AuthStateOK,
			LastSync:          time.Now(),
			RateCeilingPerMin: 300,
		},
		{
			SourceID:          "gmeet-acme",
			AdapterID:         core.AdapterID("gmeet"),
			Capabilities:      core.Capabilities{SupportsPerRowHashing: true},
			AuthState:         AuthStateOK,
			LastSync:          time.Now(),
			RateCeilingPerMin: 400,
		},
	}

	for _, e := range entries {
		if err := cat.Upsert("t1", e); err != nil {
			t.Fatalf("Upsert(%q) failed: %v", e.SourceID, err)
		}
	}

	got, err := cat.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List returned error: %v", err)
	}
	if len(got) != 4 {
		t.Fatalf("expected 4 entries, got %d", len(got))
	}

	wantOrder := []string{"gcal-acme", "gmeet-acme", "sf-acme", "zd-acme"}
	for i, want := range wantOrder {
		if got[i].SourceID != want {
			t.Errorf("index %d: expected SourceID=%q, got %q", i, want, got[i].SourceID)
		}
	}

	for _, e := range got {
		if e.SourceID == "sf-acme" {
			if !e.Capabilities.SupportsStreaming {
				t.Error("sf-acme: SupportsStreaming lost")
			}
			if e.RateCeilingPerMin != 100 {
				t.Errorf("sf-acme: RateCeilingPerMin=%d, want 100", e.RateCeilingPerMin)
			}
		}
	}
}

func TestConnectorCatalog_ExpiredAuthVisible(t *testing.T) {
	cat := NewInMemoryConnectorCatalog()
	ctx := context.Background()

	e := ConnectorEntry{
		SourceID:          "sf-expired",
		AdapterID:         core.AdapterID("salesforce"),
		AuthState:         AuthStateExpired,
		RateCeilingPerMin: 50,
	}
	if err := cat.Upsert("t1", e); err != nil {
		t.Fatalf("Upsert failed: %v", err)
	}

	got, err := cat.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List returned error: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(got))
	}
	if got[0].AuthState != AuthStateExpired {
		t.Errorf("expected AuthStateExpired, got %q", got[0].AuthState)
	}
}

func TestConnectorCatalog_ZeroAuthStateNormalizesToUnconfigured(t *testing.T) {
	cat := NewInMemoryConnectorCatalog()
	ctx := context.Background()

	e := ConnectorEntry{
		SourceID:          "sf-noauth",
		AdapterID:         core.AdapterID("salesforce"),
		RateCeilingPerMin: 10,
	}
	if err := cat.Upsert("t1", e); err != nil {
		t.Fatalf("Upsert failed: %v", err)
	}

	got, err := cat.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List returned error: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(got))
	}
	if got[0].AuthState != AuthStateUnconfigured {
		t.Errorf("expected AuthStateUnconfigured, got %q", got[0].AuthState)
	}
}

func TestConnectorCatalog_UnknownTenantReturnsEmptyNilError(t *testing.T) {
	cat := NewInMemoryConnectorCatalog()
	ctx := context.Background()

	got, err := cat.List(ctx, "no-such-tenant")
	if err != nil {
		t.Fatalf("expected nil error for unknown tenant, got %v", err)
	}
	if len(got) != 0 {
		t.Errorf("expected empty slice, got %d entries", len(got))
	}
}

func TestConnectorCatalog_UpsertValidationEmptyTenant(t *testing.T) {
	cat := NewInMemoryConnectorCatalog()

	e := ConnectorEntry{SourceID: "sf-x", AdapterID: core.AdapterID("salesforce")}
	err := cat.Upsert("", e)
	if err == nil {
		t.Fatal("expected error for empty tenant, got nil")
	}
	var ce *core.Error
	if !errorAs(err, &ce) {
		t.Errorf("expected *core.Error, got %T: %v", err, err)
	}
}

func TestConnectorCatalog_UpsertValidationEmptySourceID(t *testing.T) {
	cat := NewInMemoryConnectorCatalog()

	e := ConnectorEntry{AdapterID: core.AdapterID("salesforce")}
	err := cat.Upsert("t1", e)
	if err == nil {
		t.Fatal("expected error for empty SourceID, got nil")
	}
	var ce *core.Error
	if !errorAs(err, &ce) {
		t.Errorf("expected *core.Error, got %T: %v", err, err)
	}

	ctx := context.Background()
	got, listErr := cat.List(ctx, "t1")
	if listErr != nil {
		t.Fatalf("List returned error: %v", listErr)
	}
	if len(got) != 0 {
		t.Errorf("expected 0 entries after failed Upsert, got %d", len(got))
	}
}

func TestConnectorCatalog_ReUpsertOverwrites(t *testing.T) {
	cat := NewInMemoryConnectorCatalog()
	ctx := context.Background()

	e1 := ConnectorEntry{
		SourceID:          "sf-x",
		AdapterID:         core.AdapterID("salesforce"),
		AuthState:         AuthStateOK,
		RateCeilingPerMin: 100,
	}
	if err := cat.Upsert("t1", e1); err != nil {
		t.Fatalf("first Upsert failed: %v", err)
	}

	e2 := ConnectorEntry{
		SourceID:          "sf-x",
		AdapterID:         core.AdapterID("salesforce"),
		AuthState:         AuthStateExpired,
		RateCeilingPerMin: 999,
	}
	if err := cat.Upsert("t1", e2); err != nil {
		t.Fatalf("second Upsert failed: %v", err)
	}

	got, err := cat.List(ctx, "t1")
	if err != nil {
		t.Fatalf("List returned error: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("expected 1 entry after re-Upsert, got %d", len(got))
	}
	if got[0].AuthState != AuthStateExpired {
		t.Errorf("expected AuthStateExpired after overwrite, got %q", got[0].AuthState)
	}
	if got[0].RateCeilingPerMin != 999 {
		t.Errorf("expected RateCeilingPerMin=999, got %d", got[0].RateCeilingPerMin)
	}
}

func TestConnectorCatalog_ListReturnsCopies(t *testing.T) {
	cat := NewInMemoryConnectorCatalog()
	ctx := context.Background()

	e := ConnectorEntry{
		SourceID:          "sf-x",
		AdapterID:         core.AdapterID("salesforce"),
		AuthState:         AuthStateOK,
		RateCeilingPerMin: 50,
	}
	if err := cat.Upsert("t1", e); err != nil {
		t.Fatalf("Upsert failed: %v", err)
	}

	got, _ := cat.List(ctx, "t1")
	got[0].RateCeilingPerMin = 9999
	got[0].AuthState = AuthStateExpired

	got2, _ := cat.List(ctx, "t1")
	if got2[0].RateCeilingPerMin != 50 {
		t.Errorf("mutation bled into catalog: got %d, want 50", got2[0].RateCeilingPerMin)
	}
	if got2[0].AuthState != AuthStateOK {
		t.Errorf("mutation bled into catalog: got %q, want ok", got2[0].AuthState)
	}
}

func TestConnectorCatalog_ConcurrentUpsertList(t *testing.T) {
	const (
		writers = 8
		readers = 8
		ops     = 50
		tenant  = "race-tenant"
	)
	cat := NewInMemoryConnectorCatalog()
	ctx := context.Background()

	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			for j := 0; j < ops; j++ {
				_ = cat.Upsert(tenant, ConnectorEntry{
					SourceID:  fmt.Sprintf("src-%d-%d", n, j),
					AdapterID: core.AdapterID("salesforce"),
					AuthState: AuthStateOK,
				})
			}
		}(i)
	}
	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < ops; j++ {
				_, _ = cat.List(ctx, tenant)
			}
		}()
	}
	wg.Wait()

	got, err := cat.List(ctx, tenant)
	if err != nil {
		t.Fatalf("final List error: %v", err)
	}
	if len(got) < ops {
		t.Errorf("expected at least %d entries, got %d", ops, len(got))
	}
}

func errorAs(err error, target **core.Error) bool {
	if err == nil {
		return false
	}
	if ce, ok := err.(*core.Error); ok {
		*target = ce
		return true
	}
	return false
}

func TestInMemoryConnectorCatalog_Remove(t *testing.T) {
	c := NewInMemoryConnectorCatalog()
	if err := c.Upsert("acme", ConnectorEntry{SourceID: "warehouse"}); err != nil {
		t.Fatalf("upsert warehouse: %v", err)
	}
	if err := c.Upsert("acme", ConnectorEntry{SourceID: "billing"}); err != nil {
		t.Fatalf("upsert billing: %v", err)
	}

	if err := c.Remove("acme", "warehouse"); err != nil {
		t.Fatalf("remove: %v", err)
	}
	got, err := c.List(context.Background(), "acme")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(got) != 1 || got[0].SourceID != "billing" {
		t.Fatalf("after remove, list = %+v; want billing only", got)
	}

	if err := c.Upsert("globex", ConnectorEntry{SourceID: "billing"}); err != nil {
		t.Fatalf("upsert globex: %v", err)
	}
	if err := c.Remove("acme", "billing"); err != nil {
		t.Fatalf("remove billing: %v", err)
	}
	other, err := c.List(context.Background(), "globex")
	if err != nil {
		t.Fatalf("list globex: %v", err)
	}
	if len(other) != 1 {
		t.Fatalf("removing acme/billing also removed globex's: %+v", other)
	}

	if err := c.Remove("acme", "gone"); err != nil {
		t.Fatalf("removing an absent entry should be a no-op, got %v", err)
	}
	if err := c.Remove("", "x"); err == nil {
		t.Fatal("empty tenant should be refused")
	}
	if err := c.Remove("acme", ""); err == nil {
		t.Fatal("empty source id should be refused")
	}
}

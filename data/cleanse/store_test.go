package cleanse

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func vr(tenant, name string, v Version) VersionedRuleset {
	return VersionedRuleset{
		Tenant: tenant, Version: v,
		Ruleset: Ruleset{Name: name, Target: Target{Source: "s", Object: "o"},
			Rules: []Rule{{ID: "1", Column: "c", Type: RuleTypeNormalize, Ops: []string{"trim"}}}},
	}
}

func TestMemoryStorePutGetVersions(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	if _, err := s.Put(ctx, vr("t1", "r", 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, vr("t1", "r", 2)); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(ctx, "t1", "r")
	if err != nil || got.Version != 2 {
		t.Fatalf("Get latest = v%d/%v, want v2", got.Version, err)
	}
	if g1, err := s.GetVersion(ctx, "t1", "r", 1); err != nil || g1.Version != 1 {
		t.Fatalf("GetVersion 1 = v%d/%v", g1.Version, err)
	}
	if _, err := s.Put(ctx, vr("t1", "r", 2)); err == nil {
		t.Error("duplicate version must be rejected")
	}
}

func TestMemoryStoreTenantIsolationAndRevoke(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	_, _ = s.Put(ctx, vr("t1", "r", 1))
	_, _ = s.Put(ctx, vr("t2", "r", 1))
	list, _ := s.List(ctx, "t1")
	if len(list) != 1 {
		t.Fatalf("List(t1) = %d, want 1 (no cross-tenant leak)", len(list))
	}
	if err := s.Revoke(ctx, "t1", "r"); err != nil {
		t.Fatal(err)
	}
	_, err := s.Get(ctx, "t1", "r")
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SCHEMA_NOT_FOUND {
		t.Errorf("revoked Get: want SCHEMA_NOT_FOUND, got %v", err)
	}
	pinned, err := s.GetVersion(ctx, "t1", "r", 1)
	if err != nil || pinned.Version != 1 {
		t.Errorf("revoked GetVersion (pinned): want v1 still fetchable, got v%d/%v", pinned.Version, err)
	}
}

func TestNewVersion(t *testing.T) {
	if _, err := NewVersion(0); err == nil {
		t.Error("version 0 must be rejected")
	}
	if v, err := NewVersion(3); err != nil || v.Int64() != 3 || v.String() != "3" {
		t.Errorf("NewVersion(3) = %v/%v", v, err)
	}
}

func TestMemoryStorePutEmptyName(t *testing.T) {
	s := NewMemoryStore()
	if _, err := s.Put(context.Background(), VersionedRuleset{
		Tenant: "t1", Version: 1,
		Ruleset: Ruleset{Name: "", Target: Target{Source: "s", Object: "o"},
			Rules: []Rule{{ID: "1", Column: "c", Type: RuleTypeNormalize, Ops: []string{"trim"}}}},
	}); err == nil {
		t.Error("empty ruleset name must be rejected by Put")
	}
}

func TestMemoryStoreGetVersionNotFound(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	_, _ = s.Put(ctx, vr("t1", "r", 1))
	var ce *core.Error
	_, err := s.GetVersion(ctx, "t1", "r", 99)
	if !errors.As(err, &ce) || ce.Code != core.SCHEMA_NOT_FOUND {
		t.Errorf("GetVersion not found: want SCHEMA_NOT_FOUND, got %v", err)
	}
}

func TestMemoryStoreListAllTenants(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	_, _ = s.Put(ctx, vr("t1", "r", 1))
	_, _ = s.Put(ctx, vr("t2", "r", 1))
	list, err := s.List(ctx, "")
	if err != nil || len(list) < 2 {
		t.Errorf("List all tenants: got %d items, want >=2, err %v", len(list), err)
	}
}

func TestMemoryStoreRevokeNotFound(t *testing.T) {
	s := NewMemoryStore()
	var ce *core.Error
	if err := s.Revoke(context.Background(), "t1", "ghost"); !errors.As(err, &ce) || ce.Code != core.SCHEMA_NOT_FOUND {
		t.Errorf("revoke not found: want SCHEMA_NOT_FOUND, got %v", err)
	}
}

func TestMemoryStorePutEmptyTenant(t *testing.T) {
	s := NewMemoryStore()
	if _, err := s.Put(context.Background(), VersionedRuleset{
		Tenant: "", Version: 1,
		Ruleset: Ruleset{Name: "r", Target: Target{Source: "s", Object: "o"},
			Rules: []Rule{{ID: "1", Column: "c", Type: RuleTypeNormalize, Ops: []string{"trim"}}}},
	}); err == nil {
		t.Error("empty tenant must be rejected by Put")
	}
}

func TestMemoryStoreGetVersionMissingEntry(t *testing.T) {
	s := NewMemoryStore()
	var ce *core.Error
	_, err := s.GetVersion(context.Background(), "t1", "ghost", 1)
	if !errors.As(err, &ce) || ce.Code != core.SCHEMA_NOT_FOUND {
		t.Errorf("GetVersion missing entry: want SCHEMA_NOT_FOUND, got %v", err)
	}
}

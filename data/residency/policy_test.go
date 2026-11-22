package residency

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"sync"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

var compileTimeAssertion PolicyStore = (*InMemoryStore)(nil)

func samplePolicy(t *testing.T, tenant string) ResidencyPolicy {
	t.Helper()
	return ResidencyPolicy{
		Tenant:             tenant,
		Primary:            mustRegion(t, "us-east-1"),
		AllowedRegions:     []Region{mustRegion(t, "us-east-1"), mustRegion(t, "us-west-2")},
		AuditExportRegions: []Region{mustRegion(t, "eu-west-1")},
		ReplicationOptIn:   true,
	}
}

func expectCoreError(t *testing.T, err error, want core.ErrorCode) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected *core.Error{%s}, got nil", want)
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != want {
		t.Fatalf("expected code %s, got %s", want, ce.Code)
	}
}

func TestNewInMemoryStore_EmptyOnConstruction(t *testing.T) {
	s := NewInMemoryStore()
	if s == nil {
		t.Fatal("NewInMemoryStore returned nil")
	}
	got := s.Tenants(context.Background())
	if got == nil {
		t.Fatal("Tenants returned nil; expected non-nil empty slice")
	}
	if len(got) != 0 {
		t.Fatalf("expected 0 tenants, got %d", len(got))
	}
}

func TestInMemoryStore_PutGetRoundTrip(t *testing.T) {
	s := NewInMemoryStore()
	ctx := context.Background()
	p := samplePolicy(t, "tenant-a")
	if err := s.Put(ctx, p); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := s.Get(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Tenant != p.Tenant {
		t.Fatalf("Tenant: got %q want %q", got.Tenant, p.Tenant)
	}
	if got.Primary != p.Primary {
		t.Fatalf("Primary: got %q want %q", got.Primary, p.Primary)
	}
	if got.ReplicationOptIn != p.ReplicationOptIn {
		t.Fatalf("ReplicationOptIn: got %v want %v", got.ReplicationOptIn, p.ReplicationOptIn)
	}
	if !reflect.DeepEqual(got.AllowedRegions, p.AllowedRegions) {
		t.Fatalf("AllowedRegions: got %v want %v", got.AllowedRegions, p.AllowedRegions)
	}
	if !reflect.DeepEqual(got.AuditExportRegions, p.AuditExportRegions) {
		t.Fatalf("AuditExportRegions: got %v want %v", got.AuditExportRegions, p.AuditExportRegions)
	}
}

func TestInMemoryStore_DefensiveCopyOnPut(t *testing.T) {
	s := NewInMemoryStore()
	ctx := context.Background()
	p := samplePolicy(t, "tenant-a")
	originalAllowedLen := len(p.AllowedRegions)
	originalAuditLen := len(p.AuditExportRegions)
	if err := s.Put(ctx, p); err != nil {
		t.Fatalf("Put: %v", err)
	}
	p.AllowedRegions = append(p.AllowedRegions, mustRegion(t, "ap-south-1"))
	p.AuditExportRegions = append(p.AuditExportRegions, mustRegion(t, "ap-south-1"))
	got, err := s.Get(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if len(got.AllowedRegions) != originalAllowedLen {
		t.Fatalf("Put did not defensively copy AllowedRegions: got len %d want %d",
			len(got.AllowedRegions), originalAllowedLen)
	}
	if len(got.AuditExportRegions) != originalAuditLen {
		t.Fatalf("Put did not defensively copy AuditExportRegions: got len %d want %d",
			len(got.AuditExportRegions), originalAuditLen)
	}
}

func TestInMemoryStore_DefensiveCopyOnGet(t *testing.T) {
	s := NewInMemoryStore()
	ctx := context.Background()
	p := samplePolicy(t, "tenant-a")
	if err := s.Put(ctx, p); err != nil {
		t.Fatalf("Put: %v", err)
	}
	first, err := s.Get(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("first Get: %v", err)
	}
	originalLen := len(first.AllowedRegions)
	first.AllowedRegions = append(first.AllowedRegions, mustRegion(t, "ap-south-1"))
	first.AuditExportRegions = append(first.AuditExportRegions, mustRegion(t, "ap-south-1"))
	second, err := s.Get(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("second Get: %v", err)
	}
	if len(second.AllowedRegions) != originalLen {
		t.Fatalf("Get did not defensively copy AllowedRegions: got len %d want %d",
			len(second.AllowedRegions), originalLen)
	}
	if len(second.AuditExportRegions) != 1 {
		t.Fatalf("Get did not defensively copy AuditExportRegions: got len %d want 1",
			len(second.AuditExportRegions))
	}
}

func TestInMemoryStore_GetUnknownTenant(t *testing.T) {
	s := NewInMemoryStore()
	got, err := s.Get(context.Background(), "absent")
	expectCoreError(t, err, core.SOURCE_NOT_FOUND)
	zero := ResidencyPolicy{}
	if !reflect.DeepEqual(got, zero) {
		t.Fatalf("expected zero ResidencyPolicy, got %#v", got)
	}
}

func TestInMemoryStore_EmptyTenantArguments(t *testing.T) {
	s := NewInMemoryStore()
	ctx := context.Background()
	cases := []struct {
		name   string
		tenant string
	}{
		{"empty", ""},
		{"whitespace", "   "},
		{"tab", "\t"},
	}
	for _, tc := range cases {
		t.Run("Get/"+tc.name, func(t *testing.T) {
			_, err := s.Get(ctx, tc.tenant)
			expectCoreError(t, err, core.INVALID_QUERY)
		})
		t.Run("Delete/"+tc.name, func(t *testing.T) {
			err := s.Delete(ctx, tc.tenant)
			expectCoreError(t, err, core.INVALID_QUERY)
		})
	}
}

func TestInMemoryStore_DeleteUnknownIsIdempotent(t *testing.T) {
	s := NewInMemoryStore()
	if err := s.Delete(context.Background(), "absent"); err != nil {
		t.Fatalf("Delete of unknown tenant should be nil, got %v", err)
	}
}

func TestInMemoryStore_PutRejectsInvalidPolicy(t *testing.T) {
	s := NewInMemoryStore()
	ctx := context.Background()
	bad := ResidencyPolicy{
		Tenant:         "tenant-a",
		Primary:        mustRegion(t, "us-east-1"),
		AllowedRegions: nil,
	}
	err := s.Put(ctx, bad)
	expectCoreError(t, err, core.INVALID_QUERY)
	_, err = s.Get(ctx, "tenant-a")
	expectCoreError(t, err, core.SOURCE_NOT_FOUND)
}

func TestInMemoryStore_PutOverwrites(t *testing.T) {
	s := NewInMemoryStore()
	ctx := context.Background()
	p1 := samplePolicy(t, "tenant-a")
	if err := s.Put(ctx, p1); err != nil {
		t.Fatalf("Put p1: %v", err)
	}
	p2 := p1
	p2.AllowedRegions = []Region{mustRegion(t, "us-east-1"), mustRegion(t, "eu-central-1")}
	p2.AuditExportRegions = nil
	p2.ReplicationOptIn = false
	if err := s.Put(ctx, p2); err != nil {
		t.Fatalf("Put p2: %v", err)
	}
	got, err := s.Get(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !reflect.DeepEqual(got.AllowedRegions, p2.AllowedRegions) {
		t.Fatalf("AllowedRegions: got %v want %v", got.AllowedRegions, p2.AllowedRegions)
	}
	if got.AuditExportRegions != nil {
		t.Fatalf("AuditExportRegions: got %v want nil", got.AuditExportRegions)
	}
	if got.ReplicationOptIn != false {
		t.Fatalf("ReplicationOptIn: got %v want false", got.ReplicationOptIn)
	}
}

func TestInMemoryStore_DeleteRemoves(t *testing.T) {
	s := NewInMemoryStore()
	ctx := context.Background()
	p := samplePolicy(t, "tenant-a")
	if err := s.Put(ctx, p); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := s.Delete(ctx, "tenant-a"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	_, err := s.Get(ctx, "tenant-a")
	expectCoreError(t, err, core.SOURCE_NOT_FOUND)
}

func TestInMemoryStore_TenantsSortedAndFreshSlice(t *testing.T) {
	s := NewInMemoryStore()
	ctx := context.Background()
	for _, name := range []string{"charlie", "alpha", "bravo"} {
		p := samplePolicy(t, name)
		if err := s.Put(ctx, p); err != nil {
			t.Fatalf("Put %s: %v", name, err)
		}
	}
	got := s.Tenants(ctx)
	want := []string{"alpha", "bravo", "charlie"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Tenants: got %v want %v", got, want)
	}
	if !sort.StringsAreSorted(got) {
		t.Fatalf("Tenants not sorted: %v", got)
	}
	got[0] = "zzz-poisoned"
	again := s.Tenants(ctx)
	if !reflect.DeepEqual(again, want) {
		t.Fatalf("Tenants alias detected: got %v want %v", again, want)
	}
	if err := s.Delete(ctx, "bravo"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	got = s.Tenants(ctx)
	want = []string{"alpha", "charlie"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Tenants after delete: got %v want %v", got, want)
	}
}

func TestInMemoryStore_ContextCanceled(t *testing.T) {
	s := NewInMemoryStore()
	if err := s.Put(context.Background(), samplePolicy(t, "tenant-a")); err != nil {
		t.Fatalf("Put seed: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	t.Run("Put", func(t *testing.T) {
		err := s.Put(ctx, samplePolicy(t, "tenant-b"))
		expectCoreError(t, err, core.CONTEXT_CANCELED)
	})
	t.Run("Get", func(t *testing.T) {
		_, err := s.Get(ctx, "tenant-a")
		expectCoreError(t, err, core.CONTEXT_CANCELED)
	})
	t.Run("Delete", func(t *testing.T) {
		err := s.Delete(ctx, "tenant-a")
		expectCoreError(t, err, core.CONTEXT_CANCELED)
	})
	t.Run("Tenants", func(t *testing.T) {
		got := s.Tenants(ctx)
		if got == nil {
			t.Fatal("Tenants returned nil under cancelled context")
		}
		if len(got) != 0 {
			t.Fatalf("Tenants under cancelled context: got %v want empty", got)
		}
	})
}

func TestInMemoryStore_NilContextTreatedAsLive(t *testing.T) {
	s := NewInMemoryStore()
	//nolint:staticcheck // nil context is intentional for the defensive branch.
	if err := s.Put(nil, samplePolicy(t, "tenant-a")); err != nil {
		t.Fatalf("Put nil ctx: %v", err)
	}
	//nolint:staticcheck // nil context is intentional for the defensive branch.
	got, err := s.Get(nil, "tenant-a")
	if err != nil {
		t.Fatalf("Get nil ctx: %v", err)
	}
	if got.Tenant != "tenant-a" {
		t.Fatalf("Tenant: got %q want tenant-a", got.Tenant)
	}
	//nolint:staticcheck // nil context is intentional for the defensive branch.
	if err := s.Delete(nil, "tenant-a"); err != nil {
		t.Fatalf("Delete nil ctx: %v", err)
	}
	//nolint:staticcheck // nil context is intentional for the defensive branch.
	if got := s.Tenants(nil); got == nil || len(got) != 0 {
		t.Fatalf("Tenants nil ctx: got %v want non-nil empty", got)
	}
}

func TestInMemoryStore_ConcurrentDisjointTenants(t *testing.T) {
	s := NewInMemoryStore()
	ctx := context.Background()
	const workers = 16
	const opsPerWorker = 50
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(id int) {
			defer wg.Done()
			tenant := tenantName(id)
			p := samplePolicy(t, tenant)
			for i := 0; i < opsPerWorker; i++ {
				if err := s.Put(ctx, p); err != nil {
					t.Errorf("worker %d Put: %v", id, err)
					return
				}
				if _, err := s.Get(ctx, tenant); err != nil {
					t.Errorf("worker %d Get: %v", id, err)
					return
				}
				_ = s.Tenants(ctx)
				if err := s.Delete(ctx, tenant); err != nil {
					t.Errorf("worker %d Delete: %v", id, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	final := s.Tenants(ctx)
	if final == nil {
		t.Fatal("Tenants returned nil after concurrent run")
	}
	if len(final) != 0 {
		t.Fatalf("expected empty store, got %v", final)
	}
}

func tenantName(id int) string {
	const digits = "0123456789abcdefghijklmnopqrstuvwxyz"
	if id < 0 {
		id = -id
	}
	if id == 0 {
		return "tenant-0"
	}
	buf := []byte("tenant-")
	var rev [16]byte
	n := 0
	for id > 0 {
		rev[n] = digits[id%36]
		n++
		id /= 36
	}
	for i := n - 1; i >= 0; i-- {
		buf = append(buf, rev[i])
	}
	return string(buf)
}

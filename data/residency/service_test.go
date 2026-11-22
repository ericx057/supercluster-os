package residency

import (
	"context"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func serviceFixture(t *testing.T) (*Service, *FakeSink) {
	t.Helper()
	sink := NewFakeSink()
	store := NewInMemoryStore()
	provider := NewStaticKMSProvider()
	svc, err := NewService(store, sink,
		WithServiceProvider(provider))
	if err != nil {
		t.Fatalf("ctor: %v", err)
	}
	if err := svc.PutPolicy(context.Background(), optInPolicy()); err != nil {
		t.Fatalf("seed policy: %v", err)
	}
	return svc, sink
}

func TestNewService_NilStore(t *testing.T) {
	_, err := NewService(nil, NewFakeSink())
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestNewService_NilSink(t *testing.T) {
	_, err := NewService(NewInMemoryStore(), nil)
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestNewService_NilProvider(t *testing.T) {
	_, err := NewService(NewInMemoryStore(), NewFakeSink(), WithServiceProvider(nil))
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestNewService_HappyPath_NoProvider(t *testing.T) {
	svc, err := NewService(NewInMemoryStore(), NewFakeSink())
	if err != nil {
		t.Fatal(err)
	}
	if svc == nil {
		t.Fatal("nil service")
	}
	_, err = svc.MasterKeyFor("tenant-a", "us-east-1")
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestNewService_HappyPath_WithProvider(t *testing.T) {
	svc, _ := serviceFixture(t)
	if svc == nil {
		t.Fatal("nil service")
	}
}

func TestService_PolicyDelegates(t *testing.T) {
	svc, _ := serviceFixture(t)
	ctx := context.Background()
	got, err := svc.GetPolicy(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if got.Tenant != "tenant-a" {
		t.Fatalf("get: %+v", got)
	}
	if err := svc.DeletePolicy(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	_, err = svc.GetPolicy(ctx, "tenant-a")
	requireCoreCode(t, err, core.SOURCE_NOT_FOUND)
}

func TestService_PutPolicy_RejectsInvalid(t *testing.T) {
	svc, _ := serviceFixture(t)
	bad := ResidencyPolicy{Tenant: "tenant-b"}
	err := svc.PutPolicy(context.Background(), bad)
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestService_EnforcerDelegates_Allow(t *testing.T) {
	svc, sink := serviceFixture(t)
	ctx := context.Background()
	dec, err := svc.CheckRegistration(ctx, "tenant-a", "us-east-1")
	if err != nil {
		t.Fatal(err)
	}
	if !dec.Allowed {
		t.Fatalf("allow: %+v", dec)
	}
	if got := len(sink.Decisions()); got != 1 {
		t.Fatalf("expected 1 decision event, got %d", got)
	}
}

func TestService_EnforcerDelegates_AllFourMethods(t *testing.T) {
	svc, _ := serviceFixture(t)
	ctx := context.Background()
	cases := []struct {
		name string
		fn   func() (Decision, error)
	}{
		{"Registration", func() (Decision, error) {
			return svc.CheckRegistration(ctx, "tenant-a", "us-east-1")
		}},
		{"Connect", func() (Decision, error) {
			return svc.CheckConnect(ctx, "tenant-a", "us-east-1")
		}},
		{"AuditExport", func() (Decision, error) {
			return svc.CheckAuditExport(ctx, "tenant-a", "us-east-1")
		}},
		{"Request", func() (Decision, error) {
			return svc.CheckRequest(ctx, "tenant-a", "us-east-1")
		}},
	}
	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			dec, err := c.fn()
			if err != nil {
				t.Fatal(err)
			}
			if !dec.Allowed {
				t.Fatalf("%s: %+v", c.name, dec)
			}
		})
	}
}

func TestService_KeyRingDelegates(t *testing.T) {
	svc, sink := serviceFixture(t)
	ctx := context.Background()
	if err := svc.BindKey(ctx, "tenant-a", "us-east-1", "cmk-svc"); err != nil {
		t.Fatal(err)
	}
	if err := svc.RegisterReplica(ctx, "tenant-a", "us-west-2"); err != nil {
		t.Fatal(err)
	}
	loc, err := svc.Locator(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if loc.KeyID != "cmk-svc" {
		t.Fatalf("locator: %+v", loc)
	}
	if len(sink.Replications()) != 1 {
		t.Fatalf("expected 1 replication event, got %d", len(sink.Replications()))
	}
	id, err := svc.ResolveRegion(ctx, "tenant-a", "us-west-2")
	if err != nil {
		t.Fatal(err)
	}
	if id != "cmk-svc" {
		t.Fatalf("resolve: %q", id)
	}
	if err := svc.Unbind(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
}

func TestService_ReplicateAllDelegates(t *testing.T) {
	svc, sink := serviceFixture(t)
	ctx := context.Background()
	if err := svc.BindKey(ctx, "tenant-a", "us-east-1", "cmk-svc"); err != nil {
		t.Fatal(err)
	}
	if err := svc.ReplicateAll(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	if got := len(sink.Replications()); got != 1 {
		t.Fatalf("expected 1 replication event, got %d", got)
	}
}

func TestService_MasterKeyFor_HappyPath(t *testing.T) {
	svc, _ := serviceFixture(t)
	ctx := context.Background()
	if err := svc.BindKey(ctx, "tenant-a", "us-east-1", "cmk-mk"); err != nil {
		t.Fatal(err)
	}
	prov, ok := svc.provider.(*StaticKMSProvider)
	if !ok {
		t.Fatalf("provider type: %T", svc.provider)
	}
	if err := prov.RegisterKey("cmk-mk"); err != nil {
		t.Fatal(err)
	}
	mk, err := svc.MasterKeyFor("tenant-a", "us-east-1")
	if err != nil {
		t.Fatal(err)
	}
	wrapped, err := mk.Wrap([]byte("dek-32-bytes-padded-______!____!"))
	if err != nil {
		t.Fatalf("wrap: %v", err)
	}
	unwrapped, err := mk.Unwrap(wrapped)
	if err != nil {
		t.Fatal(err)
	}
	if string(unwrapped) != "dek-32-bytes-padded-______!____!" {
		t.Fatalf("roundtrip mismatch: %s", unwrapped)
	}
}

func TestService_MasterKeyFor_InvalidInput(t *testing.T) {
	svc, _ := serviceFixture(t)
	_, err := svc.MasterKeyFor("", "us-east-1")
	requireCoreCode(t, err, core.INVALID_QUERY)
	_, err = svc.MasterKeyFor("tenant-a", "")
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestService_CheckRegistration_InvalidInput(t *testing.T) {
	svc, _ := serviceFixture(t)
	_, err := svc.CheckRegistration(context.Background(), "", "us-east-1")
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestService_GetPolicy_EmptyTenant(t *testing.T) {
	svc, _ := serviceFixture(t)
	_, err := svc.GetPolicy(context.Background(), "")
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestService_DeletePolicy_EmptyTenant(t *testing.T) {
	svc, _ := serviceFixture(t)
	err := svc.DeletePolicy(context.Background(), "")
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestService_BindKey_PropagatesErrors(t *testing.T) {
	svc, _ := serviceFixture(t)
	err := svc.BindKey(context.Background(), "tenant-a", "us-west-2", "cmk-x")
	requireCoreCode(t, err, core.RESIDENCY_VIOLATION)
}

func TestService_ListTenants(t *testing.T) {
	svc, _ := serviceFixture(t)
	got := svc.ListTenants(context.Background())
	if len(got) != 1 || got[0] != "tenant-a" {
		t.Fatalf("tenants: %v", got)
	}
}

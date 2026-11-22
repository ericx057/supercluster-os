package residency

import (
	"context"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestE2E_ResidencyLifecycle(t *testing.T) {
	store := NewInMemoryStore()
	sink := NewFakeSink()
	provider := NewStaticKMSProvider()
	svc, err := NewService(store, sink, WithServiceProvider(provider))
	if err != nil {
		t.Fatalf("service: %v", err)
	}
	ctx := context.Background()

	policy := ResidencyPolicy{
		Tenant:             "tenant-acme",
		Primary:            "us-east-1",
		AllowedRegions:     []Region{"us-east-1", "us-west-2"},
		AuditExportRegions: []Region{"eu-central-1"},
		ReplicationOptIn:   true,
	}
	if err := svc.PutPolicy(ctx, policy); err != nil {
		t.Fatalf("put policy: %v", err)
	}

	dec, err := svc.CheckRegistration(ctx, "tenant-acme", "us-east-1")
	if err != nil || !dec.Allowed {
		t.Fatalf("register us-east-1: dec=%+v err=%v", dec, err)
	}
	dec, err = svc.CheckRegistration(ctx, "tenant-acme", "eu-central-1")
	if err != nil {
		t.Fatalf("register eu-central-1 err: %v", err)
	}
	if dec.Allowed {
		t.Fatalf("register eu-central-1 must be refused (audit-only): %+v", dec)
	}
	if dec.Hint.Region != "us-east-1" {
		t.Fatalf("redirect hint missing: %+v", dec.Hint)
	}

	dec, _ = svc.CheckConnect(ctx, "tenant-acme", "us-east-1")
	if !dec.Allowed {
		t.Fatalf("connect us-east-1: %+v", dec)
	}
	dec, _ = svc.CheckConnect(ctx, "tenant-acme", "ap-south-1")
	if dec.Allowed {
		t.Fatalf("connect ap-south-1 must be refused: %+v", dec)
	}

	dec, _ = svc.CheckRequest(ctx, "tenant-acme", "us-west-2")
	if !dec.Allowed {
		t.Fatalf("request us-west-2: %+v", dec)
	}
	dec, _ = svc.CheckRequest(ctx, "tenant-acme", "eu-central-1")
	if dec.Allowed {
		t.Fatalf("request eu-central-1 must be refused: %+v", dec)
	}

	dec, _ = svc.CheckAuditExport(ctx, "tenant-acme", "us-east-1")
	if !dec.Allowed {
		t.Fatalf("export us-east-1: %+v", dec)
	}
	dec, _ = svc.CheckAuditExport(ctx, "tenant-acme", "eu-central-1")
	if !dec.Allowed {
		t.Fatalf("export eu-central-1 (audit-only): %+v", dec)
	}
	dec, _ = svc.CheckAuditExport(ctx, "tenant-acme", "ap-south-1")
	if dec.Allowed {
		t.Fatalf("export ap-south-1 must be refused: %+v", dec)
	}

	if err := svc.BindKey(ctx, "tenant-acme", "us-east-1", "cmk-acme"); err != nil {
		t.Fatalf("bind: %v", err)
	}
	if err := svc.RegisterReplica(ctx, "tenant-acme", "us-west-2"); err != nil {
		t.Fatalf("replicate us-west-2: %v", err)
	}
	if err := svc.RegisterReplica(ctx, "tenant-acme", "eu-central-1"); err == nil {
		t.Fatal("replication to audit-only region must be refused")
	}

	if err := provider.RegisterKey("cmk-acme"); err != nil {
		t.Fatalf("provider: %v", err)
	}
	mk, err := svc.MasterKeyFor("tenant-acme", "us-east-1")
	if err != nil {
		t.Fatalf("master key: %v", err)
	}
	dek := []byte("12345678901234567890123456789012")
	wrapped, err := mk.Wrap(dek)
	if err != nil {
		t.Fatalf("wrap: %v", err)
	}
	got, err := mk.Unwrap(wrapped)
	if err != nil {
		t.Fatalf("unwrap: %v", err)
	}
	if string(got) != string(dek) {
		t.Fatalf("dek roundtrip mismatch")
	}

	decisions := sink.Decisions()
	if len(decisions) == 0 {
		t.Fatal("expected decision events in sink")
	}
	for _, ev := range decisions {
		if err := ev.Validate(); err != nil {
			t.Fatalf("invalid event: %v: %+v", err, ev)
		}
		if strings.Contains(ev.Reason, string(dek)) ||
			strings.Contains(ev.Region, string(dek)) ||
			strings.Contains(ev.RedirectRegion, string(dek)) ||
			strings.Contains(ev.TenantID, string(dek)) {
			t.Fatalf("event leaked DEK bytes: %+v", ev)
		}
	}
	replicas := sink.Replications()
	if len(replicas) == 0 {
		t.Fatal("expected at least one replication event")
	}
	for _, ev := range replicas {
		if err := ev.Validate(); err != nil {
			t.Fatalf("invalid replication: %v: %+v", err, ev)
		}
		if strings.Contains(ev.KeyID, string(dek)) {
			t.Fatalf("replication leaked DEK bytes: %+v", ev)
		}
	}
}

func TestE2E_ResidencyViolation_ErrorShape(t *testing.T) {
	svc, _ := serviceFixture(t)
	ctx := context.Background()
	dec, err := svc.CheckRequest(ctx, "tenant-a", "ap-south-1")
	if err != nil {
		t.Fatalf("infra err: %v", err)
	}
	if dec.Allowed {
		t.Fatalf("expected deny: %+v", dec)
	}
	decErr := dec.Err()
	var ce *core.Error
	if !asCore(decErr, &ce) {
		t.Fatalf("expected *core.Error, got %T", decErr)
	}
	if ce.Code != core.RESIDENCY_VIOLATION {
		t.Fatalf("code: %s", ce.Code)
	}
	hasRedirect := false
	for _, k := range ce.FieldKeys {
		if k == "redirect_region" {
			hasRedirect = true
		}
	}
	if !hasRedirect {
		t.Fatalf("missing redirect_region field key: %v", ce.FieldKeys)
	}
}

func asCore(err error, target **core.Error) bool {
	for err != nil {
		if ce, ok := err.(*core.Error); ok {
			*target = ce
			return true
		}
		type unwrapper interface{ Unwrap() error }
		if u, ok := err.(unwrapper); ok {
			err = u.Unwrap()
			continue
		}
		return false
	}
	return false
}

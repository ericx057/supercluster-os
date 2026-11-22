package residency

import (
	"context"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type leakSubject struct {
	name       string
	policy     ResidencyPolicy
	attempt    func(t *testing.T, svc *Service) Decision
	expectKind ViolationKind
}

func TestResidency_LeakDetector(t *testing.T) {
	basePolicy := func() ResidencyPolicy {
		return ResidencyPolicy{
			Tenant:             "tenant-acme",
			Primary:            "us-east-1",
			AllowedRegions:     []Region{"us-east-1", "us-west-2"},
			AuditExportRegions: []Region{"eu-central-1"},
			ReplicationOptIn:   true,
		}
	}

	subjects := []leakSubject{
		{
			name:   "Registration outside allowed regions",
			policy: basePolicy(),
			attempt: func(t *testing.T, svc *Service) Decision {
				dec, err := svc.CheckRegistration(context.Background(), "tenant-acme", "ap-south-1")
				if err != nil {
					t.Fatalf("infra err: %v", err)
				}
				return dec
			},
			expectKind: ViolationRegistration,
		},
		{
			name:   "Connect outside allowed regions",
			policy: basePolicy(),
			attempt: func(t *testing.T, svc *Service) Decision {
				dec, err := svc.CheckConnect(context.Background(), "tenant-acme", "eu-west-1")
				if err != nil {
					t.Fatalf("infra err: %v", err)
				}
				return dec
			},
			expectKind: ViolationConnect,
		},
		{
			name:   "Request outside allowed regions",
			policy: basePolicy(),
			attempt: func(t *testing.T, svc *Service) Decision {
				dec, err := svc.CheckRequest(context.Background(), "tenant-acme", "ca-central-1")
				if err != nil {
					t.Fatalf("infra err: %v", err)
				}
				return dec
			},
			expectKind: ViolationRequest,
		},
		{
			name:   "Audit export to entirely foreign region",
			policy: basePolicy(),
			attempt: func(t *testing.T, svc *Service) Decision {
				dec, err := svc.CheckAuditExport(context.Background(), "tenant-acme", "sa-east-1")
				if err != nil {
					t.Fatalf("infra err: %v", err)
				}
				return dec
			},
			expectKind: ViolationAuditExport,
		},
		{
			name:   "Audit-only opt-in region used for Registration",
			policy: basePolicy(),
			attempt: func(t *testing.T, svc *Service) Decision {
				dec, err := svc.CheckRegistration(context.Background(), "tenant-acme", "eu-central-1")
				if err != nil {
					t.Fatalf("infra err: %v", err)
				}
				return dec
			},
			expectKind: ViolationRegistration,
		},
		{
			name:   "Audit-only opt-in region used for Connect",
			policy: basePolicy(),
			attempt: func(t *testing.T, svc *Service) Decision {
				dec, err := svc.CheckConnect(context.Background(), "tenant-acme", "eu-central-1")
				if err != nil {
					t.Fatalf("infra err: %v", err)
				}
				return dec
			},
			expectKind: ViolationConnect,
		},
		{
			name:   "Audit-only opt-in region used for Request",
			policy: basePolicy(),
			attempt: func(t *testing.T, svc *Service) Decision {
				dec, err := svc.CheckRequest(context.Background(), "tenant-acme", "eu-central-1")
				if err != nil {
					t.Fatalf("infra err: %v", err)
				}
				return dec
			},
			expectKind: ViolationRequest,
		},
	}

	for _, sub := range subjects {
		sub := sub
		t.Run(sub.name, func(t *testing.T) {
			svc, sink := newLeakFixture(t, sub.policy)
			dec := sub.attempt(t, svc)
			if dec.Allowed {
				t.Fatalf("LEAK: %s allowed: %+v", sub.name, dec)
			}
			events := sink.Decisions()
			if len(events) == 0 {
				t.Fatalf("LEAK: %s decision produced no audit event", sub.name)
			}
			gotKind := events[len(events)-1].Kind
			if gotKind != sub.expectKind.String() {
				t.Fatalf("LEAK: %s recorded kind %q, want %q", sub.name, gotKind, sub.expectKind.String())
			}
		})
	}
}

func TestResidency_LeakDetector_KMSReplicaWithoutOptIn(t *testing.T) {
	policy := ResidencyPolicy{
		Tenant:           "tenant-acme",
		Primary:          "us-east-1",
		AllowedRegions:   []Region{"us-east-1", "us-west-2"},
		ReplicationOptIn: false,
	}
	svc, sink := newLeakFixture(t, policy)
	ctx := context.Background()
	if err := svc.BindKey(ctx, "tenant-acme", "us-east-1", "cmk-acme"); err != nil {
		t.Fatalf("bind: %v", err)
	}
	err := svc.RegisterReplica(ctx, "tenant-acme", "us-west-2")
	if err == nil {
		t.Fatal("LEAK: replication allowed without operator opt-in")
	}
	var ce *core.Error
	if !asCore(err, &ce) || ce.Code != core.RESIDENCY_VIOLATION {
		t.Fatalf("LEAK: replica refusal must use RESIDENCY_VIOLATION, got %v", err)
	}
	found := false
	for _, ev := range sink.Decisions() {
		if ev.Kind == ViolationKeyReplication.String() {
			found = true
		}
	}
	if !found {
		t.Fatal("LEAK: refused replica did not appear in audit trail")
	}
}

func TestResidency_LeakDetector_KMSReplicaOutsideAllowed(t *testing.T) {
	policy := ResidencyPolicy{
		Tenant:           "tenant-acme",
		Primary:          "us-east-1",
		AllowedRegions:   []Region{"us-east-1", "us-west-2"},
		ReplicationOptIn: true,
	}
	svc, _ := newLeakFixture(t, policy)
	ctx := context.Background()
	if err := svc.BindKey(ctx, "tenant-acme", "us-east-1", "cmk-acme"); err != nil {
		t.Fatalf("bind: %v", err)
	}
	err := svc.RegisterReplica(ctx, "tenant-acme", "ap-south-1")
	if err == nil {
		t.Fatal("LEAK: replication to disallowed region permitted")
	}
	var ce *core.Error
	if !asCore(err, &ce) || ce.Code != core.RESIDENCY_VIOLATION {
		t.Fatalf("LEAK: refusal must use RESIDENCY_VIOLATION, got %v", err)
	}
}

func TestResidency_LeakDetector_NoPolicyFailsClosed(t *testing.T) {
	store := NewInMemoryStore()
	sink := NewFakeSink()
	svc, err := NewService(store, sink)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range []func() (Decision, error){
		func() (Decision, error) {
			return svc.CheckRegistration(context.Background(), "tenant-unregistered", "us-east-1")
		},
		func() (Decision, error) {
			return svc.CheckConnect(context.Background(), "tenant-unregistered", "us-east-1")
		},
		func() (Decision, error) {
			return svc.CheckAuditExport(context.Background(), "tenant-unregistered", "us-east-1")
		},
		func() (Decision, error) {
			return svc.CheckRequest(context.Background(), "tenant-unregistered", "us-east-1")
		},
	} {
		dec, err := m()
		if err != nil {
			t.Fatalf("infra err on missing policy: %v", err)
		}
		if dec.Allowed {
			t.Fatalf("LEAK: missing policy defaulted to allow: %+v", dec)
		}
		if !strings.Contains(dec.Reason, "no policy") {
			t.Fatalf("missing-policy reason: %q", dec.Reason)
		}
	}
}

func newLeakFixture(t *testing.T, p ResidencyPolicy) (*Service, *FakeSink) {
	t.Helper()
	store := NewInMemoryStore()
	if err := store.Put(context.Background(), p); err != nil {
		t.Fatalf("seed: %v", err)
	}
	sink := NewFakeSink()
	svc, err := NewService(store, sink)
	if err != nil {
		t.Fatalf("service: %v", err)
	}
	return svc, sink
}

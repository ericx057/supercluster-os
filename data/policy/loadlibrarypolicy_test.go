package policy

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type llpConsole struct{}

func (llpConsole) Submit(_ context.Context, _ ApprovalSubmission) (string, error)    { return "a", nil }
func (llpConsole) Decide(_ context.Context, _, _, _, _ string) error                 { return nil }
func (llpConsole) DecideResolved(_ context.Context, _, _ string, _ Resolution) error { return nil }
func (llpConsole) SweepExpired(_ context.Context) (int, error)                       { return 0, nil }

type llpSink struct{}

func (llpSink) OnDecision(_ context.Context, _ PolicyDecisionEvent) error { return nil }

func llpService(t *testing.T) *Service {
	t.Helper()
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	reg := NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	clk := NewFakeClock(time.Date(2026, 7, 17, 12, 0, 0, 0, time.UTC))
	svc, err := NewService(
		WithServiceKeyRegistry(reg),
		WithServiceActiveKey("op-1"),
		WithServiceApprovals(NewApprovalBridge(llpConsole{}, clk)),
		WithServiceAuditor(NewAuditor(llpSink{}, nil, nil, nil, clk)),
		WithServiceClock(clk),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	return svc
}

func TestLoadLibraryPolicy_TenantIsolation_GovernsRead(t *testing.T) {
	svc := llpService(t)

	role, err := svc.LoadLibraryPolicy(context.Background(), "acme", "tenant_isolation")
	if err != nil {
		t.Fatalf("LoadLibraryPolicy: %v", err)
	}
	if role != "application_agent" {
		t.Fatalf("role = %q, want application_agent (the policy's agent key)", role)
	}

	op := Operation{
		Verb: VerbRead, Source: "app_db", Schema: "public", Table: "orders",
		Filters: map[string]string{"tenant_id": "<present>"},
	}
	caller := Caller{AgentID: "worker-1", Role: role, TenantID: "acme"}

	res := NewGate(svc).Check(context.Background(), AdapterRequest{Op: op, Caller: caller})
	if !res.Allow {
		t.Fatalf("gate denied a governed read: outcome=%v err=%v", res.Decision.Outcome, res.Err)
	}

	var recovered core.FilterDoc
	matched := false
	for _, b := range svc.ListActiveBundles("acme") {
		if b.Role != caller.Role {
			continue
		}
		_, allow := MatchRules(b.Policy, caller.Role, op)
		resolved, err := ResolveAllowSet(allow, caller)
		if err != nil {
			t.Fatalf("ResolveAllowSet: %v", err)
		}
		recovered = resolved.RowFilter
		matched = true
	}
	if !matched {
		t.Fatal("no active bundle with Role == caller.Role — directives not recoverable (the bug this primitive fixes)")
	}
	if recovered.Root.Op != core.FilterOpEq || recovered.Root.Field != "tenant_id" {
		t.Fatalf("recovered row filter = %+v, want eq on tenant_id", recovered.Root)
	}
}

func TestLoadLibraryPolicy_UnknownName_FailsClosed(t *testing.T) {
	svc := llpService(t)
	if _, err := svc.LoadLibraryPolicy(context.Background(), "acme", "does_not_exist"); err == nil {
		t.Fatal("expected error for unknown policy name, got nil")
	}
}

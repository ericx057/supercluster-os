package gateway

import (
	"context"
	"errors"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

type capturingFederator struct{ got agent.Principal }

func (f *capturingFederator) FederatedQuery(_ context.Context, p agent.Principal, _ FederatedQuery) (FederatedResult, error) {
	f.got = p
	return FederatedResult{}, nil
}

func (f *capturingFederator) Catalog(_ context.Context, p agent.Principal) (UnifiedSchema, error) {
	f.got = p
	return UnifiedSchema{}, nil
}

func (f *capturingFederator) ParcelIssue(_ context.Context, p agent.Principal, _ FederatedQuery) (string, error) {
	f.got = p
	return "", nil
}

func (f *capturingFederator) ParcelHandoff(_ context.Context, p agent.Principal, _ []string, _ string) (string, error) {
	f.got = p
	return "", nil
}

func (f *capturingFederator) ParcelOpen(_ context.Context, p agent.Principal, _ string) (FederatedResult, error) {
	f.got = p
	return FederatedResult{}, nil
}

func (f *capturingFederator) ParcelDelegate(_ context.Context, p agent.Principal, _ []string, _ string) (string, error) {
	f.got = p
	return "", nil
}

func (f *capturingFederator) ParcelSpend(_ context.Context, p agent.Principal, _ ParcelSpendRequest) (FederatedResult, error) {
	f.got = p
	return FederatedResult{}, nil
}

func ctxWithPrincipal(p Principal) context.Context {
	return context.WithValue(context.Background(), principalKey, p)
}

func newAgentTestCore(t *testing.T, fed Federator) *Core {
	t.Helper()
	c, err := NewCore("acme", false, &captureProfiler{}, nopPreviewer{}, nopStatus{}, fed)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestCore_AgentPrincipalThreaded(t *testing.T) {
	fed := &capturingFederator{}
	c := newAgentTestCore(t, fed)
	ctx := ctxWithPrincipal(Principal{
		Subject: "s", Tenant: "acme", AgentID: "a1", ParentWorkflow: "wf",
		ScopeSources: []string{"tickets"}, BudgetRPM: 9, BudgetCost: 99, Class: "interactive",
	})
	if _, err := c.FederatedQuery(ctx, FederatedQuery{}); err != nil {
		t.Fatal(err)
	}
	p := fed.got
	if p.Tenant != "acme" || p.AgentID != "a1" || p.ParentWorkflow != "wf" ||
		p.Scope.All || len(p.Scope.Sources) != 1 || p.Scope.Sources[0] != "tickets" ||
		p.Budget.RequestsPerMin != 9 || p.Budget.MaxCostUnits != 99 || p.Class != agent.ClassInteractive {
		t.Fatalf("principal not threaded: %+v", p)
	}
}

func TestCore_OperatorPostureWhenNoAgentClaims(t *testing.T) {
	fed := &capturingFederator{}
	c := newAgentTestCore(t, fed)
	if _, err := c.Catalog(ctxWithPrincipal(Principal{Subject: "op"})); err != nil {
		t.Fatal(err)
	}
	if !fed.got.Scope.All || fed.got.IsAgent() {
		t.Fatalf("operator posture expected, got %+v", fed.got)
	}
}

func TestCore_AgentTenantMismatchDenied(t *testing.T) {
	c := newAgentTestCore(t, &capturingFederator{})
	ctx := ctxWithPrincipal(Principal{AgentID: "a1", Tenant: "evil", ScopeSources: []string{"s"}})
	_, err := c.FederatedQuery(ctx, FederatedQuery{})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("want PERMISSION_DENIED, got %v", err)
	}
}

func TestCore_AgentDeniedOnOperatorSurfaces(t *testing.T) {
	c := newAgentTestCore(t, &capturingFederator{})
	ctx := ctxWithPrincipal(Principal{AgentID: "a1", Tenant: "acme", ScopeSources: []string{"s"}})

	if _, err := c.Profile(ctx, ProfileIn{Source: "s", Region: "r", RulesetName: "n", RulesetVersion: 1}); err == nil {
		t.Fatal("agent must be denied Profile")
	}
	if _, err := c.CleansePreview(ctx, PreviewIn{OperatorID: "o", Name: "n", Version: 1}); err == nil {
		t.Fatal("agent must be denied CleansePreview")
	}
	if _, err := c.CleanJobStatus(ctx, StatusIn{JobID: "j"}); err == nil {
		t.Fatal("agent must be denied CleanJobStatus")
	}
}

func TestCore_EmptyScopeAgentDenied(t *testing.T) {
	c := newAgentTestCore(t, &capturingFederator{})
	ctx := ctxWithPrincipal(Principal{AgentID: "a1", Tenant: "acme"})
	if _, err := c.FederatedQuery(ctx, FederatedQuery{}); err == nil {
		t.Fatal("empty-scope agent must be denied, never allow-all")
	}
}

package gateway

import (
	"context"
	"errors"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

type captureProfiler struct {
	gotTenant string
}

func (c *captureProfiler) Profile(_ context.Context, tenant, _, _, _ string, _ int64) ([]Metric, error) {
	c.gotTenant = tenant
	return nil, nil
}

type nopPreviewer struct{}

func (nopPreviewer) Preview(_ context.Context, _, _, _ string, _ int64) (Preview, error) {
	return Preview{}, nil
}

type nopStatus struct{}

func (nopStatus) Status(_ context.Context, _, _ string) (JobStatus, error) {
	return JobStatus{}, nil
}

type nopFed struct{}

func (nopFed) FederatedQuery(_ context.Context, _ agent.Principal, _ FederatedQuery) (FederatedResult, error) {
	return FederatedResult{}, nil
}

func (nopFed) Catalog(_ context.Context, _ agent.Principal) (UnifiedSchema, error) {
	return UnifiedSchema{}, nil
}

func (nopFed) ParcelIssue(_ context.Context, _ agent.Principal, _ FederatedQuery) (string, error) {
	return "", nil
}

func (nopFed) ParcelHandoff(_ context.Context, _ agent.Principal, _ []string, _ string) (string, error) {
	return "", nil
}

func (nopFed) ParcelOpen(_ context.Context, _ agent.Principal, _ string) (FederatedResult, error) {
	return FederatedResult{}, nil
}

func (nopFed) ParcelDelegate(_ context.Context, _ agent.Principal, _ []string, _ string) (string, error) {
	return "", nil
}

func (nopFed) ParcelSpend(_ context.Context, _ agent.Principal, _ ParcelSpendRequest) (FederatedResult, error) {
	return FederatedResult{}, nil
}

func TestCore_PerPrincipal_DerivesTenantFromContext(t *testing.T) {
	prof := &captureProfiler{}
	c, err := NewCore("ignored-in-multitenant", true, prof, nopPreviewer{}, nopStatus{}, nopFed{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.WithValue(context.Background(), principalKey, Principal{Subject: "a", Tenant: "acme"})
	if _, err := c.Profile(ctx, ProfileIn{Tenant: "attacker", Source: "s"}); err != nil {
		t.Fatalf("profile: %v", err)
	}
	if prof.gotTenant != "acme" {
		t.Fatalf("want tenant from principal, got %q", prof.gotTenant)
	}
}

func TestCore_PerPrincipal_EmptyTenantDenied(t *testing.T) {
	c, _ := NewCore("x", true, &captureProfiler{}, nopPreviewer{}, nopStatus{}, nopFed{})
	ctx := context.WithValue(context.Background(), principalKey, Principal{Subject: "a"})
	_, err := c.Profile(ctx, ProfileIn{Source: "s"})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("empty principal tenant must be PERMISSION_DENIED, got %v", err)
	}
}

func TestCore_SingleTenant_Unchanged(t *testing.T) {
	prof := &captureProfiler{}
	c, _ := NewCore("acme", false, prof, nopPreviewer{}, nopStatus{}, nopFed{})
	_, _ = c.Profile(context.Background(), ProfileIn{Tenant: "attacker", Source: "s"})
	if prof.gotTenant != "acme" {
		t.Fatalf("single-tenant must force configured tenant, got %q", prof.gotTenant)
	}
}

func TestCore_FederatedQuery_PerPrincipalEmptyDenied(t *testing.T) {
	c, _ := NewCore("x", true, &captureProfiler{}, nopPreviewer{}, nopStatus{}, nopFed{})
	ctx := context.WithValue(context.Background(), principalKey, Principal{Subject: "a"})
	_, err := c.FederatedQuery(ctx, FederatedQuery{})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("absent principal tenant must be PERMISSION_DENIED, got %v", err)
	}
}

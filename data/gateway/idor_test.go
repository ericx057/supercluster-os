package gateway_test

import (
	"context"
	"crypto/x509"
	"fmt"
	"testing"

	gateway "github.com/ericx057/supercluster-dataplane/data/gateway"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
	sdkwire "github.com/ericx057/supercluster-dataplane/data/sdk-wire"
)

type idorCaptureProfiler struct {
	tenants []string
}

func (p *idorCaptureProfiler) Profile(_ context.Context, tenant, _, _, _ string, _ int64) ([]gateway.Metric, error) {
	p.tenants = append(p.tenants, tenant)
	return nil, nil
}

type scriptedChecker struct {
	principals []gateway.Principal
	i          int
}

func (c *scriptedChecker) Check(_ context.Context, _ []*x509.Certificate, _ string) (gateway.Principal, error) {
	if c.i >= len(c.principals) {
		return gateway.Principal{}, fmt.Errorf("scriptedChecker: exhausted (%d calls)", c.i)
	}
	p := c.principals[c.i]
	c.i++
	return p, nil
}

func TestPerPrincipal_IDOR_Disjoint(t *testing.T) {
	prof := &idorCaptureProfiler{}
	core, err := gateway.NewCore("default-tenant", true, prof, alwaysPrev{}, &fakeStatPort{}, &fakeFed{})
	if err != nil {
		t.Fatal(err)
	}

	checker := &scriptedChecker{principals: []gateway.Principal{
		{Subject: "agent-a", SAN: "agent-a.example.com", Tenant: "acme"},
		{Subject: "agent-b", SAN: "agent-b.example.com", Tenant: "globex"},
	}}

	client, cleanup := startBufconnServer(t, core, checker)
	defer cleanup()

	if _, err := client.Profile(context.Background(), &sdkwire.ProfileRequest{
		Tenant: "attacker",
		Source: "src",
	}); err != nil {
		t.Fatalf("Profile call 1: %v", err)
	}
	if len(prof.tenants) != 1 {
		t.Fatalf("after call 1: want 1 recorded tenant, got %d", len(prof.tenants))
	}
	if prof.tenants[0] != "acme" {
		t.Fatalf("call-as-acme: profiler saw tenant %q, want \"acme\"", prof.tenants[0])
	}

	if _, err := client.Profile(context.Background(), &sdkwire.ProfileRequest{
		Tenant: "attacker",
		Source: "src",
	}); err != nil {
		t.Fatalf("Profile call 2: %v", err)
	}
	if len(prof.tenants) != 2 {
		t.Fatalf("after call 2: want 2 recorded tenants, got %d", len(prof.tenants))
	}
	if prof.tenants[1] != "globex" {
		t.Fatalf("call-as-globex: profiler saw tenant %q, want \"globex\"", prof.tenants[1])
	}

	for _, got := range prof.tenants {
		if got == "attacker" {
			t.Fatalf("hostile request body tenant reached the profiler: %v", prof.tenants)
		}
	}
}

type idorCaptureFed struct {
	tenants []string
}

func (f *idorCaptureFed) FederatedQuery(_ context.Context, p agent.Principal, _ gateway.FederatedQuery) (gateway.FederatedResult, error) {
	f.tenants = append(f.tenants, p.Tenant)
	return gateway.FederatedResult{}, nil
}

func (f *idorCaptureFed) Catalog(_ context.Context, p agent.Principal) (gateway.UnifiedSchema, error) {
	f.tenants = append(f.tenants, p.Tenant)
	return gateway.UnifiedSchema{}, nil
}

func (f *idorCaptureFed) ParcelIssue(_ context.Context, p agent.Principal, _ gateway.FederatedQuery) (string, error) {
	f.tenants = append(f.tenants, p.Tenant)
	return "", nil
}

func (f *idorCaptureFed) ParcelHandoff(_ context.Context, p agent.Principal, _ []string, _ string) (string, error) {
	f.tenants = append(f.tenants, p.Tenant)
	return "", nil
}

func (f *idorCaptureFed) ParcelOpen(_ context.Context, p agent.Principal, _ string) (gateway.FederatedResult, error) {
	f.tenants = append(f.tenants, p.Tenant)
	return gateway.FederatedResult{}, nil
}

func (f *idorCaptureFed) ParcelDelegate(_ context.Context, p agent.Principal, _ []string, _ string) (string, error) {
	f.tenants = append(f.tenants, p.Tenant)
	return "", nil
}

func (f *idorCaptureFed) ParcelSpend(_ context.Context, p agent.Principal, _ gateway.ParcelSpendRequest) (gateway.FederatedResult, error) {
	f.tenants = append(f.tenants, p.Tenant)
	return gateway.FederatedResult{}, nil
}

func TestPerPrincipal_IDOR_Federated(t *testing.T) {
	fed := &idorCaptureFed{}
	core, err := gateway.NewCore("default-tenant", true, alwaysProf{}, alwaysPrev{}, &fakeStatPort{}, fed)
	if err != nil {
		t.Fatal(err)
	}

	checker := &scriptedChecker{principals: []gateway.Principal{
		{Subject: "agent-a", SAN: "agent-a.example.com", Tenant: "acme"},
		{Subject: "agent-b", SAN: "agent-b.example.com", Tenant: "globex"},
	}}

	client, cleanup := startBufconnServer(t, core, checker)
	defer cleanup()

	if _, err := client.FederatedQuery(context.Background(), &sdkwire.FederatedQueryRequest{Tenant: "attacker"}); err != nil {
		t.Fatalf("FederatedQuery call 1: %v", err)
	}
	if _, err := client.FederatedQuery(context.Background(), &sdkwire.FederatedQueryRequest{Tenant: "attacker"}); err != nil {
		t.Fatalf("FederatedQuery call 2: %v", err)
	}
	if len(fed.tenants) != 2 || fed.tenants[0] != "acme" || fed.tenants[1] != "globex" {
		t.Fatalf("federated tenants = %v, want [acme globex]", fed.tenants)
	}
	for _, got := range fed.tenants {
		if got == "attacker" {
			t.Fatalf("hostile request body tenant reached the federator: %v", fed.tenants)
		}
	}
}

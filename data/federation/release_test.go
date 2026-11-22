package federation

import (
	"context"
	"sync"
	"testing"

	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

type releasingDeps struct {
	inner mapDeps

	mu       sync.Mutex
	handout  int
	released int
	failOn   string
}

func (d *releasingDeps) LegDeps(ctx context.Context, tenant, source string) (LegDeps, error) {
	if source == d.failOn {
		return LegDeps{}, context.Canceled
	}
	leg, err := d.inner.LegDeps(ctx, tenant, source)
	if err != nil {
		return LegDeps{}, err
	}
	d.mu.Lock()
	d.handout++
	d.mu.Unlock()
	leg.Release = func() {
		d.mu.Lock()
		d.released++
		d.mu.Unlock()
	}
	return leg, nil
}

func (d *releasingDeps) counts() (int, int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.handout, d.released
}

func TestQuery_ReleasesEveryCheckout(t *testing.T) {
	f, _, _ := newCountingFederator(t)
	deps := &releasingDeps{inner: f.deps.(mapDeps)}
	f.deps = deps

	p := agent.Principal{Tenant: "acme", AgentID: "agent-1", Scope: agent.Scope{Sources: []string{"zendesk"}}}
	q := FederatedQuery{Targets: []Target{{Source: "zendesk", Object: "tickets"}}, Limit: 50}
	if _, err := f.Query(context.Background(), p, q); err != nil {
		t.Fatalf("Query: %v", err)
	}

	handout, released := deps.counts()
	if handout == 0 {
		t.Fatal("fixture wired no legs; the test would pass vacuously")
	}
	if released != handout {
		t.Fatalf("released %d of %d checkouts; the rest leak", released, handout)
	}
}

func TestQuery_SameSourceTwiceGetsDistinctCheckouts(t *testing.T) {
	f, _, _ := newCountingFederator(t)
	deps := &releasingDeps{inner: f.deps.(mapDeps)}
	f.deps = deps

	p := agent.Principal{Tenant: "acme", AgentID: "agent-1", Scope: agent.Scope{Sources: []string{"zendesk"}}}
	q := FederatedQuery{Targets: []Target{
		{Source: "zendesk", Object: "tickets"},
		{Source: "zendesk", Object: "tickets"},
	}, Limit: 50}
	if _, err := f.Query(context.Background(), p, q); err != nil {
		t.Fatalf("Query: %v", err)
	}

	handout, released := deps.counts()
	if handout < 2 {
		t.Fatalf("two legs on one source must take 2 checkouts, took %d", handout)
	}
	if released != handout {
		t.Fatalf("released %d of %d checkouts", released, handout)
	}
}

func TestQuery_ReleasesCheckoutsWhenALegRefuses(t *testing.T) {
	f, _, _ := newCountingFederator(t)
	deps := &releasingDeps{inner: f.deps.(mapDeps), failOn: "nope"}
	f.deps = deps

	p := agent.Principal{Tenant: "acme", AgentID: "agent-1", Scope: agent.Scope{Sources: []string{"zendesk", "nope"}}}
	q := FederatedQuery{
		Targets: []Target{{Source: "zendesk", Object: "tickets"}, {Source: "nope", Object: "tickets"}},
		Limit:   50,
	}
	_, _ = f.Query(context.Background(), p, q)

	handout, released := deps.counts()
	if released != handout {
		t.Fatalf("released %d of %d checkouts on the failure path; the rest leak", released, handout)
	}
}

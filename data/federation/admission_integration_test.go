package federation

import (
	"context"
	"errors"
	"sort"
	"strings"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/admission"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

func admittedFixture(t *testing.T, l admission.Limits, now *time.Time) (*Federator, *countingBackend, *countingAudit, *admission.Controller) {
	t.Helper()
	f, backend, sink := newCountingFederator(t)
	ctrl, err := admission.NewController(l, func() time.Time { return *now })
	if err != nil {
		t.Fatal(err)
	}
	WithAdmission(ctrl)(f)
	return f, backend, sink, ctrl
}

func TestSwarm_BackendCeilingHeld(t *testing.T) {
	now := time.Date(2026, 7, 2, 12, 0, 0, 0, time.UTC)
	f, backend, _, _ := admittedFixture(t, admission.Limits{
		DefaultAgentRPM: 1000, DefaultAgentCost: 1_000_000, SwarmRPM: 100000, DefaultBackendRPM: 30, CostTTL: time.Hour, ReplicaShare: 1,
	}, &now)
	denied := 0
	for i := 0; i < 50; i++ {
		p := agent.Principal{Tenant: "acme", AgentID: "agent-" + string(rune('A'+i%26)) + string(rune('0'+i/26)),
			ParentWorkflow: "swarm-1", Scope: agent.Scope{Sources: []string{"zendesk"}}}
		q := FederatedQuery{Targets: []Target{{Source: "zendesk", Object: "tickets"}}, Limit: i + 10}
		if _, err := f.Query(context.Background(), p, q); err != nil {
			var ce *core.Error
			if !errors.As(err, &ce) || ce.Code != core.RATE_LIMITED {
				t.Fatalf("unexpected error class: %v", err)
			}
			denied++
		}
	}
	if got := backend.Calls(); got > 30 {
		t.Fatalf("backend saw %d calls, ceiling 30 — swarm melted the backend", got)
	}
	if denied == 0 {
		t.Fatal("expected some queries to be denied at the ceiling")
	}
}

func TestBudgetExhaustionAttributedInAudit(t *testing.T) {
	now := time.Date(2026, 7, 2, 12, 0, 0, 0, time.UTC)
	f, _, sink, _ := admittedFixture(t, admission.Limits{
		DefaultAgentRPM: 1000, DefaultAgentCost: 2, SwarmRPM: 100000, DefaultBackendRPM: 100000, CostTTL: time.Hour, ReplicaShare: 1,
	}, &now)
	p := agent.Principal{Tenant: "acme", AgentID: "spender", ParentWorkflow: "wf",
		Scope: agent.Scope{Sources: []string{"zendesk"}}}
	q := func(i int) FederatedQuery {
		return FederatedQuery{Targets: []Target{{Source: "zendesk", Object: "tickets"}}, Limit: i + 10}
	}
	if _, err := f.Query(context.Background(), p, q(1)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Query(context.Background(), p, q(2)); err != nil {
		t.Fatal(err)
	}
	_, err := f.Query(context.Background(), p, q(3))
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.RATE_LIMITED || ce.Message != "agent_budget_exhausted" {
		t.Fatalf("want budget deny, got %v", err)
	}
	found := false
	for _, env := range sink.All() {
		if env.AgentID == "spender" &&
			strings.Contains(string(env.Payload), "agent_budget_exhausted") {
			found = true
		}
	}
	if !found {
		t.Fatal("budget deny must be attributable in audit")
	}
}

func TestCachedHitsAreFree(t *testing.T) {
	now := time.Date(2026, 7, 2, 12, 0, 0, 0, time.UTC)
	f, backend, _, _ := admittedFixture(t, admission.Limits{
		DefaultAgentRPM: 1000, DefaultAgentCost: 2, SwarmRPM: 100000, DefaultBackendRPM: 100000, CostTTL: time.Hour, ReplicaShare: 1,
	}, &now)
	enableTestCache(t, f)
	p := agent.Principal{Tenant: "acme", AgentID: "thrifty", ParentWorkflow: "wf",
		Scope: agent.Scope{Sources: []string{"zendesk"}}}
	for i := 0; i < 3; i++ {
		if _, err := f.Query(context.Background(), p, ticketQuery); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	if backend.Calls() != 1 {
		t.Fatalf("backend calls = %d, want 1", backend.Calls())
	}
}

func TestAdmissionOverheadSLO(t *testing.T) {
	now := time.Date(2026, 7, 2, 12, 0, 0, 0, time.UTC)
	ctrl, _ := admission.NewController(admission.Limits{
		DefaultAgentRPM: 1 << 30, DefaultAgentCost: 1 << 40, SwarmRPM: 1 << 30, DefaultBackendRPM: 1 << 30, CostTTL: time.Hour, ReplicaShare: 1,
	}, func() time.Time { return now })
	p := agent.Principal{Tenant: "acme", AgentID: "a", ParentWorkflow: "wf",
		Scope: agent.Scope{Sources: []string{"s"}}}
	const n = 20000
	durs := make([]time.Duration, n)
	for i := 0; i < n; i++ {
		start := time.Now()
		_ = ctrl.AdmitAgent(p)
		_ = ctrl.AdmitBackend("acme", "s", 0)
		durs[i] = time.Since(start)
	}
	sort.Slice(durs, func(i, j int) bool { return durs[i] < durs[j] })
	if p99 := durs[n*99/100]; p99 > 500*time.Microsecond {
		t.Fatalf("admission p99 = %v, budget 500µs", p99)
	}
}

func TestEmitAdmissionDenial_NilAuditIsNoOp(t *testing.T) {
	emitAdmissionDenial(context.Background(), Provenance{}, agent.Principal{Tenant: "acme", AgentID: "a"}, errors.New("boom"))
}

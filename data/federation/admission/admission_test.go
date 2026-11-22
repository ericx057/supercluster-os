package admission

import (
	"errors"
	"fmt"
	"strconv"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

func testLimits() Limits {
	return Limits{DefaultAgentRPM: 10, DefaultAgentCost: 100, SwarmRPM: 20, DefaultBackendRPM: 60, CostTTL: time.Hour, ReplicaShare: 1}
}

func testAgent(id, swarm string) agent.Principal {
	return agent.Principal{Tenant: "acme", AgentID: id, ParentWorkflow: swarm,
		Scope: agent.Scope{Sources: []string{"s"}}}
}

func wantRateLimited(t *testing.T, err error, reason string) {
	t.Helper()
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.RATE_LIMITED || ce.Message != reason {
		t.Fatalf("want RATE_LIMITED %q, got %v", reason, err)
	}
}

func TestNewController_FailClosedConstruction(t *testing.T) {
	now := func() time.Time { return time.Now() }
	for _, bad := range []Limits{
		{DefaultAgentRPM: 0, DefaultAgentCost: 1, SwarmRPM: 1, DefaultBackendRPM: 1, CostTTL: time.Hour, ReplicaShare: 1},
		{DefaultAgentRPM: 1, DefaultAgentCost: 0, SwarmRPM: 1, DefaultBackendRPM: 1, CostTTL: time.Hour, ReplicaShare: 1},
		{DefaultAgentRPM: 1, DefaultAgentCost: 1, SwarmRPM: 0, DefaultBackendRPM: 1, CostTTL: time.Hour, ReplicaShare: 1},
		{DefaultAgentRPM: 1, DefaultAgentCost: 1, SwarmRPM: 1, DefaultBackendRPM: 0, CostTTL: time.Hour, ReplicaShare: 1},
		{DefaultAgentRPM: 1, DefaultAgentCost: 1, SwarmRPM: 1, DefaultBackendRPM: 1, CostTTL: 0, ReplicaShare: 1},
	} {
		if _, err := NewController(bad, now); err == nil {
			t.Fatalf("limits %+v must be rejected", bad)
		}
	}
	if _, err := NewController(testLimits(), nil); err == nil {
		t.Fatal("nil clock must be rejected")
	}
}

func TestAdmitAgent_PerAgentRPM(t *testing.T) {
	now := time.Date(2026, 7, 2, 12, 0, 0, 0, time.UTC)
	c, _ := NewController(testLimits(), func() time.Time { return now })
	p := testAgent("a1", "wf")
	for i := 0; i < 10; i++ {
		if err := c.AdmitAgent(p); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	wantRateLimited(t, c.AdmitAgent(p), "agent_rate_exceeded")

	now = now.Add(2 * time.Minute)
	if err := c.AdmitAgent(p); err != nil {
		t.Fatalf("after refill: %v", err)
	}
}

func TestAdmitAgent_TokenBudgetOverridesDefault(t *testing.T) {
	now := time.Date(2026, 7, 2, 12, 0, 0, 0, time.UTC)
	c, _ := NewController(testLimits(), func() time.Time { return now })
	p := testAgent("a1", "wf")
	p.Budget.RequestsPerMin = 2
	_ = c.AdmitAgent(p)
	_ = c.AdmitAgent(p)
	wantRateLimited(t, c.AdmitAgent(p), "agent_rate_exceeded")
}

func TestAdmitAgent_SwarmAggregate(t *testing.T) {
	now := time.Date(2026, 7, 2, 12, 0, 0, 0, time.UTC)
	c, _ := NewController(testLimits(), func() time.Time { return now })
	for i := 0; i < 20; i++ {
		if err := c.AdmitAgent(testAgent(string(rune('a'+i%26))+string(rune('0'+i/26)), "swarm-1")); err != nil {
			t.Fatalf("agent %d: %v", i, err)
		}
	}
	wantRateLimited(t, c.AdmitAgent(testAgent("zz", "swarm-1")), "swarm_rate_exceeded")
	if err := c.AdmitAgent(testAgent("b1", "swarm-2")); err != nil {
		t.Fatalf("other swarm: %v", err)
	}
}

func TestAdmitAgent_CostBudget(t *testing.T) {
	now := time.Date(2026, 7, 2, 12, 0, 0, 0, time.UTC)
	c, _ := NewController(testLimits(), func() time.Time { return now })
	p := testAgent("a1", "wf")
	p.Budget.MaxCostUnits = 2
	if err := c.AdmitAgent(p); err != nil {
		t.Fatal(err)
	}
	c.ChargeCost(p, 1)
	if err := c.AdmitAgent(p); err != nil {
		t.Fatal(err)
	}
	c.ChargeCost(p, 1)
	wantRateLimited(t, c.AdmitAgent(p), "agent_budget_exhausted")
}

func TestAdmitAgent_OperatorExempt(t *testing.T) {
	now := time.Date(2026, 7, 2, 12, 0, 0, 0, time.UTC)
	c, _ := NewController(testLimits(), func() time.Time { return now })
	op := agent.Principal{Tenant: "acme", Scope: agent.Scope{All: true}}
	for i := 0; i < 100; i++ {
		if err := c.AdmitAgent(op); err != nil {
			t.Fatalf("operator must never be admission-limited: %v", err)
		}
	}
}

func TestAdmitBackend_CeilingAndGlobal(t *testing.T) {
	now := time.Date(2026, 7, 2, 12, 0, 0, 0, time.UTC)
	c, _ := NewController(testLimits(), func() time.Time { return now })
	for i := 0; i < 5; i++ {
		if err := c.AdmitBackend("acme", "zendesk", 5); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	wantRateLimited(t, c.AdmitBackend("acme", "zendesk", 5), "backend_rate_exceeded")
	wantRateLimited(t, c.AdmitBackend("globex", "zendesk", 5), "backend_rate_exceeded")
	for i := 0; i < 60; i++ {
		if err := c.AdmitBackend("acme", "crm", 0); err != nil {
			t.Fatalf("crm call %d: %v", i, err)
		}
	}
	wantRateLimited(t, c.AdmitBackend("acme", "crm", 0), "backend_rate_exceeded")
}

func TestWindow_TwoWindowApproximation(t *testing.T) {
	now := time.Date(2026, 7, 2, 12, 0, 0, 0, time.UTC)
	c, _ := NewController(testLimits(), func() time.Time { return now })
	p := testAgent("a1", "wf")
	for i := 0; i < 10; i++ {
		_ = c.AdmitAgent(p)
	}
	now = now.Add(90 * time.Second)
	admitted := 0
	for i := 0; i < 10; i++ {
		if c.AdmitAgent(p) == nil {
			admitted++
		}
	}
	if admitted == 0 || admitted > 6 {
		t.Fatalf("two-window interpolation broken: admitted %d, want ~5", admitted)
	}
}

func TestChargeCost_NoOpForOperatorAndNonPositive(t *testing.T) {
	now := time.Date(2026, 7, 2, 12, 0, 0, 0, time.UTC)
	c, _ := NewController(testLimits(), func() time.Time { return now })
	c.ChargeCost(agent.Principal{Tenant: "acme", Scope: agent.Scope{All: true}}, 5)
	c.ChargeCost(testAgent("a1", "wf"), 0)
	if len(c.costs) != 0 {
		t.Fatalf("no cost should be recorded, got %v", c.costs)
	}
}

func TestMaybeSweep_DropsIdleWindows(t *testing.T) {
	clock := time.Date(2026, 7, 2, 12, 0, 0, 0, time.UTC)
	c, _ := NewController(testLimits(), func() time.Time { return clock })
	_ = c.AdmitBackend("acme", "stale-src", 1000)
	clock = clock.Add(5 * time.Minute)
	for i := 0; i < 5000 && (c.sweeps == 0 || c.sweeps%sweepEveryAdmissions != 0); i++ {
		_ = c.AdmitBackend("acme", "src-"+strconv.Itoa(i), 1000)
	}
	if c.sweeps%sweepEveryAdmissions != 0 {
		t.Fatalf("sweep never tripped (sweeps=%d)", c.sweeps)
	}
	if _, ok := c.windows["backend/acme/stale-src"]; ok {
		t.Fatal("idle window should have been swept")
	}
}

func TestCostLedger_SweptAfterTTL(t *testing.T) {
	clock := time.Unix(1_700_000_000, 0)
	now := func() time.Time { return clock }
	c, err := NewController(Limits{DefaultAgentRPM: 10_000_000, DefaultAgentCost: 5,
		SwarmRPM: 10_000_000, DefaultBackendRPM: 10_000_000, CostTTL: time.Hour, ReplicaShare: 1}, now)
	if err != nil {
		t.Fatal(err)
	}
	p := testAgent("a1", "w")
	c.ChargeCost(p, 5)
	if err := c.AdmitAgent(p); err == nil {
		t.Fatal("budget must be exhausted")
	}
	clock = clock.Add(2 * time.Hour)
	for i := 0; i < 5000; i++ {
		_ = c.AdmitAgent(testAgent(fmt.Sprintf("churn-%d", i), "w"))
	}
	if err := c.AdmitAgent(p); err != nil {
		t.Fatalf("idle-past-TTL ledger must be swept, got %v", err)
	}
}

func TestCostLedger_SweptOnClockWithoutChurn(t *testing.T) {
	clock := time.Unix(1_700_000_000, 0)
	c, err := NewController(Limits{DefaultAgentRPM: 10_000_000, DefaultAgentCost: 5,
		SwarmRPM: 10_000_000, DefaultBackendRPM: 10_000_000, CostTTL: time.Hour, ReplicaShare: 1},
		func() time.Time { return clock })
	if err != nil {
		t.Fatal(err)
	}
	idle := testAgent("idle", "w")
	c.ChargeCost(idle, 5)
	steady := testAgent("steady", "w")
	_ = c.AdmitAgent(steady)
	clock = clock.Add(2 * time.Hour)
	_ = c.AdmitAgent(steady)
	if st := c.Stats(); st.CostEntries != 0 {
		t.Fatalf("CostEntries=%d, want 0: idle ledger must sweep without key churn", st.CostEntries)
	}
	if err := c.AdmitAgent(idle); err != nil {
		t.Fatalf("idle-past-TTL agent must be admitted, got %v", err)
	}
}

func TestCostLedger_ActiveAgentNeverSwept(t *testing.T) {
	clock := time.Unix(1_700_000_000, 0)
	now := func() time.Time { return clock }
	c, err := NewController(Limits{DefaultAgentRPM: 10_000_000, DefaultAgentCost: 5,
		SwarmRPM: 10_000_000, DefaultBackendRPM: 10_000_000, CostTTL: time.Hour, ReplicaShare: 1}, now)
	if err != nil {
		t.Fatal(err)
	}
	p := testAgent("sticky", "w")
	c.ChargeCost(p, 5)
	for round := 0; round < 4; round++ {
		clock = clock.Add(30 * time.Minute)
		if err := c.AdmitAgent(p); err == nil {
			t.Fatalf("round %d: exhausted budget must deny", round)
		}
		for i := 0; i < 5000; i++ {
			_ = c.AdmitAgent(testAgent(fmt.Sprintf("r%d-%d", round, i), "w"))
		}
	}
	wantRateLimited(t, c.AdmitAgent(p), "agent_budget_exhausted")
}

func TestShare(t *testing.T) {
	if got := Share(60, 3); got != 20 {
		t.Fatalf("Share(60,3)=%d want 20", got)
	}
	if got := Share(10, 3); got != 3 {
		t.Fatalf("Share(10,3)=%d want 3", got)
	}
	if got := Share(2, 4); got != 0 {
		t.Fatalf("Share(2,4)=%d want 0", got)
	}
	if got := Share(int64(1000), 8); got != int64(125) {
		t.Fatalf("Share(1000,8)=%d want 125", got)
	}
	if got := Share(7, 1); got != 7 {
		t.Fatalf("Share(7,1)=%d want 7", got)
	}
	if got := Share(7, 0); got != 7 {
		t.Fatalf("Share(7,0)=%d want 7", got)
	}
}

func TestNewController_RequiresReplicaShare(t *testing.T) {
	l := testLimits()
	l.ReplicaShare = 0
	if _, err := NewController(l, func() time.Time { return time.Now() }); err == nil {
		t.Fatal("ReplicaShare 0 must be rejected")
	}
}

func TestAdmitBackend_ReplicaShareDividesCeiling(t *testing.T) {
	clock := time.Unix(1_700_000_000, 0).Truncate(time.Minute)
	l := testLimits()
	l.ReplicaShare = 3
	c, err := NewController(l, func() time.Time { return clock })
	if err != nil {
		t.Fatal(err)
	}
	admitted := 0
	for i := 0; i < 60; i++ {
		if c.AdmitBackend("acme", "s", 60) == nil {
			admitted++
		}
	}
	if admitted != 20 {
		t.Fatalf("admitted %d, want exactly 20 (60/3)", admitted)
	}
}

func TestAdmitBackend_CeilingBelowReplicaShare(t *testing.T) {
	l := testLimits()
	l.ReplicaShare = 4
	c, err := NewController(l, func() time.Time { return time.Unix(1_700_000_000, 0) })
	if err != nil {
		t.Fatal(err)
	}
	wantRateLimited(t, c.AdmitBackend("acme", "s", 2), "ceiling_below_replica_share")
}

func TestAdmitAgent_ReplicaShareDividesBudget(t *testing.T) {
	l := testLimits()
	l.ReplicaShare = 4
	l.DefaultAgentRPM = 10_000_000
	l.SwarmRPM = 10_000_000
	c, err := NewController(l, func() time.Time { return time.Unix(1_700_000_000, 0) })
	if err != nil {
		t.Fatal(err)
	}
	p := testAgent("a", "w")
	c.ChargeCost(p, 25)
	wantRateLimited(t, c.AdmitAgent(p), "agent_budget_exhausted")
}

func TestStats_DenialCountersAndSizes(t *testing.T) {
	clock := time.Unix(1_700_000_000, 0)
	l := testLimits()
	c, err := NewController(l, func() time.Time { return clock })
	if err != nil {
		t.Fatal(err)
	}
	p := testAgent("a", "w")
	c.ChargeCost(p, l.DefaultAgentCost)
	_ = c.AdmitAgent(p)
	for i := 0; i < l.DefaultBackendRPM+5; i++ {
		_ = c.AdmitBackend("acme", "s", 0)
	}
	st := c.Stats()
	if st.Denials["agent_budget_exhausted"] != 1 {
		t.Fatalf("budget denials = %d, want 1", st.Denials["agent_budget_exhausted"])
	}
	if st.Denials["backend_rate_exceeded"] == 0 {
		t.Fatal("backend denials must be counted")
	}
	if st.Windows == 0 || st.CostEntries != 1 {
		t.Fatalf("Windows=%d CostEntries=%d, want >0 and 1", st.Windows, st.CostEntries)
	}
	st.Denials["tamper"] = 99
	if c.Stats().Denials["tamper"] != 0 {
		t.Fatal("Stats must return a copy")
	}
}

func TestAdmitAgent_CeilingBelowReplicaShare(t *testing.T) {
	l := testLimits()
	l.ReplicaShare = 21
	c, err := NewController(l, func() time.Time { return time.Unix(1_700_000_000, 0) })
	if err != nil {
		t.Fatal(err)
	}
	wantRateLimited(t, c.AdmitAgent(testAgent("a", "w")), "ceiling_below_replica_share")
}

func TestTopCostAgents_OrderingBoundAndCopySafety(t *testing.T) {
	clock := time.Unix(1_700_000_000, 0)
	c, err := NewController(testLimits(), func() time.Time { return clock })
	if err != nil {
		t.Fatal(err)
	}
	c.ChargeCost(testAgent("low", "w"), 5)
	c.ChargeCost(testAgent("high", "w"), 100)
	c.ChargeCost(testAgent("mid", "w"), 40)

	top := c.TopCostAgents(2)
	if len(top) != 2 {
		t.Fatalf("bound: got %d entries, want 2", len(top))
	}
	if top[0].Key != "cost/acme/high" || top[0].Units != 100 {
		t.Fatalf("descending order broken at [0]: %+v", top)
	}
	if top[1].Key != "cost/acme/mid" || top[1].Units != 40 {
		t.Fatalf("descending order broken at [1]: %+v", top)
	}
	all := c.TopCostAgents(10)
	if len(all) != 3 || all[2].Key != "cost/acme/low" || all[2].Units != 5 {
		t.Fatalf("full scan wrong: %+v", all)
	}
	if c.TopCostAgents(0) != nil {
		t.Fatal("n=0 must return nil")
	}
	top[0].Units = -1
	if again := c.TopCostAgents(1); len(again) != 1 || again[0].Units != 100 {
		t.Fatalf("returned slice must be a copy, got %+v", again)
	}
}

package admission

import (
	"strconv"
	"testing"
	"time"
)

func TestAdmitAgent_ChildrenShareTheParentRate(t *testing.T) {
	now := time.Date(2026, 10, 23, 12, 0, 0, 0, time.UTC)
	c, _ := NewController(testLimits(), func() time.Time { return now })
	admitted := 0
	for i := 0; i < 5; i++ {
		child := testAgent("child-"+strconv.Itoa(i), "root")
		child.ParentAgentID, child.RootAgentID, child.DelegationDepth = "root", "root", 1
		for j := 0; j < 10; j++ {
			if c.AdmitAgent(child) == nil {
				admitted++
			}
		}
	}
	if admitted != 10 {
		t.Fatalf("children admitted %d requests in a minute, want the parent's 10", admitted)
	}
	wantRateLimited(t, c.AdmitAgent(testAgent("root", "")), "agent_rate_exceeded")
}

func TestChargeCost_ChildSpendsTheParentBudget(t *testing.T) {
	now := time.Date(2026, 10, 23, 12, 0, 0, 0, time.UTC)
	c, _ := NewController(testLimits(), func() time.Time { return now })
	child := testAgent("child", "root")
	child.ParentAgentID, child.RootAgentID, child.DelegationDepth = "root", "root", 1
	c.ChargeCost(child, 100)
	wantRateLimited(t, c.AdmitAgent(testAgent("root", "")), "agent_budget_exhausted")
	if err := c.AdmitAgent(testAgent("other-root", "")); err != nil {
		t.Fatalf("an unrelated agent's budget must be untouched: %v", err)
	}
}

func TestAdmitAgent_EmptyWorkflowIsNotTenantWide(t *testing.T) {
	now := time.Date(2026, 10, 23, 12, 0, 0, 0, time.UTC)
	c, _ := NewController(testLimits(), func() time.Time { return now })
	for i := 0; i < 30; i++ {
		for j := 0; j < 10; j++ {
			if err := c.AdmitAgent(testAgent("solo-"+strconv.Itoa(i), "")); err != nil {
				t.Fatalf("solo agent %d request %d: %v", i, j, err)
			}
		}
	}
}

func TestAdmitAgent_SpentParentCannotSpendThroughAChild(t *testing.T) {
	now := time.Date(2026, 10, 23, 12, 0, 0, 0, time.UTC)
	c, _ := NewController(testLimits(), func() time.Time { return now })
	c.ChargeCost(testAgent("root", ""), 100)
	child := testAgent("fresh-child", "root")
	child.ParentAgentID, child.RootAgentID, child.DelegationDepth = "root", "root", 1
	wantRateLimited(t, c.AdmitAgent(child), "agent_budget_exhausted")
}

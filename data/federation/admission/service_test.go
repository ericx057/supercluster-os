package admission

import (
	"testing"
	"time"
)

func serviceController(t *testing.T, replicas int) *Controller {
	t.Helper()
	frozen := time.Unix(1_700_000_000, 0).UTC().Truncate(time.Minute).Add(30 * time.Second)
	c, err := NewController(Limits{
		DefaultAgentRPM: 60, DefaultAgentCost: 1_000_000, SwarmRPM: 600,
		DefaultBackendRPM: 1_000_000, CostTTL: time.Hour, ReplicaShare: replicas,
	}, func() time.Time { return frozen })
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestAdmitService_DisjointFromTheSameIdentitysAgentWindow(t *testing.T) {
	c := serviceController(t, 1)
	for i := 0; i < 2; i++ {
		if err := c.AdmitService("acme", "effects-svc", 2); err != nil {
			t.Fatalf("service admit %d: %v", i, err)
		}
	}
	if err := c.AdmitService("acme", "effects-svc", 2); err == nil {
		t.Fatal("the service window must deny past its ceiling")
	}
	if got := c.Stats().Denials["service_rate_exceeded"]; got != 1 {
		t.Fatalf("denial must name the service window, got %v", c.Stats().Denials)
	}

	svc := testAgent("effects-svc", "svc-cohort")
	for i := 0; i < 60; i++ {
		if err := c.AdmitAgent(svc); err != nil {
			t.Fatalf("agent admit %d must be untouched by service volume: %v", i, err)
		}
	}
	if err := c.AdmitAgent(svc); err == nil {
		t.Fatal("setup: the agent window should now be exhausted")
	}
	if err := c.AdmitService("acme", "effects-svc", 600); err != nil {
		t.Fatalf("agent volume must not deny the service window: %v", err)
	}
}

func TestAdmitService_ReplicaShare(t *testing.T) {
	c := serviceController(t, 4)
	admitted := 0
	for i := 0; i < 10; i++ {
		if c.AdmitService("acme", "effects-svc", 8) == nil {
			admitted++
		}
	}
	if admitted != 2 {
		t.Fatalf("a 4-replica share of 8 must admit 2 here, got %d", admitted)
	}
	if err := c.AdmitService("acme", "other-svc", 2); err == nil {
		t.Fatal("a ceiling that floors below 1 must deny fail-closed")
	}
	if got := c.Stats().Denials["ceiling_below_replica_share"]; got != 1 {
		t.Fatalf("want the unsplittable-ceiling denial, got %v", c.Stats().Denials)
	}
}

func TestAdmitService_NonPositiveCeilingDenies(t *testing.T) {
	c := serviceController(t, 1)
	for _, rpm := range []int{0, -1} {
		if err := c.AdmitService("acme", "effects-svc", rpm); err == nil {
			t.Fatalf("rpm %d must deny, never fall back to a default", rpm)
		}
	}
}

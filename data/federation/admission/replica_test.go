package admission

import (
	"testing"
	"time"
)

func replicas(t *testing.T, n int, clock *time.Time) []*Controller {
	t.Helper()
	cs := make([]*Controller, n)
	for i := range cs {
		c, err := NewController(Limits{
			DefaultAgentRPM: 1_000_000, DefaultAgentCost: 1 << 40,
			SwarmRPM: 1_000_000, DefaultBackendRPM: 1_000_000,
			CostTTL: time.Hour, ReplicaShare: n,
		}, func() time.Time { return *clock })
		if err != nil {
			t.Fatal(err)
		}
		cs[i] = c
	}
	return cs
}

func TestReplicaSum_RoundRobinUnderCeiling(t *testing.T) {
	clock := time.Unix(1_700_000_000, 0).Truncate(time.Minute)
	cs := replicas(t, 3, &clock)
	const ceiling = 60
	admitted := 0
	for i := 0; i < 300; i++ {
		if cs[i%3].AdmitBackend("acme", "s", ceiling) == nil {
			admitted++
		}
	}
	if admitted > ceiling {
		t.Fatalf("3 replicas admitted %d > declared ceiling %d", admitted, ceiling)
	}
	if want := 3 * Share(ceiling, 3); admitted != want {
		t.Fatalf("admitted %d, want the full summed share %d", admitted, want)
	}
}

func TestReplicaSum_SkewedStillUnderCeiling(t *testing.T) {
	clock := time.Unix(1_700_000_000, 0).Truncate(time.Minute)
	cs := replicas(t, 3, &clock)
	const ceiling = 60
	admitted := 0
	for i := 0; i < 300; i++ {
		if cs[0].AdmitBackend("acme", "s", ceiling) == nil {
			admitted++
		}
	}
	if want := Share(ceiling, 3); admitted != want {
		t.Fatalf("skewed replica admitted %d, want exactly its share %d", admitted, want)
	}
}

func TestReplicaSum_RemainderIsUnassigned(t *testing.T) {
	clock := time.Unix(1_700_000_000, 0).Truncate(time.Minute)
	cs := replicas(t, 3, &clock)
	admitted := 0
	for i := 0; i < 90; i++ {
		if cs[i%3].AdmitBackend("acme", "s", 10) == nil {
			admitted++
		}
	}
	if admitted != 9 {
		t.Fatalf("admitted %d, want 9 (3 x floor(10/3))", admitted)
	}
}

func TestReplicaSum_NextMinuteRefills(t *testing.T) {
	clock := time.Unix(1_700_000_000, 0).Truncate(time.Minute)
	cs := replicas(t, 2, &clock)
	for i := 0; i < 100; i++ {
		_ = cs[i%2].AdmitBackend("acme", "s", 20)
	}
	clock = clock.Add(2 * time.Minute)
	if err := cs[0].AdmitBackend("acme", "s", 20); err != nil {
		t.Fatalf("fresh window must admit, got %v", err)
	}
}

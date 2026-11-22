package policy

import (
	"testing"
	"time"
)

func TestDrift_NilClock_DefaultsToWall(t *testing.T) {
	m := NewDriftMonitor("acme", nil, nil)
	m.Observe("r-1", shaOf(0xAA))
	if got := m.Snapshot(); len(got) != 1 {
		t.Fatalf("expected 1 replica in snapshot; got %d", len(got))
	}
}

func TestDrift_Snapshot_Independent(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 0, 0, 0, 0, time.UTC))
	m := NewDriftMonitor("acme", clk, nil)
	m.Observe("r-1", shaOf(0xAA))
	m.Observe("r-2", shaOf(0xBB))

	snap := m.Snapshot()
	if len(snap) != 2 {
		t.Fatalf("expected 2 replicas; got %d", len(snap))
	}
	snap[0].ID = "tampered"
	again := m.Snapshot()
	for _, s := range again {
		if s.ID == "tampered" {
			t.Fatal("snapshot mutation leaked into monitor state")
		}
	}
}

func TestDrift_NilHook_NoPanic(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 0, 0, 0, 0, time.UTC))
	m := NewDriftMonitor("acme", clk, nil)
	m.Observe("r-1", shaOf(0xAA))
	m.Observe("r-2", shaOf(0xBB))
	clk.Advance(61 * time.Second)
	m.Tick()
}

func TestDrift_AlertClearedOnConvergence(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 0, 0, 0, 0, time.UTC))
	rec := &alertRecorder{}
	m := NewDriftMonitor("acme", clk, rec.hook())

	m.Observe("r-1", shaOf(0xAA))
	m.Observe("r-2", shaOf(0xBB))
	clk.Advance(61 * time.Second)
	m.Tick()
	first := len(rec.snapshot())
	if first == 0 {
		t.Fatal("expected first alert")
	}

	m.Observe("r-2", shaOf(0xAA))
	clk.Advance(120 * time.Second)
	m.Observe("r-2", shaOf(0xCC))
	clk.Advance(61 * time.Second)
	m.Tick()

	if len(rec.snapshot()) <= first {
		t.Fatal("expected a second alert after re-divergence")
	}
}

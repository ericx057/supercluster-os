package policy

import (
	"sync"
	"testing"
	"time"
)

type alertRecorder struct {
	mu     sync.Mutex
	alerts []DriftAlert
}

func (r *alertRecorder) hook() DriftAlertHook {
	return func(a DriftAlert) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.alerts = append(r.alerts, a)
	}
}

func (r *alertRecorder) snapshot() []DriftAlert {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]DriftAlert, len(r.alerts))
	copy(out, r.alerts)
	return out
}

func TestDrift_SinglyReportingReplica_NoDrift(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 0, 0, 0, 0, time.UTC))
	rec := &alertRecorder{}
	m := NewDriftMonitor("acme", clk, rec.hook())

	m.Observe("r-1", shaOf(0xAA))
	clk.Advance(120 * time.Second)
	m.Tick()

	if len(rec.snapshot()) != 0 {
		t.Fatalf("single replica should not fire drift; got %d alerts", len(rec.snapshot()))
	}
}

func TestDrift_TwoReplicas_DifferentSHA_DriftFiredAt60s(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 0, 0, 0, 0, time.UTC))
	rec := &alertRecorder{}
	m := NewDriftMonitor("acme", clk, rec.hook())

	m.Observe("r-1", shaOf(0xAA))
	m.Observe("r-2", shaOf(0xBB))

	clk.Advance(61 * time.Second)
	m.Tick()

	alerts := rec.snapshot()
	if len(alerts) == 0 {
		t.Fatal("expected drift alert after 60s of divergence")
	}
	if alerts[0].Tenant != "acme" {
		t.Fatalf("alert tenant mismatch: %+v", alerts[0])
	}
}

func TestDrift_ConvergedNoFire(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 0, 0, 0, 0, time.UTC))
	rec := &alertRecorder{}
	m := NewDriftMonitor("acme", clk, rec.hook())

	m.Observe("r-1", shaOf(0xAA))
	m.Observe("r-2", shaOf(0xBB))

	clk.Advance(30 * time.Second)
	m.Observe("r-2", shaOf(0xAA))

	clk.Advance(60 * time.Second)
	m.Tick()

	if len(rec.snapshot()) != 0 {
		t.Fatalf("convergence-before-threshold should not fire alert; got %d", len(rec.snapshot()))
	}
}

func TestDrift_DriftAlertSurfacedToOperatorConsole(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 0, 0, 0, 0, time.UTC))
	rec := &alertRecorder{}
	m := NewDriftMonitor("acme", clk, rec.hook())

	m.Observe("r-1", shaOf(0xAA))
	m.Observe("r-2", shaOf(0xBB))
	clk.Advance(61 * time.Second)
	m.Tick()

	alerts := rec.snapshot()
	if len(alerts) == 0 {
		t.Fatal("expected drift alert")
	}
	if alerts[0].Severity != "critical" {
		t.Fatalf("expected severity 'critical'; got %q", alerts[0].Severity)
	}
}

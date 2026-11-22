package policy

import (
	"testing"
	"time"
)

func TestFailClose_NilClock_DefaultsToWall(t *testing.T) {
	g := NewFailCloseGate(nil, nil)
	if !g.ShouldServe() {
		t.Fatal("default gate should serve before any observations")
	}
}

func TestFailClose_NoObservations_Serves(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 0, 0, 0, 0, time.UTC))
	g := NewFailCloseGate(clk, nil)
	if !g.ShouldServe() {
		t.Fatal("expected default serving = true with no observations")
	}
	if r := g.Reason(); r != "" {
		t.Fatalf("expected empty reason when serving; got %q", r)
	}
}

func TestFailClose_OnlyLocalObserved_Serves(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 0, 0, 0, 0, time.UTC))
	g := NewFailCloseGate(clk, nil)
	g.ObserveLocal(shaOf(0xAA))
	if !g.ShouldServe() {
		t.Fatal("expected serving when only local observed")
	}
}

package policy

import (
	"strings"
	"sync"
	"testing"
	"time"
)

type lbCall struct {
	action string
	sha    [32]byte
	since  time.Duration
}

type lbRecorder struct {
	mu    sync.Mutex
	calls []lbCall
}

func (r *lbRecorder) hook() LBPoolHook {
	return func(action string, sha [32]byte, since time.Duration) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.calls = append(r.calls, lbCall{action: action, sha: sha, since: since})
	}
}

func (r *lbRecorder) snapshot() []lbCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]lbCall, len(r.calls))
	copy(out, r.calls)
	return out
}

func shaOf(label byte) [32]byte {
	var s [32]byte
	for i := range s {
		s[i] = label
	}
	return s
}

func TestFailClose_Healthy_NoMismatch(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 0, 0, 0, 0, time.UTC))
	g := NewFailCloseGate(clk, nil)

	g.ObserveLocal(shaOf(0xAA))
	g.ObserveLatest(shaOf(0xAA))

	if !g.ShouldServe() {
		t.Fatalf("expected ShouldServe == true; reason=%q", g.Reason())
	}
}

func TestFailClose_LocalSHA_Diverges_LessThan60s_AllowsTraffic(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 0, 0, 0, 0, time.UTC))
	g := NewFailCloseGate(clk, nil)

	g.ObserveLocal(shaOf(0xAA))
	g.ObserveLatest(shaOf(0xBB))

	clk.Advance(59 * time.Second)
	if !g.ShouldServe() {
		t.Fatalf("within grace window: expected ShouldServe == true; reason=%q", g.Reason())
	}
}

func TestFailClose_LocalSHA_Diverges_Over60s_RefusesAll(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 0, 0, 0, 0, time.UTC))
	g := NewFailCloseGate(clk, nil)

	g.ObserveLocal(shaOf(0xAA))
	g.ObserveLatest(shaOf(0xBB))

	clk.Advance(61 * time.Second)
	if g.ShouldServe() {
		t.Fatal("after grace window: expected ShouldServe == false")
	}
	r := g.Reason()
	if !strings.Contains(strings.ToLower(r), "sha mismatch") {
		t.Fatalf("expected reason to mention 'SHA mismatch'; got %q", r)
	}
}

func TestFailClose_RemovesReplicaFromLBPool(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 0, 0, 0, 0, time.UTC))
	rec := &lbRecorder{}
	g := NewFailCloseGate(clk, rec.hook())

	g.ObserveLocal(shaOf(0xAA))
	g.ObserveLatest(shaOf(0xBB))
	clk.Advance(61 * time.Second)
	g.ShouldServe()

	calls := rec.snapshot()
	if len(calls) == 0 {
		t.Fatal("expected at least one hook call after eject transition")
	}
	last := calls[len(calls)-1]
	if last.action != "eject" {
		t.Fatalf("expected last action 'eject'; got %q", last.action)
	}
}

func TestFailClose_RecoverOnConvergence(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 0, 0, 0, 0, time.UTC))
	rec := &lbRecorder{}
	g := NewFailCloseGate(clk, rec.hook())

	g.ObserveLocal(shaOf(0xAA))
	g.ObserveLatest(shaOf(0xBB))
	clk.Advance(61 * time.Second)
	if g.ShouldServe() {
		t.Fatal("precondition: gate should have ejected")
	}

	g.ObserveLocal(shaOf(0xBB))
	if !g.ShouldServe() {
		t.Fatalf("post-convergence: expected ShouldServe == true; reason=%q", g.Reason())
	}

	calls := rec.snapshot()
	if len(calls) < 2 {
		t.Fatalf("expected at least 2 hook calls (eject + recover); got %d", len(calls))
	}
	last := calls[len(calls)-1]
	if last.action != "recover" {
		t.Fatalf("expected last action 'recover'; got %q", last.action)
	}
}

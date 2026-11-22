package audit

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type fixedClock struct{ t time.Time }

func (c *fixedClock) Now() time.Time { return c.t }

type fakeRef struct {
	mu   sync.Mutex
	base time.Time
	skew time.Duration
	err  error
}

func (r *fakeRef) setSkew(d time.Duration) {
	r.mu.Lock()
	r.skew = d
	r.err = nil
	r.mu.Unlock()
}

func (r *fakeRef) setErr(err error) {
	r.mu.Lock()
	r.err = err
	r.mu.Unlock()
}

func (r *fakeRef) Now(_ context.Context) (time.Time, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return time.Time{}, r.err
	}
	return r.base.Add(r.skew), nil
}

func newTestGate(t *testing.T, threshold, initialSkew time.Duration, opts ...SkewOption) (
	*SkewGate, *fixedClock, *fakeRef,
) {
	t.Helper()
	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := &fixedClock{t: base}
	ref := &fakeRef{base: base, skew: initialSkew}
	g := NewSkewGate(clk, ref, threshold, opts...)
	if g == nil {
		t.Fatal("NewSkewGate returned nil unexpectedly")
	}
	return g, clk, ref
}

func TestNewSkewGate_Validation(t *testing.T) {
	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := &fixedClock{t: base}
	ref := &fakeRef{base: base}

	tests := []struct {
		name      string
		local     Clock
		ref       Reference
		threshold time.Duration
		wantNil   bool
	}{
		{"nil local clock", nil, ref, DefaultSkewThreshold, true},
		{"nil reference", clk, nil, DefaultSkewThreshold, true},
		{"zero threshold", clk, ref, 0, true},
		{"negative threshold", clk, ref, -time.Millisecond, true},
		{"valid args", clk, ref, DefaultSkewThreshold, false},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			g := NewSkewGate(tc.local, tc.ref, tc.threshold)
			if tc.wantNil && g != nil {
				t.Errorf("expected nil, got non-nil SkewGate")
			}
			if !tc.wantNil && g == nil {
				t.Errorf("expected non-nil SkewGate, got nil")
			}
			if !tc.wantNil && g != nil && !g.Healthy() {
				t.Errorf("newly constructed gate must be Healthy (optimistic)")
			}
		})
	}
}

func TestSkewGate_Sample_ExactlyAtThreshold(t *testing.T) {
	var fired atomic.Int64
	listener := func(SkewEvent) { fired.Add(1) }

	g, _, ref := newTestGate(t, DefaultSkewThreshold, 0,
		WithSkewListener(listener))

	ref.setSkew(DefaultSkewThreshold)
	if err := g.Sample(context.Background()); err != nil {
		t.Errorf("Sample at boundary: expected nil error, got %v", err)
	}
	if !g.Healthy() {
		t.Error("gate must remain Healthy at boundary (<=threshold is OK)")
	}
	if n := fired.Load(); n != 0 {
		t.Errorf("listener must not fire at boundary; fired %d times", n)
	}
}

func TestSkewGate_Sample_WithinThreshold(t *testing.T) {
	var fired atomic.Int64
	listener := func(SkewEvent) { fired.Add(1) }

	g, _, ref := newTestGate(t, DefaultSkewThreshold, 0,
		WithSkewListener(listener))

	ref.setSkew(50 * time.Millisecond)
	if err := g.Sample(context.Background()); err != nil {
		t.Errorf("expected nil error, got %v", err)
	}
	if !g.Healthy() {
		t.Error("gate must be Healthy when skew is within threshold")
	}
	if n := fired.Load(); n != 0 {
		t.Errorf("listener must not fire; fired %d times", n)
	}
	if n := g.SkewSamples(); n != 0 {
		t.Errorf("SkewSamples must be 0 after within-threshold sample; got %d", n)
	}
}

func TestSkewGate_Sample_AboveThreshold_Positive(t *testing.T) {
	var mu sync.Mutex
	var events []SkewEvent
	listener := func(e SkewEvent) {
		mu.Lock()
		events = append(events, e)
		mu.Unlock()
	}

	g, _, ref := newTestGate(t, DefaultSkewThreshold, 0,
		WithSkewListener(listener))

	ref.setSkew(200 * time.Millisecond)
	err := g.Sample(context.Background())
	if err == nil {
		t.Fatal("expected error when skew exceeds threshold, got nil")
	}

	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if cerr.Code != core.INTERNAL_ERROR {
		t.Errorf("expected INTERNAL_ERROR code, got %v", cerr.Code)
	}
	foundKey := false
	for _, k := range cerr.FieldKeys {
		if k == "skew_observed_abs" {
			foundKey = true
			break
		}
	}
	if !foundKey {
		t.Errorf("expected field key 'skew_observed_abs' in FieldKeys, got %v", cerr.FieldKeys)
	}

	if g.Healthy() {
		t.Error("gate must be Unhealthy after over-threshold sample")
	}

	mu.Lock()
	n := len(events)
	mu.Unlock()
	if n != 1 {
		t.Fatalf("listener must fire exactly once; fired %d times", n)
	}
	if events[0].Kind != SkewDetected {
		t.Errorf("expected SkewDetected, got %v", events[0].Kind)
	}
	if events[0].AbsSkew != 200*time.Millisecond {
		t.Errorf("AbsSkew: expected 200ms, got %v", events[0].AbsSkew)
	}
}

func TestSkewGate_Sample_AboveThreshold_Negative(t *testing.T) {
	var mu sync.Mutex
	var events []SkewEvent
	listener := func(e SkewEvent) {
		mu.Lock()
		events = append(events, e)
		mu.Unlock()
	}

	g, _, ref := newTestGate(t, DefaultSkewThreshold, 0,
		WithSkewListener(listener))

	ref.setSkew(-200 * time.Millisecond)
	err := g.Sample(context.Background())
	if err == nil {
		t.Fatal("expected error when |skew| exceeds threshold (negative direction), got nil")
	}

	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if cerr.Code != core.INTERNAL_ERROR {
		t.Errorf("expected INTERNAL_ERROR, got %v", cerr.Code)
	}

	if g.Healthy() {
		t.Error("gate must be Unhealthy when |skew| exceeds threshold")
	}

	mu.Lock()
	n := len(events)
	mu.Unlock()
	if n != 1 {
		t.Fatalf("listener must fire exactly once; fired %d times", n)
	}
	if events[0].Kind != SkewDetected {
		t.Errorf("expected SkewDetected, got %v", events[0].Kind)
	}
	if events[0].AbsSkew != 200*time.Millisecond {
		t.Errorf("AbsSkew must be the absolute value (200ms), got %v", events[0].AbsSkew)
	}
}

func TestSkewGate_Sample_TwoConsecutiveOverThreshold_ListenerOnce(t *testing.T) {
	var fired atomic.Int64
	listener := func(SkewEvent) { fired.Add(1) }

	g, _, ref := newTestGate(t, DefaultSkewThreshold, 0,
		WithSkewListener(listener))

	ref.setSkew(200 * time.Millisecond)
	_ = g.Sample(context.Background())
	_ = g.Sample(context.Background())

	if n := fired.Load(); n != 1 {
		t.Errorf("listener must fire exactly once across two over-threshold samples; fired %d", n)
	}
	if n := g.SkewSamples(); n != 2 {
		t.Errorf("SkewSamples must be 2 after two over-threshold samples; got %d", n)
	}
}

func TestSkewGate_ReturnsHealthyWhenSkewFallsBackUnderThreshold(t *testing.T) {
	var mu sync.Mutex
	var events []SkewEvent
	listener := func(e SkewEvent) {
		mu.Lock()
		events = append(events, e)
		mu.Unlock()
	}

	g, _, ref := newTestGate(t, DefaultSkewThreshold, 0,
		WithSkewListener(listener))

	ref.setSkew(200 * time.Millisecond)
	_ = g.Sample(context.Background())

	ref.setSkew(10 * time.Millisecond)
	if err := g.Sample(context.Background()); err != nil {
		t.Errorf("expected nil after recovery, got %v", err)
	}

	if !g.Healthy() {
		t.Error("gate must be Healthy after recovery sample")
	}

	mu.Lock()
	n := len(events)
	mu.Unlock()
	if n != 2 {
		t.Fatalf("expected 2 listener events (Detected + Recovered), got %d", n)
	}
	if events[0].Kind != SkewDetected {
		t.Errorf("first event: expected SkewDetected, got %v", events[0].Kind)
	}
	if events[1].Kind != SkewRecovered {
		t.Errorf("second event: expected SkewRecovered, got %v", events[1].Kind)
	}
}

func TestSkewGate_ReferenceFailureReturnsWrappedErrorAndNotifiesListener(t *testing.T) {
	var mu sync.Mutex
	var events []SkewEvent
	listener := func(e SkewEvent) {
		mu.Lock()
		events = append(events, e)
		mu.Unlock()
	}

	g, _, ref := newTestGate(t, DefaultSkewThreshold, 0,
		WithSkewListener(listener))

	beforeHealthy := g.Healthy()

	sentinel := errors.New("sntp: timeout")
	ref.setErr(sentinel)
	err := g.Sample(context.Background())
	if err == nil {
		t.Fatal("expected error when reference fails, got nil")
	}

	if !errors.Is(err, sentinel) {
		t.Errorf("expected error to wrap sentinel, got: %v", err)
	}

	if g.Healthy() != beforeHealthy {
		t.Errorf("Healthy() changed after ref error: was %v, now %v",
			beforeHealthy, g.Healthy())
	}

	mu.Lock()
	n := len(events)
	mu.Unlock()
	if n != 1 {
		t.Fatalf("expected 1 listener event for ref error; got %d", n)
	}
	if events[0].Kind != SkewRefError {
		t.Errorf("expected SkewRefError, got %v", events[0].Kind)
	}
	if events[0].RefError == "" {
		t.Error("RefError field must be populated for SkewRefError events")
	}

	ref.setErr(nil)
	ref.setSkew(200 * time.Millisecond)
	_ = g.Sample(context.Background())
	if g.Healthy() {
		t.Fatal("gate must be unhealthy after over-threshold sample")
	}

	ref.setErr(sentinel)
	_ = g.Sample(context.Background())
	if g.Healthy() {
		t.Error("ref error must not restore Healthy when latch was unhealthy")
	}
}

func TestSkewGate_AuditWritesRefusedWhileUnhealthy(t *testing.T) {
	g, _, ref := newTestGate(t, DefaultSkewThreshold, 0)

	if err := g.CheckAuditWritePermitted(); err != nil {
		t.Errorf("CheckAuditWritePermitted while healthy: expected nil, got %v", err)
	}

	ref.setSkew(200 * time.Millisecond)
	_ = g.Sample(context.Background())

	err := g.CheckAuditWritePermitted()
	if err == nil {
		t.Fatal("CheckAuditWritePermitted while unhealthy: expected error, got nil")
	}

	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if cerr.Code != core.INTERNAL_ERROR {
		t.Errorf("expected INTERNAL_ERROR, got %v", cerr.Code)
	}
	foundKey := false
	for _, k := range cerr.FieldKeys {
		if k == "skew_threshold" {
			foundKey = true
			break
		}
	}
	if !foundKey {
		t.Errorf("expected field key 'skew_threshold' in FieldKeys, got %v", cerr.FieldKeys)
	}
}

func TestSkewGate_ConcurrentSamplingIsRaceFree(t *testing.T) {
	g, _, ref := newTestGate(t, DefaultSkewThreshold, 0)

	ref.setSkew(10 * time.Millisecond)

	const workers = 100
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			_ = g.Sample(context.Background())
			_ = g.CheckAuditWritePermitted()
			_ = g.Healthy()
			_ = g.SkewSamples()
		}()
	}
	wg.Wait()
}

func TestSkewGate_LBRemovalHookFiresOnHealthTransitions(t *testing.T) {
	var mu sync.Mutex
	var calls []bool

	hook := func(removed bool) {
		mu.Lock()
		calls = append(calls, removed)
		mu.Unlock()
	}

	g, _, ref := newTestGate(t, DefaultSkewThreshold, 0,
		WithLBRemoval(hook))

	mu.Lock()
	n := len(calls)
	mu.Unlock()
	if n != 0 {
		t.Fatalf("expected 0 LBRemoval calls before any sample; got %d", n)
	}

	ref.setSkew(200 * time.Millisecond)
	_ = g.Sample(context.Background())

	mu.Lock()
	snapshot := append([]bool(nil), calls...)
	mu.Unlock()
	if len(snapshot) != 1 {
		t.Fatalf("expected 1 LBRemoval call after Healthy→Unhealthy; got %d", len(snapshot))
	}
	if !snapshot[0] {
		t.Error("LBRemoval must be called with removed=true on Healthy→Unhealthy")
	}

	_ = g.Sample(context.Background())
	mu.Lock()
	n = len(calls)
	mu.Unlock()
	if n != 1 {
		t.Errorf("LBRemoval must not fire on repeated unhealthy sample; got %d calls", n)
	}

	ref.setSkew(10 * time.Millisecond)
	_ = g.Sample(context.Background())

	mu.Lock()
	snapshot = append([]bool(nil), calls...)
	mu.Unlock()
	if len(snapshot) != 2 {
		t.Fatalf("expected 2 LBRemoval calls after recovery; got %d", len(snapshot))
	}
	if snapshot[1] {
		t.Error("LBRemoval must be called with removed=false on Unhealthy→Healthy")
	}
}

func TestSkewGate_SkewSamples_Monotonicity(t *testing.T) {
	g, _, ref := newTestGate(t, DefaultSkewThreshold, 0)

	ref.setSkew(10 * time.Millisecond)
	_ = g.Sample(context.Background())
	if n := g.SkewSamples(); n != 0 {
		t.Errorf("after under-threshold sample: SkewSamples want 0, got %d", n)
	}

	ref.setErr(errors.New("sntp failure"))
	_ = g.Sample(context.Background())
	ref.setErr(nil)
	if n := g.SkewSamples(); n != 0 {
		t.Errorf("after ref-error sample: SkewSamples want 0, got %d", n)
	}

	ref.setSkew(200 * time.Millisecond)
	_ = g.Sample(context.Background())
	if n := g.SkewSamples(); n != 1 {
		t.Errorf("after first over-threshold sample: SkewSamples want 1, got %d", n)
	}

	_ = g.Sample(context.Background())
	if n := g.SkewSamples(); n != 2 {
		t.Errorf("after second over-threshold sample: SkewSamples want 2, got %d", n)
	}

	ref.setSkew(10 * time.Millisecond)
	_ = g.Sample(context.Background())
	if n := g.SkewSamples(); n != 2 {
		t.Errorf("after recovery sample: SkewSamples want 2, got %d", n)
	}
}

func TestSkewGate_NilListener_NoPanic(t *testing.T) {
	g, _, ref := newTestGate(t, DefaultSkewThreshold, 0,
		WithSkewListener(nil))

	defer func() {
		if r := recover(); r != nil {
			t.Errorf("panic with nil listener: %v", r)
		}
	}()

	ref.setSkew(200 * time.Millisecond)
	_ = g.Sample(context.Background())
}

func TestSystemClock_NowTracksWallClock(t *testing.T) {
	before := time.Now()
	clk := SystemClock{}
	got := clk.Now()
	after := time.Now()

	if got.Before(before.Add(-time.Second)) || got.After(after.Add(time.Second)) {
		t.Errorf("SystemClock.Now() = %v, want within ±1s of [%v, %v]", got, before, after)
	}
}

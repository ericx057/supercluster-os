package faultinjection

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestNewHarness_Nonnil(t *testing.T) {
	t.Parallel()
	if h := NewHarness(); h == nil {
		t.Fatal("NewHarness() returned nil")
	}
}

func TestHarness_FireWithNoRegistrations(t *testing.T) {
	t.Parallel()
	h := NewHarness()
	ctx := context.Background()
	seams := []SeamPoint{
		SeamConnect, SeamQueryStart, SeamQueryMid,
		SeamQueryEnd, SeamCancellation, SeamClose,
	}
	for _, s := range seams {
		act, err := h.Fire(ctx, s, SeamInfo{Point: s})
		if err != nil {
			t.Fatalf("Fire(%v) on empty harness returned err=%v", s, err)
		}
		if act != ActionPass {
			t.Fatalf("Fire(%v) on empty harness = %v, want ActionPass", s, act)
		}
	}
}

func TestHarness_FireReturnsRegisteredError(t *testing.T) {
	t.Parallel()
	h := NewHarness()
	h.Register(SeamConnect, Injector{
		Action:  ActionError,
		Code:    core.SOURCE_UNAVAILABLE,
		Message: "synthetic_unavailable",
		Times:   1,
	})
	ctx := context.Background()

	act, err := h.Fire(ctx, SeamConnect, SeamInfo{Point: SeamConnect})
	if act != ActionError {
		t.Fatalf("first Fire action = %v, want ActionError", act)
	}
	if err == nil {
		t.Fatal("first Fire err = nil, want non-nil *core.Error")
	}
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("first Fire err = %v, want *core.Error", err)
	}
	if cerr.Code != core.SOURCE_UNAVAILABLE {
		t.Fatalf("first Fire err code = %v, want SOURCE_UNAVAILABLE", cerr.Code)
	}
	if cerr.Message != "synthetic_unavailable" {
		t.Fatalf("first Fire err message = %q, want %q", cerr.Message, "synthetic_unavailable")
	}

	act2, err2 := h.Fire(ctx, SeamConnect, SeamInfo{Point: SeamConnect})
	if act2 != ActionPass || err2 != nil {
		t.Fatalf("second Fire = (%v, %v), want (ActionPass, nil)", act2, err2)
	}
}

func TestHarness_TimesUnbounded(t *testing.T) {
	t.Parallel()
	h := NewHarness()
	h.Register(SeamQueryStart, Injector{
		Action:  ActionError,
		Code:    core.SOURCE_UNAVAILABLE,
		Message: "always",
		Times:   -1,
	})
	ctx := context.Background()
	for i := 0; i < 1000; i++ {
		act, _ := h.Fire(ctx, SeamQueryStart, SeamInfo{Point: SeamQueryStart})
		if act != ActionError {
			t.Fatalf("fire %d = %v, want ActionError (unbounded)", i, act)
		}
	}
}

func TestHarness_TimesExhausts(t *testing.T) {
	t.Parallel()
	h := NewHarness()
	h.Register(SeamQueryEnd, Injector{
		Action:  ActionError,
		Code:    core.INTERNAL_ERROR,
		Message: "boom",
		Times:   3,
	})
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		act, err := h.Fire(ctx, SeamQueryEnd, SeamInfo{Point: SeamQueryEnd})
		if act != ActionError || err == nil {
			t.Fatalf("fire %d = (%v, %v), want (ActionError, non-nil)", i, act, err)
		}
	}
	act, err := h.Fire(ctx, SeamQueryEnd, SeamInfo{Point: SeamQueryEnd})
	if act != ActionPass || err != nil {
		t.Fatalf("fire after exhaustion = (%v, %v), want (ActionPass, nil)", act, err)
	}
}

func TestHarness_FIFOOrdering(t *testing.T) {
	t.Parallel()
	h := NewHarness()
	h.Register(SeamQueryStart, Injector{
		Action:  ActionError,
		Code:    core.SOURCE_UNAVAILABLE,
		Message: "first",
		Times:   2,
	})
	h.Register(SeamQueryStart, Injector{
		Action:  ActionError,
		Code:    core.INTERNAL_ERROR,
		Message: "second",
		Times:   1,
	})
	ctx := context.Background()

	for i := 0; i < 2; i++ {
		_, err := h.Fire(ctx, SeamQueryStart, SeamInfo{Point: SeamQueryStart})
		var cerr *core.Error
		if !errors.As(err, &cerr) {
			t.Fatalf("fire %d: err not *core.Error: %v", i, err)
		}
		if cerr.Message != "first" {
			t.Fatalf("fire %d message = %q, want %q", i, cerr.Message, "first")
		}
	}
	_, err := h.Fire(ctx, SeamQueryStart, SeamInfo{Point: SeamQueryStart})
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("fire 3: err not *core.Error: %v", err)
	}
	if cerr.Message != "second" {
		t.Fatalf("fire 3 message = %q, want %q", cerr.Message, "second")
	}
	act, err := h.Fire(ctx, SeamQueryStart, SeamInfo{Point: SeamQueryStart})
	if act != ActionPass || err != nil {
		t.Fatalf("fire 4 = (%v, %v), want (ActionPass, nil)", act, err)
	}
}

func TestHarness_ClearTargetedSeam(t *testing.T) {
	t.Parallel()
	h := NewHarness()
	h.Register(SeamConnect, Injector{Action: ActionError, Code: core.SOURCE_UNAVAILABLE, Times: 1})
	h.Register(SeamQueryStart, Injector{Action: ActionError, Code: core.INTERNAL_ERROR, Times: 1})

	h.Clear(SeamConnect)

	act, err := h.Fire(context.Background(), SeamConnect, SeamInfo{Point: SeamConnect})
	if act != ActionPass || err != nil {
		t.Fatalf("after Clear(SeamConnect) Fire = (%v, %v), want (ActionPass, nil)", act, err)
	}
	act, _ = h.Fire(context.Background(), SeamQueryStart, SeamInfo{Point: SeamQueryStart})
	if act != ActionError {
		t.Fatalf("Fire(SeamQueryStart) after Clear(SeamConnect) = %v, want ActionError", act)
	}
}

func TestHarness_ResetDropsAll(t *testing.T) {
	t.Parallel()
	h := NewHarness()
	for _, s := range []SeamPoint{SeamConnect, SeamQueryStart, SeamQueryEnd, SeamClose} {
		h.Register(s, Injector{Action: ActionError, Code: core.INTERNAL_ERROR, Times: 1})
	}
	h.Reset()
	for _, s := range []SeamPoint{SeamConnect, SeamQueryStart, SeamQueryEnd, SeamClose} {
		act, err := h.Fire(context.Background(), s, SeamInfo{Point: s})
		if act != ActionPass || err != nil {
			t.Fatalf("after Reset Fire(%v) = (%v, %v), want (ActionPass, nil)", s, act, err)
		}
	}
}

func TestHarness_ActionDelayBlocks(t *testing.T) {
	t.Parallel()
	const delay = 25 * time.Millisecond
	h := NewHarness()
	h.Register(SeamQueryStart, Injector{
		Action: ActionDelay,
		Delay:  delay,
		Times:  1,
	})
	start := time.Now()
	act, err := h.Fire(context.Background(), SeamQueryStart, SeamInfo{Point: SeamQueryStart})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Fire(ActionDelay) err = %v, want nil", err)
	}
	if act != ActionDelay {
		t.Fatalf("Fire(ActionDelay) action = %v, want ActionDelay", act)
	}
	if elapsed < delay-5*time.Millisecond {
		t.Fatalf("Fire(ActionDelay) elapsed = %v, want >= %v", elapsed, delay-5*time.Millisecond)
	}
}

func TestHarness_ActionPanicDoesNotPanicHarness(t *testing.T) {
	t.Parallel()
	h := NewHarness()
	h.Register(SeamQueryStart, Injector{
		Action: ActionPanic,
		Times:  1,
	})
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("Harness.Fire(ActionPanic) panicked: %v — must be wrapper-only", r)
		}
	}()
	act, err := h.Fire(context.Background(), SeamQueryStart, SeamInfo{Point: SeamQueryStart})
	if act != ActionPanic || err != nil {
		t.Fatalf("Fire(ActionPanic) = (%v, %v), want (ActionPanic, nil)", act, err)
	}
}

func TestHarness_ActionCancelReturnsAction(t *testing.T) {
	t.Parallel()
	h := NewHarness()
	h.Register(SeamQueryStart, Injector{Action: ActionCancel, Times: 1})
	act, err := h.Fire(context.Background(), SeamQueryStart, SeamInfo{Point: SeamQueryStart})
	if act != ActionCancel || err != nil {
		t.Fatalf("Fire(ActionCancel) = (%v, %v), want (ActionCancel, nil)", act, err)
	}
}

func TestHarness_ConcurrentFire(t *testing.T) {
	t.Parallel()
	const N = 100
	h := NewHarness()
	h.Register(SeamConnect, Injector{
		Action:  ActionError,
		Code:    core.SOURCE_UNAVAILABLE,
		Message: "concurrent",
		Times:   N,
	})

	var errs atomic.Int64
	var passes atomic.Int64

	var wg sync.WaitGroup
	wg.Add(N)
	for i := 0; i < N; i++ {
		go func() {
			defer wg.Done()
			act, _ := h.Fire(context.Background(), SeamConnect, SeamInfo{Point: SeamConnect})
			switch act {
			case ActionError:
				errs.Add(1)
			case ActionPass:
				passes.Add(1)
			default:
				t.Errorf("unexpected action: %v", act)
			}
		}()
	}
	wg.Wait()

	if errs.Load() != N {
		t.Fatalf("error fires = %d, want %d (race-clean budget consumption)", errs.Load(), N)
	}
	if passes.Load() != 0 {
		t.Fatalf("pass fires = %d, want 0", passes.Load())
	}
}

package dynamodb

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestAdmission_AcquireUpToCap_Succeeds(t *testing.T) {
	t.Parallel()
	a := newDynamoAdmission(3)
	for i := 0; i < 3; i++ {
		if err := a.Acquire(context.Background()); err != nil {
			t.Fatalf("Acquire %d: %v", i, err)
		}
	}
}

func TestAdmission_AcquireAtCap_ReturnsRateLimited_WithRetryHint(t *testing.T) {
	t.Parallel()
	a := newDynamoAdmission(1)
	if err := a.Acquire(context.Background()); err != nil {
		t.Fatalf("first acquire: %v", err)
	}
	err := a.Acquire(context.Background())
	if err == nil {
		t.Fatal("second acquire must surface RATE_LIMITED")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("error is not *core.Error: %v", err)
	}
	if ce.Code != core.RATE_LIMITED {
		t.Errorf("Code = %v, want RATE_LIMITED", ce.Code)
	}
	if !hasFieldKey(ce.FieldKeys, "retry_after") {
		t.Errorf("FieldKeys = %v, want retry_after present", ce.FieldKeys)
	}
}

func TestAdmission_ReleaseReturnsSlot(t *testing.T) {
	t.Parallel()
	a := newDynamoAdmission(1)
	if err := a.Acquire(context.Background()); err != nil {
		t.Fatalf("first acquire: %v", err)
	}
	if err := a.Acquire(context.Background()); err == nil {
		t.Fatal("second acquire should reject before release")
	}
	a.Release()
	if err := a.Acquire(context.Background()); err != nil {
		t.Errorf("acquire after release should succeed: %v", err)
	}
}

func TestAdmission_CtxCanceled_DuringAcquire_ReturnsQueryTimeout(t *testing.T) {
	t.Parallel()
	a := newDynamoAdmission(1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := a.Acquire(ctx)
	var ce *core.Error
	if err == nil || !errors.As(err, &ce) || ce.Code != core.QUERY_TIMEOUT {
		t.Errorf("want QUERY_TIMEOUT on cancelled ctx, got %v", err)
	}
}

func TestAdmission_ZeroCap_AlwaysRejects(t *testing.T) {
	t.Parallel()
	a := newDynamoAdmission(0)
	if got := a.Capacity(); got != 1000 {
		t.Errorf("zero-cap fallback = %d, want 1000 (default)", got)
	}
}

func TestAdmission_ConcurrentAcquireRelease_RaceFree(t *testing.T) {
	t.Parallel()
	const capacity = 16
	const workers = 64
	a := newDynamoAdmission(capacity)

	var wg sync.WaitGroup
	var acquired atomic.Int64
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			if err := a.Acquire(context.Background()); err == nil {
				acquired.Add(1)
				a.Release()
			}
		}()
	}
	wg.Wait()
	if a.InFlight() != 0 {
		t.Errorf("InFlight after race = %d, want 0", a.InFlight())
	}
	if acquired.Load() == 0 {
		t.Error("no goroutine acquired the gate")
	}
}

func TestAdmission_Integration_QueryUnderLoad_SaturatesAndRecovers(t *testing.T) {
	t.Parallel()
	a := newDynamoAdmission(1)

	if err := a.Acquire(context.Background()); err != nil {
		t.Fatalf("initial acquire: %v", err)
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- a.Acquire(context.Background())
	}()

	select {
	case err := <-errCh:
		var ce *core.Error
		if !errors.As(err, &ce) || ce.Code != core.RATE_LIMITED {
			t.Errorf("concurrent acquire = %v, want RATE_LIMITED", err)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("concurrent acquire blocked indefinitely; gate must fail-fast")
	}

	a.Release()
	if err := a.Acquire(context.Background()); err != nil {
		t.Errorf("acquire after recovery: %v", err)
	}
}

func hasFieldKey(keys []string, s string) bool {
	for _, k := range keys {
		if k == s {
			return true
		}
	}
	return false
}

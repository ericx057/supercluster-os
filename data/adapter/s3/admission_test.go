package s3

import (
	"context"
	"sync"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestS3Admission_Acquire_Success(t *testing.T) {
	a := newS3Admission(2)
	if err := a.Acquire(context.Background()); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if a.InFlight() != 1 {
		t.Errorf("InFlight = %d, want 1", a.InFlight())
	}
}

func TestS3Admission_Acquire_Saturated_RateLimited(t *testing.T) {
	a := newS3Admission(1)
	if err := a.Acquire(context.Background()); err != nil {
		t.Fatalf("first Acquire: %v", err)
	}
	err := a.Acquire(context.Background())
	if err == nil {
		t.Fatal("expected RATE_LIMITED on second Acquire")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.RATE_LIMITED {
		t.Errorf("err = %v, want *core.Error{RATE_LIMITED}", err)
	}
}

func TestS3Admission_Acquire_PreCancelledCtx_QueryTimeout(t *testing.T) {
	a := newS3Admission(10)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := a.Acquire(ctx)
	if err == nil {
		t.Fatal("expected QUERY_TIMEOUT on pre-cancelled ctx")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.QUERY_TIMEOUT {
		t.Errorf("err = %v, want *core.Error{QUERY_TIMEOUT}", err)
	}
}

func TestS3Admission_Release_PairedWithAcquire(t *testing.T) {
	a := newS3Admission(1)
	_ = a.Acquire(context.Background())
	a.Release()
	if a.InFlight() != 0 {
		t.Errorf("after Release: InFlight = %d, want 0", a.InFlight())
	}
	if err := a.Acquire(context.Background()); err != nil {
		t.Errorf("re-Acquire: %v", err)
	}
}

func TestS3Admission_Release_Spurious_NoPanic(t *testing.T) {
	a := newS3Admission(1)
	a.Release()
}

func TestS3Admission_DefaultCapacity_1000(t *testing.T) {
	a := newS3Admission(0)
	if a.Capacity() != 1000 {
		t.Errorf("default Capacity = %d, want 1000", a.Capacity())
	}
}

func TestS3Admission_Concurrent_RaceClean(t *testing.T) {
	a := newS3Admission(10)
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := a.Acquire(context.Background()); err == nil {
				a.Release()
			}
		}()
	}
	wg.Wait()
	if a.InFlight() != 0 {
		t.Errorf("after all goroutines: InFlight = %d, want 0", a.InFlight())
	}
}

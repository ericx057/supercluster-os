package graphql

import (
	"context"
	"sync"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestAdmission_DisabledIsNoop(t *testing.T) {
	a := newAdmission(0)
	for i := 0; i < 100; i++ {
		if err := a.Acquire(context.Background()); err != nil {
			t.Fatalf("disabled limiter rejected: %v", err)
		}
	}
	a.Release()
	if a.Inflight() != 0 {
		t.Fatalf("disabled inflight=%d", a.Inflight())
	}
}

func TestAdmission_AcquireRelease(t *testing.T) {
	a := newAdmission(2)
	if err := a.Acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	if a.Inflight() != 1 {
		t.Fatalf("inflight=%d", a.Inflight())
	}
	if err := a.Acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	if a.Inflight() != 2 {
		t.Fatalf("inflight=%d", a.Inflight())
	}
	err := a.Acquire(context.Background())
	if err == nil || err.Code != core.RATE_LIMITED {
		t.Fatalf("expected RATE_LIMITED, got %v", err)
	}
	if a.Inflight() != 2 {
		t.Fatalf("inflight after reject=%d", a.Inflight())
	}
	a.Release()
	if a.Inflight() != 1 {
		t.Fatalf("inflight after release=%d", a.Inflight())
	}
	a.Release()
	a.Release()
	if a.Inflight() != 0 {
		t.Fatalf("inflight at floor=%d", a.Inflight())
	}
}

func TestAdmission_RetryAfterMsField(t *testing.T) {
	a := newAdmission(1)
	_ = a.Acquire(context.Background())
	err := a.Acquire(context.Background())
	if err == nil {
		t.Fatal("expected reject")
	}
	if len(err.FieldKeys) == 0 || err.FieldKeys[0] != "retry_after_ms" {
		t.Fatalf("expected retry_after_ms field, got %v", err.FieldKeys)
	}
}

func TestAdmission_ConcurrentAcquireRelease(t *testing.T) {
	a := newAdmission(64)
	var wg sync.WaitGroup
	const goroutines = 32
	const itersPerG = 200
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < itersPerG; j++ {
				if err := a.Acquire(context.Background()); err == nil {
					a.Release()
				}
			}
		}()
	}
	wg.Wait()
	if a.Inflight() != 0 {
		t.Fatalf("inflight after concurrent run=%d", a.Inflight())
	}
}

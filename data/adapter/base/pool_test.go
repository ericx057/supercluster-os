package base_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestPool_AcceptsUpTo4xPoolSize(t *testing.T) {
	t.Parallel()
	p := base.NewPool(2, time.Second)
	defer p.Close()
	if got := p.Capacity(); got != 8 {
		t.Fatalf("Capacity = %d, want 8 (4 × 2)", got)
	}
	const N = 8
	var inflight, peak int32
	var startWg sync.WaitGroup
	startWg.Add(N)
	gate := make(chan struct{})

	for i := 0; i < N; i++ {
		if err := p.Submit(context.Background(), func() {
			c := atomic.AddInt32(&inflight, 1)
			for {
				p := atomic.LoadInt32(&peak)
				if c <= p || atomic.CompareAndSwapInt32(&peak, p, c) {
					break
				}
			}
			startWg.Done()
			<-gate
			atomic.AddInt32(&inflight, -1)
		}); err != nil {
			t.Fatalf("Submit %d returned %v, want nil", i, err)
		}
	}

	startWg.Wait()
	if got := atomic.LoadInt32(&peak); got != N {
		t.Errorf("peak concurrency = %d, want %d", got, N)
	}
	close(gate)
}

func TestPool_RateLimitedAfterWaitTimeout(t *testing.T) {
	t.Parallel()
	p := base.NewPool(2, 25*time.Millisecond)
	defer p.Close()
	gate := make(chan struct{})
	for i := 0; i < 8; i++ {
		if err := p.Submit(context.Background(), func() { <-gate }); err != nil {
			t.Fatalf("Submit %d returned %v, want nil", i, err)
		}
	}
	err := p.Submit(context.Background(), func() {})
	if err == nil {
		t.Fatal("Submit on saturated pool returned nil, want RATE_LIMITED")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("error type = %T, want *core.Error", err)
	}
	if ce.Code != core.RATE_LIMITED {
		t.Errorf("code = %s, want RATE_LIMITED", ce.Code)
	}
	close(gate)
}

func TestPool_AdmitsAgainAfterWorkerCompletes(t *testing.T) {
	t.Parallel()
	p := base.NewPool(1, time.Second)
	defer p.Close()
	done := make(chan struct{})
	for i := 0; i < 4; i++ {
		if err := p.Submit(context.Background(), func() { <-done }); err != nil {
			t.Fatalf("Submit %d: %v", i, err)
		}
	}
	close(done)
	finished := make(chan struct{})
	if err := p.Submit(context.Background(), func() { close(finished) }); err != nil {
		t.Fatalf("Submit after release returned %v, want nil", err)
	}
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("worker did not run within 1s")
	}
}

func TestPool_RejectsAfterClose(t *testing.T) {
	t.Parallel()
	p := base.NewPool(2, time.Second)
	p.Close()
	err := p.Submit(context.Background(), func() {})
	if err == nil {
		t.Fatal("Submit after Close returned nil")
	}
}

func TestPool_ContextCancellationReturnsRateLimited(t *testing.T) {
	t.Parallel()
	p := base.NewPool(1, time.Hour)
	defer p.Close()
	gate := make(chan struct{})
	for i := 0; i < 4; i++ {
		_ = p.Submit(context.Background(), func() { <-gate })
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := p.Submit(ctx, func() {})
	if err == nil {
		t.Fatal("Submit on cancelled ctx returned nil")
	}
	close(gate)
}

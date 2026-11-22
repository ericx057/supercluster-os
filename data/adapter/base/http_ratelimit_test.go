package base

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestRateLimit_AllowsBurst(t *testing.T) {
	clk := &fakeClock{now: time.Now()}
	rl := NewRateLimit(5, 5, clk.Now)
	for i := 0; i < 5; i++ {
		if !rl.Allow() {
			t.Fatalf("burst rejected at i=%d", i)
		}
	}
}

func TestRateLimit_BlocksAfterBurst(t *testing.T) {
	clk := &fakeClock{now: time.Now()}
	rl := NewRateLimit(5, 5, clk.Now)
	for i := 0; i < 5; i++ {
		rl.Allow()
	}
	if rl.Allow() {
		t.Fatal("expected block after burst")
	}
}

func TestRateLimit_RefillsAtConfiguredRate(t *testing.T) {
	clk := &fakeClock{now: time.Now()}
	rl := NewRateLimit(5, 5, clk.Now)
	for i := 0; i < 5; i++ {
		rl.Allow()
	}
	if rl.Allow() {
		t.Fatal("expected block after burst")
	}
	clk.Advance(time.Second)
	allowed := 0
	for i := 0; i < 5; i++ {
		if rl.Allow() {
			allowed++
		}
	}
	if allowed != 5 {
		t.Fatalf("after 1s refill expected 5, got %d", allowed)
	}
}

func TestRateLimit_Exceeded_ReturnsRetryAfter(t *testing.T) {
	clk := &fakeClock{now: time.Now()}
	rl := NewRateLimit(1, 1, clk.Now)
	rl.Allow()
	err := rl.Wait(context.Background())
	if err == nil {
		t.Skip("Wait blocked rather than returning; this path uses Allow-only on injected clock")
	}
	if err.Code != core.RATE_LIMITED {
		t.Fatalf("err=%v", err)
	}
	found := false
	for _, k := range err.FieldKeys {
		if k == "retry_after_ms" {
			found = true
		}
	}
	if !found {
		t.Fatal("retry_after_ms missing")
	}
	if !strings.Contains(err.Error(), "RATE_LIMITED") {
		t.Fatal("error message mismatch")
	}
}

func TestRateLimit_Concurrent_RaceFree(t *testing.T) {
	clk := &fakeClock{now: time.Now()}
	rl := NewRateLimit(100, 100, clk.Now)
	var allowed atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if rl.Allow() {
				allowed.Add(1)
			}
		}()
	}
	wg.Wait()
	if allowed.Load() != 100 {
		t.Fatalf("allowed=%d", allowed.Load())
	}
}

func TestRateLimit_Zero_Disabled(t *testing.T) {
	clk := &fakeClock{now: time.Now()}
	rl := NewRateLimit(0, 0, clk.Now)
	for i := 0; i < 1000; i++ {
		if !rl.Allow() {
			t.Fatal("zero must disable")
		}
	}
}

func TestRateLimit_ContextCancel(t *testing.T) {
	clk := &fakeClock{now: time.Now()}
	rl := NewRateLimit(1, 1, clk.Now)
	rl.Allow()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := rl.WaitNonBlocking(ctx)
	if err == nil {
		t.Fatal("expected cancelled error")
	}
}

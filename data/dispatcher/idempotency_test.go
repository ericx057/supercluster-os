package dispatcher

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestIdempotencyLookupMissReturnsFalse(t *testing.T) {
	t.Parallel()
	r := NewIdempotencyRegistry(16, time.Minute)
	res, ok, err := r.Lookup(context.Background(), "t1", "k1")
	if err != nil {
		t.Fatalf("in-memory registry must never error, got %v", err)
	}
	if ok {
		t.Fatalf("cold cache should miss, got %+v", res)
	}
}

func TestIdempotencyStoreThenLookup(t *testing.T) {
	t.Parallel()
	r := NewIdempotencyRegistry(16, time.Minute)
	want := core.Result{ResultID: "r-1", AdapterID: "noop"}
	r.Store(context.Background(), "t1", "k1", want)
	got, ok, err := r.Lookup(context.Background(), "t1", "k1")
	if err != nil {
		t.Fatalf("in-memory registry must never error, got %v", err)
	}
	if !ok {
		t.Fatalf("Lookup after Store should hit")
	}
	if got.ResultID != want.ResultID || got.AdapterID != want.AdapterID {
		t.Fatalf("Lookup = %+v want %+v", got, want)
	}
}

func TestIdempotencyEmptyKeyIsNoop(t *testing.T) {
	t.Parallel()
	r := NewIdempotencyRegistry(16, time.Minute)
	r.Store(context.Background(), "t1", "", core.Result{ResultID: "ignored"})
	if _, ok, err := r.Lookup(context.Background(), "t1", ""); err != nil || ok {
		t.Fatalf("empty-key Lookup should miss cleanly: ok=%v err=%v", ok, err)
	}
}

func TestIdempotencyTenantIsolation(t *testing.T) {
	t.Parallel()
	r := NewIdempotencyRegistry(16, time.Minute)
	r.Store(context.Background(), "tA", "k", core.Result{ResultID: "rA"})
	if _, ok, err := r.Lookup(context.Background(), "tB", "k"); err != nil || ok {
		t.Fatalf("tenant B should miss tenant A's key: ok=%v err=%v", ok, err)
	}
}

func TestIdempotencyTTLEviction(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clock := &fakeClock{now: now}
	r := NewIdempotencyRegistry(16, time.Minute).WithClock(clock.Now)
	r.Store(context.Background(), "t1", "k1", core.Result{ResultID: "r1"})
	clock.advance(2 * time.Minute)
	if _, ok, err := r.Lookup(context.Background(), "t1", "k1"); err != nil || ok {
		t.Fatalf("expired entry should miss cleanly: ok=%v err=%v", ok, err)
	}
}

func TestIdempotencyLRUEviction(t *testing.T) {
	t.Parallel()
	r := NewIdempotencyRegistry(2, time.Hour)
	ctx := context.Background()
	r.Store(ctx, "t1", "k1", core.Result{ResultID: "r1"})
	r.Store(ctx, "t1", "k2", core.Result{ResultID: "r2"})
	r.Store(ctx, "t1", "k3", core.Result{ResultID: "r3"})
	if _, ok, err := r.Lookup(ctx, "t1", "k1"); err != nil || ok {
		t.Fatalf("k1 should be evicted: ok=%v err=%v", ok, err)
	}
	if _, ok, err := r.Lookup(ctx, "t1", "k2"); err != nil || !ok {
		t.Fatalf("k2 should remain: ok=%v err=%v", ok, err)
	}
	if _, ok, err := r.Lookup(ctx, "t1", "k3"); err != nil || !ok {
		t.Fatalf("k3 should remain: ok=%v err=%v", ok, err)
	}
}

func TestIdempotencyLRURefreshOnLookup(t *testing.T) {
	t.Parallel()
	r := NewIdempotencyRegistry(2, time.Hour)
	ctx := context.Background()
	r.Store(ctx, "t1", "k1", core.Result{ResultID: "r1"})
	r.Store(ctx, "t1", "k2", core.Result{ResultID: "r2"})
	if _, ok, err := r.Lookup(ctx, "t1", "k1"); err != nil || !ok {
		t.Fatalf("k1 should hit before eviction: ok=%v err=%v", ok, err)
	}
	r.Store(ctx, "t1", "k3", core.Result{ResultID: "r3"})
	if _, ok, err := r.Lookup(ctx, "t1", "k1"); err != nil || !ok {
		t.Fatalf("k1 was recently used; should remain: ok=%v err=%v", ok, err)
	}
	if _, ok, err := r.Lookup(ctx, "t1", "k2"); err != nil || ok {
		t.Fatalf("k2 should be evicted: ok=%v err=%v", ok, err)
	}
}

func TestIdempotencyDefaultsApplied(t *testing.T) {
	t.Parallel()
	r := NewIdempotencyRegistry(0, 0)
	ctx := context.Background()
	r.Store(ctx, "t1", "k1", core.Result{ResultID: "r1"})
	got, ok, err := r.Lookup(ctx, "t1", "k1")
	if err != nil {
		t.Fatalf("in-memory registry must never error, got %v", err)
	}
	if !ok {
		t.Fatalf("default-capacity registry should retain a single entry")
	}
	if got.ResultID != "r1" {
		t.Fatalf("ResultID = %q want r1", got.ResultID)
	}
}

func TestIdempotencyConcurrent(t *testing.T) {
	t.Parallel()
	r := NewIdempotencyRegistry(128, time.Hour)
	ctx := context.Background()
	const N = 64
	var wg sync.WaitGroup
	wg.Add(N * 2)
	for i := 0; i < N; i++ {
		i := i
		go func() {
			defer wg.Done()
			r.Store(ctx, "t1", id(i), core.Result{ResultID: id(i)})
		}()
		go func() {
			defer wg.Done()
			_, _, _ = r.Lookup(ctx, "t1", id(i))
		}()
	}
	wg.Wait()
}

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

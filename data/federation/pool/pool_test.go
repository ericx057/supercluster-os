package pool

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

func TestPool_CapsConcurrency(t *testing.T) {
	p, err := New(3)
	if err != nil {
		t.Fatal(err)
	}
	k := Key{Tenant: "acme", Source: "zendesk"}
	var cur, peak atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			release, err := p.Acquire(context.Background(), k, agent.ClassBatch, "wf")
			if err != nil {
				t.Error(err)
				return
			}
			n := cur.Add(1)
			for {
				old := peak.Load()
				if n <= old || peak.CompareAndSwap(old, n) {
					break
				}
			}
			time.Sleep(2 * time.Millisecond)
			cur.Add(-1)
			release()
		}()
	}
	wg.Wait()
	if got := peak.Load(); got > 3 {
		t.Fatalf("peak in-flight %d exceeds limit 3", got)
	}
}

func TestPool_DeadlineUnblocks(t *testing.T) {
	p, _ := New(1)
	k := Key{Tenant: "t", Source: "s"}
	release, err := p.Acquire(context.Background(), k, agent.ClassBatch, "wf")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	_, err = p.Acquire(ctx, k, agent.ClassBatch, "wf")
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.RATE_LIMITED || ce.Message != "pool_wait_deadline" {
		t.Fatalf("want RATE_LIMITED pool_wait_deadline while pool is full, got %v", err)
	}
}

func TestPool_SetLimitFreezesAtFirstUse(t *testing.T) {
	p, _ := New(1)
	k := Key{Tenant: "t", Source: "s"}
	p.SetLimit(k, 2)
	r1, _ := p.Acquire(context.Background(), k, agent.ClassBatch, "wf")
	r2, err := p.Acquire(context.Background(), k, agent.ClassBatch, "wf")
	if err != nil {
		t.Fatal("limit 2 must admit two")
	}
	p.SetLimit(k, 99)
	if got := p.InFlight(k); got != 2 {
		t.Fatalf("InFlight = %d, want 2", got)
	}
	r1()
	r2()
	if got := p.InFlight(k); got != 0 {
		t.Fatalf("InFlight after release = %d, want 0", got)
	}
}

func TestPool_FailClosedConstruction(t *testing.T) {
	if _, err := New(0); err == nil {
		t.Fatal("New(0) must fail")
	}
}

func TestPool_SetLimitIgnoresNonPositiveAndUnusedKeyInFlight(t *testing.T) {
	p, _ := New(4)
	k := Key{Tenant: "t", Source: "s"}
	if got := p.InFlight(k); got != 0 {
		t.Fatalf("unused key InFlight = %d, want 0", got)
	}
	p.SetLimit(k, 0)
	p.SetLimit(k, -1)
	r1, _ := p.Acquire(context.Background(), k, agent.ClassBatch, "wf")
	defer r1()
	r2, err := p.Acquire(context.Background(), k, agent.ClassBatch, "wf")
	if err != nil {
		t.Fatalf("default ceiling must survive non-positive SetLimit: %v", err)
	}
	r2()
}

func TestPool_DoubleReleaseSafe(t *testing.T) {
	p, _ := New(1)
	k := Key{Tenant: "t", Source: "s"}
	release, _ := p.Acquire(context.Background(), k, agent.ClassBatch, "wf")
	release()
	release()
	if got := p.InFlight(k); got != 0 {
		t.Fatalf("InFlight = %d, want 0", got)
	}
}

func TestTotals(t *testing.T) {
	p, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	k := Key{Tenant: "acme", Source: "s"}
	release, err := p.Acquire(context.Background(), k, agent.ClassBatch, "w")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		r, err := p.Acquire(context.Background(), k, agent.ClassBatch, "w")
		if err == nil {
			r()
		}
	}()
	deadline := time.Now().Add(2 * time.Second)
	for {
		inflight, queued := p.Totals()
		if inflight == 1 && queued == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Totals()=(%d,%d), want (1,1)", inflight, queued)
		}
		time.Sleep(time.Millisecond)
	}
	release()
}

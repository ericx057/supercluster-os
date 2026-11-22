package pool

import (
	"context"
	"errors"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

func acquireAsync(t *testing.T, p *Pool, k Key, class agent.Class, swarm string, order chan<- string, tag string) {
	t.Helper()
	go func() {
		release, err := p.Acquire(context.Background(), k, class, swarm)
		if err != nil {
			t.Error(err)
			return
		}
		order <- tag
		release()
	}()
}

func TestPool_SwarmRoundRobinFairness(t *testing.T) {
	p, _ := New(1)
	k := Key{Tenant: "acme", Source: "zendesk"}
	hold, err := p.Acquire(context.Background(), k, agent.ClassBatch, "seed")
	if err != nil {
		t.Fatal(err)
	}
	order := make(chan string, 8)
	for i := 0; i < 6; i++ {
		acquireAsync(t, p, k, agent.ClassBatch, "A", order, "A")
	}
	waitForQueued(t, p, k, 6)
	for i := 0; i < 2; i++ {
		acquireAsync(t, p, k, agent.ClassBatch, "B", order, "B")
	}
	waitForQueued(t, p, k, 8)

	hold()
	var got []string
	for i := 0; i < 8; i++ {
		select {
		case tag := <-order:
			got = append(got, tag)
		case <-time.After(2 * time.Second):
			t.Fatalf("stalled after %v", got)
		}
	}
	bSeen := 0
	for _, tag := range got[:4] {
		if tag == "B" {
			bSeen++
		}
	}
	if bSeen != 2 {
		t.Fatalf("swarm B starved: first four grants %v", got[:4])
	}
}

func TestPool_InteractiveBeatsBatch(t *testing.T) {
	p, _ := New(1)
	k := Key{Tenant: "acme", Source: "zendesk"}
	hold, _ := p.Acquire(context.Background(), k, agent.ClassBatch, "seed")
	order := make(chan string, 4)
	for i := 0; i < 3; i++ {
		acquireAsync(t, p, k, agent.ClassBatch, "batch-swarm", order, "batch")
	}
	waitForQueued(t, p, k, 3)
	acquireAsync(t, p, k, agent.ClassInteractive, "live-swarm", order, "interactive")
	waitForQueued(t, p, k, 4)

	hold()
	first := <-order
	if first != "interactive" {
		t.Fatalf("interactive must be granted first, got %q", first)
	}
	for i := 0; i < 3; i++ {
		<-order
	}
}

func TestPool_QueueFullDeniesImmediately(t *testing.T) {
	p, _ := New(1)
	p.SetQueueMax(2)
	k := Key{Tenant: "t", Source: "s"}
	hold, _ := p.Acquire(context.Background(), k, agent.ClassBatch, "wf")
	defer hold()
	for i := 0; i < 2; i++ {
		acquireAsync(t, p, k, agent.ClassBatch, "wf", make(chan string, 1), "x")
	}
	waitForQueued(t, p, k, 2)
	_, err := p.Acquire(context.Background(), k, agent.ClassBatch, "wf")
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.RATE_LIMITED || ce.Message != "pool_queue_full" {
		t.Fatalf("want RATE_LIMITED pool_queue_full, got %v", err)
	}
}

func TestPool_WaitDeadlineIsRateLimited(t *testing.T) {
	p, _ := New(1)
	k := Key{Tenant: "t", Source: "s"}
	hold, _ := p.Acquire(context.Background(), k, agent.ClassBatch, "wf")
	defer hold()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := p.Acquire(ctx, k, agent.ClassBatch, "wf")
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.RATE_LIMITED || ce.Message != "pool_wait_deadline" {
		t.Fatalf("want RATE_LIMITED pool_wait_deadline, got %v", err)
	}
}

func waitForQueued(t *testing.T, p *Pool, k Key, n int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if p.Queued(k) == n {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("queued(%v) never reached %d (now %d)", k, n, p.Queued(k))
}

func TestPool_SetQueueMaxIgnoresNonPositive(t *testing.T) {
	p, _ := New(1)
	p.SetQueueMax(0)
	p.SetQueueMax(-5)
	k := Key{Tenant: "t", Source: "s"}
	hold, _ := p.Acquire(context.Background(), k, agent.ClassBatch, "wf")
	defer hold()
	acquireAsync(t, p, k, agent.ClassBatch, "wf", make(chan string, 1), "x")
	waitForQueued(t, p, k, 1)
}

func TestPool_QueuedUnknownKeyIsZero(t *testing.T) {
	p, _ := New(1)
	if got := p.Queued(Key{Tenant: "none", Source: "none"}); got != 0 {
		t.Fatalf("Queued(unknown) = %d, want 0", got)
	}
}

func TestPool_CtxCancelIsNotRateLimited(t *testing.T) {
	p, _ := New(1)
	k := Key{Tenant: "t", Source: "s"}
	hold, _ := p.Acquire(context.Background(), k, agent.ClassBatch, "wf")
	defer hold()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := p.Acquire(ctx, k, agent.ClassBatch, "wf")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	var ce *core.Error
	if errors.As(err, &ce) {
		t.Fatalf("cancellation must not be RATE_LIMITED, got %v", err)
	}
}

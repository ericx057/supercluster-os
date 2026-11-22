package base_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

type recorderObserver struct {
	mu   sync.Mutex
	logs []string
	ops  []base.OpInfo
}

func (r *recorderObserver) RecordOp(_ context.Context, op base.OpInfo) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ops = append(r.ops, op)
}

func (r *recorderObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, base.SpanCloser) {
	return ctx, base.SpanCloserFunc(func() {})
}

func (r *recorderObserver) Log(_ context.Context, _ base.LogLevel, msg string, _ map[string]string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.logs = append(r.logs, msg)
}

func (r *recorderObserver) logCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.logs)
}

func TestRelational_CancelHook_FiresOnCtxDone(t *testing.T) {
	t.Parallel()
	var killed atomic.Int32
	var killedID atomic.Value
	w := base.NewCancelWatcher(&recorderObserver{}, func(_ context.Context, connID string) {
		killed.Add(1)
		killedID.Store(connID)
	})

	ctx, cancel := context.WithCancel(context.Background())
	stop := w.Watch(ctx, "conn-42")

	cancel()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && killed.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	stop()

	if got := killed.Load(); got != 1 {
		t.Fatalf("kill func fired %d times, want 1", got)
	}
	if id, _ := killedID.Load().(string); id != "conn-42" {
		t.Errorf("kill func received connID=%q, want conn-42", id)
	}
}

func TestRelational_CancelHook_DoesNotFireOnNaturalCompletion(t *testing.T) {
	t.Parallel()
	var killed atomic.Int32
	w := base.NewCancelWatcher(&recorderObserver{}, func(context.Context, string) {
		killed.Add(1)
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop := w.Watch(ctx, "conn-OK")
	stop()
	cancel()
	time.Sleep(20 * time.Millisecond)

	if got := killed.Load(); got != 0 {
		t.Fatalf("kill fired %d times after Stop, want 0", got)
	}
}

func TestRelational_CancelHook_FiresAtMostOnce(t *testing.T) {
	t.Parallel()
	const iter = 200
	for i := 0; i < iter; i++ {
		var killed atomic.Int32
		w := base.NewCancelWatcher(&recorderObserver{}, func(context.Context, string) {
			killed.Add(1)
		})
		ctx, cancel := context.WithCancel(context.Background())
		stop := w.Watch(ctx, "conn-race")
		go cancel()
		go stop()
		time.Sleep(2 * time.Millisecond)
		if got := killed.Load(); got > 1 {
			t.Fatalf("iter %d: kill fired %d times, want <=1", i, got)
		}
	}
}

func TestRelational_CancelHook_RecoverPanicInsideKillFunc(t *testing.T) {
	t.Parallel()
	obs := &recorderObserver{}
	w := base.NewCancelWatcher(obs, func(context.Context, string) {
		panic("boom")
	})
	ctx, cancel := context.WithCancel(context.Background())
	stop := w.Watch(ctx, "conn-X")
	cancel()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && obs.logCount() == 0 {
		time.Sleep(time.Millisecond)
	}
	stop()

	if obs.logCount() == 0 {
		t.Fatal("panic in kill func did not produce a log entry")
	}
}

func TestRelational_CancelHook_NilKillFuncTolerated(t *testing.T) {
	t.Parallel()
	w := base.NewCancelWatcher(&recorderObserver{}, nil)
	if w != nil {
		t.Fatal("NewCancelWatcher with nil killFn returned non-nil watcher")
	}
}

func TestRelational_CancelHook_NilObserverTolerated(t *testing.T) {
	t.Parallel()
	w := base.NewCancelWatcher(nil, func(context.Context, string) {})
	if w != nil {
		t.Fatal("NewCancelWatcher with nil observer returned non-nil watcher")
	}
}

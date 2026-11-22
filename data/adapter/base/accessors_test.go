package base

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type internalObserver struct{}

func (o *internalObserver) RecordOp(_ context.Context, _ OpInfo) {}
func (o *internalObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, SpanCloser) {
	return ctx, SpanCloserFunc(func() {})
}
func (o *internalObserver) Log(_ context.Context, _ LogLevel, _ string, _ map[string]string) {}

type internalSandbox struct{}

func (s *internalSandbox) Run(ctx context.Context, _ Budget, fn func(context.Context) error) error {
	return fn(ctx)
}

func buildBaseAdapter(t *testing.T, opts ...Option) *BaseAdapter {
	t.Helper()
	allOpts := append([]Option{
		WithObserver(&internalObserver{}),
		WithSandbox(&internalSandbox{}),
	}, opts...)
	a, err := NewBaseAdapter("test-accessor", allOpts...)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	return a
}

func TestBaseAdapter_AdapterIDReturnsConstructionID(t *testing.T) {
	t.Parallel()
	obs := &internalObserver{}
	sb := &internalSandbox{}
	a, err := NewBaseAdapter("my-adapter", WithObserver(obs), WithSandbox(sb))
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	if got := a.AdapterID(); got != "my-adapter" {
		t.Errorf("AdapterID() = %q, want %q", got, "my-adapter")
	}
}

func TestBaseAdapter_ErrMapReturnsNonNil(t *testing.T) {
	t.Parallel()
	a := buildBaseAdapter(t)
	if got := a.ErrMap(); got == nil {
		t.Error("ErrMap() returned nil")
	}
}

func TestBaseAdapter_WithPoolWaitOption(t *testing.T) {
	t.Parallel()
	a := buildBaseAdapter(t, WithPoolWait(500*time.Millisecond))
	if a == nil {
		t.Fatal("WithPoolWait: adapter is nil")
	}
}

func TestBaseAdapter_WithPoisonThresholdOption(t *testing.T) {
	t.Parallel()
	const threshold = 2
	a := buildBaseAdapter(t, WithPoisonThreshold(threshold))
	d := a.Poison()
	d.Record("conn-1", ErrorClassConnection)
	if d.IsPoisoned("conn-1") {
		t.Errorf("poisoned after %d/%d records", 1, threshold)
	}
	d.Record("conn-1", ErrorClassConnection)
	if !d.IsPoisoned("conn-1") {
		t.Errorf("not poisoned after %d/%d records; WithPoisonThreshold(%d) may have been ignored", 2, threshold, threshold)
	}
}

func TestBaseAdapter_WithDefaultBudgetOption(t *testing.T) {
	t.Parallel()
	b := Budget{CPUMillis: 100, MemBytes: 1 << 20, WallTime: 5 * time.Second}
	a := buildBaseAdapter(t, WithDefaultBudget(b))
	if a == nil {
		t.Fatal("WithDefaultBudget: adapter is nil")
	}
}

func TestNoopEvictor_EvictIsSafeNoOp(t *testing.T) {
	t.Parallel()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("noopEvictor.Evict panicked: %v", r)
		}
	}()
	var ev noopEvictor
	ev.Evict("any-connection-id")
	ev.Evict("")
}

type fakeRelDriver struct {
	mu sync.Mutex
}

func (d *fakeRelDriver) BeginTx(_ context.Context, _ core.Connection, _ TxnOptions) (RelationalTx, error) {
	return &fakeRelTx{}, nil
}

type fakeRelTx struct{}

func (t *fakeRelTx) Commit(_ context.Context) error   { return nil }
func (t *fakeRelTx) Rollback(_ context.Context) error { return nil }

func buildRelationalAdapter(t *testing.T, opts ...RelationalOption) (*RelationalAdapter, *BaseAdapter) {
	t.Helper()
	b := buildBaseAdapter(t)
	drv := &fakeRelDriver{}
	r := NewRelationalAdapter(b, drv, opts...)
	if r == nil {
		t.Fatal("NewRelationalAdapter returned nil")
	}
	return r, b
}

func TestRelationalAdapter_DriverReturnsConstructionDriver(t *testing.T) {
	t.Parallel()
	b := buildBaseAdapter(t)
	drv := &fakeRelDriver{}
	r := NewRelationalAdapter(b, drv)
	if r == nil {
		t.Fatal("NewRelationalAdapter returned nil")
	}
	got, ok := r.Driver().(*fakeRelDriver)
	if !ok || got != drv {
		t.Errorf("Driver() = %v, want %v", r.Driver(), drv)
	}
}

func TestRelationalAdapter_PrepStmtsReturnsNonNil(t *testing.T) {
	t.Parallel()
	r, _ := buildRelationalAdapter(t)
	if got := r.PrepStmts(); got == nil {
		t.Error("PrepStmts() returned nil")
	}
}

func TestRelationalAdapter_DefaultIsolationOption(t *testing.T) {
	t.Parallel()
	r, _ := buildRelationalAdapter(t, WithDefaultIsolation(IsoReadCommitted))
	if got := r.DefaultIsolation(); got != IsoReadCommitted {
		t.Errorf("DefaultIsolation() = %v, want IsoReadCommitted", got)
	}
}

func TestRelationalAdapter_StreamThresholdOption(t *testing.T) {
	t.Parallel()
	const want = 500
	r, _ := buildRelationalAdapter(t, WithStreamThreshold(want))
	if got := r.StreamThreshold(); got != want {
		t.Errorf("StreamThreshold() = %d, want %d", got, want)
	}
}

func TestRelationalAdapter_PrepStmtCapOption(t *testing.T) {
	t.Parallel()
	r, _ := buildRelationalAdapter(t, WithPrepStmtCap(64))
	if got := r.PrepStmts(); got == nil {
		t.Error("PrepStmts() returned nil after WithPrepStmtCap")
	}
}

func TestRelationalAdapter_WithCancelHookOption(t *testing.T) {
	t.Parallel()
	killCalled := false
	killFn := func(_ context.Context, _ string) {
		killCalled = true
	}
	r, _ := buildRelationalAdapter(t, WithCancelHook(killFn))

	ctx := context.Background()
	stop := r.WatchCancel(ctx, "conn-1")
	if stop == nil {
		t.Fatal("WatchCancel returned nil stop function")
	}
	stop()
	if killCalled {
		t.Error("kill function was invoked on a non-cancelled context")
	}
}

func TestRelationalAdapter_WatchCancelWithoutHookReturnsNoop(t *testing.T) {
	t.Parallel()
	r, _ := buildRelationalAdapter(t)
	stop := r.WatchCancel(context.Background(), "conn-2")
	if stop == nil {
		t.Fatal("WatchCancel without hook returned nil")
	}
	stop()
}

func TestIsolationLevel_StringIsCanonical(t *testing.T) {
	t.Parallel()
	cases := []struct {
		level IsolationLevel
		want  string
	}{
		{IsoDefault, "default"},
		{IsoReadUncommitted, "read_uncommitted"},
		{IsoReadCommitted, "read_committed"},
		{IsoRepeatableRead, "repeatable_read"},
		{IsoSerializable, "serializable"},
		{IsolationLevel(99), "unspecified"},
	}
	for _, c := range cases {
		c := c
		t.Run(c.want, func(t *testing.T) {
			t.Parallel()
			if got := c.level.String(); got != c.want {
				t.Errorf("IsolationLevel(%d).String() = %q, want %q", c.level, got, c.want)
			}
		})
	}
}

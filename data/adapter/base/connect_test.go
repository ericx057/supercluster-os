package base_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestWrapConnect_RunsLifecycleEnvelope(t *testing.T) {
	t.Parallel()
	a, obs, _ := newTestAdapter(t)

	var innerCalled int32
	err := a.WrapConnect(context.Background(), "src", func(ctx context.Context) error {
		atomic.AddInt32(&innerCalled, 1)
		if got := len(obs.snapshotOps()); got < 1 {
			t.Errorf("op_start not recorded before inner fn: ops=%d", got)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WrapConnect: %v", err)
	}
	if got := atomic.LoadInt32(&innerCalled); got != 1 {
		t.Fatalf("inner fn called %d times, want 1", got)
	}
	ops := obs.snapshotOps()
	if len(ops) != 2 {
		t.Fatalf("ops = %d, want 2 (start + end)", len(ops))
	}
	if ops[0].Phase != base.OpPhaseStart || ops[0].Operation != "connect" {
		t.Errorf("start op = %+v, want phase=start op=connect", ops[0])
	}
	if ops[1].Phase != base.OpPhaseEnd || ops[1].Code != core.OK {
		t.Errorf("end op = %+v, want phase=end code=OK", ops[1])
	}
	spans, ends := obs.snapshotSpans()
	if len(spans) != 1 || ends != 1 {
		t.Errorf("span lifecycle: spans=%d ends=%d, want 1/1", len(spans), ends)
	}
}

func TestWrapConnect_BreakerOpenFailsFast(t *testing.T) {
	t.Parallel()
	a, _, _ := newTestAdapter(t,
		base.WithBreakerThreshold(1),
		base.WithBreakerCooldown(time.Hour),
	)
	q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
	_, _ = a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "down")
	})
	if a.HealthSnapshot().CircuitState != core.CircuitOpen {
		t.Fatalf("breaker did not open before connect")
	}
	var called int32
	err := a.WrapConnect(context.Background(), "src", func(ctx context.Context) error {
		atomic.AddInt32(&called, 1)
		return nil
	})
	if got := atomic.LoadInt32(&called); got != 0 {
		t.Errorf("connect fn was called %d times while breaker OPEN, want 0", got)
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("error type = %T, want *core.Error", err)
	}
	if ce.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("code = %s, want SOURCE_UNAVAILABLE", ce.Code)
	}
}

func TestWrapConnect_PanicRecoversToInternalError(t *testing.T) {
	t.Parallel()
	a, obs, _ := newTestAdapter(t)
	err := a.WrapConnect(context.Background(), "src", func(ctx context.Context) error {
		panic("connect exploded")
	})
	if err == nil {
		t.Fatal("WrapConnect returned nil, expected INTERNAL_ERROR")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("error is not *core.Error: %T", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("code = %s, want INTERNAL_ERROR", ce.Code)
	}
	_, ends := obs.snapshotSpans()
	if ends != 1 {
		t.Errorf("span never closed on panic: ends=%d, want 1", ends)
	}
}

func TestWrapPing_RunsLifecycleEnvelope(t *testing.T) {
	t.Parallel()
	a, obs, _ := newTestAdapter(t)
	err := a.WrapPing(context.Background(), "src", func(ctx context.Context) error {
		return nil
	})
	if err != nil {
		t.Fatalf("WrapPing: %v", err)
	}
	ops := obs.snapshotOps()
	if len(ops) != 2 {
		t.Fatalf("ops = %d, want 2", len(ops))
	}
	if ops[0].Operation != "ping" {
		t.Errorf("start op.Operation = %q, want ping", ops[0].Operation)
	}
}

func TestWrapPing_RecordsLatencyForEwma(t *testing.T) {
	t.Parallel()
	a, _, _ := newTestAdapter(t)
	err := a.WrapPing(context.Background(), "src", func(ctx context.Context) error {
		time.Sleep(2 * time.Millisecond)
		return nil
	})
	if err != nil {
		t.Fatalf("WrapPing: %v", err)
	}
	h := a.HealthSnapshot()
	if h.LatencyMs <= 0 {
		t.Errorf("LatencyMs = %v after ping, want > 0", h.LatencyMs)
	}
}

func TestWrapPing_BreakerOpenFailsFast(t *testing.T) {
	t.Parallel()
	a, _, _ := newTestAdapter(t,
		base.WithBreakerThreshold(1),
		base.WithBreakerCooldown(time.Hour),
	)
	q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
	_, _ = a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "down")
	})
	var called int32
	err := a.WrapPing(context.Background(), "src", func(ctx context.Context) error {
		atomic.AddInt32(&called, 1)
		return nil
	})
	if got := atomic.LoadInt32(&called); got != 0 {
		t.Errorf("ping fn was called %d times while breaker OPEN, want 0", got)
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("err = %v, want SOURCE_UNAVAILABLE", err)
	}
}

func TestWrapHealthCheck_RunsLifecycleEnvelope(t *testing.T) {
	t.Parallel()
	a, obs, _ := newTestAdapter(t)
	want := &core.Health{Status: core.HealthHealthy, LatencyMs: 42}
	got, err := a.WrapHealthCheck(context.Background(), "src", func(ctx context.Context) (*core.Health, error) {
		return want, nil
	})
	if err != nil {
		t.Fatalf("WrapHealthCheck: %v", err)
	}
	if got == nil {
		t.Fatal("got nil Health, want non-nil")
	}
	if got.LatencyMs != 42 {
		t.Errorf("LatencyMs = %v, want 42", got.LatencyMs)
	}
	ops := obs.snapshotOps()
	if len(ops) != 2 {
		t.Fatalf("ops = %d, want 2", len(ops))
	}
	if ops[0].Operation != "health_check" {
		t.Errorf("start op.Operation = %q, want health_check", ops[0].Operation)
	}
}

func TestWrapHealthCheck_DoesNotTripBreaker(t *testing.T) {
	t.Parallel()
	a, _, _ := newTestAdapter(t,
		base.WithBreakerThreshold(1),
		base.WithBreakerCooldown(time.Hour),
	)
	_, err := a.WrapHealthCheck(context.Background(), "src", func(ctx context.Context) (*core.Health, error) {
		return nil, core.New(core.SOURCE_UNAVAILABLE, "probe failed")
	})
	if err == nil {
		t.Fatal("WrapHealthCheck returned nil, expected an error")
	}
	if got := a.HealthSnapshot().CircuitState; got != core.CircuitClosed {
		t.Errorf("breaker = %s, want closed (HealthCheck must not trip the breaker)", got)
	}
}

func TestWrapHealthCheck_ReturnsAdapterSnapshotWhenProvided(t *testing.T) {
	t.Parallel()
	a, _, _ := newTestAdapter(t)
	want := &core.Health{Status: core.HealthDegraded, LatencyMs: 99}
	got, err := a.WrapHealthCheck(context.Background(), "src", func(ctx context.Context) (*core.Health, error) {
		return want, nil
	})
	if err != nil {
		t.Fatalf("WrapHealthCheck: %v", err)
	}
	if got == nil {
		t.Fatal("got nil, want non-nil Health")
	}
	if got.Status != core.HealthDegraded {
		t.Errorf("Status = %s, want degraded", got.Status)
	}
	if got.LatencyMs != 99 {
		t.Errorf("LatencyMs = %v, want 99", got.LatencyMs)
	}
}

func TestWrapHealthCheck_ComposesFromBaseWhenAdapterReturnsNil(t *testing.T) {
	t.Parallel()
	a, _, _ := newTestAdapter(t)
	got, err := a.WrapHealthCheck(context.Background(), "src", func(ctx context.Context) (*core.Health, error) {
		return nil, nil
	})
	if err != nil {
		t.Fatalf("WrapHealthCheck: %v", err)
	}
	if got == nil {
		t.Fatal("got nil Health when adapter returned nil; expected composed snapshot")
	}
	if got.ConnPoolMax != 2 {
		t.Errorf("composed Health.ConnPoolMax = %d, want 2", got.ConnPoolMax)
	}
}

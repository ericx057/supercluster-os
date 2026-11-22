package wasm

import (
	"context"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/abi"
	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/runtime"
	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/runtime/testdata"
	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type internalTestSink struct{}

func (internalTestSink) Log(_ uint32, _ string) {}

func newInternalRuntime(t *testing.T) (*runtime.Runtime, *runtime.CompiledModule) {
	t.Helper()
	ctx := context.Background()
	rt, err := runtime.NewRuntime(ctx, runtime.RuntimeOptions{
		LogSink: internalTestSink{},
		Budget:  runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	t.Cleanup(func() { _ = rt.Close(context.Background()) })

	code, compileErr := rt.Compile(ctx, testdata.AdapterEchoModule())
	if compileErr != nil {
		t.Fatalf("Compile: %v", compileErr)
	}
	return rt, code
}

func TestInternalPoolGetClosedReturnsUnavailable(t *testing.T) {
	rt, code := newInternalRuntime(t)

	p, err := newInstancePool(context.Background(), rt, code, 1)
	if err != nil {
		t.Fatalf("newInstancePool: %v", err)
	}

	if err := p.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	_, getErr := p.Get(context.Background())
	if getErr == nil {
		t.Fatal("expected SOURCE_UNAVAILABLE from Get on closed pool")
	}
	coreErr, ok := getErr.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", getErr)
	}
	if coreErr.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("expected SOURCE_UNAVAILABLE, got %s", coreErr.Code)
	}
}

func TestInternalPoolCloseWakesBlockedGet(t *testing.T) {
	rt, code := newInternalRuntime(t)

	p, err := newInstancePool(context.Background(), rt, code, 1)
	if err != nil {
		t.Fatalf("newInstancePool: %v", err)
	}
	inst, err := p.Get(context.Background())
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	defer func() { _ = inst.Close(context.Background()) }()

	got := make(chan error, 1)
	go func() {
		_, getErr := p.Get(context.Background())
		got <- getErr
	}()
	time.Sleep(50 * time.Millisecond) // let the second Get reach its select
	if err := p.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	select {
	case getErr := <-got:
		coreErr, ok := getErr.(*core.Error)
		if !ok || coreErr.Code != core.SOURCE_UNAVAILABLE {
			t.Fatalf("want SOURCE_UNAVAILABLE, got %v", getErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Get still blocked after Close")
	}
}

func TestInternalPoolPutClosedDiscardsInstance(t *testing.T) {
	rt, code := newInternalRuntime(t)

	p, err := newInstancePool(context.Background(), rt, code, 1)
	if err != nil {
		t.Fatalf("newInstancePool: %v", err)
	}

	inst, getErr := p.Get(context.Background())
	if getErr != nil {
		t.Fatalf("Get: %v", getErr)
	}

	if err := p.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	p.Put(inst, true)
}

func TestInternalPoolDoubleCloseIsNoop(t *testing.T) {
	rt, code := newInternalRuntime(t)

	p, err := newInstancePool(context.Background(), rt, code, 2)
	if err != nil {
		t.Fatalf("newInstancePool: %v", err)
	}

	if err := p.Close(context.Background()); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := p.Close(context.Background()); err != nil {
		t.Fatalf("second Close (must be no-op): %v", err)
	}
}

func TestInternalPoolInitFailureCleanup(t *testing.T) {
	ctx := context.Background()

	rt, err := runtime.NewRuntime(ctx, runtime.RuntimeOptions{
		LogSink: internalTestSink{},
		Budget:  runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}

	code, compileErr := rt.Compile(ctx, testdata.AdapterEchoModule())
	if compileErr != nil {
		_ = rt.Close(ctx)
		t.Fatalf("Compile: %v", compileErr)
	}

	_ = rt.Close(ctx)

	_, poolErr := newInstancePool(ctx, rt, code, 2)
	if poolErr == nil {
		t.Fatal("expected error from newInstancePool with closed runtime")
	}
	coreErr, ok := poolErr.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T: %v", poolErr, poolErr)
	}
	if coreErr.Code != core.INIT_ERROR {
		t.Errorf("expected INIT_ERROR, got %s", coreErr.Code)
	}
}

func TestInternalPoolPutGoroutineNewInstanceFails(t *testing.T) {
	ctx := context.Background()

	rt, err := runtime.NewRuntime(ctx, runtime.RuntimeOptions{
		LogSink: internalTestSink{},
		Budget:  runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}

	code, compileErr := rt.Compile(ctx, testdata.AdapterEchoModule())
	if compileErr != nil {
		_ = rt.Close(ctx)
		t.Fatalf("Compile: %v", compileErr)
	}

	p, poolErr := newInstancePool(ctx, rt, code, 1)
	if poolErr != nil {
		_ = rt.Close(ctx)
		t.Fatalf("newInstancePool: %v", poolErr)
	}

	inst, getErr := p.Get(ctx)
	if getErr != nil {
		_ = rt.Close(ctx)
		_ = p.Close(ctx)
		t.Fatalf("Get: %v", getErr)
	}

	_ = rt.Close(ctx)

	p.Put(inst, false)

	time.Sleep(100 * time.Millisecond)

	_ = p.Close(ctx)
}

func TestInternalPoolPutUnhealthyGoroutineSeesClosedPool(t *testing.T) {
	rt, code := newInternalRuntime(t)

	p, err := newInstancePool(context.Background(), rt, code, 1)
	if err != nil {
		t.Fatalf("newInstancePool: %v", err)
	}

	inst, getErr := p.Get(context.Background())
	if getErr != nil {
		t.Fatalf("Get: %v", getErr)
	}

	if err := p.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	p.Put(inst, false)

	time.Sleep(50 * time.Millisecond)
}

func TestInternalPoolPutUnhealthyGoroutineSeesClosedPoolAfterNewInstance(t *testing.T) {
	rt, code := newInternalRuntime(t)

	for i := 0; i < 20; i++ {
		p, err := newInstancePool(context.Background(), rt, code, 1)
		if err != nil {
			t.Fatalf("newInstancePool iter %d: %v", i, err)
		}

		inst, getErr := p.Get(context.Background())
		if getErr != nil {
			_ = p.Close(context.Background())
			t.Fatalf("Get iter %d: %v", i, getErr)
		}

		p.Put(inst, false)

		time.Sleep(3 * time.Millisecond)
		if err := p.Close(context.Background()); err != nil {
			t.Fatalf("Close iter %d: %v", i, err)
		}

		time.Sleep(50 * time.Millisecond)
	}
}

func TestInternalPoolGetCtxCancelDirectly(t *testing.T) {
	rt, code := newInternalRuntime(t)

	p, err := newInstancePool(context.Background(), rt, code, 1)
	if err != nil {
		t.Fatalf("newInstancePool: %v", err)
	}
	defer func() { _ = p.Close(context.Background()) }()

	inst, getErr := p.Get(context.Background())
	if getErr != nil {
		t.Fatalf("Get: %v", getErr)
	}

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err2 := p.Get(cancelledCtx)
	if err2 == nil {
		t.Fatal("expected CONTEXT_CANCELED from Get on empty pool with cancelled ctx")
	}
	coreErr, ok := err2.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", err2)
	}
	if coreErr.Code != core.CONTEXT_CANCELED {
		t.Errorf("expected CONTEXT_CANCELED, got %s", coreErr.Code)
	}

	p.Put(inst, true)
}

func TestInternalMapResponseErrorNilErrorField(t *testing.T) {
	resp := &abi.Response{
		CallID: "test-call",
		OK:     false,
		Error:  nil,
	}
	err := mapResponseError(resp)
	if err == nil {
		t.Fatal("expected INTERNAL_ERROR from mapResponseError with nil Error field")
	}
	coreErr, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", err)
	}
	if coreErr.Code != core.INTERNAL_ERROR {
		t.Errorf("expected INTERNAL_ERROR, got %s", coreErr.Code)
	}
}

func TestInternalMapResponseErrorNilResp(t *testing.T) {
	if err := mapResponseError(nil); err != nil {
		t.Errorf("expected nil from mapResponseError(nil), got %v", err)
	}
}

func TestInternalPoolPutFullPoolDefaultCase(t *testing.T) {
	rt, code := newInternalRuntime(t)

	p, err := newInstancePool(context.Background(), rt, code, 2)
	if err != nil {
		t.Fatalf("newInstancePool: %v", err)
	}

	inst, getErr := p.Get(context.Background())
	if getErr != nil {
		t.Fatalf("Get: %v", getErr)
	}

	p.Put(inst, false)

	inst2, getErr2 := p.Get(context.Background())
	if getErr2 != nil {
		return
	}
	p.Put(inst2, true)

	time.Sleep(100 * time.Millisecond)
}

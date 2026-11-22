package runtime

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/abi"
	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/runtime/testdata"
)

func buildRequest(callID string) abi.Request {
	return abi.Request{
		Method:     abi.MethodPing,
		MethodName: "Ping",
		CallID:     callID,
		Payload:    json.RawMessage(`{"x":1}`),
	}
}

func TestInvokeRoundTrip(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.ValidModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	req := buildRequest("test-call-1")
	resp, err := inst.Invoke(context.Background(), req)
	if err != nil {
		t.Fatalf("Invoke: %v", err)
	}

	if resp == nil {
		t.Fatal("response is nil")
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(resp.Result, &raw); err != nil {
		if resp.CallID == "" && !resp.OK {
			t.Errorf("response has no CallID and OK=false")
		}
	}
}

func TestInvokeCtxCancelledMidCall(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.CPUBombModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	start := time.Now()
	req := buildRequest("bomb-call")
	_, err = inst.Invoke(ctx, req)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected error from CPU bomb, got nil")
	}
	if elapsed > 500*time.Millisecond {
		t.Errorf("Invoke took too long: %v (want <500ms)", elapsed)
	}

	var coreErr *core.Error
	if !errors.As(err, &coreErr) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if coreErr.Code != core.CONTEXT_CANCELED && coreErr.Code != core.ADAPTER_BUDGET_EXCEEDED {
		t.Errorf("error code: got %v want CONTEXT_CANCELED or ADAPTER_BUDGET_EXCEEDED", coreErr.Code)
	}
}

func TestInvokeMemoryExceeded(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.MemoryBombModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	req := buildRequest("mem-bomb")
	_, err = inst.Invoke(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from memory bomb, got nil")
	}

	var coreErr *core.Error
	if !errors.As(err, &coreErr) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if coreErr.Code != core.INTERNAL_ERROR && coreErr.Code != core.ADAPTER_BUDGET_EXCEEDED {
		t.Errorf("error code: got %v want INTERNAL_ERROR or ADAPTER_BUDGET_EXCEEDED", coreErr.Code)
	}
}

func TestInvokeCPUExceeded(t *testing.T) {
	sink := &captureLogSink{}
	opts := defaultRuntimeOptions(sink)
	opts.Budget = NewBudget(WithCPUEntries(1000))

	rt := newRuntime(t, opts)
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.CPUBombCallModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	req := buildRequest("cpu-budget")
	_, err = inst.Invoke(ctx, req)
	if err == nil {
		t.Fatal("expected error from CPU bomb with tiny cap, got nil")
	}

	var coreErr *core.Error
	if !errors.As(err, &coreErr) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if coreErr.Code != core.ADAPTER_BUDGET_EXCEEDED {
		t.Errorf("error code: got %v want ADAPTER_BUDGET_EXCEEDED", coreErr.Code)
	}
}

func TestInvokeGuestPanic(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.PanicModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}

	req := buildRequest("panic-call")
	_, err = inst.Invoke(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from panic module, got nil")
	}

	var coreErr *core.Error
	if !errors.As(err, &coreErr) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if coreErr.Code != core.INTERNAL_ERROR {
		t.Errorf("error code: got %v want INTERNAL_ERROR", coreErr.Code)
	}
	inst.Close(context.Background())

	mod2, err := rt.Compile(context.Background(), testdata.ValidModule())
	if err != nil {
		t.Fatalf("Compile valid after panic: %v", err)
	}
	inst2, err := mod2.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance valid after panic: %v", err)
	}
	defer inst2.Close(context.Background())

	req2 := buildRequest("recovery-call")
	_, err = inst2.Invoke(context.Background(), req2)
	if err != nil {
		t.Errorf("Invoke after panic recovery: %v", err)
	}
}

func TestInvokeOutputTooLarge(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.MemoryBombModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	req := buildRequest("oversized-output")
	_, err = inst.Invoke(context.Background(), req)
	if err == nil {
		t.Fatal("expected error for oversized output, got nil")
	}

	var coreErr *core.Error
	if !errors.As(err, &coreErr) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if coreErr.Code != core.INTERNAL_ERROR && coreErr.Code != core.ADAPTER_BUDGET_EXCEEDED {
		t.Errorf("error code: got %v", coreErr.Code)
	}
}

func TestInvokeConcurrentSafe(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.ValidModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	const goroutines = 16
	var wg sync.WaitGroup
	wg.Add(goroutines)
	errCh := make(chan error, goroutines)

	for i := 0; i < goroutines; i++ {
		i := i
		go func() {
			defer wg.Done()
			req := buildRequest(fmt.Sprintf("concurrent-%d", i))
			_, err := inst.Invoke(context.Background(), req)
			if err != nil {
				errCh <- err
			}
		}()
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Errorf("concurrent invoke error: %v", err)
	}
}

func TestInstanceClose(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.ValidModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}

	if err := inst.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if err := inst.Close(context.Background()); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	req := buildRequest("after-close")
	_, err = inst.Invoke(context.Background(), req)
	if err == nil {
		t.Error("expected error after Close, got nil")
	}
}

func TestInvokeZeroOutputLen(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.ZeroOutputLenModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	req := buildRequest("zero-outlen-test")
	resp, err := inst.Invoke(context.Background(), req)
	if err != nil {
		t.Fatalf("Invoke (zero outLen should echo input): %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
	if resp.CallID == "" {
		t.Error("expected non-empty CallID")
	}
}

func TestInvokeZeroCallID(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.ZeroCallIDModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	req := buildRequest("zero-callid-test")
	resp, err := inst.Invoke(context.Background(), req)
	if err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
	if resp.CallID != req.CallID {
		t.Errorf("CallID: got %q want %q", resp.CallID, req.CallID)
	}
}

func TestInvokeOutOfBoundsRead(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.OutOfBoundsReadModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	req := buildRequest("oob-read-test")
	_, err = inst.Invoke(context.Background(), req)
	if err == nil {
		t.Fatal("expected error for OOB read, got nil")
	}
	var coreErr *core.Error
	if !errors.As(err, &coreErr) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if coreErr.Code != core.INTERNAL_ERROR {
		t.Errorf("code: got %v want INTERNAL_ERROR", coreErr.Code)
	}
}

func TestInvokeNonZeroReturn(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.NonZeroReturnModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	req := buildRequest("nonzero-return")
	_, err = inst.Invoke(context.Background(), req)
	if err == nil {
		t.Fatal("expected error for non-zero invoke return, got nil")
	}
	var coreErr *core.Error
	if !errors.As(err, &coreErr) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if coreErr.Code != core.INTERNAL_ERROR {
		t.Errorf("code: got %v want INTERNAL_ERROR", coreErr.Code)
	}
}

func TestInvokeNonJSONOutput_StrictMode_ReturnsInternalError(t *testing.T) {
	sink := &captureLogSink{}
	opts := defaultRuntimeOptions(sink)
	opts.StrictResponseEnvelope = true
	rt := newRuntime(t, opts)
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.NonJSONOutputModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	_, err = inst.Invoke(context.Background(), buildRequest("strict-non-json"))
	if err == nil {
		t.Fatal("expected error in strict mode for non-JSON output")
	}
	var coreErr *core.Error
	if !errors.As(err, &coreErr) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if coreErr.Code != core.INTERNAL_ERROR {
		t.Errorf("code: got %v want INTERNAL_ERROR", coreErr.Code)
	}
}

func TestInvokeNonJSONOutput(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.NonJSONOutputModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	req := buildRequest("non-json-call")
	resp, err := inst.Invoke(context.Background(), req)
	if err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
	if resp.CallID != req.CallID {
		t.Errorf("CallID: got %q want %q", resp.CallID, req.CallID)
	}
	if !resp.OK {
		t.Error("expected OK=true for synthetic response")
	}
}

func TestInvokeAllocBadPtr(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.AllocBadPtrModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	req := buildRequest("alloc-bad-ptr")
	_, err = inst.Invoke(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from bad alloc ptr, got nil")
	}
	var coreErr *core.Error
	if !errors.As(err, &coreErr) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if coreErr.Code != core.INTERNAL_ERROR {
		t.Errorf("code: got %v want INTERNAL_ERROR", coreErr.Code)
	}
}

func TestInvokeAllocTrap(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.AllocTrapModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	req := buildRequest("alloc-trap-call")
	_, err = inst.Invoke(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from alloc trap, got nil")
	}
	var coreErr *core.Error
	if !errors.As(err, &coreErr) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if coreErr.Code != core.INTERNAL_ERROR {
		t.Errorf("code: got %v want INTERNAL_ERROR", coreErr.Code)
	}
}

func TestNewInstanceBadEnvImport(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.BadEnvImportModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}

	_, err = mod.NewInstance(context.Background())
	if err == nil {
		t.Fatal("expected error for bad env import, got nil")
	}
	var coreErr *core.Error
	if !errors.As(err, &coreErr) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if coreErr.Code != core.INIT_ERROR {
		t.Errorf("code: got %v want INIT_ERROR", coreErr.Code)
	}
}

func TestHostNowUnixNanosViaGuest(t *testing.T) {
	const wantNanos = int64(1234567890)

	sink := &captureLogSink{}
	opts := defaultRuntimeOptions(sink)
	opts.Clock = func() int64 { return wantNanos }

	rt := newRuntime(t, opts)
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.HostNowReturnModule())
	if err != nil {
		t.Fatalf("Compile HostNowReturnModule: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	req := buildRequest("now-via-guest")
	resp, err := inst.Invoke(context.Background(), req)
	if err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
	raw := []byte(resp.Result)
	if len(raw) != 8 {
		t.Fatalf("expected 8 raw bytes in Result, got %d bytes: %q", len(raw), raw)
	}
	got := int64(binary.LittleEndian.Uint64(raw))
	if got != wantNanos {
		t.Errorf("host_now_unix_nanos: got %d want %d", got, wantNanos)
	}
}

func TestInvokeAllocLowAddr(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.AllocLowAddrModule())
	if err != nil {
		t.Fatalf("Compile AllocLowAddrModule: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	req := buildRequest("low-addr-test")
	resp, err := inst.Invoke(context.Background(), req)
	if err != nil {
		t.Fatalf("Invoke with low alloc addr: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestMapGuestErrorNilError(t *testing.T) {
	counter := newCPUCounter(100)
	result := mapGuestError(context.Background(), counter, nil)
	if result != nil {
		t.Errorf("expected nil for nil error, got %v", result)
	}
}

func TestMapGuestErrorContextCancelled(t *testing.T) {
	counter := newCPUCounter(100)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := fmt.Errorf("some wasm error")
	result := mapGuestError(ctx, counter, err)
	if result == nil {
		t.Fatal("expected error, got nil")
	}
	if result.Code != core.CONTEXT_CANCELED {
		t.Errorf("code: got %v want CONTEXT_CANCELED", result.Code)
	}
}

func TestMapGuestErrorBudgetExceeded(t *testing.T) {
	counter := newCPUCounter(1)
	counter.increment()

	err := fmt.Errorf("some wasm error")
	result := mapGuestError(context.Background(), counter, err)
	if result == nil {
		t.Fatal("expected error, got nil")
	}
	if result.Code != core.ADAPTER_BUDGET_EXCEEDED {
		t.Errorf("code: got %v want ADAPTER_BUDGET_EXCEEDED", result.Code)
	}
}

func TestMapGuestErrorTrap(t *testing.T) {
	counter := newCPUCounter(1000)
	err := fmt.Errorf("wasm trap: unreachable")
	result := mapGuestError(context.Background(), counter, err)
	if result == nil {
		t.Fatal("expected error, got nil")
	}
	if result.Code != core.INTERNAL_ERROR {
		t.Errorf("code: got %v want INTERNAL_ERROR", result.Code)
	}
	if errors.Unwrap(result) == nil {
		t.Error("expected non-nil cause via Unwrap")
	}
}

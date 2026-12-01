package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/experimental"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/abi"
)

type invokeContextKey struct{}

const (
	u32Bytes = 4
	// The guest writes its output pointer and length into two adjacent u32 slots.
	outSlotsBytes = 2 * u32Bytes
)

type CompiledModule struct {
	rt       *Runtime
	compiled wazero.CompiledModule
}

// Fails with INIT_ERROR unless alloc, free and invoke are exported.
func (cm *CompiledModule) NewInstance(ctx context.Context) (*Instance, error) {
	cm.rt.mu.RLock()
	closed := cm.rt.closed
	cm.rt.mu.RUnlock()

	if closed {
		return nil, core.New(core.INIT_ERROR, "runtime is closed")
	}

	counter := newCPUCounter(cm.rt.opts.Budget.CPUEntries)
	inst := &Instance{
		rt:      cm.rt,
		counter: counter,
	}

	cfg := wazero.NewModuleConfig().WithName("").WithStartFunctions()

	mod, err := cm.rt.wrt.InstantiateModule(ctx, cm.compiled, cfg)
	if err != nil {
		return nil, core.Wrap(core.INIT_ERROR, fmt.Errorf("instantiate: %w", err))
	}

	if err := checkRequiredExports(mod); err != nil {
		mod.Close(ctx)
		return nil, err
	}

	inst.wasmModule = mod
	return inst, nil
}

// Invoke calls on one Instance are serialised; use several instances for throughput.
type Instance struct {
	mu         sync.Mutex
	rt         *Runtime
	wasmModule api.Module
	counter    *cpuCounter
	closed     bool

	// Fired by the CPU listener when the budget is exceeded.
	invokeCancel atomic.Pointer[context.CancelFunc]
}

// Invoke errors: cancellation -> CONTEXT_CANCELED, CPU budget ->
// ADAPTER_BUDGET_EXCEEDED, guest trap or oversized response -> INTERNAL_ERROR.
func (inst *Instance) Invoke(ctx context.Context, req abi.Request) (*abi.Response, error) {
	inst.mu.Lock()
	defer inst.mu.Unlock()

	if inst.closed {
		return nil, core.New(core.INTERNAL_ERROR, "instance is closed")
	}

	inst.counter.reset()

	var buf bytes.Buffer
	if err := abi.EncodeRequest(&buf, req); err != nil {
		return nil, core.Wrap(core.INTERNAL_ERROR, fmt.Errorf("encode request: %w", err))
	}
	inBytes := buf.Bytes()

	mem := inst.wasmModule.Memory()
	if mem == nil {
		return nil, core.New(core.INTERNAL_ERROR, "guest has no linear memory")
	}

	deadline := inst.rt.opts.Budget.Deadline
	var (
		invCtx context.Context
		cancel context.CancelFunc
	)
	if deadline > 0 {
		invCtx, cancel = context.WithTimeout(ctx, deadline)
	} else {
		invCtx, cancel = context.WithCancel(ctx)
	}
	defer cancel()

	inst.invokeCancel.Store(&cancel)
	defer inst.invokeCancel.Store(nil)

	invCtx = context.WithValue(invCtx, invokeContextKey{}, inst)

	allocFn := inst.wasmModule.ExportedFunction("alloc")
	if allocFn == nil {
		return nil, core.New(core.INIT_ERROR, "missing alloc export")
	}
	freeFn := inst.wasmModule.ExportedFunction("free")

	// Output slots come from the guest allocator; fixed offsets could collide with
	// guest allocations.
	outSlotsRet, err := allocFn.Call(invCtx, outSlotsBytes)
	if err != nil {
		return nil, mapGuestError(invCtx, inst.counter, err)
	}
	outPtrPtr := uint32(outSlotsRet[0])
	outLenPtr := outPtrPtr + u32Bytes

	if freeFn != nil {
		defer freeFn.Call(invCtx, uint64(outPtrPtr), outSlotsBytes) //nolint:errcheck
	}

	if !mem.WriteUint32Le(outPtrPtr, 0) {
		return nil, core.New(core.INTERNAL_ERROR, "failed to init out_ptr_ptr")
	}
	if !mem.WriteUint32Le(outLenPtr, 0) {
		return nil, core.New(core.INTERNAL_ERROR, "failed to init out_len_ptr")
	}

	inLen := uint32(len(inBytes))

	inAllocRet, err := allocFn.Call(invCtx, uint64(inLen))
	if err != nil {
		return nil, mapGuestError(invCtx, inst.counter, err)
	}
	inPtr := uint32(inAllocRet[0])

	if freeFn != nil {
		defer freeFn.Call(invCtx, uint64(inPtr), uint64(inLen)) //nolint:errcheck
	}

	if !mem.Write(inPtr, inBytes) {
		return nil, core.New(core.INTERNAL_ERROR, "failed to write input to guest memory")
	}

	invokeFn := inst.wasmModule.ExportedFunction("invoke")
	if invokeFn == nil {
		return nil, core.New(core.INIT_ERROR, "missing invoke export")
	}

	res, err := invokeFn.Call(invCtx,
		uint64(req.Method),
		uint64(inPtr),
		uint64(inLen),
		uint64(outPtrPtr),
		uint64(outLenPtr),
	)
	if err != nil {
		return nil, mapGuestError(invCtx, inst.counter, err)
	}

	guestReportedFailure := len(res) > 0 && res[0] != 0
	if guestReportedFailure {
		return nil, core.New(core.INTERNAL_ERROR, "guest invoke returned non-zero status")
	}

	outPtr, okPtr := mem.ReadUint32Le(outPtrPtr)
	outLen, okLen := mem.ReadUint32Le(outLenPtr)
	if !okPtr || !okLen {
		return nil, core.New(core.INTERNAL_ERROR, "failed to read output pointers from guest memory")
	}

	if outLen > abi.MaxEnvelopeBytes {
		return nil, core.New(core.INTERNAL_ERROR, "guest output exceeds maximum envelope size")
	}
	if outLen == 0 {
		// No output reported: use the echoed input.
		outPtr = inPtr
		outLen = inLen
	}

	outBytes, ok := mem.Read(outPtr, outLen)
	if !ok {
		return nil, core.New(core.INTERNAL_ERROR, "failed to read output from guest memory")
	}

	// Strict mode rejects a non-envelope response; otherwise raw bytes are wrapped.
	var resp abi.Response
	if err := json.Unmarshal(outBytes, &resp); err != nil {
		if inst.rt != nil && inst.rt.opts.StrictResponseEnvelope {
			return nil, core.New(core.INTERNAL_ERROR, "guest response is not a valid abi.Response envelope")
		}
		resp = abi.Response{
			CallID: req.CallID,
			OK:     true,
			Result: json.RawMessage(outBytes),
		}
	}
	if resp.CallID == "" {
		resp.CallID = req.CallID
	}

	return &resp, nil
}

// Close is idempotent.
func (inst *Instance) Close(ctx context.Context) error {
	inst.mu.Lock()
	defer inst.mu.Unlock()

	if inst.closed {
		return nil
	}
	inst.closed = true
	return inst.wasmModule.Close(ctx)
}

// The budget check precedes ctx.Err() because the CPU listener cancels ctx on a
// breach.
func mapGuestError(ctx context.Context, counter *cpuCounter, err error) *core.Error {
	if err == nil {
		return nil
	}

	if counter != nil && counter.exceeded() {
		return core.Wrap(core.ADAPTER_BUDGET_EXCEEDED, err)
	}

	if ctx.Err() != nil {
		return core.Wrap(core.CONTEXT_CANCELED, ctx.Err())
	}

	// Static message: never surface guest internals.
	return core.Wrap(core.INTERNAL_ERROR, err)
}

// Listeners must be baked in at compile time, so the factory is global and finds
// the active Instance through the context value Invoke sets.
type globalCPUListenerFactory struct{}

func (globalCPUListenerFactory) NewFunctionListener(_ api.FunctionDefinition) experimental.FunctionListener {
	return globalCPUListener{}
}

type globalCPUListener struct{}

func (globalCPUListener) Before(ctx context.Context, _ api.Module, _ api.FunctionDefinition, _ []uint64, _ experimental.StackIterator) {
	inst, _ := ctx.Value(invokeContextKey{}).(*Instance)
	if inst == nil {
		return
	}
	inst.counter.increment()
	if inst.counter.exceeded() {
		if cancel := inst.invokeCancel.Load(); cancel != nil {
			(*cancel)()
		}
	}
}

func (globalCPUListener) After(_ context.Context, _ api.Module, _ api.FunctionDefinition, _ []uint64) {
}

func (globalCPUListener) Abort(_ context.Context, _ api.Module, _ api.FunctionDefinition, _ error) {
}

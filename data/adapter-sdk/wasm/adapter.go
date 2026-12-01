package wasm

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/abi"
	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/runtime"
	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/signature"
	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

var _ core.Adapter = (*WasmAdapter)(nil)

const defaultPoolSize = 8

// Close takes no context, so the guest-side close call gets its own bound; a var
// so tests can shorten it.
var closeInvokeTimeout = 5 * time.Second

// Runtime, KeyRing, Module and Signature are required; PoolSize defaults to 8.
type AdapterOptions struct {
	Runtime *runtime.Runtime

	KeyRing *signature.KeyRing

	Module []byte

	Signature signature.Signature

	Budget runtime.Budget

	PoolSize int
}

type WasmAdapter struct {
	rt   *runtime.Runtime
	code *runtime.CompiledModule
	pool *instancePool

	cachedID           core.AdapterID
	cachedVersion      string
	cachedCapabilities core.Capabilities

	mu     sync.RWMutex
	closed bool
}

// NewAdapter verifies the signature before compiling, then caches id, version
// and capabilities from a bootstrap instance.
func NewAdapter(ctx context.Context, opts AdapterOptions) (*WasmAdapter, error) {
	// A zero Budget would mean no memory limit, instant CPU exhaustion and an
	// expired deadline.
	if opts.Budget == (runtime.Budget{}) {
		opts.Budget = runtime.NewBudget()
	}

	if err := opts.KeyRing.Verify(opts.Module, opts.Signature); err != nil {
		return nil, err
	}

	code, err := opts.Runtime.Compile(ctx, opts.Module)
	if err != nil {
		return nil, err
	}

	metaInst, err := code.NewInstance(ctx)
	if err != nil {
		return nil, err
	}

	adapterID, err := callMetaString(ctx, metaInst, abi.MethodID)
	if err != nil {
		_ = metaInst.Close(ctx)
		return nil, core.Wrap(core.INIT_ERROR, fmt.Errorf("id() call failed: %w", err))
	}

	adapterVersion, err := callMetaString(ctx, metaInst, abi.MethodVersion)
	if err != nil {
		_ = metaInst.Close(ctx)
		return nil, core.Wrap(core.INIT_ERROR, fmt.Errorf("version() call failed: %w", err))
	}

	caps, err := callCapabilities(ctx, metaInst)
	if err != nil {
		_ = metaInst.Close(ctx)
		return nil, core.Wrap(core.INIT_ERROR, fmt.Errorf("capabilities() call failed: %w", err))
	}

	_ = metaInst.Close(ctx)

	poolSize := opts.PoolSize
	if poolSize <= 0 {
		poolSize = defaultPoolSize
	}

	pool, err := newInstancePool(ctx, opts.Runtime, code, poolSize)
	if err != nil {
		return nil, core.Wrap(core.INIT_ERROR, fmt.Errorf("pool init failed: %w", err))
	}

	return &WasmAdapter{
		rt:                 opts.Runtime,
		code:               code,
		pool:               pool,
		cachedID:           core.AdapterID(adapterID),
		cachedVersion:      adapterVersion,
		cachedCapabilities: caps,
	}, nil
}

func callMetaString(ctx context.Context, inst *runtime.Instance, method abi.Method) (string, error) {
	req := abi.Request{
		Method:     method,
		MethodName: method.String(),
		CallID:     fmt.Sprintf("meta-%s", method.String()),
		Payload:    json.RawMessage("null"),
	}
	resp, err := inst.Invoke(ctx, req)
	if err != nil {
		return "", err
	}
	if resp.Error != nil {
		return "", core.New(core.INIT_ERROR, resp.Error.Message)
	}
	var result string
	if err := json.Unmarshal(resp.Result, &result); err != nil {
		result = string(resp.Result)
	}
	return result, nil
}

func callCapabilities(ctx context.Context, inst *runtime.Instance) (core.Capabilities, error) {
	req := abi.Request{
		Method:     abi.MethodCapabilities,
		MethodName: abi.MethodCapabilities.String(),
		CallID:     "meta-Capabilities",
		Payload:    json.RawMessage("null"),
	}
	resp, err := inst.Invoke(ctx, req)
	if err != nil {
		return core.Capabilities{}, err
	}
	if resp.Error != nil {
		return core.Capabilities{}, core.New(core.INIT_ERROR, resp.Error.Message)
	}
	var caps core.Capabilities
	if err := json.Unmarshal(resp.Result, &caps); err != nil {
		// Fail loudly: malformed capabilities would silently disable every optional
		// feature.
		return core.Capabilities{}, core.Wrap(core.INIT_ERROR,
			fmt.Errorf("capabilities response not well-formed JSON: %w", err))
	}
	return caps, nil
}

// The guest ID is returned without a "wasm:" prefix because it is stamped into
// audit records; use WASMHosted to detect sandboxing.
func (a *WasmAdapter) ID() core.AdapterID {
	return a.cachedID
}

// WASMHosted lets the conformance suite detect sandboxed adapters without
// parsing ID().
func (a *WasmAdapter) WASMHosted() bool { return true }

func (a *WasmAdapter) Version() string {
	return a.cachedVersion
}

func (a *WasmAdapter) Capabilities() core.Capabilities {
	return a.cachedCapabilities
}

func (a *WasmAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	if err := a.checkClosed(); err != nil {
		return nil, err
	}

	// Marshal cannot fail on these field types.
	payload, _ := json.Marshal(cfg)

	resp, invokeErr := a.invoke(ctx, abi.MethodConnect, payload)
	if invokeErr != nil {
		return nil, invokeErr
	}
	if mapErr := mapResponseError(resp); mapErr != nil {
		return nil, mapErr
	}

	var connID string
	if resp.Result != nil {
		var obj struct {
			ID string `json:"id"`
		}
		if jsonErr := json.Unmarshal(resp.Result, &obj); jsonErr == nil && obj.ID != "" {
			connID = obj.ID
		} else {
			_ = json.Unmarshal(resp.Result, &connID)
		}
	}
	if connID == "" {
		connID = fmt.Sprintf("wasm-conn-%s", cfg.SourceID)
	}

	return &wasmConnection{id: connID}, nil
}

func (a *WasmAdapter) Ping(ctx context.Context, conn core.Connection) error {
	if err := a.checkClosed(); err != nil {
		return err
	}

	payload, _ := json.Marshal(map[string]string{"connection_id": conn.ID()})

	resp, invokeErr := a.invoke(ctx, abi.MethodPing, payload)
	if invokeErr != nil {
		return invokeErr
	}
	return mapResponseError(resp)
}

func (a *WasmAdapter) HealthCheck(ctx context.Context, conn core.Connection) (core.Health, error) {
	if err := a.checkClosed(); err != nil {
		return core.Health{}, err
	}

	payload, _ := json.Marshal(map[string]string{"connection_id": conn.ID()})

	resp, invokeErr := a.invoke(ctx, abi.MethodHealthCheck, payload)
	if invokeErr != nil {
		return core.Health{}, invokeErr
	}
	if mapErr := mapResponseError(resp); mapErr != nil {
		return core.Health{}, mapErr
	}

	var h core.Health
	if resp.Result != nil {
		// Best-effort decode: a partial parse still returns what was decoded.
		_ = json.Unmarshal(resp.Result, &h)
	}
	return h, nil
}

func (a *WasmAdapter) Close(conn core.Connection) error {
	if err := a.checkClosed(); err != nil {
		return err
	}
	if conn == nil {
		return nil
	}

	payload, _ := json.Marshal(map[string]string{"connection_id": conn.ID()})

	ctx, cancel := context.WithTimeout(context.Background(), closeInvokeTimeout)
	defer cancel()

	resp, invokeErr := a.invoke(ctx, abi.MethodClose, payload)
	if invokeErr != nil {
		_ = conn.Close()
		return invokeErr
	}
	_ = conn.Close()
	return mapResponseError(resp)
}

func (a *WasmAdapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	if err := a.checkClosed(); err != nil {
		return core.Schema{}, err
	}

	payload, _ := json.Marshal(map[string]string{"connection_id": conn.ID()})

	resp, invokeErr := a.invoke(ctx, abi.MethodIntrospect, payload)
	if invokeErr != nil {
		return core.Schema{}, invokeErr
	}
	if mapErr := mapResponseError(resp); mapErr != nil {
		return core.Schema{}, mapErr
	}

	var schema core.Schema
	if resp.Result != nil {
		if jsonErr := json.Unmarshal(resp.Result, &schema); jsonErr != nil {
			return core.Schema{}, core.Wrap(core.INTERNAL_ERROR, jsonErr)
		}
	}
	return schema, nil
}

func (a *WasmAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	if err := a.checkClosed(); err != nil {
		return core.Result{}, err
	}

	type queryPayload struct {
		ConnectionID string     `json:"connection_id"`
		Query        core.Query `json:"query"`
	}
	// Marshal cannot fail: FilterValue marshals to a fixed {kind, redacted} object.
	payload, _ := json.Marshal(queryPayload{ConnectionID: conn.ID(), Query: q})

	resp, invokeErr := a.invoke(ctx, abi.MethodQuery, payload)
	if invokeErr != nil {
		return core.Result{}, invokeErr
	}
	if mapErr := mapResponseError(resp); mapErr != nil {
		return core.Result{}, mapErr
	}

	var result core.Result
	if resp.Result != nil {
		if jsonErr := json.Unmarshal(resp.Result, &result); jsonErr != nil {
			return core.Result{}, core.Wrap(core.INTERNAL_ERROR, jsonErr)
		}
	}
	return result, nil
}

func (a *WasmAdapter) Mutate(ctx context.Context, conn core.Connection, m core.Mutation) (core.Result, error) {
	if err := a.checkClosed(); err != nil {
		return core.Result{}, err
	}

	type mutatePayload struct {
		ConnectionID string        `json:"connection_id"`
		Mutation     core.Mutation `json:"mutation"`
	}
	// Marshal cannot fail: FilterValue marshals to a fixed {kind, redacted} object.
	payload, _ := json.Marshal(mutatePayload{ConnectionID: conn.ID(), Mutation: m})

	resp, invokeErr := a.invoke(ctx, abi.MethodMutate, payload)
	if invokeErr != nil {
		return core.Result{}, invokeErr
	}
	if mapErr := mapResponseError(resp); mapErr != nil {
		return core.Result{}, mapErr
	}

	var result core.Result
	if resp.Result != nil {
		if jsonErr := json.Unmarshal(resp.Result, &result); jsonErr != nil {
			return core.Result{}, core.Wrap(core.INTERNAL_ERROR, jsonErr)
		}
	}
	return result, nil
}

// Returns FEATURE_DISABLED unless Capabilities().SupportsStreaming.
func (a *WasmAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	if !a.cachedCapabilities.SupportsStreaming {
		return nil, core.New(core.FEATURE_DISABLED, "streaming not supported by this adapter")
	}
	if err := a.checkClosed(); err != nil {
		return nil, err
	}
	return nil, core.New(core.FEATURE_DISABLED, "streaming not implemented in wasm adapter")
}

// Returns FEATURE_DISABLED unless Capabilities().SupportsTransactions.
func (a *WasmAdapter) Transaction(ctx context.Context, conn core.Connection, fn core.TxnFunc) error {
	if !a.cachedCapabilities.SupportsTransactions {
		return core.New(core.FEATURE_DISABLED, "transactions not supported by this adapter")
	}
	if err := a.checkClosed(); err != nil {
		return err
	}
	return core.New(core.FEATURE_DISABLED, "transactions not implemented in wasm adapter")
}

// Returns FEATURE_DISABLED unless Capabilities().SupportsSubscriptions.
func (a *WasmAdapter) Subscribe(ctx context.Context, conn core.Connection, sub core.Subscription) (core.Watch, error) {
	if !a.cachedCapabilities.SupportsSubscriptions {
		return nil, core.New(core.FEATURE_DISABLED, "subscriptions not supported by this adapter")
	}
	if err := a.checkClosed(); err != nil {
		return nil, err
	}
	return nil, core.New(core.FEATURE_DISABLED, "subscriptions not implemented in wasm adapter")
}

// Shutdown drains the instance pool; later calls return SOURCE_UNAVAILABLE.
func (a *WasmAdapter) Shutdown(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.closed {
		return nil
	}
	a.closed = true
	return a.pool.Close(ctx)
}

func (a *WasmAdapter) checkClosed() error {
	a.mu.RLock()
	closed := a.closed
	a.mu.RUnlock()
	if closed {
		return core.New(core.SOURCE_UNAVAILABLE, "adapter is shut down")
	}
	return nil
}

func (a *WasmAdapter) invoke(ctx context.Context, method abi.Method, payload json.RawMessage) (*abi.Response, error) {
	inst, err := a.pool.Get(ctx)
	if err != nil {
		return nil, err
	}

	req := abi.Request{
		Method:     method,
		MethodName: method.String(),
		CallID:     newCallID(),
		Payload:    payload,
	}

	resp, invokeErr := inst.Invoke(ctx, req)
	if invokeErr != nil {
		coreErr, ok := invokeErr.(*core.Error)
		isGuestPanic := ok && coreErr.Code == core.INTERNAL_ERROR
		isClosedByContext := ok && (coreErr.Code == core.ADAPTER_BUDGET_EXCEEDED ||
			coreErr.Code == core.CONTEXT_CANCELED ||
			coreErr.Code == core.QUERY_TIMEOUT)
		a.pool.Put(inst, !isGuestPanic && !isClosedByContext)
		if isGuestPanic {
			return nil, core.New(core.INTERNAL_ERROR, "guest adapter panicked")
		}
		return nil, invokeErr
	}

	a.pool.Put(inst, true)
	return resp, nil
}

func mapResponseError(resp *abi.Response) error {
	if resp == nil || resp.OK {
		return nil
	}
	if resp.Error == nil {
		return core.New(core.INTERNAL_ERROR, "guest returned non-OK with no error envelope")
	}
	code := core.ErrorCode(resp.Error.CodeInt)
	return core.New(code, resp.Error.Message)
}

var callIDCounter atomic.Uint64

func newCallID() string {
	n := callIDCounter.Add(1)
	return fmt.Sprintf("wasm-call-%d", n)
}

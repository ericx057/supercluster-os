package adaptertest

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// WASMAdapterID is the ID prefix that marks an adapter as WASM-hosted when it
// cannot implement WASMHosted; Sandbox and Budget tests skip otherwise.
const WASMAdapterID = "wasm:"

// callTimeout bounds each adapter call a conformance check makes.
const callTimeout = 5 * time.Second

// Run executes the full conformance suite. factory is called per category or
// per test case, so every check starts from a fresh adapter.
func Run(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	t.Run("Lifecycle", func(t *testing.T) { RunLifecycle(t, factory) })
	t.Run("Introspection", func(t *testing.T) { RunIntrospection(t, factory) })
	t.Run("Query", func(t *testing.T) { RunQuery(t, factory) })
	t.Run("Stream", func(t *testing.T) { RunStream(t, factory) })
	t.Run("Errors", func(t *testing.T) { RunErrors(t, factory) })
	t.Run("Params", func(t *testing.T) { RunParams(t, factory) })
	t.Run("Cancellation", func(t *testing.T) { RunCancellation(t, factory) })
	t.Run("Observability", func(t *testing.T) { RunObservability(t, factory) })
	t.Run("Sandbox", func(t *testing.T) { RunSandbox(t, factory) })
	t.Run("Budget", func(t *testing.T) { RunBudget(t, factory) })
}

// Declared locally so adaptertest does not depend on the runtime it certifies.
type wasmHosted interface {
	WASMHosted() bool
}

// A real *wasm.WasmAdapter reports the guest's unprefixed ID, so the
// interface check must win over the prefix fallback.
func isWASMAdapter(a core.Adapter) bool {
	if w, ok := a.(wasmHosted); ok {
		return w.WASMHosted()
	}
	return strings.HasPrefix(string(a.ID()), WASMAdapterID)
}

func skipIfNotWASM(t *testing.T, a core.Adapter) {
	t.Helper()
	if !isWASMAdapter(a) {
		t.Skip("not applicable to non-WASM adapters")
	}
}

func mustConnect(t *testing.T, a core.Adapter) core.Connection {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	conn, err := a.Connect(ctx, core.ConnectionConfig{
		Tenant:    "test-tenant",
		SourceID:  "test-source",
		AdapterID: a.ID(),
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if conn == nil {
		t.Fatal("Connect returned nil connection")
	}
	return conn
}

func closeConn(t *testing.T, a core.Adapter, conn core.Connection) {
	t.Helper()
	if conn == nil {
		return
	}
	if err := a.Close(conn); err != nil {
		t.Errorf("Close: %v", err)
	}
}

func assertCoreError(t *testing.T, err error, code core.ErrorCode) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected *core.Error with code %s, got nil", code)
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("expected *core.Error in chain, got %T: %v", err, err)
	}
	if ce.Code != code {
		t.Fatalf("expected error code %s, got %s", code, ce.Code)
	}
}

func assertNoRowValues(t *testing.T, s string, desc string) {
	t.Helper()
	if s != "<redacted>" {
		t.Errorf("%s: expected <redacted>, got %q", desc, s)
	}
}

func skipIfNoStreaming(t *testing.T, caps core.Capabilities) {
	t.Helper()
	if !caps.SupportsStreaming {
		t.Skip("adapter does not support streaming")
	}
}

func skipIfNoTransactions(t *testing.T, caps core.Capabilities) {
	t.Helper()
	if !caps.SupportsTransactions {
		t.Skip("adapter does not support transactions")
	}
}

func skipIfNoSubscriptions(t *testing.T, caps core.Capabilities) {
	t.Helper()
	if !caps.SupportsSubscriptions {
		t.Skip("adapter does not support subscriptions")
	}
}

func defaultQuery(target string) core.Query {
	return core.Query{
		Source:    "test-source",
		Operation: core.OperationSelect,
		Target:    target,
		Filter: core.FilterDoc{
			Root: core.FilterNode{Op: core.FilterOpEq, Field: "id", Values: []core.FilterValue{
				core.NewInt64FilterValue(1),
			}},
		},
		Limit:    10,
		Deadline: 5 * time.Second,
	}
}

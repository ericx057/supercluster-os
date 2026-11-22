package adaptertest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/adaptertest/faultinject"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestInternalDefaultQuery(t *testing.T) {
	q := defaultQuery("users")
	if q.Target != "users" {
		t.Errorf("Target = %q, want 'users'", q.Target)
	}
	if q.Operation != core.OperationSelect {
		t.Errorf("Operation = %v, want Select", q.Operation)
	}
	if q.Deadline == 0 {
		t.Error("Deadline is zero")
	}
}

func TestInternalIsWASMAdapter(t *testing.T) {
	wasmAdapter := &internalWASMAdapter{}
	if !isWASMAdapter(wasmAdapter) {
		t.Error("isWASMAdapter should return true for wasm: prefix")
	}
	nonWASM := &minimalInternalAdapter{}
	if isWASMAdapter(nonWASM) {
		t.Error("isWASMAdapter should return false for non-WASM adapter")
	}
}

func TestInternalSkipIfNotWASM_SkipPath(t *testing.T) {
	t.Run("NonWASM", func(t *testing.T) {
		skipIfNotWASM(t, &minimalInternalAdapter{})
		t.Error("unreachable: Skip should have stopped execution")
	})
}

func TestInternalSkipIfNotWASM_NoSkip(t *testing.T) {
	skipIfNotWASM(t, &internalWASMAdapter{})
}

func TestInternalSkipHelpers(t *testing.T) {
	t.Run("SkipStreaming", func(t *testing.T) {
		skipIfNoStreaming(t, core.Capabilities{SupportsStreaming: false})
		t.Error("unreachable: Skip should have stopped execution")
	})
	t.Run("SkipTransactions", func(t *testing.T) {
		skipIfNoTransactions(t, core.Capabilities{SupportsTransactions: false})
		t.Error("unreachable: Skip should have stopped execution")
	})
	t.Run("SkipSubscriptions", func(t *testing.T) {
		skipIfNoSubscriptions(t, core.Capabilities{SupportsSubscriptions: false})
		t.Error("unreachable: Skip should have stopped execution")
	})

	skipIfNoStreaming(t, core.Capabilities{SupportsStreaming: true})
	skipIfNoTransactions(t, core.Capabilities{SupportsTransactions: true})
	skipIfNoSubscriptions(t, core.Capabilities{SupportsSubscriptions: true})
}

func TestInternalFindSubstring(t *testing.T) {
	cases := []struct {
		s, sub string
		want   bool
	}{
		{"hello world", "world", true},
		{"hello world", "xyz", false},
		{"", "abc", false},
		{"abc", "", true},
		{"abc", "abc", true},
		{"short", "longsubstring", false},
		{"a", "a", true},
	}
	for _, tc := range cases {
		got := findSubstring(tc.s, tc.sub)
		if got != tc.want {
			t.Errorf("findSubstring(%q, %q) = %v, want %v", tc.s, tc.sub, got, tc.want)
		}
	}
}

func TestInternalContains(t *testing.T) {
	if !contains("hello world", "world") {
		t.Error("contains: expected true")
	}
	if contains("hello", "xyz") {
		t.Error("contains: expected false")
	}
	if !contains("", "") {
		t.Error("contains with empty sub: expected true")
	}
}

func TestInternalFeatureDisabledOrStream_FEATURE_DISABLED(t *testing.T) {
	t.Run("FDError", func(t *testing.T) {
		a := &noStreamFDInternalAdapter{}
		conn := &fakeConnForInternal{id: "fd"}
		q := defaultQuery("test")
		featureDisabledOrStream(t, a, conn, q)
		t.Error("unreachable: Skip should have stopped")
	})
}

func TestInternalFeatureDisabledOrStream_OtherError(t *testing.T) {
	t.Run("OtherError", func(t *testing.T) {
		a := &noStreamOtherErrInternalAdapter{}
		conn := &fakeConnForInternal{id: "oe"}
		q := defaultQuery("test")
		featureDisabledOrStream(t, a, conn, q)
		t.Error("unreachable: Skip should have stopped")
	})
}

func TestInternalCloseConnNilPath(t *testing.T) {
	closeConn(t, &minimalInternalAdapter{}, nil)
}

func TestInternalMustConnectSuccess(t *testing.T) {
	a := &minimalInternalAdapter{}
	conn := mustConnect(t, a)
	if conn == nil {
		t.Error("mustConnect returned nil")
	}
	closeConn(t, a, conn)
}

func TestInternalFaultInjectInternals(t *testing.T) {
	a := &minimalInternalAdapter{}
	h := faultinject.NewHarness()
	h.Register(faultinject.SeamQueryStart, faultinject.Injector{
		Action: faultinject.ActionError,
		Code:   core.RATE_LIMITED,
		Times:  1,
	})
	wrapped := faultinject.Wrap(a, h)
	ctx := context.Background()
	conn, _ := wrapped.Connect(ctx, core.ConnectionConfig{AdapterID: a.ID()})
	_, err := wrapped.Query(ctx, conn, defaultQuery("t"))
	if err == nil {
		t.Error("expected error from fault injection")
	}
}

func TestInternalAssertCoreError_Match(t *testing.T) {
	assertCoreError(t, core.New(core.INTERNAL_ERROR, "msg"), core.INTERNAL_ERROR)
}

func TestInternalAssertCoreError_WrappedError(t *testing.T) {
	wrapped := fmt.Errorf("adapter context: %w", core.New(core.FEATURE_DISABLED, "msg"))
	assertCoreError(t, wrapped, core.FEATURE_DISABLED)
}

func TestInternalAssertCoreError_DoubleWrapped(t *testing.T) {
	inner := core.New(core.SOURCE_UNAVAILABLE, "msg")
	wrapped := fmt.Errorf("outer: %w", fmt.Errorf("middle: %w", inner))
	assertCoreError(t, wrapped, core.SOURCE_UNAVAILABLE)
}

func TestInternalAssertNoRowValues_Pass(t *testing.T) {
	assertNoRowValues(t, "<redacted>", "description")
}

func TestInternalSubscriptionCapabilityBranch(t *testing.T) {
	testStreamSubscribeCapabilityGate(t, newSubCapableAdapter)
}

func TestInternalCancelAtConnectNonNilConn(t *testing.T) {
	testCancelAtConnect(t, newCtxIgnoringConnectAdapter)
}

func TestInternalIntrospectEmptySrcError(t *testing.T) {
	testIntrospectEmptySource(t, newErrOnEmptySrcAdapter)
}

func TestInternalHealthCheckErrorAfterClose(t *testing.T) {
	testHealthCheckWhileClosed(t, newHealthCheckErrAdapter)
}

func TestInternalHealthCheckErrorAfterClosePath(t *testing.T) {
	testHealthCheckAfterClose(t, newHealthCheckErrAdapter)
}

func TestInternalMaxRowsSkipBranch(t *testing.T) {
	t.Run("SkipNoMaxRows", func(t *testing.T) {
		testQueryMaxRowsEnforcement(t, newNoMaxRowsAdapter)
	})
}

func TestInternalIntrospectCtxSkipBranch(t *testing.T) {
	t.Run("SkipSyncIntrospect", func(t *testing.T) {
		testIntrospectCtxCancel(t, newCtxSkipIntrospectAdapter)
	})
}

func TestInternalSmallSchemaSkipBranch(t *testing.T) {
	t.Run("SkipSmallSchema", func(t *testing.T) {
		testIntrospectLargeSchema(t, newSmallSchemaAdapter)
	})
}

func TestInternalObsSlowQueryHealthCheckErr(t *testing.T) {
	t.Run("SkipHealthCheckErr", func(t *testing.T) {
		testObsSlowQueryRecorded(t, newHealthCheckErrAdapter)
	})
}

func TestInternalObsTxnErrorPath(t *testing.T) {
	testObsMetricPerOperation(t, newTxnErrAdapter)
}

func TestInternalCancelDeadlineErrorPath(t *testing.T) {
	testCancelPropagationDeadline(t, newQueryErrAdapter)
}

func TestInternalStreamErrorMidStreamBranch(t *testing.T) {
	testStreamErrorMidStream(t, newStreamErrOnCtxAdapter)
}

func TestInternalStreamNilReturnBranch(t *testing.T) {
	testStreamSubscribeThenCancel(t, newNilStreamAdapter)
}

func TestInternalFilterTreeDepthErrBranch(t *testing.T) {
	testQueryFilterTreeDepthCap(t, newDeepFilterErrAdapter)
}

type fakeConnForInternal struct{ id string }

func (c *fakeConnForInternal) ID() string   { return c.id }
func (c *fakeConnForInternal) Close() error { return nil }

type minimalInternalAdapter struct{}

func (a *minimalInternalAdapter) ID() core.AdapterID { return "minimal-internal" }
func (a *minimalInternalAdapter) Version() string    { return "v1.0.0" }
func (a *minimalInternalAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming:    true,
		SupportsTransactions: true,
		ConsistencyModel:     core.ConsistencyStrong,
		MaxRowsPerQuery:      100,
	}
}
func (a *minimalInternalAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	if err := ctx.Err(); err != nil {
		return nil, core.Wrap(core.CONTEXT_CANCELED, err)
	}
	return &fakeConnForInternal{id: "minimal-conn"}, nil
}
func (a *minimalInternalAdapter) Ping(ctx context.Context, conn core.Connection) error { return nil }
func (a *minimalInternalAdapter) HealthCheck(ctx context.Context, conn core.Connection) (core.Health, error) {
	if conn == nil {
		return core.Health{Status: core.HealthUnhealthy, CircuitState: core.CircuitOpen}, nil
	}
	return core.Health{Status: core.HealthHealthy, CircuitState: core.CircuitClosed, ConnPoolMax: 5}, nil
}
func (a *minimalInternalAdapter) Close(conn core.Connection) error { return nil }
func (a *minimalInternalAdapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	return core.Schema{
		AdapterID:      a.ID(),
		AdapterVersion: a.Version(),
		RefreshedAt:    time.Now(),
		Objects: []core.SchemaObject{
			{Name: "users", Columns: []core.SchemaColumn{{Name: "id"}, {Name: "name"}}},
			{Name: "items", Columns: []core.SchemaColumn{{Name: "x"}}},
		},
	}, nil
}
func (a *minimalInternalAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	if err := ctx.Err(); err != nil {
		return core.Result{}, core.Wrap(core.CONTEXT_CANCELED, err)
	}
	return core.Result{
		AdapterID:      a.ID(),
		AdapterVersion: a.Version(),
		RowCount:       5,
		Consistency:    core.ConsistencyStrong,
	}, nil
}
func (a *minimalInternalAdapter) Mutate(ctx context.Context, conn core.Connection, m core.Mutation) (core.Result, error) {
	return core.Result{AdapterID: a.ID(), AdapterVersion: a.Version(), Consistency: core.ConsistencyStrong}, nil
}
func (a *minimalInternalAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	if !a.Capabilities().SupportsStreaming {
		return nil, core.New(core.FEATURE_DISABLED, "not supported")
	}
	return &noOpStreamInternal{}, nil
}
func (a *minimalInternalAdapter) Transaction(ctx context.Context, conn core.Connection, fn core.TxnFunc) error {
	return fn(ctx, conn)
}
func (a *minimalInternalAdapter) Subscribe(ctx context.Context, conn core.Connection, sub core.Subscription) (core.Watch, error) {
	return nil, core.New(core.FEATURE_DISABLED, "not supported")
}

type internalWASMAdapter struct{ minimalInternalAdapter }

func (a *internalWASMAdapter) ID() core.AdapterID { return "wasm:internal" }

type noStreamFDInternalAdapter struct{ minimalInternalAdapter }

func (a *noStreamFDInternalAdapter) ID() core.AdapterID { return "fd-internal" }
func (a *noStreamFDInternalAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{SupportsStreaming: false, ConsistencyModel: core.ConsistencyStrong}
}
func (a *noStreamFDInternalAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	return nil, core.New(core.FEATURE_DISABLED, "streaming not supported")
}

type noStreamOtherErrInternalAdapter struct{ minimalInternalAdapter }

func (a *noStreamOtherErrInternalAdapter) ID() core.AdapterID { return "oe-internal" }
func (a *noStreamOtherErrInternalAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{SupportsStreaming: false, ConsistencyModel: core.ConsistencyStrong}
}
func (a *noStreamOtherErrInternalAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	return nil, core.New(core.SOURCE_UNAVAILABLE, "source down")
}

type noOpStreamInternal struct{}

func (s *noOpStreamInternal) Next(_ context.Context) bool { return false }
func (s *noOpStreamInternal) Err() error                  { return nil }
func (s *noOpStreamInternal) Close() error                { return nil }

type subCapableAdapter struct{ minimalInternalAdapter }

func newSubCapableAdapter() core.Adapter        { return &subCapableAdapter{} }
func (a *subCapableAdapter) ID() core.AdapterID { return "sub-capable" }
func (a *subCapableAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming:     true,
		SupportsSubscriptions: true,
		ConsistencyModel:      core.ConsistencyStrong,
		MaxRowsPerQuery:       100,
	}
}
func (a *subCapableAdapter) Subscribe(ctx context.Context, conn core.Connection, sub core.Subscription) (core.Watch, error) {
	return &trivialWatch{}, nil
}

type trivialWatch struct{}

func (w *trivialWatch) Close() error { return nil }

type ctxIgnoringConnectAdapter struct{ minimalInternalAdapter }

func newCtxIgnoringConnectAdapter() core.Adapter        { return &ctxIgnoringConnectAdapter{} }
func (a *ctxIgnoringConnectAdapter) ID() core.AdapterID { return "ctx-ignoring-connect" }
func (a *ctxIgnoringConnectAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	return &fakeConnForInternal{id: "ctx-ignoring-conn"}, nil
}

type errOnEmptySrcAdapter struct{ minimalInternalAdapter }

func newErrOnEmptySrcAdapter() core.Adapter        { return &errOnEmptySrcAdapter{} }
func (a *errOnEmptySrcAdapter) ID() core.AdapterID { return "err-on-empty-src" }
func (a *errOnEmptySrcAdapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	return core.Schema{}, core.New(core.SOURCE_NOT_FOUND, "source not found")
}

type healthCheckErrAdapter struct{ minimalInternalAdapter }

func newHealthCheckErrAdapter() core.Adapter        { return &healthCheckErrAdapter{} }
func (a *healthCheckErrAdapter) ID() core.AdapterID { return "health-check-err" }
func (a *healthCheckErrAdapter) HealthCheck(ctx context.Context, conn core.Connection) (core.Health, error) {
	return core.Health{}, core.New(core.SOURCE_UNAVAILABLE, "health check failed")
}

type noMaxRowsAdapter struct{ minimalInternalAdapter }

func newNoMaxRowsAdapter() core.Adapter        { return &noMaxRowsAdapter{} }
func (a *noMaxRowsAdapter) ID() core.AdapterID { return "no-max-rows" }
func (a *noMaxRowsAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming:    true,
		SupportsTransactions: true,
		ConsistencyModel:     core.ConsistencyStrong,
		MaxRowsPerQuery:      0,
	}
}

type ctxSkipIntrospectAdapter struct{ minimalInternalAdapter }

func newCtxSkipIntrospectAdapter() core.Adapter        { return &ctxSkipIntrospectAdapter{} }
func (a *ctxSkipIntrospectAdapter) ID() core.AdapterID { return "ctx-skip-introspect" }
func (a *ctxSkipIntrospectAdapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	return core.Schema{
		AdapterID:      a.ID(),
		AdapterVersion: a.Version(),
		RefreshedAt:    time.Now(),
		Objects:        []core.SchemaObject{{Name: "t"}},
	}, nil
}

type smallSchemaAdapter struct{ minimalInternalAdapter }

func newSmallSchemaAdapter() core.Adapter        { return &smallSchemaAdapter{} }
func (a *smallSchemaAdapter) ID() core.AdapterID { return "small-schema" }
func (a *smallSchemaAdapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	if err := ctx.Err(); err != nil {
		return core.Schema{}, core.Wrap(core.CONTEXT_CANCELED, err)
	}
	return core.Schema{
		AdapterID:      a.ID(),
		AdapterVersion: a.Version(),
		RefreshedAt:    time.Now(),
		Objects:        []core.SchemaObject{{Name: "single_table"}},
	}, nil
}

type txnErrAdapter struct{ minimalInternalAdapter }

func newTxnErrAdapter() core.Adapter        { return &txnErrAdapter{} }
func (a *txnErrAdapter) ID() core.AdapterID { return "txn-err" }
func (a *txnErrAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsTransactions: true,
		ConsistencyModel:     core.ConsistencyStrong,
		MaxRowsPerQuery:      100,
	}
}
func (a *txnErrAdapter) Transaction(ctx context.Context, conn core.Connection, fn core.TxnFunc) error {
	return core.New(core.INTERNAL_ERROR, "transaction always fails")
}

type queryErrAdapter struct{ minimalInternalAdapter }

func newQueryErrAdapter() core.Adapter        { return &queryErrAdapter{} }
func (a *queryErrAdapter) ID() core.AdapterID { return "query-err" }
func (a *queryErrAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "query always fails")
}

type streamAlwaysErrAdapter struct{ minimalInternalAdapter }

func newStreamErrOnCtxAdapter() core.Adapter         { return &streamAlwaysErrAdapter{} }
func (a *streamAlwaysErrAdapter) ID() core.AdapterID { return "stream-always-err" }
func (a *streamAlwaysErrAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming: true,
		ConsistencyModel:  core.ConsistencyStrong,
		MaxRowsPerQuery:   100,
	}
}
func (a *streamAlwaysErrAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	return nil, core.New(core.SOURCE_UNAVAILABLE, "stream unavailable")
}

type nilStreamAdapter struct{ minimalInternalAdapter }

func newNilStreamAdapter() core.Adapter        { return &nilStreamAdapter{} }
func (a *nilStreamAdapter) ID() core.AdapterID { return "nil-stream" }
func (a *nilStreamAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming: true,
		ConsistencyModel:  core.ConsistencyStrong,
		MaxRowsPerQuery:   100,
	}
}
func (a *nilStreamAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	return nil, nil
}

type deepFilterErrAdapter struct{ minimalInternalAdapter }

func newDeepFilterErrAdapter() core.Adapter        { return &deepFilterErrAdapter{} }
func (a *deepFilterErrAdapter) ID() core.AdapterID { return "deep-filter-err" }
func (a *deepFilterErrAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	if len(q.Filter.Root.Children) > 0 {
		return core.Result{}, core.New(core.INVALID_QUERY, "filter tree too deep")
	}
	return core.Result{
		AdapterID:      a.ID(),
		AdapterVersion: a.Version(),
		Consistency:    core.ConsistencyStrong,
	}, nil
}

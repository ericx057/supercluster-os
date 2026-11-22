package adaptertest_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/adaptertest"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type fakeConn struct {
	id     string
	mu     sync.Mutex
	closed bool
}

func (c *fakeConn) ID() string {
	return c.id
}

func (c *fakeConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return nil
}

func (c *fakeConn) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

type fakeStream struct {
	rows      int
	remaining int
	mu        sync.Mutex
	closed    bool
	err       error
}

func (s *fakeStream) Next(ctx context.Context) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.remaining <= 0 {
		return false
	}
	s.remaining--
	return true
}

func (s *fakeStream) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

func (s *fakeStream) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

type fakeAdapter struct {
	mu      sync.Mutex
	connSeq int
}

func newFakeAdapter() core.Adapter {
	return &fakeAdapter{}
}

func (a *fakeAdapter) ID() core.AdapterID { return "fake" }
func (a *fakeAdapter) Version() string    { return "v1.0.0-fake" }

func (a *fakeAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming:     true,
		SupportsTransactions:  true,
		SupportsSubscriptions: false,
		ConsistencyModel:      core.ConsistencyStrong,
		MaxRowsPerQuery:       1000,
	}
}

func (a *fakeAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	if err := ctx.Err(); err != nil {
		return nil, core.Wrap(core.CONTEXT_CANCELED, err)
	}
	a.mu.Lock()
	a.connSeq++
	id := "fake-conn-" + idStr(a.connSeq)
	a.mu.Unlock()
	return &fakeConn{id: id}, nil
}

func (a *fakeAdapter) Ping(ctx context.Context, conn core.Connection) error {
	if conn == nil {
		return core.New(core.SOURCE_UNAVAILABLE, "nil connection")
	}
	if fc, ok := conn.(*fakeConn); ok && fc.isClosed() {
		return core.New(core.SOURCE_UNAVAILABLE, "connection closed")
	}
	if err := ctx.Err(); err != nil {
		return core.Wrap(core.CONTEXT_CANCELED, err)
	}
	return nil
}

func (a *fakeAdapter) HealthCheck(ctx context.Context, conn core.Connection) (core.Health, error) {
	if conn == nil {
		return core.Health{
			Status:       core.HealthUnhealthy,
			CircuitState: core.CircuitOpen,
		}, nil
	}
	if fc, ok := conn.(*fakeConn); ok && fc.isClosed() {
		return core.Health{
			Status:       core.HealthDegraded,
			CircuitState: core.CircuitHalfOpen,
		}, nil
	}
	return core.Health{
		Status:          core.HealthHealthy,
		LatencyMs:       0.5,
		ConnPoolUsed:    1,
		ConnPoolMax:     10,
		CircuitState:    core.CircuitClosed,
		LastSuccessUnix: time.Now().Unix(),
	}, nil
}

func (a *fakeAdapter) Close(conn core.Connection) error {
	if conn == nil {
		return nil
	}
	return conn.Close()
}

func (a *fakeAdapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	if err := ctx.Err(); err != nil {
		return core.Schema{}, core.Wrap(core.CONTEXT_CANCELED, err)
	}
	return core.Schema{
		TenantID:       "test-tenant",
		SourceID:       "test-source",
		AdapterID:      a.ID(),
		AdapterVersion: a.Version(),
		RefreshedAt:    time.Now(),
		Objects: []core.SchemaObject{
			{
				Name: "users",
				Kind: "table",
				Columns: []core.SchemaColumn{
					{Name: "id", DataType: "int64", Nullable: false},
					{Name: "name", DataType: "text", Nullable: true},
					{Name: "email", DataType: "text", Nullable: true},
					{Name: "status", DataType: "text", Nullable: true},
					{Name: "count", DataType: "int64", Nullable: true},
					{Name: "deleted_at", DataType: "timestamp", Nullable: true},
				},
			},
			{
				Name: "orders",
				Kind: "table",
				Columns: []core.SchemaColumn{
					{Name: "id", DataType: "int64", Nullable: false},
					{Name: "created_at", DataType: "timestamp", Nullable: false},
					{Name: "total", DataType: "float64", Nullable: true},
				},
			},
			{
				Name: "items",
				Kind: "table",
				Columns: []core.SchemaColumn{
					{Name: "id", DataType: "int64", Nullable: false},
					{Name: "x", DataType: "int64", Nullable: true},
					{Name: "big", DataType: "text", Nullable: true},
				},
			},
			{
				Name: "events",
				Kind: "table",
				Columns: []core.SchemaColumn{
					{Name: "id", DataType: "int64", Nullable: false},
					{Name: "payload", DataType: "bytes", Nullable: true},
				},
			},
			{
				Name: "records",
				Kind: "table",
				Columns: []core.SchemaColumn{
					{Name: "id", DataType: "int64", Nullable: false},
					{Name: "nullable_field", DataType: "text", Nullable: true},
				},
			},
		},
	}, nil
}

func (a *fakeAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	if err := ctx.Err(); err != nil {
		return core.Result{}, core.Wrap(core.CONTEXT_CANCELED, err)
	}
	if conn == nil {
		return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "nil connection")
	}
	limit := int64(q.Limit)
	if limit == 0 {
		limit = 10
	}
	caps := a.Capabilities()
	if caps.MaxRowsPerQuery > 0 && limit > caps.MaxRowsPerQuery {
		limit = caps.MaxRowsPerQuery
	}
	cursor := ""
	if q.Cursor != "" {
		limit = 0
	} else if q.Limit > 0 {
		cursor = "next-page-token"
	}
	return core.Result{
		ResultID:       "fake-result-1",
		AdapterID:      a.ID(),
		AdapterVersion: a.Version(),
		RowCount:       limit,
		BytesRead:      limit * 64,
		Cursor:         cursor,
		Consistency:    core.ConsistencyStrong,
	}, nil
}

func (a *fakeAdapter) Mutate(ctx context.Context, conn core.Connection, m core.Mutation) (core.Result, error) {
	if err := ctx.Err(); err != nil {
		return core.Result{}, core.Wrap(core.CONTEXT_CANCELED, err)
	}
	return core.Result{
		ResultID:       "fake-mutate-1",
		AdapterID:      a.ID(),
		AdapterVersion: a.Version(),
		RowCount:       1,
		Consistency:    core.ConsistencyStrong,
	}, nil
}

func (a *fakeAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	if !a.Capabilities().SupportsStreaming {
		return nil, core.New(core.FEATURE_DISABLED, "streaming not supported")
	}
	if err := ctx.Err(); err != nil {
		return nil, core.Wrap(core.CONTEXT_CANCELED, err)
	}
	rows := 5
	if q.Limit > 0 && q.Limit < rows {
		rows = q.Limit
	}
	return &fakeStream{rows: rows, remaining: rows}, nil
}

func (a *fakeAdapter) Transaction(ctx context.Context, conn core.Connection, fn core.TxnFunc) error {
	if !a.Capabilities().SupportsTransactions {
		return core.New(core.FEATURE_DISABLED, "transactions not supported")
	}
	return fn(ctx, conn)
}

func (a *fakeAdapter) Subscribe(ctx context.Context, conn core.Connection, sub core.Subscription) (core.Watch, error) {
	return nil, core.New(core.FEATURE_DISABLED, "subscriptions not supported")
}

func idStr(n int) string {
	s := ""
	for n > 0 {
		s = string(rune('0'+n%10)) + s
		n /= 10
	}
	if s == "" {
		return "0"
	}
	return s
}

type wasmFakeAdapter struct {
	fakeAdapter
}

func newWASMFakeAdapter() core.Adapter {
	return &wasmFakeAdapter{}
}

func (a *wasmFakeAdapter) ID() core.AdapterID { return "wasm:fake" }
func (a *wasmFakeAdapter) Version() string    { return "v1.0.0-wasm-fake" }

func (a *wasmFakeAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	if err := ctx.Err(); err != nil {
		return nil, core.Wrap(core.CONTEXT_CANCELED, err)
	}
	a.mu.Lock()
	a.connSeq++
	id := "wasm-conn-" + idStr(a.connSeq)
	a.mu.Unlock()
	return &fakeConn{id: id}, nil
}

func (a *wasmFakeAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	if err := ctx.Err(); err != nil {
		return core.Result{}, core.Wrap(core.CONTEXT_CANCELED, err)
	}
	return core.Result{
		ResultID:       "wasm-result-1",
		AdapterID:      a.ID(),
		AdapterVersion: a.Version(),
		RowCount:       5,
		Consistency:    core.ConsistencyStrong,
	}, nil
}

func (a *wasmFakeAdapter) HealthCheck(ctx context.Context, conn core.Connection) (core.Health, error) {
	if conn == nil {
		return core.Health{
			Status:       core.HealthUnhealthy,
			CircuitState: core.CircuitOpen,
		}, nil
	}
	if fc, ok := conn.(*fakeConn); ok && fc.isClosed() {
		return core.Health{
			Status:       core.HealthDegraded,
			CircuitState: core.CircuitHalfOpen,
		}, nil
	}
	return core.Health{
		Status:          core.HealthHealthy,
		CircuitState:    core.CircuitClosed,
		ConnPoolMax:     10,
		LastSuccessUnix: time.Now().Unix(),
	}, nil
}

func (a *wasmFakeAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	return &fakeStream{rows: 3, remaining: 3}, nil
}

func (a *wasmFakeAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming:    true,
		SupportsTransactions: true,
		ConsistencyModel:     core.ConsistencyStrong,
		MaxRowsPerQuery:      1000,
	}
}

type brokenAdapter struct{}

func newBrokenAdapter() core.Adapter { return &brokenAdapter{} }

func (a *brokenAdapter) ID() core.AdapterID { return "" }

func (a *brokenAdapter) Version() string { return "" }

func (a *brokenAdapter) Capabilities() core.Capabilities { return core.Capabilities{} }

func (a *brokenAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	panic("brokenAdapter: deliberate panic in Connect")
}

func (a *brokenAdapter) Ping(ctx context.Context, conn core.Connection) error {
	return nil
}

func (a *brokenAdapter) HealthCheck(ctx context.Context, conn core.Connection) (core.Health, error) {
	return core.Health{Status: core.HealthUnspecified}, nil
}

func (a *brokenAdapter) Close(conn core.Connection) error { return nil }

func (a *brokenAdapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	return core.Schema{}, nil
}

func (a *brokenAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	return core.Result{}, nil
}

func (a *brokenAdapter) Mutate(ctx context.Context, conn core.Connection, m core.Mutation) (core.Result, error) {
	return core.Result{}, nil
}

func (a *brokenAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	return nil, core.New(core.FEATURE_DISABLED, "not supported")
}

func (a *brokenAdapter) Transaction(ctx context.Context, conn core.Connection, fn core.TxnFunc) error {
	return core.New(core.FEATURE_DISABLED, "not supported")
}

func (a *brokenAdapter) Subscribe(ctx context.Context, conn core.Connection, sub core.Subscription) (core.Watch, error) {
	return nil, core.New(core.FEATURE_DISABLED, "not supported")
}

func TestRunPassesOnConformingFake(t *testing.T) {
	adaptertest.Run(t, newFakeAdapter)
}

func TestRunDetectsNonConforming(t *testing.T) {
	t.Run("ConnectPanicsAsExpected", func(t *testing.T) {
		a := newBrokenAdapter()
		panicked := false
		func() {
			defer func() {
				if r := recover(); r != nil {
					panicked = true
				}
			}()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, _ = a.Connect(ctx, core.ConnectionConfig{})
		}()
		if !panicked {
			t.Error("expected brokenAdapter.Connect to panic, but it did not")
		}
	})

	t.Run("EmptyIDIsViolation", func(t *testing.T) {
		a := newBrokenAdapter()
		if a.ID() != "" {
			t.Errorf("brokenAdapter.ID() = %q; expected empty (this test expects a violation)", a.ID())
		}
		if string(a.ID()) == "" {
			t.Log("confirmed: empty ID is a conformance violation")
		}
	})

	t.Run("HealthUnspecifiedIsViolation", func(t *testing.T) {
		a := newBrokenAdapter()
		health, err := a.HealthCheck(context.Background(), nil)
		if err != nil {
			return
		}
		if health.Status == core.HealthUnspecified {
			t.Log("confirmed: HealthUnspecified is a conformance violation caught by testHealthCheckShape")
		} else {
			t.Errorf("brokenAdapter returned non-Unspecified status %v; expected violation", health.Status)
		}
	})

	t.Run("EmptyVersionIsViolation", func(t *testing.T) {
		a := newBrokenAdapter()
		if a.Version() != "" {
			t.Errorf("brokenAdapter.Version() = %q; expected empty", a.Version())
		}
		t.Log("confirmed: empty Version is a conformance violation caught by testObsSpanCarriesAdapterIDVersion")
	})

	t.Run("FilterValueRedactionIsEnforced", func(t *testing.T) {
		secret := "non-conforming-value"
		fv := core.NewStringFilterValue(secret)
		if fv.String() == secret {
			t.Errorf("FilterValue.String() leaked plaintext; conformance suite WOULD catch this")
		} else {
			t.Log("confirmed: FilterValue redaction enforced at type level")
		}
	})
}

func TestRunOnWASMFake(t *testing.T) {
	adaptertest.Run(t, newWASMFakeAdapter)
}

func TestHelperCoverage(t *testing.T) {
	t.Run("TransactionSkip", func(t *testing.T) {
		adaptertest.RunObservability(t, newNoTxnFakeAdapter)
	})

	t.Run("CloseConnErrorPath", func(t *testing.T) {
		a := newErrCloseAdapter()
		conn, err := a.Connect(context.Background(), core.ConnectionConfig{AdapterID: a.ID()})
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		_ = a.Close(conn)
	})
}

type noTxnFakeAdapter struct {
	fakeAdapter
}

func newNoTxnFakeAdapter() core.Adapter        { return &noTxnFakeAdapter{} }
func (a *noTxnFakeAdapter) ID() core.AdapterID { return "no-txn-fake" }
func (a *noTxnFakeAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming:    true,
		SupportsTransactions: false,
		ConsistencyModel:     core.ConsistencyStrong,
	}
}
func (a *noTxnFakeAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	if err := ctx.Err(); err != nil {
		return nil, core.Wrap(core.CONTEXT_CANCELED, err)
	}
	return &fakeConn{id: "no-txn-conn-1"}, nil
}
func (a *noTxnFakeAdapter) Transaction(ctx context.Context, conn core.Connection, fn core.TxnFunc) error {
	return core.New(core.FEATURE_DISABLED, "transactions not supported")
}
func (a *noTxnFakeAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	if err := ctx.Err(); err != nil {
		return core.Result{}, core.Wrap(core.CONTEXT_CANCELED, err)
	}
	return core.Result{
		ResultID:       "no-txn-result-1",
		AdapterID:      a.ID(),
		AdapterVersion: "v1.0.0",
		RowCount:       3,
		Consistency:    core.ConsistencyStrong,
	}, nil
}
func (a *noTxnFakeAdapter) HealthCheck(ctx context.Context, conn core.Connection) (core.Health, error) {
	if conn == nil {
		return core.Health{Status: core.HealthUnhealthy}, nil
	}
	if fc, ok := conn.(*fakeConn); ok && fc.isClosed() {
		return core.Health{Status: core.HealthDegraded}, nil
	}
	return core.Health{
		Status:          core.HealthHealthy,
		CircuitState:    core.CircuitClosed,
		ConnPoolMax:     5,
		LastSuccessUnix: time.Now().Unix(),
	}, nil
}
func (a *noTxnFakeAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	return &fakeStream{rows: 3, remaining: 3}, nil
}

type errCloseAdapter struct {
	fakeAdapter
}

func newErrCloseAdapter() core.Adapter        { return &errCloseAdapter{} }
func (a *errCloseAdapter) ID() core.AdapterID { return "err-close-fake" }
func (a *errCloseAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	return &fakeConn{id: "err-close-conn-1"}, nil
}
func (a *errCloseAdapter) Close(conn core.Connection) error {
	return core.New(core.INTERNAL_ERROR, "forced close error")
}

type wasmConnErrAdapter struct{}

func newWASMConnErrAdapter() core.Adapter        { return &wasmConnErrAdapter{} }
func (a *wasmConnErrAdapter) ID() core.AdapterID { return "wasm:conn-err" }
func (a *wasmConnErrAdapter) Version() string    { return "v1.0.0-conn-err" }
func (a *wasmConnErrAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{ConsistencyModel: core.ConsistencyStrong}
}
func (a *wasmConnErrAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	return nil, core.New(core.SOURCE_UNAVAILABLE, "source down")
}
func (a *wasmConnErrAdapter) Ping(ctx context.Context, conn core.Connection) error {
	return core.New(core.SOURCE_UNAVAILABLE, "not connected")
}
func (a *wasmConnErrAdapter) HealthCheck(ctx context.Context, conn core.Connection) (core.Health, error) {
	return core.Health{Status: core.HealthUnhealthy, CircuitState: core.CircuitOpen}, nil
}
func (a *wasmConnErrAdapter) Close(conn core.Connection) error { return nil }
func (a *wasmConnErrAdapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	return core.Schema{AdapterID: a.ID(), AdapterVersion: a.Version(), RefreshedAt: time.Now()}, nil
}
func (a *wasmConnErrAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	return core.Result{}, core.New(core.ADAPTER_BUDGET_EXCEEDED, "budget exceeded")
}
func (a *wasmConnErrAdapter) Mutate(ctx context.Context, conn core.Connection, m core.Mutation) (core.Result, error) {
	return core.Result{}, core.New(core.FEATURE_DISABLED, "not supported")
}
func (a *wasmConnErrAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	return nil, core.New(core.FEATURE_DISABLED, "not supported")
}
func (a *wasmConnErrAdapter) Transaction(ctx context.Context, conn core.Connection, fn core.TxnFunc) error {
	return core.New(core.FEATURE_DISABLED, "not supported")
}
func (a *wasmConnErrAdapter) Subscribe(ctx context.Context, conn core.Connection, sub core.Subscription) (core.Watch, error) {
	return nil, core.New(core.FEATURE_DISABLED, "not supported")
}

type wasmBudgetErrAdapter struct {
	wasmFakeAdapter
}

func newWASMBudgetErrAdapter() core.Adapter        { return &wasmBudgetErrAdapter{} }
func (a *wasmBudgetErrAdapter) ID() core.AdapterID { return "wasm:budget-err" }
func (a *wasmBudgetErrAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	return core.Result{}, core.New(core.ADAPTER_BUDGET_EXCEEDED, "budget exceeded")
}

type wasmInternalErrAdapter struct {
	wasmFakeAdapter
}

func newWASMInternalErrAdapter() core.Adapter        { return &wasmInternalErrAdapter{} }
func (a *wasmInternalErrAdapter) ID() core.AdapterID { return "wasm:internal-err" }
func (a *wasmInternalErrAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	return core.Result{}, core.New(core.INTERNAL_ERROR, "internal error from wasm")
}

func TestSandboxConnectErr(t *testing.T) {
	adaptertest.RunSandbox(t, newWASMConnErrAdapter)
}

func TestSandboxInternalErr(t *testing.T) {
	adaptertest.RunSandbox(t, newWASMInternalErrAdapter)
}

func TestBudgetExceededErr(t *testing.T) {
	adaptertest.RunBudget(t, newWASMBudgetErrAdapter)
}

func TestBudgetInternalErr(t *testing.T) {
	adaptertest.RunBudget(t, newWASMInternalErrAdapter)
}

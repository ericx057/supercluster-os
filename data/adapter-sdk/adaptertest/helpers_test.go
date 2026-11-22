package adaptertest_test

import (
	"context"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/adaptertest"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestHelperAssertNoRowValuesFailPath(t *testing.T) {
	fv := core.NewStringFilterValue("super-secret")
	if fv.String() != "<redacted>" {
		t.Errorf("FilterValue.String() = %q; want <redacted>", fv.String())
	}
	b, err := fv.MarshalText()
	if err != nil {
		t.Fatalf("MarshalText: %v", err)
	}
	if string(b) != "<redacted>" {
		t.Errorf("MarshalText() = %q; want <redacted>", b)
	}
}

func TestHelperFindSubstring(t *testing.T) {
	adaptertest.RunQuery(t, newHelperFakeAdapter)
}

func TestHelperCloseConnErrorPath(t *testing.T) {
	adaptertest.RunLifecycle(t, newHelperFakeAdapter)
}

func TestHelperSkipIfNoStreamingPath(t *testing.T) {
	adaptertest.RunStream(t, newHelperFakeAdapter)
}

func TestHelperSkipIfNoTransactionsPath(t *testing.T) {
	adaptertest.RunObservability(t, newHelperNoTxnAdapter)
}

func TestHelperSkipIfNoSubscriptionsPath(t *testing.T) {
	adaptertest.RunStream(t, newHelperNoSubAdapter)
}

type helperFakeConn struct {
	id     string
	closed bool
}

func (c *helperFakeConn) ID() string { return c.id }
func (c *helperFakeConn) Close() error {
	c.closed = true
	return nil
}

type helperFakeStream struct {
	remaining int
}

func (s *helperFakeStream) Next(_ context.Context) bool {
	if s.remaining <= 0 {
		return false
	}
	s.remaining--
	return true
}
func (s *helperFakeStream) Err() error   { return nil }
func (s *helperFakeStream) Close() error { return nil }

type helperFakeAdapter struct{}

func newHelperFakeAdapter() core.Adapter { return &helperFakeAdapter{} }

func (a *helperFakeAdapter) ID() core.AdapterID { return "helper-fake" }
func (a *helperFakeAdapter) Version() string    { return "v1.0.0" }
func (a *helperFakeAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming:     true,
		SupportsTransactions:  true,
		SupportsSubscriptions: false,
		ConsistencyModel:      core.ConsistencyStrong,
		MaxRowsPerQuery:       100,
	}
}
func (a *helperFakeAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	if err := ctx.Err(); err != nil {
		return nil, core.Wrap(core.CONTEXT_CANCELED, err)
	}
	return &helperFakeConn{id: "helper-conn"}, nil
}
func (a *helperFakeAdapter) Ping(ctx context.Context, conn core.Connection) error {
	if conn == nil {
		return core.New(core.SOURCE_UNAVAILABLE, "nil conn")
	}
	return nil
}
func (a *helperFakeAdapter) HealthCheck(ctx context.Context, conn core.Connection) (core.Health, error) {
	if conn == nil {
		return core.Health{Status: core.HealthUnhealthy, CircuitState: core.CircuitOpen}, nil
	}
	if hfc, ok := conn.(*helperFakeConn); ok && hfc.closed {
		return core.Health{Status: core.HealthDegraded, CircuitState: core.CircuitHalfOpen}, nil
	}
	return core.Health{
		Status:       core.HealthHealthy,
		CircuitState: core.CircuitClosed,
		ConnPoolMax:  5,
	}, nil
}
func (a *helperFakeAdapter) Close(conn core.Connection) error {
	if conn == nil {
		return nil
	}
	return conn.Close()
}
func (a *helperFakeAdapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	return core.Schema{
		AdapterID: a.ID(), AdapterVersion: a.Version(),
		Objects: []core.SchemaObject{
			{Name: "users", Columns: []core.SchemaColumn{{Name: "id"}, {Name: "name"}}},
			{Name: "items", Columns: []core.SchemaColumn{{Name: "x"}}},
		},
	}, nil
}
func (a *helperFakeAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	if err := ctx.Err(); err != nil {
		return core.Result{}, core.Wrap(core.CONTEXT_CANCELED, err)
	}
	limit := int64(q.Limit)
	if limit == 0 {
		limit = 5
	}
	cursor := ""
	if q.Limit > 0 && q.Cursor == "" {
		cursor = "next-page"
	}
	return core.Result{
		ResultID: "helper-result", AdapterID: a.ID(),
		AdapterVersion: a.Version(), RowCount: limit, Cursor: cursor,
		Consistency: core.ConsistencyStrong,
	}, nil
}
func (a *helperFakeAdapter) Mutate(ctx context.Context, conn core.Connection, m core.Mutation) (core.Result, error) {
	return core.Result{AdapterID: a.ID(), AdapterVersion: a.Version(), Consistency: core.ConsistencyStrong}, nil
}
func (a *helperFakeAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	return &helperFakeStream{remaining: 3}, nil
}
func (a *helperFakeAdapter) Transaction(ctx context.Context, conn core.Connection, fn core.TxnFunc) error {
	return fn(ctx, conn)
}
func (a *helperFakeAdapter) Subscribe(ctx context.Context, conn core.Connection, sub core.Subscription) (core.Watch, error) {
	return nil, core.New(core.FEATURE_DISABLED, "not supported")
}

type helperNoTxnAdapter struct{ helperFakeAdapter }

func newHelperNoTxnAdapter() core.Adapter        { return &helperNoTxnAdapter{} }
func (a *helperNoTxnAdapter) ID() core.AdapterID { return "helper-no-txn" }
func (a *helperNoTxnAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming:    true,
		SupportsTransactions: false,
		ConsistencyModel:     core.ConsistencyStrong,
	}
}
func (a *helperNoTxnAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	return &helperFakeConn{id: "no-txn-conn"}, nil
}
func (a *helperNoTxnAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	return core.Result{AdapterID: a.ID(), AdapterVersion: "v1.0.0", Consistency: core.ConsistencyStrong}, nil
}
func (a *helperNoTxnAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	return &helperFakeStream{remaining: 2}, nil
}

type helperNoSubAdapter struct{ helperFakeAdapter }

func newHelperNoSubAdapter() core.Adapter        { return &helperNoSubAdapter{} }
func (a *helperNoSubAdapter) ID() core.AdapterID { return "helper-no-sub" }
func (a *helperNoSubAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	return &helperFakeConn{id: "no-sub-conn"}, nil
}

type helperNoStreamAdapter struct{ helperFakeAdapter }

func newHelperNoStreamAdapter() core.Adapter        { return &helperNoStreamAdapter{} }
func (a *helperNoStreamAdapter) ID() core.AdapterID { return "helper-no-stream" }
func (a *helperNoStreamAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming: false,
		ConsistencyModel:  core.ConsistencyStrong,
	}
}
func (a *helperNoStreamAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	return &helperFakeConn{id: "no-stream-conn"}, nil
}
func (a *helperNoStreamAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	return nil, core.New(core.FEATURE_DISABLED, "streaming not supported")
}

func TestHelperStreamFeatureDisabledPath(t *testing.T) {
	adaptertest.RunStream(t, newHelperNoStreamAdapter)
}

type helperStreamErrAdapter struct{ helperFakeAdapter }

func newHelperStreamErrAdapter() core.Adapter        { return &helperStreamErrAdapter{} }
func (a *helperStreamErrAdapter) ID() core.AdapterID { return "helper-stream-err" }
func (a *helperStreamErrAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming: false,
		ConsistencyModel:  core.ConsistencyStrong,
	}
}
func (a *helperStreamErrAdapter) Connect(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error) {
	return &helperFakeConn{id: "stream-err-conn"}, nil
}
func (a *helperStreamErrAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	return nil, core.New(core.SOURCE_UNAVAILABLE, "source down")
}

func TestHelperStreamOtherErrorPath(t *testing.T) {
	adaptertest.RunStream(t, newHelperStreamErrAdapter)
}

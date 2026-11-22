package snowflake

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func policyGateWithNilSvc() *policy.Gate {
	return policy.NewGate(nil)
}

func TestAcquireSnConn_NilRejected(t *testing.T) {
	if _, err := acquireSnConn(nil); err == nil {
		t.Errorf("nil conn must be rejected")
	}
}

type fakeForeignConn struct{}

func (fakeForeignConn) ID() string     { return "x" }
func (fakeForeignConn) Close() error   { return nil }
func (fakeForeignConn) Tenant() string { return "" }

func TestAcquireSnConn_ForeignRejected(t *testing.T) {
	_, err := acquireSnConn(fakeForeignConn{})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INTERNAL_ERROR {
		t.Errorf("got %v, want INTERNAL_ERROR", err)
	}
}

func TestClose_ForeignRejected(t *testing.T) {
	a := &SnowflakeAdapter{}
	err := a.Close(fakeForeignConn{})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Errorf("got %v, want INVALID_QUERY", err)
	}
}

func TestPing_NilConnRejected(t *testing.T) {
	a := &SnowflakeAdapter{}
	if err := a.Ping(context.Background(), nil); err == nil {
		t.Errorf("nil conn must be rejected")
	}
}

func TestHealthCheck_NilConnRejected(t *testing.T) {
	a := &SnowflakeAdapter{}
	_, err := a.HealthCheck(context.Background(), nil)
	if err == nil {
		t.Errorf("nil conn must be rejected")
	}
}

func TestSnConnection_Methods(t *testing.T) {
	c := &snConnection{id: "x"}
	if c.ID() != "x" {
		t.Errorf("ID = %q", c.ID())
	}
	if err := c.Close(); err != nil {
		t.Errorf("first close: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Errorf("second close: %v", err)
	}
}

func TestDriverChunkFetcher_RejectsForeignHandle(t *testing.T) {
	type otherHandle struct{ base.JobHandle }
	f := &driverChunkFetcher{driver: &quickFakeDriver{}}
	_, err := f.Fetch(context.Background(), otherHandle{}, "")
	if err == nil {
		t.Errorf("expected foreign-handle rejection")
	}
}

func TestDriverChunkFetcher_PropagatesDriverError(t *testing.T) {
	drv := &errDriver{}
	f := &driverChunkFetcher{driver: drv}
	_, err := f.Fetch(context.Background(), JobHandle{QueryID: "q"}, "")
	if err == nil {
		t.Errorf("expected driver error")
	}
}

type errDriver struct{ quickFakeDriver }

func (errDriver) FetchChunk(_ context.Context, _ JobHandle, _ string) (base.Chunk, error) {
	return base.Chunk{}, errors.New("chunk boom")
}

func TestToBaseQuery_EmptyCursorRejected(t *testing.T) {
	_, err := toBaseQuery(core.Query{})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Errorf("got %v, want INVALID_QUERY", err)
	}
}

func TestToBaseQuery_WithParameters(t *testing.T) {
	q := core.Query{
		Cursor: "SELECT $1",
		Parameters: map[string]core.FilterValue{
			"p": core.NewStringFilterValue("v"),
		},
	}
	bq, err := toBaseQuery(q)
	if err != nil {
		t.Fatalf("toBaseQuery: %v", err)
	}
	if len(bq.Parameters) != 1 {
		t.Errorf("Parameters = %d, want 1", len(bq.Parameters))
	}
	if bq.Parameters[0].Name != "p" {
		t.Errorf("Parameters[0].Name = %q", bq.Parameters[0].Name)
	}
}

func TestDrainJob_DoneImmediate(t *testing.T) {
	rows, bytes, err := drainJob(context.Background(), JobHandle{QueryID: "q"}, doneFetcher{}, 0, core.FilterDoc{})
	if err != nil {
		t.Errorf("err = %v", err)
	}
	if rows != 0 || bytes != 0 {
		t.Errorf("got rows=%d bytes=%d", rows, bytes)
	}
}

type doneFetcher struct{}

func (doneFetcher) Fetch(_ context.Context, _ base.JobHandle, _ string) (base.Chunk, error) {
	return base.Chunk{Done: true}, nil
}

func TestCostEstimator_DeadlinePropagated(t *testing.T) {
	fd := &fakeDriver{estResp: CreditsEstimate{CreditsApprox: 0.1}}
	cfg := Config{Warehouse: "w", Role: "r", Database: "d", Schema: "s"}
	c, err := newCostEstimator(fd, cfg)
	if err != nil {
		t.Fatalf("newCostEstimator: %v", err)
	}
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(time.Second))
	defer cancel()
	if _, err := c.Estimate(ctx, base.Query{SQL: "SELECT 1"}); err != nil {
		t.Errorf("estimate: %v", err)
	}
}

func TestTranslateOrWrap_NilReturnsNil(t *testing.T) {
	if got := translateOrWrap("x", nil); got != nil {
		t.Errorf("got %v, want nil", got)
	}
}

func TestRunGate_NonNilGateNoService_DeniesWithError(t *testing.T) {
	a := &SnowflakeAdapter{gate: policyGateWithNilSvc()}
	allow, _, err := a.runGate(context.Background(), policy.VerbRead, "", "tbl", nil, nil, 0)
	if allow {
		t.Errorf("allow = true, want false (nil-svc gate fails closed)")
	}
	if err == nil {
		t.Fatalf("want *core.Error from deny path")
	}
}

func TestAdapterQuery_RunQueryErrorTranslated(t *testing.T) {
	a := newInPkgAdapter(t)
	estErrDrv := &estErrDriver{err: errors.New("est failed")}
	a.cost.driver = estErrDrv
	conn, _ := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t", SourceID: "s", AdapterID: "snowflake"})
	_, err := a.Query(context.Background(), conn, core.Query{Cursor: "SELECT 1"})
	if err == nil {
		t.Fatalf("expected RunQuery error")
	}
}

type estErrDriver struct {
	quickFakeDriver
	err error
}

func (e *estErrDriver) EstimateCredits(_ context.Context, _ SubmitRequest) (CreditsEstimate, error) {
	return CreditsEstimate{}, e.err
}

type rowFilterFakeDriver struct {
	quickFakeDriver
	chunk base.Chunk
}

func (d *rowFilterFakeDriver) FetchChunk(_ context.Context, _ JobHandle, _ string) (base.Chunk, error) {
	return d.chunk, nil
}

func newRowFilterTestAdapter(t *testing.T, drv Driver, opts ...AdapterOption) *SnowflakeAdapter {
	t.Helper()
	b, err := base.NewBaseAdapter("snowflake",
		base.WithObserver(&inPkgObserver{}),
		base.WithSandbox(inPkgSandbox{}),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	cfg := Config{
		Account: "acme", User: "u", Warehouse: "w", Role: "r",
		Database: "d", Schema: "s",
		Auth: AuthOAuth, OAuthTokenSource: "env://T",
		DefaultQueryTimeout: 30 * time.Second,
	}
	a, err := NewAdapter(b, drv, cfg, opts...)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	return a
}

func twoTenantChunk() base.Chunk {
	return base.Chunk{
		Columns: []string{"tenant_id", "name"},
		Rows: []core.Row{
			{Values: []any{"acme", "Alice"}},
			{Values: []any{"other", "Bob"}},
			{Values: []any{"acme", "Carol"}},
			{Values: []any{"other", "Dave"}},
		},
		Done: true,
	}
}

func TestAdapterQuery_RowFilterEnforcesPostFetch(t *testing.T) {
	svc := snowflakeBuildRowFilterService(t)
	caller := policy.Caller{AgentID: "agent-1", Role: "reader", TenantID: "acme"}
	drv := &rowFilterFakeDriver{chunk: twoTenantChunk()}
	a := newRowFilterTestAdapter(t, drv,
		WithPolicyGate(policy.NewGate(svc)),
		WithPolicyService(svc),
		WithPolicyCaller(caller),
		WithPolicySource("sf_prod"),
	)
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "acme", SourceID: "sf_prod", AdapterID: "snowflake"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	res, err := a.Query(context.Background(), conn, core.Query{Target: "accounts", Projection: []string{"tenant_id", "name"}})
	if err != nil {
		t.Fatalf("Query: unexpected error: %v", err)
	}
	if res.RowCount != 2 {
		t.Errorf("RowCount = %d, want 2 (only tenant_id='acme' rows)", res.RowCount)
	}
}

func TestAdapterQuery_RowFilterMissingColumn_FailsClosed(t *testing.T) {
	svc := snowflakeBuildRowFilterService(t)
	caller := policy.Caller{AgentID: "agent-1", Role: "reader", TenantID: "acme"}
	drv := &rowFilterFakeDriver{chunk: base.Chunk{
		Columns: []string{"name"},
		Rows:    []core.Row{{Values: []any{"Alice"}}, {Values: []any{"Bob"}}},
		Done:    true,
	}}
	a := newRowFilterTestAdapter(t, drv,
		WithPolicyGate(policy.NewGate(svc)),
		WithPolicyService(svc),
		WithPolicyCaller(caller),
		WithPolicySource("sf_prod"),
	)
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "acme", SourceID: "sf_prod", AdapterID: "snowflake"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_, err = a.Query(context.Background(), conn, core.Query{Target: "accounts", Projection: []string{"name"}})
	if err == nil {
		t.Fatal("Query: expected INVALID_QUERY (row_filter column missing), got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Errorf("Query: got %v, want INVALID_QUERY", err)
	}
}

func snowflakeBuildRowFilterService(t *testing.T) *policy.Service {
	t.Helper()
	return snowflakeBuildService(t, `
schema_version: 1
agents:
  reader:
    sources:
      sf_prod:
        operations:
          - verb: read
            tables: [accounts]
            row_filter: "row['tenant_id'] == 'acme'"
`)
}

func snowflakeBuildService(t *testing.T, yaml string) *policy.Service {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	env, err := policy.NewCELEnvironment(policy.WithCELTimeout(5 * time.Second))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	pol, err := policy.Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	pol = pol.AssignRuleIDs()
	bundle := policy.NewBundleFromPolicy("acme", pol, []byte(yaml), "v1")
	eng, err := policy.NewEngine(bundle, policy.WithCELEnv(env))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	reg := policy.NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	svc, err := policy.NewService(
		policy.WithServiceEngine(eng),
		policy.WithServiceKeyRegistry(reg),
		policy.WithServiceActiveKey("op-1"),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	canon, err := policy.Canonicalise([]byte(yaml))
	if err != nil {
		t.Fatalf("Canonicalise: %v", err)
	}
	sig := policy.Sign(canon, priv)
	if _, err := svc.Publish(context.Background(), canon, sig, "op-1", "acme", "reader", "v1", "test@op"); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	return svc
}

func TestAdapterPing_HappyPath(t *testing.T) {
	a := newInPkgAdapter(t)
	conn, _ := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t", SourceID: "s", AdapterID: "snowflake"})
	if err := a.Ping(context.Background(), conn); err != nil {
		t.Errorf("Ping: %v", err)
	}
}

func TestAdapterHealthCheck_ClosedConn(t *testing.T) {
	a := newInPkgAdapter(t)
	conn, _ := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t", SourceID: "s", AdapterID: "snowflake"})
	_ = a.Close(conn)
	_, err := a.HealthCheck(context.Background(), conn)
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("got %v, want SOURCE_UNAVAILABLE", err)
	}
}

func TestValidateAuth_NotReadable(t *testing.T) {
	t.Skip("os.Stat permission-error path requires platform fixture")
}

func TestAdapterQuery_PolicyGateDenyReturnsError(t *testing.T) {
	a := newInPkgAdapter(t, WithPolicyGate(policyGateWithNilSvc()))
	conn, _ := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t", SourceID: "s", AdapterID: "snowflake"})
	_, err := a.Query(context.Background(), conn, core.Query{Target: "accounts"})
	if err == nil {
		t.Fatalf("expected gate deny")
	}
}

func TestTranslateOrWrap_GenericErrorFallback(t *testing.T) {
	err := translateOrWrap("stage", errors.New("unknown"))
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INTERNAL_ERROR {
		t.Errorf("got %v, want INTERNAL_ERROR", err)
	}
}

func TestNewAdapter_PolicySourceExplicit(t *testing.T) {
	a := newInPkgAdapter(t, WithPolicySource("explicit_src"))
	if a.ops.source != "explicit_src" {
		t.Errorf("ops.source = %q, want 'explicit_src'", a.ops.source)
	}
}

func TestQueryFilterKeys_EmptyChildrenIgnored(t *testing.T) {
	q := core.Query{Filter: core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpAnd}}}
	if got := queryFilterKeys(q); got != nil {
		t.Errorf("got %v, want nil for empty composite filter", got)
	}
}

func TestResolveDirectives_EmptyServiceReturnsEmpty(t *testing.T) {
	reg := policy.NewInMemoryKeyRegistry()
	svc, err := policy.NewService(policy.WithServiceKeyRegistry(reg))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	caller := policy.Caller{TenantID: "unknown_tenant", Role: "reader"}
	got, err := resolveDirectives(svc, caller, policy.Operation{Verb: policy.VerbRead})
	if got.RowFilter.Root.Op != core.FilterOpUnspecified || got.CostCaps != nil || len(got.RedactColumns) != 0 {
		t.Errorf("got %+v, want empty", got)
	}
	if err != nil {
		t.Errorf("err = %v, want nil", err)
	}
}

func TestNewAdapter_OptionsAppliedInOrder(t *testing.T) {
	b, err := base.NewBaseAdapter("snowflake",
		base.WithObserver(&inPkgObserver{}),
		base.WithSandbox(inPkgSandbox{}),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	cfg := Config{
		Account: "a", User: "u", Warehouse: "w", Role: "r",
		Database: "d", Schema: "s",
		Auth: AuthOAuth, OAuthTokenSource: "env://T",
	}
	obs1 := &inPkgObserver{}
	obs2 := &inPkgObserver{}
	a, err := NewAdapter(b, &quickFakeDriver{}, cfg,
		WithObserver(obs1),
		WithObserver(obs2),
	)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	a.ops.probe.NotifyResume(context.Background(), "src", "wh")
	if len(obs1.ops) != 0 {
		t.Errorf("obs1 received emit; last option should win")
	}
	if len(obs2.ops) != 1 {
		t.Errorf("obs2 emits = %d, want 1 (last option wins)", len(obs2.ops))
	}
}

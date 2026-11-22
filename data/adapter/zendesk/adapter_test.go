package zendesk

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

type noopObserver struct{}

func (o *noopObserver) RecordOp(context.Context, base.OpInfo) {}
func (o *noopObserver) Log(context.Context, base.LogLevel, string, map[string]string) {
}
func (o *noopObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, base.SpanCloser) {
	return ctx, base.SpanCloserFunc(func() {})
}

type noopSandbox struct{}

func (s *noopSandbox) Run(ctx context.Context, _ base.Budget, fn func(context.Context) error) error {
	return fn(ctx)
}

const policyAllowYAML = `
schema_version: 1
agents:
  zendesk_reader:
    sources:
      zendesk:
        operations:
          - verb: read
            tables: "*"
          - verb: introspect
            tables: "*"
`

type zendeskNopConsole struct{}

func (zendeskNopConsole) Submit(_ context.Context, _ policy.ApprovalSubmission) (string, error) {
	return "appr_nop", nil
}
func (zendeskNopConsole) Decide(_ context.Context, _, _, _, _ string) error { return nil }
func (zendeskNopConsole) DecideResolved(_ context.Context, _, _ string, _ policy.Resolution) error {
	return nil
}
func (zendeskNopConsole) SweepExpired(_ context.Context) (int, error) { return 0, nil }

type zendeskNopSink struct{}

func (zendeskNopSink) OnDecision(_ context.Context, _ policy.PolicyDecisionEvent) error { return nil }

func testPolicyGate(t *testing.T) (*policy.Gate, *policy.Service, policy.Caller) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	env, err := policy.NewCELEnvironment(policy.WithCELTimeout(5 * time.Second))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	clk := policy.NewFakeClock(time.Date(2026, 7, 17, 12, 0, 0, 0, time.UTC))
	pol, err := policy.Parse([]byte(policyAllowYAML))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	bundle := policy.NewBundleFromPolicy("acme", pol.AssignRuleIDs(), []byte(policyAllowYAML), "v1")
	eng, err := policy.NewEngine(bundle, policy.WithCELEnv(env), policy.WithEngineClock(clk))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	reg := policy.NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	svc, err := policy.NewService(
		policy.WithServiceEngine(eng),
		policy.WithServiceKeyRegistry(reg),
		policy.WithServiceActiveKey("op-1"),
		policy.WithServiceApprovals(policy.NewApprovalBridge(zendeskNopConsole{}, clk)),
		policy.WithServiceAuditor(policy.NewAuditor(zendeskNopSink{}, nil, nil, nil, clk)),
		policy.WithServiceClock(clk),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	canon, err := policy.Canonicalise([]byte(policyAllowYAML))
	if err != nil {
		t.Fatalf("Canonicalise: %v", err)
	}
	sig := policy.Sign(canon, priv)
	if _, err := svc.Publish(context.Background(), canon, sig, "op-1", "acme", "zendesk_reader", "v1", "test@op"); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	caller := policy.Caller{AgentID: "zendesk-test", Role: "zendesk_reader", TenantID: "acme"}
	return policy.NewGate(svc), svc, caller
}

func newTestAdapter(t *testing.T) *ZendeskAdapter {
	t.Helper()
	gate, svc, caller := testPolicyGate(t)
	a, err := New(
		WithPostgresDriver(fakePgDriver{}),
		WithObserver(&noopObserver{}),
		WithSandbox(&noopSandbox{}),
		WithPolicyGate(gate),
		WithPolicyService(svc),
		WithPolicyCaller(caller),
		WithPolicySource("zendesk"),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return a
}

func TestZendeskRequiresPolicyGate(t *testing.T) {
	_, err := New(
		WithPostgresDriver(fakePgDriver{}),
		WithObserver(&noopObserver{}),
		WithSandbox(&noopSandbox{}),
	)
	if err == nil {
		t.Fatal("constructed without a policy gate; an ungoverned wrapper must fail closed")
	}
}

func testConfig() core.ConnectionConfig {
	return core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "zd",
		AdapterID: "zendesk",
		Options:   map[string]string{"host": "db.internal", "database": "proj", "port": "5432", "sslmode": "require"},
	}
}

func TestNew_RequiresDriverObserverSandbox(t *testing.T) {
	if _, err := New(WithObserver(&noopObserver{}), WithSandbox(&noopSandbox{})); err == nil {
		t.Fatal("want error without WithPostgresDriver")
	}
	if _, err := New(WithPostgresDriver(fakePgDriver{}), WithSandbox(&noopSandbox{})); err == nil {
		t.Fatal("want error without WithObserver")
	}
	if _, err := New(WithPostgresDriver(fakePgDriver{}), WithObserver(&noopObserver{})); err == nil {
		t.Fatal("want error without WithSandbox")
	}
}

func TestZendesk_CapabilitiesAreReadOnly(t *testing.T) {
	caps := newTestAdapter(t).Capabilities()
	if !caps.SupportsStreaming {
		t.Fatal("want SupportsStreaming true")
	}
	if caps.SupportsTransactions || caps.SupportsSubscriptions || caps.SupportsSchemaWrite {
		t.Fatalf("want all write/subscribe caps false, got %+v", caps)
	}
}

func mustConnect(t *testing.T, a *ZendeskAdapter) core.Connection {
	t.Helper()
	conn, err := a.Connect(context.Background(), testConfig())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = a.Close(conn) })
	return conn
}

func TestZendesk_WritesAreFeatureDisabled(t *testing.T) {
	a := newTestAdapter(t)
	conn := mustConnect(t, a)
	ctx := context.Background()

	_, mErr := a.Mutate(ctx, conn, core.Mutation{Target: "zendesk_tickets"})
	assertFeatureDisabled(t, "Mutate", mErr)

	tErr := a.Transaction(ctx, conn, func(context.Context, core.Connection) error { return nil })
	assertFeatureDisabled(t, "Transaction", tErr)

	_, sErr := a.Subscribe(ctx, conn, core.Subscription{Target: "zendesk_tickets"})
	assertFeatureDisabled(t, "Subscribe", sErr)
}

func assertFeatureDisabled(t *testing.T, op string, err error) {
	t.Helper()
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.FEATURE_DISABLED {
		t.Fatalf("%s err = %v, want FEATURE_DISABLED", op, err)
	}
}

func TestZendesk_QueryDelegatesToProjection(t *testing.T) {
	a := newTestAdapter(t)
	conn := mustConnect(t, a)
	_, err := a.Query(context.Background(), conn, core.Query{
		Source: "zd", Operation: core.OperationSelect, Target: "zendesk_tickets",
	})
	if err != nil {
		t.Fatalf("Query delegated err: %v", err)
	}
}

func TestZendesk_UnknownTargetSurfacesNotFound(t *testing.T) {
	a := newTestAdapter(t)
	conn := mustConnect(t, a)
	_, err := a.Query(context.Background(), conn, core.Query{
		Source: "zd", Operation: core.OperationSelect, Target: "missing",
	})
	if err == nil {
		t.Fatal("want canonical error for unknown target")
	}
}

func TestZendesk_ConnTypeMismatchIsRejected(t *testing.T) {
	a := newTestAdapter(t)
	_, err := a.Query(context.Background(), &wrongConn{}, core.Query{Target: "zendesk_tickets"})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY on wrong conn type, got %v", err)
	}
}

type wrongConn struct{}

func (wrongConn) ID() string   { return "wrong" }
func (wrongConn) Close() error { return nil }

func TestZendesk_IDAndVersion(t *testing.T) {
	a := newTestAdapter(t)
	if a.ID() != "zendesk" {
		t.Fatalf("ID = %q, want zendesk", a.ID())
	}
	if a.Version() != defaultAdapterVersion {
		t.Fatalf("Version = %q, want %q", a.Version(), defaultAdapterVersion)
	}
}

func TestZendesk_StreamAndIntrospectDelegate(t *testing.T) {
	a := newTestAdapter(t)
	conn := mustConnect(t, a)
	ctx := context.Background()

	stream, err := a.Stream(ctx, conn, core.Query{Source: "zd", Operation: core.OperationSelect, Target: "zendesk_tickets"})
	if err != nil {
		t.Fatalf("Stream delegate err: %v", err)
	}
	if _, ok := stream.(core.RowReader); !ok {
		t.Fatalf("%T does not implement core.RowReader", stream)
	}
	for stream.Next(ctx) {
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("stream Close: %v", err)
	}

	if _, err := a.Introspect(ctx, conn); err != nil {
		t.Fatalf("Introspect delegate err: %v", err)
	}
}

func TestZendesk_PingHealthDelegateAndCloseNil(t *testing.T) {
	a := newTestAdapter(t)
	conn := mustConnect(t, a)
	ctx := context.Background()
	if err := a.Ping(ctx, conn); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if _, err := a.HealthCheck(ctx, conn); err != nil {
		t.Fatalf("HealthCheck: %v", err)
	}
	if err := a.Close(nil); err != nil {
		t.Fatalf("Close(nil) = %v, want nil", err)
	}
}

func TestZendesk_NonQueryMethodsRejectWrongConn(t *testing.T) {
	a := newTestAdapter(t)
	ctx := context.Background()
	if _, err := a.Stream(ctx, &wrongConn{}, core.Query{}); err == nil {
		t.Fatal("Stream: want error on wrong conn")
	}
	if _, err := a.Introspect(ctx, &wrongConn{}); err == nil {
		t.Fatal("Introspect: want error on wrong conn")
	}
	if err := a.Ping(ctx, &wrongConn{}); err == nil {
		t.Fatal("Ping: want error on wrong conn")
	}
	if _, err := a.HealthCheck(ctx, &wrongConn{}); err == nil {
		t.Fatal("HealthCheck: want error on wrong conn")
	}
}

func TestZendesk_ConnectErrorPaths(t *testing.T) {
	a := newTestAdapter(t)
	ctx := context.Background()
	_, err := a.Connect(ctx, core.ConnectionConfig{Tenant: "t1", SourceID: "s", Options: map[string]string{"database": "d", "port": "5432"}})
	if err == nil {
		t.Fatal("want error when projection host is missing")
	}
	_, err = a.Connect(ctx, core.ConnectionConfig{Tenant: "", SourceID: "s", Options: map[string]string{"host": "h", "database": "d", "port": "5432"}})
	if err == nil {
		t.Fatal("want error when tenant is empty")
	}
}

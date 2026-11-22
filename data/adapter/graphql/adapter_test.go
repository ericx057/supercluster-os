package graphql

import (
	"context"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type noopObserver struct{}

func (noopObserver) RecordOp(_ context.Context, _ base.OpInfo) {}
func (noopObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, base.SpanCloser) {
	return ctx, base.SpanCloserFunc(func() {})
}
func (noopObserver) Log(_ context.Context, _ base.LogLevel, _ string, _ map[string]string) {}

type noopSandbox struct{}

func (noopSandbox) Run(ctx context.Context, _ base.Budget, fn func(context.Context) error) error {
	return fn(ctx)
}

type recordingBus struct {
	subscribes int
	closed     int
}

type recordingWatch struct {
	owner *recordingBus
}

func (w *recordingWatch) Close() error {
	w.owner.closed++
	return nil
}

func (b *recordingBus) Subscribe(_ context.Context, _ Topic) (core.Watch, error) {
	b.subscribes++
	return &recordingWatch{owner: b}, nil
}

const defaultOpsJSON = `[
  {
    "name": "GetItem",
    "kind": "query",
    "document": "query GetItem($id: ID!) { item(id: $id) { id name } }",
    "variables": {"id": {"type": "ID!", "required": true}}
  },
  {
    "name": "AddItem",
    "kind": "mutation",
    "document": "mutation AddItem($name: String!) { addItem(name: $name) { id } }",
    "variables": {"name": {"type": "String!", "required": true}}
  },
  {
    "name": "WatchItems",
    "kind": "subscription",
    "document": "subscription WatchItems { itemAdded { id } }"
  }
]`

func newGraphqlAdapter(t *testing.T, driver HttpDriver, busOpts ...EventBus) *GraphqlAdapter {
	t.Helper()
	opts := []Option{
		WithDriver(driver),
		WithObserver(noopObserver{}),
		WithSandbox(noopSandbox{}),
		WithAdapterVersion("graphql-test"),
	}
	for _, b := range busOpts {
		opts = append(opts, WithEventBus(b))
	}
	a, err := New(opts...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return a
}

func newConnConfig(extra map[string]string) core.ConnectionConfig {
	opts := map[string]string{
		"endpoint":      "https://gql.example.test/graphql",
		"allowed_hosts": "gql.example.test",
		"auth":          "bearer",
		"auth_token":    "tk",
		"operations":    defaultOpsJSON,
	}
	for k, v := range extra {
		opts[k] = v
	}
	return core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "src-1",
		AdapterID: "graphql",
		Options:   opts,
	}
}

func TestGraphqlAdapter_New_RequiresDriver(t *testing.T) {
	_, err := New(WithObserver(noopObserver{}), WithSandbox(noopSandbox{}))
	if err == nil {
		t.Fatal("expected reject without driver")
	}
}

func TestGraphqlAdapter_New_RequiresObserver(t *testing.T) {
	_, err := New(WithDriver(newFakeDriver()), WithSandbox(noopSandbox{}))
	if err == nil {
		t.Fatal("expected reject without observer")
	}
}

func TestGraphqlAdapter_New_RequiresSandbox(t *testing.T) {
	_, err := New(WithDriver(newFakeDriver()), WithObserver(noopObserver{}))
	if err == nil {
		t.Fatal("expected reject without sandbox")
	}
}

func TestGraphqlAdapter_New_AdapterVersionDefault(t *testing.T) {
	a, err := New(
		WithDriver(newFakeDriver()),
		WithObserver(noopObserver{}),
		WithSandbox(noopSandbox{}),
	)
	if err != nil {
		t.Fatal(err)
	}
	if a.Version() == "" {
		t.Fatal("Version must have a default")
	}
}

func TestGraphqlAdapter_ID_IsGraphql(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	if a.ID() != "graphql" {
		t.Fatalf("id=%q", a.ID())
	}
}

func TestGraphqlAdapter_Version_ReturnsConfiguredVersion(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	if a.Version() != "graphql-test" {
		t.Fatalf("version=%q", a.Version())
	}
}

func TestGraphqlAdapter_Capabilities_NoBus(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	c := a.Capabilities()
	if !c.SupportsStreaming {
		t.Fatal("SupportsStreaming must be true")
	}
	if c.SupportsTransactions {
		t.Fatal("SupportsTransactions must be false")
	}
	if c.SupportsSubscriptions {
		t.Fatal("SupportsSubscriptions must be false without EventBus")
	}
	if c.ConsistencyModel != core.ConsistencyEventual {
		t.Fatalf("ConsistencyModel=%v", c.ConsistencyModel)
	}
}

func TestGraphqlAdapter_Capabilities_WithBus(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver(), &recordingBus{})
	c := a.Capabilities()
	if !c.SupportsSubscriptions {
		t.Fatal("SupportsSubscriptions must be true with EventBus")
	}
}

func TestGraphqlAdapter_Connect_ValidConfigSucceeds(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, err := a.Connect(context.Background(), newConnConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	if conn == nil {
		t.Fatal("nil connection")
	}
	if err := a.Close(conn); err != nil {
		t.Fatal(err)
	}
}

func TestGraphqlAdapter_Connect_RejectsEmptyTenant(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	cfg := newConnConfig(nil)
	cfg.Tenant = ""
	_, err := a.Connect(context.Background(), cfg)
	if err == nil {
		t.Fatal("expected reject")
	}
}

func TestGraphqlAdapter_Connect_RejectsEmptySource(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	cfg := newConnConfig(nil)
	cfg.SourceID = ""
	_, err := a.Connect(context.Background(), cfg)
	if err == nil {
		t.Fatal("expected reject")
	}
}

func TestGraphqlAdapter_Connect_RejectsCanceledContext(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := a.Connect(ctx, newConnConfig(nil))
	if err == nil {
		t.Fatal("expected reject on canceled ctx")
	}
}

func TestGraphqlAdapter_Connect_RejectsBadConfig(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	cfg := core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "s1",
		AdapterID: "graphql",
		Options:   map[string]string{},
	}
	_, err := a.Connect(context.Background(), cfg)
	if err == nil {
		t.Fatal("expected reject on missing endpoint")
	}
}

func TestGraphqlAdapter_Connect_GuardRejectsDeepOperation(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	deep := `[{"name":"Deep","kind":"query","document":"query Deep { a { b { c { d { e { f { g { h { i { j { k { l { m } } } } } } } } } } } } }"}]`
	cfg := newConnConfig(map[string]string{
		"operations": deep,
		"depth_max":  "5",
	})
	_, err := a.Connect(context.Background(), cfg)
	if err == nil {
		t.Fatal("expected reject on depth violation")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.INVALID_QUERY {
		t.Fatalf("err=%v want INVALID_QUERY", err)
	}
}

func TestGraphqlAdapter_Connect_BuildsRegistry(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, err := a.Connect(context.Background(), newConnConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	gc, ok := conn.(*graphqlConnection)
	if !ok {
		t.Fatalf("conn type=%T", conn)
	}
	if gc.registry == nil {
		t.Fatal("registry must be set")
	}
	if _, cerr := gc.registry.Resolve("GetItem"); cerr != nil {
		t.Fatalf("GetItem not registered: %v", cerr)
	}
	_ = a.Close(conn)
}

func TestGraphqlAdapter_Connect_RebindsFamilyPolicies(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, err := a.Connect(context.Background(), newConnConfig(map[string]string{
		"rate_limit_rps": "10",
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close(conn)
	if a.HttpAdapter.AllowList() == nil {
		t.Fatal("AllowList must be rebound")
	}
	if ok, _ := a.HttpAdapter.AllowList().Allows("gql.example.test"); !ok {
		t.Fatal("AllowList must permit configured host")
	}
}

func TestGraphqlAdapter_Close_Idempotent(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, err := a.Connect(context.Background(), newConnConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(conn); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(conn); err != nil {
		t.Fatal("Close not idempotent")
	}
}

func TestGraphqlAdapter_Close_ZeroizesSecrets(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, err := a.Connect(context.Background(), newConnConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	gc := conn.(*graphqlConnection)
	if gc.cfg.Auth.Token == nil || gc.cfg.Auth.Token.Empty() {
		t.Fatal("token must be present before Close")
	}
	if err := a.Close(conn); err != nil {
		t.Fatal(err)
	}
	if !gc.cfg.Auth.Token.Empty() {
		t.Fatal("Close must zeroize secrets")
	}
}

func TestGraphqlAdapter_Close_NilConn(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	if err := a.Close(nil); err != nil {
		t.Fatalf("Close(nil) must be a no-op, got %v", err)
	}
}

func TestGraphqlAdapter_Ping_SucceedsOnOpenConnection(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	if err := a.Ping(context.Background(), conn); err != nil {
		t.Fatalf("ping err: %v", err)
	}
}

func TestGraphqlAdapter_Ping_RejectsClosed(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	_ = a.Close(conn)
	if err := a.Ping(context.Background(), conn); err == nil {
		t.Fatal("Ping on closed conn must fail")
	}
}

func TestGraphqlAdapter_Ping_RejectsWrongConnType(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	if err := a.Ping(context.Background(), wrongConn{}); err == nil {
		t.Fatal("Ping with wrong conn must reject")
	}
}

type wrongConn struct{}

func (wrongConn) ID() string   { return "wrong" }
func (wrongConn) Close() error { return nil }

func TestGraphqlAdapter_HealthCheck_ReportsHealthy(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	h, err := a.HealthCheck(context.Background(), conn)
	if err != nil {
		t.Fatal(err)
	}
	if h.Status != core.HealthHealthy {
		t.Fatalf("status=%v", h.Status)
	}
	if h.Detail["adapter"] != "graphql" {
		t.Fatalf("detail=%v", h.Detail)
	}
}

func TestGraphqlAdapter_Transaction_FeatureDisabled(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	err := a.Transaction(context.Background(), conn, nil)
	if err == nil {
		t.Fatal("Transaction must be disabled")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.FEATURE_DISABLED {
		t.Fatalf("err=%v want FEATURE_DISABLED", err)
	}
}

func TestGraphqlAdapter_ConnectionID_Stable(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn1, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn1)
	conn2, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn2)
	id1, id2 := conn1.ID(), conn2.ID()
	if id1 == id2 {
		t.Fatalf("expected distinct conn ids, got %q == %q", id1, id2)
	}
	if !strings.HasPrefix(id1, "graphql-") || !strings.HasPrefix(id2, "graphql-") {
		t.Fatalf("conn ids should be prefixed: %q / %q", id1, id2)
	}
}

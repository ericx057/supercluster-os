package postgres

import (
	"context"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

var _ core.Adapter = (*PostgresAdapter)(nil)

func makeTestBaseAdapter(t *testing.T) *base.BaseAdapter {
	t.Helper()
	obs := &noopObserver{}
	sb := &noopSandbox{}
	b, err := base.NewBaseAdapter("postgres",
		base.WithObserver(obs),
		base.WithSandbox(sb),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	return b
}

func makeTestAdapter(t *testing.T) *PostgresAdapter {
	t.Helper()
	b := makeTestBaseAdapter(t)
	cfg := PgConfig{
		Host:             "localhost",
		Port:             5432,
		Database:         "testdb",
		StatementTimeout: 30_000_000_000,
	}
	drv := &fakeDriver{}
	a, err := NewPostgresAdapter(b, drv, cfg)
	if err != nil {
		t.Fatalf("NewPostgresAdapter: %v", err)
	}
	return a
}

func TestNewPostgresAdapter_ReturnsNonNil(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t)
	if a == nil {
		t.Fatal("NewPostgresAdapter returned nil")
	}
}

func TestPostgresAdapter_IDReturnsPostgres(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t)
	if a.ID() != "postgres" {
		t.Errorf("ID() = %q, want %q", a.ID(), "postgres")
	}
}

func TestPostgresAdapter_VersionNonEmpty(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t)
	if a.Version() == "" {
		t.Error("Version() returned empty string")
	}
}

func TestPostgresAdapter_CapabilitiesMatchFixed(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t)
	caps := a.Capabilities()
	want := Capabilities()
	if caps.SupportsStreaming != want.SupportsStreaming {
		t.Errorf("SupportsStreaming: got %v, want %v", caps.SupportsStreaming, want.SupportsStreaming)
	}
	if caps.SupportsTransactions != want.SupportsTransactions {
		t.Errorf("SupportsTransactions: got %v, want %v", caps.SupportsTransactions, want.SupportsTransactions)
	}
	if caps.ConsistencyModel != want.ConsistencyModel {
		t.Errorf("ConsistencyModel: got %v, want %v", caps.ConsistencyModel, want.ConsistencyModel)
	}
}

func TestPostgresAdapter_SubscribeReturnsFeatureDisabled(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t)
	conn := &fakeConnection{id: "c1"}
	_, err := a.Subscribe(context.Background(), conn, core.Subscription{Target: "t"})
	if err == nil {
		t.Fatal("Subscribe: expected error, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("Subscribe: expected *core.Error, got %T", err)
	}
	if ce.Code != core.FEATURE_DISABLED {
		t.Errorf("Subscribe: code = %v, want FEATURE_DISABLED", ce.Code)
	}
}

func TestPostgresAdapter_ConnectReturnsCoreConnection(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t)
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "s1",
		AdapterID: "postgres",
	})
	if err != nil {
		t.Fatalf("Connect: unexpected error: %v", err)
	}
	if conn == nil {
		t.Fatal("Connect: returned nil connection")
	}
	if conn.ID() == "" {
		t.Error("Connect: connection ID is empty")
	}
	_ = a.Close(conn)
}

func TestPostgresAdapter_PingSucceeds(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t)
	conn := &fakeConnection{id: "ping-conn"}
	if err := a.Ping(context.Background(), conn); err != nil {
		t.Fatalf("Ping: unexpected error: %v", err)
	}
}

func TestPostgresAdapter_HealthCheckReturnsHealth(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t)
	conn := &fakeConnection{id: "hc-conn"}
	h, err := a.HealthCheck(context.Background(), conn)
	if err != nil {
		t.Fatalf("HealthCheck: unexpected error: %v", err)
	}

	_ = h
}

type noopSandbox struct{}

func (s *noopSandbox) Run(ctx context.Context, _ base.Budget, fn func(context.Context) error) error {
	return fn(ctx)
}

type fakeConnection struct {
	id string
}

func (c *fakeConnection) ID() string   { return c.id }
func (c *fakeConnection) Close() error { return nil }

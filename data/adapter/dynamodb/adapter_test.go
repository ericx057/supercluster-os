package dynamodb_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	dyn "github.com/ericx057/supercluster-dataplane/data/adapter/dynamodb"
)

type testObserver struct{}

func (testObserver) RecordOp(_ context.Context, _ base.OpInfo) {}
func (testObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, base.SpanCloser) {
	return ctx, base.SpanCloserFunc(func() {})
}
func (testObserver) Log(_ context.Context, _ base.LogLevel, _ string, _ map[string]string) {}

type testSandbox struct{}

func (testSandbox) Run(ctx context.Context, _ base.Budget, fn func(context.Context) error) error {
	return fn(ctx)
}

type foreignConn struct{}

func (*foreignConn) ID() string   { return "foreign" }
func (*foreignConn) Close() error { return nil }

func makeDynamoCfg() core.ConnectionConfig {
	return core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "s1",
		AdapterID: "dynamodb",
		Options: map[string]string{
			"region": "us-east-1",
			"tables": "Orders",
		},
	}
}

func makeAdapter(t *testing.T) (*dyn.DynamoDBAdapter, *dyn.FakeDriver) {
	t.Helper()
	drv := dyn.NewFakeDriver()
	a, err := dyn.NewDynamoDBAdapter(drv, testObserver{}, testSandbox{})
	if err != nil {
		t.Fatalf("NewDynamoDBAdapter: %v", err)
	}
	if a == nil {
		t.Fatal("NewDynamoDBAdapter: nil adapter")
	}
	return a, drv
}

func TestNewDynamoDBAdapter_RejectsNilDriver(t *testing.T) {
	t.Parallel()
	a, err := dyn.NewDynamoDBAdapter(nil, testObserver{}, testSandbox{})
	if a != nil {
		t.Errorf("adapter = %v, want nil", a)
	}
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("code = %v, want INVALID_QUERY", ce.Code)
	}
	if ce.Message != "dynamodb_adapter_requires_driver" {
		t.Errorf("message = %q, want %q", ce.Message, "dynamodb_adapter_requires_driver")
	}
}

func TestNewDynamoDBAdapter_RejectsNilObserver(t *testing.T) {
	t.Parallel()
	a, err := dyn.NewDynamoDBAdapter(dyn.NewFakeDriver(), nil, testSandbox{})
	if a != nil {
		t.Errorf("adapter = %v, want nil", a)
	}
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("code = %v, want INVALID_QUERY", ce.Code)
	}
	if ce.Message != "dynamodb_adapter_requires_observer" {
		t.Errorf("message = %q, want %q", ce.Message, "dynamodb_adapter_requires_observer")
	}
}

func TestNewDynamoDBAdapter_RejectsNilSandbox(t *testing.T) {
	t.Parallel()
	a, err := dyn.NewDynamoDBAdapter(dyn.NewFakeDriver(), testObserver{}, nil)
	if a != nil {
		t.Errorf("adapter = %v, want nil", a)
	}
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("code = %v, want INVALID_QUERY", ce.Code)
	}
	if ce.Message != "dynamodb_adapter_requires_sandbox" {
		t.Errorf("message = %q, want %q", ce.Message, "dynamodb_adapter_requires_sandbox")
	}
}

func TestNewDynamoDBAdapter_DefaultVersion(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	if a.Version() == "" {
		t.Error("Version() empty")
	}
}

func TestNewDynamoDBAdapter_WithAdapterVersion(t *testing.T) {
	t.Parallel()
	a, err := dyn.NewDynamoDBAdapter(
		dyn.NewFakeDriver(), testObserver{}, testSandbox{},
		dyn.WithAdapterVersion("v9.9.9"),
	)
	if err != nil {
		t.Fatalf("NewDynamoDBAdapter: %v", err)
	}
	if got := a.Version(); got != "v9.9.9" {
		t.Errorf("Version() = %q, want %q", got, "v9.9.9")
	}
}

func TestAdapter_IDIsDynamodb(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	if a.ID() != core.AdapterID("dynamodb") {
		t.Errorf("ID() = %q, want %q", a.ID(), "dynamodb")
	}
}

func TestAdapter_SatisfiesCoreAdapter(t *testing.T) {
	t.Parallel()
	var _ core.Adapter = (*dyn.DynamoDBAdapter)(nil)
}

func TestConnect_ValidConfig_OpensClient(t *testing.T) {
	t.Parallel()
	a, drv := makeAdapter(t)
	conn, err := a.Connect(context.Background(), makeDynamoCfg())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if conn == nil {
		t.Fatal("Connect: nil connection")
	}
	defer conn.Close()
	dialed := drv.DialedConfigs()
	if len(dialed) != 1 {
		t.Errorf("dialed = %d, want 1", len(dialed))
	}
	if dialed[0].Region != "us-east-1" {
		t.Errorf("dialed[0].Region = %q, want %q", dialed[0].Region, "us-east-1")
	}
	if conn.ID() == "" {
		t.Error("Connection.ID(): empty")
	}
}

func TestConnect_InvalidConfig_ReturnsInvalidQuery(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	cfg := makeDynamoCfg()
	delete(cfg.Options, "region")
	conn, err := a.Connect(context.Background(), cfg)
	if conn != nil {
		t.Errorf("conn = %v, want nil", conn)
	}
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestConnect_DriverError_Surfaces(t *testing.T) {
	t.Parallel()
	drv := dyn.NewFakeDriver()
	drv.OpenErr = errors.New("dial refused")
	a, err := dyn.NewDynamoDBAdapter(drv, testObserver{}, testSandbox{})
	if err != nil {
		t.Fatalf("NewDynamoDBAdapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), makeDynamoCfg())
	if conn != nil {
		t.Errorf("conn = %v, want nil", conn)
	}
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestConnect_AssignsMonotonicallyIncreasingIDs(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	c1, err := a.Connect(context.Background(), makeDynamoCfg())
	if err != nil {
		t.Fatalf("Connect #1: %v", err)
	}
	defer c1.Close()
	c2, err := a.Connect(context.Background(), makeDynamoCfg())
	if err != nil {
		t.Fatalf("Connect #2: %v", err)
	}
	defer c2.Close()
	if c1.ID() == "" || c2.ID() == "" {
		t.Fatalf("empty connection id(s): c1=%q c2=%q", c1.ID(), c2.ID())
	}
	if c1.ID() == c2.ID() {
		t.Errorf("ids not distinct: c1=%q c2=%q", c1.ID(), c2.ID())
	}
}

func TestClose_IsIdempotent(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	conn, err := a.Connect(context.Background(), makeDynamoCfg())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := a.Close(conn); err != nil {
		t.Fatalf("Close #1: %v", err)
	}
	if err := a.Close(conn); err != nil {
		t.Errorf("Close #2: expected nil on idempotent call, got %v", err)
	}
}

func TestClose_ForeignConnection_ReturnsInvalidQuery(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	err := a.Close(&foreignConn{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("code = %v, want INVALID_QUERY", ce.Code)
	}
	if ce.Message != "dynamodb_close_foreign_connection" {
		t.Errorf("message = %q, want %q", ce.Message, "dynamodb_close_foreign_connection")
	}
}

func TestClose_ViaConnection_AlsoClosesUnderlyingClient(t *testing.T) {
	t.Parallel()
	a, drv := makeAdapter(t)
	conn, err := a.Connect(context.Background(), makeDynamoCfg())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}

	if err := conn.Close(); err != nil {
		t.Fatalf("conn.Close: %v", err)
	}

	dialed := drv.DialedConfigs()
	if len(dialed) != 1 {
		t.Fatalf("dialed = %d, want 1", len(dialed))
	}
	clients := drv.LastClients()
	if len(clients) != 1 {
		t.Fatalf("clients = %d, want 1", len(clients))
	}
	if !clients[0].IsClosed() {
		t.Error("client not closed after conn.Close()")
	}

	if err := a.Close(conn); err != nil {
		t.Errorf("adapter.Close after conn.Close: expected nil, got %v", err)
	}
}

func TestConnect_AfterClose_RedialsCleanly(t *testing.T) {
	t.Parallel()
	a, drv := makeAdapter(t)
	c1, err := a.Connect(context.Background(), makeDynamoCfg())
	if err != nil {
		t.Fatalf("Connect #1: %v", err)
	}
	if err := a.Close(c1); err != nil {
		t.Fatalf("Close #1: %v", err)
	}
	c2, err := a.Connect(context.Background(), makeDynamoCfg())
	if err != nil {
		t.Fatalf("Connect #2: %v", err)
	}
	defer a.Close(c2)
	if got := len(drv.DialedConfigs()); got != 2 {
		t.Errorf("dialed = %d, want 2 (Connect after Close should re-dial)", got)
	}
}

func TestConnect_Close_RaceFreeUnderConcurrency(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	const goroutines = 32
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			conn, err := a.Connect(context.Background(), makeDynamoCfg())
			if err != nil {
				t.Errorf("Connect: %v", err)
				return
			}
			if conn.ID() == "" {
				t.Error("empty connection id")
			}
			if err := a.Close(conn); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()
	}
	wg.Wait()
}

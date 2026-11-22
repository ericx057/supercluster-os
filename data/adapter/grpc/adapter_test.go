package grpc

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type fakeObserver struct{}

func (fakeObserver) RecordOp(_ context.Context, _ base.OpInfo) {}
func (fakeObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, base.SpanCloser) {
	return ctx, base.SpanCloserFunc(func() {})
}
func (fakeObserver) Log(_ context.Context, _ base.LogLevel, _ string, _ map[string]string) {}

type fakeSandbox struct{}

func (fakeSandbox) Run(ctx context.Context, _ base.Budget, fn func(context.Context) error) error {
	return fn(ctx)
}

type fakeDriver struct {
	unaryFn  func(ctx context.Context, method string, req, resp proto.Message, md metadata.MD) error
	streamFn func(ctx context.Context, method string, req proto.Message, md metadata.MD) (Stream, error)
	closeFn  func() error
}

func (d fakeDriver) UnaryInvoke(ctx context.Context, method string, req, resp proto.Message, md metadata.MD) error {
	if d.unaryFn == nil {
		return errors.New("fakeDriver: UnaryInvoke not implemented")
	}
	return d.unaryFn(ctx, method, req, resp, md)
}

func (d fakeDriver) NewStream(ctx context.Context, method string, req proto.Message, md metadata.MD) (Stream, error) {
	if d.streamFn == nil {
		return nil, errors.New("fakeDriver: NewStream not implemented")
	}
	return d.streamFn(ctx, method, req, md)
}

func (d fakeDriver) Close() error {
	if d.closeFn == nil {
		return nil
	}
	return d.closeFn()
}

func newAdapter(t *testing.T, opts ...Option) *GrpcAdapter {
	t.Helper()
	all := append([]Option{
		WithDriver(fakeDriver{}),
		WithObserver(fakeObserver{}),
		WithSandbox(fakeSandbox{}),
	}, opts...)
	a, err := New(all...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return a
}

func connectionConfigFromOpts(t *testing.T) core.ConnectionConfig {
	return core.ConnectionConfig{
		Tenant:    "tenant-x",
		SourceID:  "src-x",
		AdapterID: "grpc",
		Options:   validHappyPathOptions(t),
	}
}

func TestNew_MissingDriverFails(t *testing.T) {
	t.Parallel()
	_, err := New(WithObserver(fakeObserver{}), WithSandbox(fakeSandbox{}))
	if err == nil {
		t.Error("expected error when WithDriver is absent")
	}
}

func TestNew_MissingObserverFails(t *testing.T) {
	t.Parallel()
	_, err := New(WithDriver(fakeDriver{}), WithSandbox(fakeSandbox{}))
	if err == nil {
		t.Error("expected error when WithObserver is absent")
	}
}

func TestNew_MissingSandboxFails(t *testing.T) {
	t.Parallel()
	_, err := New(WithDriver(fakeDriver{}), WithObserver(fakeObserver{}))
	if err == nil {
		t.Error("expected error when WithSandbox is absent")
	}
}

func TestNew_HappyPathInheritsRpcAdapter(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	if a.RpcAdapter == nil {
		t.Error("RpcAdapter embedding must be set")
	}
	if a.Descriptors() == nil {
		t.Error("Descriptors cache must inherit through RpcAdapter")
	}
}

func TestID(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	if a.ID() != "grpc" {
		t.Errorf("ID: got %q", a.ID())
	}
}

func TestVersion_Default(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	if a.Version() == "" {
		t.Error("Version: must be non-empty by default")
	}
}

func TestVersion_Override(t *testing.T) {
	t.Parallel()
	a := newAdapter(t, WithAdapterVersion("v9.9.9"))
	if a.Version() != "v9.9.9" {
		t.Errorf("Version override: got %q", a.Version())
	}
}

func TestCapabilities_FamilyDefaults(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	caps := a.Capabilities()
	if !caps.SupportsStreaming {
		t.Error("SupportsStreaming: family supports streaming; per-source gate enforced inside Stream()")
	}
	if caps.SupportsTransactions {
		t.Error("SupportsTransactions: gRPC family has no native transactions")
	}
	if caps.SupportsSubscriptions {
		t.Error("SupportsSubscriptions: gRPC family does not surface CDC subscriptions in v1")
	}
}

func TestConnect_HappyPathReturnsConnection(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	conn, err := a.Connect(context.Background(), connectionConfigFromOpts(t))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer a.Close(conn)
	if conn.ID() == "" {
		t.Error("Connection ID must be non-empty")
	}
}

func TestConnect_InvalidConfigPropagatesError(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	cfg := connectionConfigFromOpts(t)
	delete(cfg.Options, "target")
	_, err := a.Connect(context.Background(), cfg)
	if err == nil {
		t.Fatal("expected error for missing target")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Errorf("expected INVALID_QUERY, got %v", err)
	}
}

func TestConnect_OperationRegistryUnknownMethodFails(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	cfg := connectionConfigFromOpts(t)
	cfg.Options["operations"] = `[{"name":"Ping","kind":"query","method":"/test.v1.Echo/Missing","request_message":"test.v1.PingRequest"}]`
	if _, err := a.Connect(context.Background(), cfg); err == nil {
		t.Fatal("expected operation registry rejection")
	}
}

func TestConnect_DescriptorSourceFromConfigCached(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	conn, err := a.Connect(context.Background(), connectionConfigFromOpts(t))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer a.Close(conn)
	if _, err := a.Connect(context.Background(), connectionConfigFromOpts(t)); err != nil {
		t.Fatalf("second Connect: %v", err)
	}
}

func TestPing_NoRegisteredPingReturnsFeatureDisabled(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	conn, err := a.Connect(context.Background(), connectionConfigFromOpts(t))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer a.Close(conn)
	err = a.Ping(context.Background(), conn)
	if err == nil {
		t.Fatal("expected FEATURE_DISABLED")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.FEATURE_DISABLED {
		t.Errorf("got %v, want FEATURE_DISABLED", err)
	}
}

func TestPing_RegisteredPingInvokesDriver(t *testing.T) {
	t.Parallel()
	var invoked bool
	drv := fakeDriver{
		unaryFn: func(_ context.Context, method string, _, _ proto.Message, _ metadata.MD) error {
			invoked = true
			if method != "/test.v1.Echo/Ping" {
				t.Errorf("method: got %q", method)
			}
			return nil
		},
	}
	a, err := New(WithDriver(drv), WithObserver(fakeObserver{}), WithSandbox(fakeSandbox{}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	cfg := connectionConfigFromOpts(t)
	cfg.Options["operations"] = `[{"name":"ping","kind":"query","method":"/test.v1.Echo/Ping","request_message":"test.v1.PingRequest"}]`
	conn, err := a.Connect(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer a.Close(conn)
	if err := a.Ping(context.Background(), conn); err != nil {
		t.Errorf("Ping: %v", err)
	}
	if !invoked {
		t.Error("Driver.UnaryInvoke not called")
	}
}

func TestPing_WrongConnectionType(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	if err := a.Ping(context.Background(), &fakeConnection{}); err == nil {
		t.Error("expected error for foreign Connection type")
	}
}

func TestHealthCheck_HappyPath(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	conn, err := a.Connect(context.Background(), connectionConfigFromOpts(t))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer a.Close(conn)
	h, err := a.HealthCheck(context.Background(), conn)
	if err != nil {
		t.Errorf("HealthCheck: %v", err)
	}
	if h.Status == core.HealthUnspecified {
		t.Error("HealthCheck: Status must be set")
	}
}

func TestClose_IsIdempotent(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	conn, err := a.Connect(context.Background(), connectionConfigFromOpts(t))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := a.Close(conn); err != nil {
		t.Errorf("first Close: %v", err)
	}
	if err := a.Close(conn); err != nil {
		t.Errorf("second Close: %v", err)
	}
}

func TestClose_ZeroizesAuthToken(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	conn, err := a.Connect(context.Background(), connectionConfigFromOpts(t))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	gc := conn.(*grpcConnection)
	if gc.cfg.AuthToken == nil || gc.cfg.AuthToken.Empty() {
		t.Fatal("setup: AuthToken should be populated")
	}
	if err := a.Close(conn); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !gc.cfg.AuthToken.Empty() {
		t.Error("AuthToken not zeroized after Close")
	}
}

func TestClose_WrongConnectionType(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	if err := a.Close(&fakeConnection{}); err == nil {
		t.Error("expected error for foreign Connection type")
	}
}

func TestHealthCheck_ClosedConnectionUnhealthy(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	conn, err := a.Connect(context.Background(), connectionConfigFromOpts(t))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_ = a.Close(conn)
	h, err := a.HealthCheck(context.Background(), conn)
	if err != nil {
		t.Fatalf("HealthCheck: %v", err)
	}
	if h.Status != core.HealthUnhealthy {
		t.Errorf("Status: got %v, want Unhealthy", h.Status)
	}
}

func TestHealthCheck_ForeignConnectionRejected(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	_, err := a.HealthCheck(context.Background(), &fakeConnection{})
	assertGrpcError(t, err, core.INVALID_QUERY, "grpc_connection_foreign")
}

func TestConnect_PreCancelledCtxRejected(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := a.Connect(ctx, connectionConfigFromOpts(t))
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.QUERY_TIMEOUT {
		t.Errorf("got %v, want QUERY_TIMEOUT", err)
	}
}

func TestConnect_TenantMissingRejected(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	cfg := connectionConfigFromOpts(t)
	cfg.Tenant = ""
	_, err := a.Connect(context.Background(), cfg)
	assertGrpcError(t, err, core.INVALID_QUERY, "grpc_config_tenant_missing")
}

func TestConnect_SourceIDMissingRejected(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	cfg := connectionConfigFromOpts(t)
	cfg.SourceID = ""
	_, err := a.Connect(context.Background(), cfg)
	assertGrpcError(t, err, core.INVALID_QUERY, "grpc_config_source_id_missing")
}

func TestOutgoingMetadata_MetadataAuthAppliesKey(t *testing.T) {
	t.Parallel()
	var gotMD metadata.MD
	drv := fakeDriver{unaryFn: func(_ context.Context, _ string, _, _ proto.Message, md metadata.MD) error {
		gotMD = md
		return nil
	}}
	a, err := New(WithDriver(drv), WithObserver(fakeObserver{}), WithSandbox(fakeSandbox{}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	cfg := connectionConfigFromOpts(t)
	cfg.Options["auth"] = "metadata"
	delete(cfg.Options, "auth_token")
	cfg.Options["auth_metadata_key"] = "x-api-key"
	cfg.Options["auth_metadata_value"] = "secret-value"
	cfg.Options["operations"] = `[{"name":"ping","kind":"query","method":"/test.v1.Echo/Ping","request_message":"test.v1.PingRequest"}]`
	conn, err := a.Connect(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer a.Close(conn)
	if err := a.Ping(context.Background(), conn); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if vals := gotMD.Get("x-api-key"); len(vals) != 1 || vals[0] != "secret-value" {
		t.Errorf("metadata auth header missing or wrong: %v", vals)
	}
}

type fakeConnection struct{}

func (*fakeConnection) ID() string   { return "fake" }
func (*fakeConnection) Close() error { return nil }

func TestTransaction_ReturnsFeatureDisabled(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	conn, _ := a.Connect(context.Background(), connectionConfigFromOpts(t))
	defer a.Close(conn)
	err := a.Transaction(context.Background(), conn, func(_ context.Context, _ core.Connection) error { return nil })
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.FEATURE_DISABLED {
		t.Errorf("Transaction: got %v, want FEATURE_DISABLED", err)
	}
}

func TestSubscribe_ReturnsFeatureDisabled(t *testing.T) {
	t.Parallel()
	a := newAdapter(t)
	conn, _ := a.Connect(context.Background(), connectionConfigFromOpts(t))
	defer a.Close(conn)
	_, err := a.Subscribe(context.Background(), conn, core.Subscription{})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.FEATURE_DISABLED {
		t.Errorf("Subscribe: got %v, want FEATURE_DISABLED", err)
	}
}

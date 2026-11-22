package snowflake_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/adapter/snowflake"
)

type fakeSFDriver struct {
	submitResp snowflake.SubmitResponse
	submitErr  error
	pollState  base.JobState
	pollErr    error
	cancelErr  error
	estResp    snowflake.CreditsEstimate
	estErr     error
	fetchChunk base.Chunk
	fetchErr   error
}

func (d *fakeSFDriver) SubmitJob(_ context.Context, _ snowflake.SubmitRequest) (snowflake.SubmitResponse, error) {
	return d.submitResp, d.submitErr
}

func (d *fakeSFDriver) PollJob(_ context.Context, _ snowflake.JobHandle) (base.JobState, error) {
	return d.pollState, d.pollErr
}

func (d *fakeSFDriver) CancelJob(_ context.Context, _ snowflake.JobHandle) error {
	return d.cancelErr
}

func (d *fakeSFDriver) EstimateCredits(_ context.Context, _ snowflake.SubmitRequest) (snowflake.CreditsEstimate, error) {
	return d.estResp, d.estErr
}

func (d *fakeSFDriver) FetchChunk(_ context.Context, _ snowflake.JobHandle, _ string) (base.Chunk, error) {
	return d.fetchChunk, d.fetchErr
}

var _ snowflake.Driver = (*fakeSFDriver)(nil)

type testObserver struct{}

func (testObserver) RecordOp(_ context.Context, _ base.OpInfo) {}
func (testObserver) Log(_ context.Context, _ base.LogLevel, _ string, _ map[string]string) {
}
func (testObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, base.SpanCloser) {
	return ctx, base.SpanCloserFunc(func() {})
}

type testSandbox struct{}

func (testSandbox) Run(ctx context.Context, _ base.Budget, fn func(context.Context) error) error {
	return fn(ctx)
}

func validConfig() snowflake.Config {
	return snowflake.Config{
		Account:             "acme.us-east-1",
		User:                "service",
		Warehouse:           "compute_wh",
		Role:                "svc_role",
		Database:            "analytics",
		Schema:              "public",
		Auth:                snowflake.AuthOAuth,
		OAuthTokenSource:    "env://SNOW_TOKEN",
		Environment:         snowflake.EnvDevelopment,
		DefaultQueryTimeout: 30 * time.Second,
	}
}

func makeTestBase(t *testing.T) *base.BaseAdapter {
	t.Helper()
	b, err := base.NewBaseAdapter("snowflake",
		base.WithObserver(testObserver{}),
		base.WithSandbox(testSandbox{}),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	return b
}

func makeTestAdapter(t *testing.T, drv *fakeSFDriver) *snowflake.SnowflakeAdapter {
	t.Helper()
	b := makeTestBase(t)
	a, err := snowflake.NewAdapter(b, drv, validConfig())
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	return a
}

func TestCompileTimeInterface(t *testing.T) {
	t.Parallel()
	var _ core.Adapter = (*snowflake.SnowflakeAdapter)(nil)
}

func TestNewAdapter_RejectsNilBase(t *testing.T) {
	t.Parallel()
	a, err := snowflake.NewAdapter(nil, &fakeSFDriver{}, validConfig())
	if err == nil {
		t.Fatalf("got adapter %+v, want error", a)
	}
	if !strings.Contains(err.Error(), "BaseAdapter") {
		t.Errorf("error %q missing 'BaseAdapter'", err.Error())
	}
}

func TestNewAdapter_RejectsNilDriver(t *testing.T) {
	t.Parallel()
	b := makeTestBase(t)
	a, err := snowflake.NewAdapter(b, nil, validConfig())
	if err == nil {
		t.Fatalf("got adapter %+v, want error", a)
	}
	if !strings.Contains(err.Error(), "Driver") {
		t.Errorf("error %q missing 'Driver'", err.Error())
	}
}

func TestNewAdapter_ValidatesConfig(t *testing.T) {
	t.Parallel()
	b := makeTestBase(t)
	cfg := validConfig()
	cfg.Account = ""
	a, err := snowflake.NewAdapter(b, &fakeSFDriver{}, cfg)
	if err == nil {
		t.Fatalf("got adapter %+v, want error", a)
	}
	if !strings.Contains(err.Error(), "Account") {
		t.Errorf("error %q missing 'Account'", err.Error())
	}
}

func TestNewAdapter_ExposesStartupWarnings(t *testing.T) {
	t.Parallel()
	b := makeTestBase(t)
	cfg := validConfig()
	cfg.Auth = snowflake.AuthPassword
	cfg.PasswordSource = "env://SNOW_PW"
	cfg.Environment = snowflake.EnvProduction
	a, err := snowflake.NewAdapter(b, &fakeSFDriver{}, cfg)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	warnings := a.StartupWarnings()
	if len(warnings) == 0 {
		t.Fatalf("StartupWarnings: empty, expected production password warning")
	}
	if !strings.Contains(warnings[0], "password") {
		t.Errorf("warning %q missing 'password'", warnings[0])
	}
	warnings[0] = "tampered"
	if a.StartupWarnings()[0] == "tampered" {
		t.Errorf("StartupWarnings returned aliased slice — caller mutation leaked")
	}
}

func TestNewAdapter_NoWarningsKeyPairProd(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	keyPath := dir + "/k.pem"
	if err := writeAll(keyPath, "pk"); err != nil {
		t.Fatalf("writeAll: %v", err)
	}
	b := makeTestBase(t)
	cfg := validConfig()
	cfg.Auth = snowflake.AuthKeyPair
	cfg.PrivateKeyPath = keyPath
	cfg.OAuthTokenSource = ""
	cfg.Environment = snowflake.EnvProduction
	a, err := snowflake.NewAdapter(b, &fakeSFDriver{}, cfg)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	if got := a.StartupWarnings(); len(got) != 0 {
		t.Errorf("StartupWarnings = %v, want empty for key_pair", got)
	}
}

func TestAdapterID(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeSFDriver{})
	if a.ID() != core.AdapterID("snowflake") {
		t.Errorf("ID = %q", a.ID())
	}
}

func TestAdapterVersion(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeSFDriver{})
	if a.Version() == "" {
		t.Error("Version is empty")
	}
}

func TestAdapterCapabilities(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeSFDriver{})
	caps := a.Capabilities()
	if !caps.SupportsAsyncQuery {
		t.Error("SupportsAsyncQuery want true (Snowflake is async)")
	}
	if !caps.SupportsStreaming {
		t.Error("SupportsStreaming want true")
	}
	if !caps.SupportsAggregation {
		t.Error("SupportsAggregation want true")
	}
	if caps.SupportsTransactions {
		t.Error("SupportsTransactions want false (no client-controlled txn in v1)")
	}
	if caps.SupportsSubscriptions {
		t.Error("SupportsSubscriptions want false")
	}
	if caps.ConsistencyModel != core.ConsistencyEventual {
		t.Errorf("ConsistencyModel = %v, want Eventual", caps.ConsistencyModel)
	}
}

func TestAdapterConnect_RequiresTenant(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeSFDriver{})
	_, err := a.Connect(context.Background(), core.ConnectionConfig{SourceID: "s"})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("got %v, want INVALID_QUERY", err)
	}
}

func TestAdapterConnect_RequiresSource(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeSFDriver{})
	_, err := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t"})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("got %v, want INVALID_QUERY", err)
	}
}

func TestAdapterConnect_Succeeds(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeSFDriver{})
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t", SourceID: "s", AdapterID: "snowflake"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if conn == nil || conn.ID() == "" {
		t.Fatalf("Connect returned empty/nil conn")
	}
}

func TestAdapterClose_Idempotent(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeSFDriver{})
	conn, _ := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t", SourceID: "s", AdapterID: "snowflake"})
	if err := a.Close(conn); err != nil {
		t.Errorf("first close: %v", err)
	}
	if err := a.Close(conn); err != nil {
		t.Errorf("second close: %v", err)
	}
}

func TestAdapterClose_NilConn(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeSFDriver{})
	if err := a.Close(nil); err != nil {
		t.Errorf("Close(nil) = %v, want nil", err)
	}
}

func TestAdapterPing_ClosedConnFails(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeSFDriver{})
	conn, _ := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t", SourceID: "s", AdapterID: "snowflake"})
	_ = a.Close(conn)
	err := a.Ping(context.Background(), conn)
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SOURCE_UNAVAILABLE {
		t.Fatalf("got %v, want SOURCE_UNAVAILABLE on closed conn", err)
	}
}

func TestAdapterHealthCheck_Healthy(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeSFDriver{})
	conn, _ := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t", SourceID: "s", AdapterID: "snowflake"})
	if _, err := a.HealthCheck(context.Background(), conn); err != nil {
		t.Errorf("HealthCheck: %v", err)
	}
}

func assertFeatureDisabled(t *testing.T, err error, label string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected FEATURE_DISABLED, got nil", label)
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("%s: expected *core.Error, got %T (%v)", label, err, err)
	}
	if ce.Code != core.FEATURE_DISABLED {
		t.Errorf("%s: code = %v, want FEATURE_DISABLED", label, ce.Code)
	}
}

func TestAdapterIntrospect_FeatureDisabled(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeSFDriver{})
	conn, _ := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t", SourceID: "s", AdapterID: "snowflake"})
	_, err := a.Introspect(context.Background(), conn)
	assertFeatureDisabled(t, err, "Introspect")
}

func TestAdapterTransaction_FeatureDisabled(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeSFDriver{})
	conn, _ := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t", SourceID: "s", AdapterID: "snowflake"})
	err := a.Transaction(context.Background(), conn, func(_ context.Context, _ core.Connection) error { return nil })
	assertFeatureDisabled(t, err, "Transaction")
}

func TestAdapterSubscribe_FeatureDisabled(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeSFDriver{})
	conn, _ := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t", SourceID: "s", AdapterID: "snowflake"})
	_, err := a.Subscribe(context.Background(), conn, core.Subscription{Target: "t1"})
	assertFeatureDisabled(t, err, "Subscribe")
}

func TestAdapterMutate_FeatureDisabledAllVerbs(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeSFDriver{})
	conn, _ := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t", SourceID: "s", AdapterID: "snowflake"})
	_, err := a.Mutate(context.Background(), conn, core.Mutation{Verb: core.MutationVerbInsert, Target: "t"})
	assertFeatureDisabled(t, err, "Mutate Insert")
}

func TestAdapterQuery_EmptyCursorRejected(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeSFDriver{})
	conn, _ := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t", SourceID: "s", AdapterID: "snowflake"})
	_, err := a.Query(context.Background(), conn, core.Query{})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("got %v, want INVALID_QUERY", err)
	}
}

func TestAdapterQuery_HappyPath(t *testing.T) {
	t.Parallel()
	drv := &fakeSFDriver{
		submitResp: snowflake.SubmitResponse{Handle: snowflake.JobHandle{QueryID: "q1"}},
		pollState:  base.JobSucceeded,
		fetchChunk: base.Chunk{Done: true},
	}
	a := makeTestAdapter(t, drv)
	conn, _ := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t", SourceID: "s", AdapterID: "snowflake"})
	res, err := a.Query(context.Background(), conn, core.Query{Target: "t", Cursor: "SELECT 1"})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.AdapterID != core.AdapterID("snowflake") {
		t.Errorf("AdapterID = %q", res.AdapterID)
	}
}

func writeAll(path, contents string) error {
	f, err := osCreate(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if _, err := f.Write([]byte(contents)); err != nil {
		return err
	}
	return nil
}

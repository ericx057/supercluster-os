package bigquery_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/bigquery"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type fakeBQDriver struct {
	submitHandle bigquery.JobHandle
	submitErr    error

	pollState base.JobState
	pollErr   error

	cancelErr error

	dryRunResult bigquery.DryRunResult
	dryRunErr    error

	streamingErr error

	fetchChunk base.Chunk
	fetchErr   error

	closeErr error
}

func (d *fakeBQDriver) SubmitJob(_ context.Context, _ bigquery.SubmitRequest) (bigquery.JobHandle, error) {
	return d.submitHandle, d.submitErr
}

func (d *fakeBQDriver) PollJob(_ context.Context, _ bigquery.JobHandle) (base.JobState, error) {
	return d.pollState, d.pollErr
}

func (d *fakeBQDriver) CancelJob(_ context.Context, _ bigquery.JobHandle) error {
	return d.cancelErr
}

func (d *fakeBQDriver) DryRun(_ context.Context, _ bigquery.SubmitRequest) (bigquery.DryRunResult, error) {
	return d.dryRunResult, d.dryRunErr
}

func (d *fakeBQDriver) StreamingInsert(_ context.Context, _ bigquery.TableRef, _ []bigquery.Row) error {
	return d.streamingErr
}

func (d *fakeBQDriver) FetchChunk(_ context.Context, _ bigquery.JobHandle, _ string) (base.Chunk, error) {
	return d.fetchChunk, d.fetchErr
}

func (d *fakeBQDriver) Close() error { return d.closeErr }

var _ bigquery.Driver = (*fakeBQDriver)(nil)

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

func validConfig() bigquery.Config {
	return bigquery.Config{
		Project:             "test-project",
		Dataset:             "test_dataset",
		Location:            "US",
		Auth:                bigquery.AuthWorkloadIdentity,
		Environment:         bigquery.EnvDevelopment,
		DefaultQueryTimeout: 30 * time.Second,
	}
}

func makeTestBase(t *testing.T) *base.BaseAdapter {
	t.Helper()
	b, err := base.NewBaseAdapter("bigquery",
		base.WithObserver(testObserver{}),
		base.WithSandbox(testSandbox{}),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	return b
}

func makeTestAdapter(t *testing.T, drv *fakeBQDriver) *bigquery.BigQueryAdapter {
	t.Helper()
	b := makeTestBase(t)
	a, err := bigquery.NewAdapter(b, drv, validConfig())
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	return a
}

func TestCompileTimeInterface(t *testing.T) {
	t.Parallel()
	var _ core.Adapter = (*bigquery.BigQueryAdapter)(nil)
}

func TestNewAdapterRejectsNilBaseAdapter(t *testing.T) {
	t.Parallel()
	drv := &fakeBQDriver{}
	a, err := bigquery.NewAdapter(nil, drv, validConfig())
	if err == nil {
		t.Fatalf("NewAdapter(nil base): want error, got adapter %+v", a)
	}
	if !strings.Contains(err.Error(), "BaseAdapter") {
		t.Errorf("error %q missing 'BaseAdapter' marker", err.Error())
	}
}

func TestNewAdapterRejectsNilDriver(t *testing.T) {
	t.Parallel()
	b := makeTestBase(t)
	a, err := bigquery.NewAdapter(b, nil, validConfig())
	if err == nil {
		t.Fatalf("NewAdapter(nil driver): want error, got adapter %+v", a)
	}
	if !strings.Contains(err.Error(), "Driver") {
		t.Errorf("error %q missing 'Driver' marker", err.Error())
	}
}

func TestNewAdapterRejectsInvalidConfig(t *testing.T) {
	t.Parallel()
	b := makeTestBase(t)
	drv := &fakeBQDriver{}
	cfg := validConfig()
	cfg.Project = ""
	a, err := bigquery.NewAdapter(b, drv, cfg)
	if err == nil {
		t.Fatalf("NewAdapter(bad config): want error, got adapter %+v", a)
	}
	if !strings.Contains(err.Error(), "Project") {
		t.Errorf("error %q missing 'Project' marker (expected from Validate)", err.Error())
	}
}

func TestNewAdapterHappyPath(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	if a == nil {
		t.Fatal("NewAdapter returned nil on happy path")
	}
}

func TestNewAdapterRecordsStartupWarnings(t *testing.T) {
	t.Parallel()
	b := makeTestBase(t)
	drv := &fakeBQDriver{}
	cfg := validConfig()
	cfg.Auth = bigquery.AuthServiceAccountJSON
	cfg.KeyFilePath = "/dev/null"
	cfg.Environment = bigquery.EnvProduction
	a, err := bigquery.NewAdapter(b, drv, cfg)
	if err != nil {
		t.Fatalf("NewAdapter: unexpected error %v", err)
	}
	warnings := a.StartupWarnings()
	if len(warnings) == 0 {
		t.Errorf("StartupWarnings: expected non-empty in production+service_account_json setup")
	}
}

func TestAdapterIDReturnsBigquery(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	if a.ID() != core.AdapterID("bigquery") {
		t.Errorf("ID() = %q, want %q", a.ID(), "bigquery")
	}
}

func TestAdapterVersionNonEmpty(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	if a.Version() == "" {
		t.Error("Version() returned empty string")
	}
}

func TestAdapterCapabilities(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	caps := a.Capabilities()
	if !caps.SupportsAsyncQuery {
		t.Errorf("SupportsAsyncQuery = false, want true (BigQuery is async submit/poll)")
	}
	if !caps.SupportsStreaming {
		t.Errorf("SupportsStreaming = false, want true")
	}
	if caps.SupportsTransactions {
		t.Errorf("SupportsTransactions = true, want false (no client transactions in BQ)")
	}
	if caps.SupportsSubscriptions {
		t.Errorf("SupportsSubscriptions = true, want false")
	}
}

func TestAdapterConnectReturnsConnection(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "s1",
		AdapterID: "bigquery",
	})
	if err != nil {
		t.Fatalf("Connect: unexpected error: %v", err)
	}
	if conn == nil {
		t.Fatal("Connect: returned nil connection")
	}
	if conn.ID() == "" {
		t.Error("Connect: returned connection has empty ID")
	}
	_ = a.Close(conn)
}

func TestAdapterPingSucceeds(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant: "t", SourceID: "s", AdapterID: "bigquery",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := a.Ping(context.Background(), conn); err != nil {
		t.Errorf("Ping: unexpected error: %v", err)
	}
}

func TestAdapterCloseIdempotent(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant: "t", SourceID: "s", AdapterID: "bigquery",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := a.Close(conn); err != nil {
		t.Errorf("Close (first): %v", err)
	}
	if err := a.Close(conn); err != nil {
		t.Errorf("Close (second): expected nil for idempotent close, got %v", err)
	}
}

func TestAdapterCloseNilConn(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	if err := a.Close(nil); err != nil {
		t.Errorf("Close(nil): want nil, got %v", err)
	}
}

func TestAdapterHealthCheckReturnsHealth(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant: "t", SourceID: "s", AdapterID: "bigquery",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	h, err := a.HealthCheck(context.Background(), conn)
	if err != nil {
		t.Fatalf("HealthCheck: unexpected error: %v", err)
	}
	_ = h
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

func TestAdapterTransactionReturnsFeatureDisabled(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant: "t", SourceID: "s", AdapterID: "bigquery",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	err = a.Transaction(context.Background(), conn, func(_ context.Context, _ core.Connection) error {
		return nil
	})
	assertFeatureDisabled(t, err, "Transaction")
}

func TestAdapterSubscribeReturnsFeatureDisabled(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant: "t", SourceID: "s", AdapterID: "bigquery",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_, err = a.Subscribe(context.Background(), conn, core.Subscription{Target: "t1"})
	assertFeatureDisabled(t, err, "Subscribe")
}

func TestAdapterIntrospectReturnsFeatureDisabled(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant: "t", SourceID: "s", AdapterID: "bigquery",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_, err = a.Introspect(context.Background(), conn)
	assertFeatureDisabled(t, err, "Introspect")
}

func TestAdapterMutateReturnsFeatureDisabledWhenStreamingOff(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant: "t", SourceID: "s", AdapterID: "bigquery",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_, mutErr := a.Mutate(context.Background(), conn, core.Mutation{
		Verb:   core.MutationVerbInsert,
		Target: "events",
	})
	assertFeatureDisabled(t, mutErr, "Mutate")
}

func TestAdapterQueryHappyPathPlaceholder(t *testing.T) {
	t.Parallel()
	t.Skip("TODO: Query full e2e exercise pending policy gate + translator")
}

func TestAdapterStreamHappyPathPlaceholder(t *testing.T) {
	t.Parallel()
	t.Skip("TODO: Stream e2e exercise pending policy gate + translator")
}

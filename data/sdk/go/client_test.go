package sdk

import (
	"context"
	"crypto/x509"
	"errors"
	"net"
	"testing"

	adaptercore "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	gateway "github.com/ericx057/supercluster-dataplane/data/gateway"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
	sdkwire "github.com/ericx057/supercluster-dataplane/data/sdk-wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type allowGatewayChecker struct{}

func (allowGatewayChecker) Check(_ context.Context, _ []*x509.Certificate, _ string) (gateway.Principal, error) {
	return gateway.Principal{Subject: "test-agent", SAN: "agent.example.com"}, nil
}

type testFed struct{}

func (testFed) FederatedQuery(_ context.Context, _ agent.Principal, _ gateway.FederatedQuery) (gateway.FederatedResult, error) {
	return gateway.FederatedResult{}, nil
}

func (testFed) Catalog(_ context.Context, _ agent.Principal) (gateway.UnifiedSchema, error) {
	return gateway.UnifiedSchema{}, nil
}

func (testFed) ParcelIssue(_ context.Context, _ agent.Principal, _ gateway.FederatedQuery) (string, error) {
	return "", nil
}

func (testFed) ParcelHandoff(_ context.Context, _ agent.Principal, _ []string, _ string) (string, error) {
	return "", nil
}

func (testFed) ParcelOpen(_ context.Context, _ agent.Principal, _ string) (gateway.FederatedResult, error) {
	return gateway.FederatedResult{}, nil
}

func (testFed) ParcelDelegate(_ context.Context, _ agent.Principal, _ []string, _ string) (string, error) {
	return "", nil
}

func (testFed) ParcelSpend(_ context.Context, _ agent.Principal, _ gateway.ParcelSpendRequest) (gateway.FederatedResult, error) {
	return gateway.FederatedResult{}, nil
}

type testProf struct{}

func (testProf) Profile(_ context.Context, _, _, _, _ string, _ int64) ([]gateway.Metric, error) {
	return []gateway.Metric{
		{Family: "completeness", Column: "email", Value: 0.99, Passed: true},
	}, nil
}

type testPrev struct{}

func (testPrev) Preview(_ context.Context, _, _, _ string, _ int64) (gateway.Preview, error) {
	return gateway.Preview{
		TenantID:        "t1",
		SourceID:        "s1",
		SampleSize:      50,
		QuarantinedRows: 2,
		Columns: []gateway.ColumnChange{
			{Column: "email", Changed: 5, Quarantined: 1},
		},
	}, nil
}

type testStat struct {
	js  gateway.JobStatus
	err error
}

func (s *testStat) Status(_ context.Context, _, _ string) (gateway.JobStatus, error) {
	return s.js, s.err
}

func defaultStat() *testStat {
	return &testStat{
		js: gateway.JobStatus{
			ID:           "job-1",
			State:        "running",
			ChunksTotal:  10,
			ChunksDone:   4,
			Applied:      100,
			SkippedFresh: 5,
			Unchanged:    2,
			Quarantined:  1,
			SealedRoot:   "abc123",
			Halted:       false,
			QualityDelta: []gateway.MetricDelta{
				{Family: "completeness", Column: "email", Before: 0.8, After: 0.95},
			},
		},
	}
}

type sdkBufconnListener struct {
	ch   chan net.Conn
	done chan struct{}
}

func newSDKBufconnListener() *sdkBufconnListener {
	return &sdkBufconnListener{
		ch:   make(chan net.Conn, 16),
		done: make(chan struct{}),
	}
}

func (l *sdkBufconnListener) Dial() (net.Conn, error) {
	c1, c2 := net.Pipe()
	select {
	case l.ch <- c1:
		return c2, nil
	case <-l.done:
		c1.Close()
		c2.Close()
		return nil, net.ErrClosed
	}
}

func (l *sdkBufconnListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.ch:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *sdkBufconnListener) Close() error {
	select {
	case <-l.done:
	default:
		close(l.done)
	}
	return nil
}

func (l *sdkBufconnListener) Addr() net.Addr {
	return &net.TCPAddr{IP: net.IP{127, 0, 0, 1}, Port: 0}
}

func startTestServer(t *testing.T, stat *testStat) (*Client, func()) {
	t.Helper()
	lis := newSDKBufconnListener()

	core, err := gateway.NewCore("test-tenant", false, testProf{}, testPrev{}, stat, testFed{})
	if err != nil {
		t.Fatalf("gateway.NewCore: %v", err)
	}

	checker := allowGatewayChecker{}
	srv := gateway.NewGRPCServer(core, checker)
	gs := grpc.NewServer(grpc.UnaryInterceptor(srv.AuthUnaryInterceptor()))
	sdkwire.RegisterDataPlaneServer(gs, srv)

	go func() { _ = gs.Serve(lis) }()

	conn, err := grpc.NewClient(
		"passthrough:///bufconn",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}

	client := newClient(conn)
	cleanup := func() {
		conn.Close()
		gs.Stop()
		lis.Close()
	}
	return client, cleanup
}

func TestSDK_Profile_HappyPath(t *testing.T) {
	client, cleanup := startTestServer(t, defaultStat())
	defer cleanup()

	metrics, err := client.Profile(context.Background(), "tenant-a", "src1", "us-east-1", "default", 1)
	if err != nil {
		t.Fatalf("Profile: %v", err)
	}
	if len(metrics) != 1 {
		t.Fatalf("expected 1 metric, got %d", len(metrics))
	}
	m := metrics[0]
	if m.Family != "completeness" {
		t.Errorf("Family: got %q, want completeness", m.Family)
	}
	if m.Column != "email" {
		t.Errorf("Column: got %q, want email", m.Column)
	}
	if m.Value != 0.99 {
		t.Errorf("Value: got %v, want 0.99", m.Value)
	}
	if !m.Passed {
		t.Error("Passed: got false, want true")
	}
}

func TestSDK_CleansePreview_HappyPath(t *testing.T) {
	client, cleanup := startTestServer(t, defaultStat())
	defer cleanup()

	preview, err := client.CleansePreview(context.Background(), "tenant-a", "op1", "ruleset-v1", 1)
	if err != nil {
		t.Fatalf("CleansePreview: %v", err)
	}
	if preview.TenantID != "t1" {
		t.Errorf("TenantID: got %q, want t1", preview.TenantID)
	}
	if preview.SourceID != "s1" {
		t.Errorf("SourceID: got %q, want s1", preview.SourceID)
	}
	if preview.SampleSize != 50 {
		t.Errorf("SampleSize: got %d, want 50", preview.SampleSize)
	}
	if preview.QuarantinedRows != 2 {
		t.Errorf("QuarantinedRows: got %d, want 2", preview.QuarantinedRows)
	}
	if len(preview.Columns) != 1 {
		t.Fatalf("expected 1 column change, got %d", len(preview.Columns))
	}
	col := preview.Columns[0]
	if col.Column != "email" {
		t.Errorf("Column: got %q, want email", col.Column)
	}
	if col.Changed != 5 {
		t.Errorf("Changed: got %d, want 5", col.Changed)
	}
	if col.Quarantined != 1 {
		t.Errorf("Quarantined: got %d, want 1", col.Quarantined)
	}
}

func TestSDK_CleanJobStatus_HappyPath(t *testing.T) {
	client, cleanup := startTestServer(t, defaultStat())
	defer cleanup()

	js, err := client.CleanJobStatus(context.Background(), "tenant-a", "job-1")
	if err != nil {
		t.Fatalf("CleanJobStatus: %v", err)
	}
	if js.ID != "job-1" {
		t.Errorf("ID: got %q, want job-1", js.ID)
	}
	if js.State != "running" {
		t.Errorf("State: got %q, want running", js.State)
	}
	if js.ChunksTotal != 10 {
		t.Errorf("ChunksTotal: got %d, want 10", js.ChunksTotal)
	}
	if js.ChunksDone != 4 {
		t.Errorf("ChunksDone: got %d, want 4", js.ChunksDone)
	}
	if js.Applied != 100 {
		t.Errorf("Applied: got %d, want 100", js.Applied)
	}
	if js.SkippedFresh != 5 {
		t.Errorf("SkippedFresh: got %d, want 5", js.SkippedFresh)
	}
	if js.Unchanged != 2 {
		t.Errorf("Unchanged: got %d, want 2", js.Unchanged)
	}
	if js.Quarantined != 1 {
		t.Errorf("Quarantined: got %d, want 1", js.Quarantined)
	}
	if js.SealedRoot != "abc123" {
		t.Errorf("SealedRoot: got %q, want abc123", js.SealedRoot)
	}
	if js.Halted {
		t.Error("Halted: got true, want false")
	}
	if len(js.QualityDelta) != 1 {
		t.Fatalf("expected 1 quality delta, got %d", len(js.QualityDelta))
	}
	d := js.QualityDelta[0]
	if d.Family != "completeness" {
		t.Errorf("Delta.Family: got %q, want completeness", d.Family)
	}
	if d.Column != "email" {
		t.Errorf("Delta.Column: got %q, want email", d.Column)
	}
	if d.Before != 0.8 {
		t.Errorf("Delta.Before: got %v, want 0.8", d.Before)
	}
	if d.After != 0.95 {
		t.Errorf("Delta.After: got %v, want 0.95", d.After)
	}
}

func TestSDK_CleanJobStatus_HaltedError(t *testing.T) {
	stat := &testStat{
		err: adaptercore.New(adaptercore.CLEAN_JOB_HALTED, "job halted by quality gate"),
	}
	client, cleanup := startTestServer(t, stat)
	defer cleanup()

	_, err := client.CleanJobStatus(context.Background(), "tenant-a", "job-1")
	if err == nil {
		t.Fatal("expected error for CLEAN_JOB_HALTED, got nil")
	}
	var ce *adaptercore.Error
	if !errors.As(err, &ce) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != adaptercore.CLEAN_JOB_HALTED {
		t.Errorf("Code: got %v, want CLEAN_JOB_HALTED (%d)", ce.Code, adaptercore.CLEAN_JOB_HALTED)
	}
}

func TestSDK_Profile_RateLimitedError(t *testing.T) {
	lis := newSDKBufconnListener()

	errProf := &errorProf{err: adaptercore.New(adaptercore.RATE_LIMITED, "quota_exceeded")}
	core, err := gateway.NewCore("test-tenant", false, errProf, testPrev{}, defaultStat(), testFed{})
	if err != nil {
		t.Fatalf("gateway.NewCore: %v", err)
	}

	srv := gateway.NewGRPCServer(core, allowGatewayChecker{})
	gs := grpc.NewServer(grpc.UnaryInterceptor(srv.AuthUnaryInterceptor()))
	sdkwire.RegisterDataPlaneServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()

	conn, err := grpc.NewClient(
		"passthrough:///bufconn",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer conn.Close()

	client := newClient(conn)
	_, err = client.Profile(context.Background(), "tenant-a", "src1", "us-east-1", "default", 1)
	if err == nil {
		t.Fatal("expected RATE_LIMITED error, got nil")
	}
	var rl *RateLimited
	if !errors.As(err, &rl) {
		t.Fatalf("expected *sdk.RateLimited, got %T: %v", err, err)
	}
	if rl.Reason != "quota_exceeded" {
		t.Errorf("Reason: got %q, want quota_exceeded", rl.Reason)
	}
}

type errorProf struct{ err error }

func (p *errorProf) Profile(_ context.Context, _, _, _, _ string, _ int64) ([]gateway.Metric, error) {
	return nil, p.err
}

func TestSDK_Close_NoError(t *testing.T) {
	lis := newSDKBufconnListener()
	conn, err := grpc.NewClient(
		"passthrough:///bufconn",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	client := newClient(conn)
	if err := client.Close(); err != nil {
		t.Errorf("Close() error: %v", err)
	}
}

func TestSDK_Profile_ResultTooLarge(t *testing.T) {
	lis := newSDKBufconnListener()

	errProf := &errorProf{err: adaptercore.New(adaptercore.RESULT_TOO_LARGE, "row_count_exceeded")}
	core, err := gateway.NewCore("test-tenant", false, errProf, testPrev{}, defaultStat(), testFed{})
	if err != nil {
		t.Fatalf("gateway.NewCore: %v", err)
	}

	srv := gateway.NewGRPCServer(core, allowGatewayChecker{})
	gs := grpc.NewServer(grpc.UnaryInterceptor(srv.AuthUnaryInterceptor()))
	sdkwire.RegisterDataPlaneServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()
	defer lis.Close()

	conn, err := grpc.NewClient(
		"passthrough:///bufconn",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer conn.Close()

	client := newClient(conn)
	_, err = client.Profile(context.Background(), "tenant-a", "src1", "us-east-1", "default", 1)
	if err == nil {
		t.Fatal("expected RESULT_TOO_LARGE error, got nil")
	}
	var rtl *ResultTooLarge
	if !errors.As(err, &rtl) {
		t.Fatalf("expected *sdk.ResultTooLarge, got %T: %v", err, err)
	}
	if rtl.Reason != "row_count_exceeded" {
		t.Errorf("Reason: got %q, want row_count_exceeded", rtl.Reason)
	}
}

func TestSDK_Profile_Quarantined(t *testing.T) {
	lis := newSDKBufconnListener()

	errProf := &errorProf{err: adaptercore.New(adaptercore.QUARANTINED, "pii_detected")}
	core, err := gateway.NewCore("test-tenant", false, errProf, testPrev{}, defaultStat(), testFed{})
	if err != nil {
		t.Fatalf("gateway.NewCore: %v", err)
	}

	srv := gateway.NewGRPCServer(core, allowGatewayChecker{})
	gs := grpc.NewServer(grpc.UnaryInterceptor(srv.AuthUnaryInterceptor()))
	sdkwire.RegisterDataPlaneServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()
	defer lis.Close()

	conn, err := grpc.NewClient(
		"passthrough:///bufconn",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer conn.Close()

	client := newClient(conn)
	_, err = client.Profile(context.Background(), "tenant-a", "src1", "us-east-1", "default", 1)
	if err == nil {
		t.Fatal("expected QUARANTINED error, got nil")
	}
	var q *Quarantined
	if !errors.As(err, &q) {
		t.Fatalf("expected *sdk.Quarantined, got %T: %v", err, err)
	}
	if q.Reason != "pii_detected" {
		t.Errorf("Reason: got %q, want pii_detected", q.Reason)
	}
}

func TestDecodeError_NoEnvelope(t *testing.T) {
	grpcErr := status.Error(codes.Internal, "upstream_timeout")

	got := decodeError(grpcErr)
	if got == nil {
		t.Fatal("decodeError returned nil for a gRPC status error")
	}
	var ce *adaptercore.Error
	if !errors.As(got, &ce) {
		t.Fatalf("expected *core.Error, got %T: %v", got, got)
	}
	if ce.Code != adaptercore.INTERNAL_ERROR {
		t.Errorf("Code: got %v (%d), want INTERNAL_ERROR (%d)", ce.Code, ce.Code, adaptercore.INTERNAL_ERROR)
	}
	if ce.Message != "upstream_timeout" {
		t.Errorf("Message: got %q, want upstream_timeout", ce.Message)
	}
}

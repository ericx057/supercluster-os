package gateway_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"strings"
	"testing"

	adaptercore "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	gateway "github.com/ericx057/supercluster-dataplane/data/gateway"
	sdkwire "github.com/ericx057/supercluster-dataplane/data/sdk-wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type allowChecker struct{}

func (allowChecker) Check(_ context.Context, _ []*x509.Certificate, _ string) (gateway.Principal, error) {
	return gateway.Principal{Subject: "test-agent", SAN: "agent.example.com"}, nil
}

type denyChecker struct{}

func (denyChecker) Check(_ context.Context, _ []*x509.Certificate, _ string) (gateway.Principal, error) {
	return gateway.Principal{}, adaptercore.New(adaptercore.PERMISSION_DENIED, "authentication required")
}

func ctxWithPeerAndBearer(parent context.Context, certs []*x509.Certificate, bearer string) context.Context {
	p := &peer.Peer{
		AuthInfo: credentials.TLSInfo{
			State: tls.ConnectionState{
				PeerCertificates: certs,
			},
		},
	}
	ctx := peer.NewContext(parent, p)
	md := metadata.Pairs("authorization", "Bearer "+bearer)
	return metadata.NewIncomingContext(ctx, md)
}

func ctxWithNoPeer(parent context.Context) context.Context {
	md := metadata.Pairs("authorization", "Bearer some-token")
	return metadata.NewIncomingContext(parent, md)
}

var noopHandler grpc.UnaryHandler = func(ctx context.Context, req interface{}) (interface{}, error) {
	return struct{}{}, nil
}

var unaryInfo = &grpc.UnaryServerInfo{FullMethod: "/test/Method"}

func TestInterceptor_DenyCheckerReturnsPermissionDenied(t *testing.T) {
	core, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	srv := gateway.NewGRPCServer(core, denyChecker{})
	interceptor := srv.AuthUnaryInterceptor()

	handlerCalled := false
	_, err = interceptor(context.Background(), nil, unaryInfo, func(ctx context.Context, req interface{}) (interface{}, error) {
		handlerCalled = true
		return nil, nil
	})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got %v", err)
	}
	if st.Code() != codes.PermissionDenied {
		t.Errorf("expected PermissionDenied, got %v", st.Code())
	}
	if handlerCalled {
		t.Error("handler must not be called when checker denies")
	}
}

func TestInterceptor_AllowCheckerCallsHandler(t *testing.T) {
	core, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	srv := gateway.NewGRPCServer(core, allowChecker{})
	interceptor := srv.AuthUnaryInterceptor()

	ctx := ctxWithPeerAndBearer(context.Background(), nil, "tok")
	handlerCalled := false
	_, err = interceptor(ctx, nil, unaryInfo, func(ctx context.Context, req interface{}) (interface{}, error) {
		handlerCalled = true
		return struct{}{}, nil
	})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if !handlerCalled {
		t.Error("handler must be called when checker allows")
	}
}

func TestInterceptor_NoPeerDenies(t *testing.T) {
	core, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	srv := gateway.NewGRPCServer(core, denyChecker{})
	interceptor := srv.AuthUnaryInterceptor()

	ctx := ctxWithNoPeer(context.Background())
	_, err = interceptor(ctx, nil, unaryInfo, noopHandler)
	if err == nil {
		t.Fatal("expected denial when no peer, got nil")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.PermissionDenied {
		t.Errorf("expected PermissionDenied, got %v", st.Code())
	}
}

func TestInterceptor_BearerStrippedAndForwarded(t *testing.T) {
	core, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	var capturedBearer string
	capChecker := &capturingChecker{
		capturedBearer: &capturedBearer,
	}
	srv := gateway.NewGRPCServer(core, capChecker)
	interceptor := srv.AuthUnaryInterceptor()

	ctx := ctxWithPeerAndBearer(context.Background(), nil, "my-secret-token")
	_, _ = interceptor(ctx, nil, unaryInfo, noopHandler)

	if capturedBearer != "my-secret-token" {
		t.Errorf("expected bearer 'my-secret-token', got %q", capturedBearer)
	}
}

func TestInterceptor_NoBearerPrefixPassedAsIs(t *testing.T) {
	core, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	var capturedBearer string
	capChecker := &capturingChecker{capturedBearer: &capturedBearer}
	srv := gateway.NewGRPCServer(core, capChecker)
	interceptor := srv.AuthUnaryInterceptor()

	md := metadata.Pairs("authorization", "rawtoken")
	ctx := metadata.NewIncomingContext(peer.NewContext(context.Background(), &peer.Peer{
		AuthInfo: credentials.TLSInfo{State: tls.ConnectionState{}},
	}), md)
	_, _ = interceptor(ctx, nil, unaryInfo, noopHandler)
	if capturedBearer != "rawtoken" {
		t.Errorf("expected 'rawtoken', got %q", capturedBearer)
	}
}

type capturingChecker struct {
	capturedBearer *string
}

func (c *capturingChecker) Check(_ context.Context, _ []*x509.Certificate, bearer string) (gateway.Principal, error) {
	*c.capturedBearer = bearer
	return gateway.Principal{Subject: "s", SAN: "san"}, nil
}

type capturingCertsChecker struct {
	capturedCerts *[]*x509.Certificate
}

func (c *capturingCertsChecker) Check(_ context.Context, certs []*x509.Certificate, _ string) (gateway.Principal, error) {
	*c.capturedCerts = certs
	return gateway.Principal{Subject: "s", SAN: "san"}, nil
}

func TestInterceptor_CertsForwardedToChecker(t *testing.T) {
	core, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	var capturedCerts []*x509.Certificate
	capChecker := &capturingCertsChecker{capturedCerts: &capturedCerts}
	srv := gateway.NewGRPCServer(core, capChecker)
	interceptor := srv.AuthUnaryInterceptor()

	injected := &x509.Certificate{DNSNames: []string{"agent.test"}}
	ctx := ctxWithPeerAndBearer(context.Background(), []*x509.Certificate{injected}, "tok")

	_, err = interceptor(ctx, nil, unaryInfo, noopHandler)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(capturedCerts) != 1 {
		t.Fatalf("expected 1 cert forwarded to checker, got %d", len(capturedCerts))
	}
	if len(capturedCerts[0].DNSNames) == 0 || capturedCerts[0].DNSNames[0] != "agent.test" {
		t.Errorf("expected DNSNames=[agent.test], got %v", capturedCerts[0].DNSNames)
	}
}

func TestInterceptor_NoPeerCertsForwardedEmpty(t *testing.T) {
	core, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	var capturedCerts []*x509.Certificate
	capChecker := &capturingCertsChecker{capturedCerts: &capturedCerts}
	srv := gateway.NewGRPCServer(core, capChecker)
	interceptor := srv.AuthUnaryInterceptor()

	ctx := ctxWithNoPeer(context.Background())
	_, _ = interceptor(ctx, nil, unaryInfo, noopHandler)

	if len(capturedCerts) != 0 {
		t.Errorf("expected empty certs slice for no-peer context, got len=%d", len(capturedCerts))
	}
}

func TestNewGRPCServer_NilCorePanics(t *testing.T) {
	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("expected panic for nil core, got none")
		}
	}()
	checker := allowChecker{}
	gateway.NewGRPCServer(nil, checker)
}

func TestNewGRPCServer_NilCheckerPanics(t *testing.T) {
	core, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("expected panic for nil checker, got none")
		}
	}()
	gateway.NewGRPCServer(core, nil)
}

func TestInterceptor_PrincipalStoredInContext(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	srv := gateway.NewGRPCServer(c, allowChecker{})
	interceptor := srv.AuthUnaryInterceptor()

	ctx := ctxWithPeerAndBearer(context.Background(), nil, "tok")
	var gotPrincipal gateway.Principal
	_, err = interceptor(ctx, nil, unaryInfo, func(ctx context.Context, req interface{}) (interface{}, error) {
		gotPrincipal = gateway.PrincipalFromContext(ctx)
		return struct{}{}, nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gotPrincipal.Subject != "test-agent" {
		t.Errorf("expected Subject='test-agent', got %q", gotPrincipal.Subject)
	}
}

func newTestCore(opts ...func(*fakeStatPort)) (*gateway.Core, error) {
	stat := &fakeStatPort{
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
	for _, o := range opts {
		o(stat)
	}
	return gateway.NewCore("test-tenant", false, alwaysProf{}, alwaysPrev{}, stat, &fakeFed{})
}

type fakeStatPort struct {
	js  gateway.JobStatus
	err error
}

func (f *fakeStatPort) Status(_ context.Context, _, _ string) (gateway.JobStatus, error) {
	return f.js, f.err
}

type alwaysProf struct{}

func (alwaysProf) Profile(_ context.Context, _, _, _, _ string, _ int64) ([]gateway.Metric, error) {
	return []gateway.Metric{{Family: "completeness", Value: 0.99, Passed: true}}, nil
}

type alwaysPrev struct{}

func (alwaysPrev) Preview(_ context.Context, _, _, _ string, _ int64) (gateway.Preview, error) {
	return gateway.Preview{TenantID: "t1", SourceID: "s1", SampleSize: 50}, nil
}

func startBufconnServer(t *testing.T, core *gateway.Core, checker gateway.Checker) (sdkwire.DataPlaneClient, func()) {
	t.Helper()
	const bufSize = 1 << 20
	lis := newBufconnListener(bufSize)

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
	client := sdkwire.NewDataPlaneClient(conn)
	cleanup := func() {
		conn.Close()
		gs.Stop()
	}
	return client, cleanup
}

func TestE2E_CleanJobStatus_Success(t *testing.T) {
	core, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	client, cleanup := startBufconnServer(t, core, allowChecker{})
	defer cleanup()

	resp, err := client.CleanJobStatus(context.Background(), &sdkwire.CleanJobStatusRequest{
		Tenant: "tenant-a",
		JobId:  "job-1",
	})
	if err != nil {
		t.Fatalf("CleanJobStatus: %v", err)
	}
	if resp.GetId() != "job-1" {
		t.Errorf("expected id=job-1, got %q", resp.GetId())
	}
	if resp.GetState() != "running" {
		t.Errorf("expected state=running, got %q", resp.GetState())
	}
	if resp.GetChunksTotal() != 10 {
		t.Errorf("expected chunks_total=10, got %d", resp.GetChunksTotal())
	}
	if resp.GetChunksDone() != 4 {
		t.Errorf("expected chunks_done=4, got %d", resp.GetChunksDone())
	}
	if resp.GetApplied() != 100 {
		t.Errorf("expected applied=100, got %d", resp.GetApplied())
	}
	if resp.GetSkippedFresh() != 5 {
		t.Errorf("expected skipped_fresh=5, got %d", resp.GetSkippedFresh())
	}
	if resp.GetUnchanged() != 2 {
		t.Errorf("expected unchanged=2, got %d", resp.GetUnchanged())
	}
	if resp.GetQuarantined() != 1 {
		t.Errorf("expected quarantined=1, got %d", resp.GetQuarantined())
	}
	if resp.GetSealedRoot() != "abc123" {
		t.Errorf("expected sealed_root=abc123, got %q", resp.GetSealedRoot())
	}
	if resp.GetHalted() {
		t.Error("expected halted=false")
	}
	if len(resp.GetQualityDelta()) != 1 {
		t.Fatalf("expected 1 quality delta, got %d", len(resp.GetQualityDelta()))
	}
	d := resp.GetQualityDelta()[0]
	if d.GetFamily() != "completeness" {
		t.Errorf("expected family=completeness, got %q", d.GetFamily())
	}
	if d.GetColumn() != "email" {
		t.Errorf("expected column=email, got %q", d.GetColumn())
	}
	if d.GetBefore() != 0.8 {
		t.Errorf("expected before=0.8, got %v", d.GetBefore())
	}
	if d.GetAfter() != 0.95 {
		t.Errorf("expected after=0.95, got %v", d.GetAfter())
	}
}

func TestE2E_CleanJobStatus_HaltedError(t *testing.T) {
	gw, err := newTestCore(func(s *fakeStatPort) {
		s.err = adaptercore.New(adaptercore.CLEAN_JOB_HALTED, "job halted by quality gate")
	})
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	client, cleanup := startBufconnServer(t, gw, allowChecker{})
	defer cleanup()

	_, err = client.CleanJobStatus(context.Background(), &sdkwire.CleanJobStatusRequest{
		Tenant: "tenant-a",
		JobId:  "job-1",
	})
	if err == nil {
		t.Fatal("expected error for CLEAN_JOB_HALTED, got nil")
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status, got %v", err)
	}
	if st.Code() != codes.FailedPrecondition {
		t.Errorf("expected FailedPrecondition, got %v", st.Code())
	}
	found := false
	for _, detail := range st.Details() {
		if env, ok := detail.(*sdkwire.ErrorEnvelope); ok {
			found = true
			if env.GetCode() != sdkwire.ErrorCode(adaptercore.CLEAN_JOB_HALTED) {
				t.Errorf("expected envelope code %d, got %d", adaptercore.CLEAN_JOB_HALTED, env.GetCode())
			}
		}
	}
	if !found {
		t.Error("expected ErrorEnvelope detail in gRPC status, not found")
	}
}

func TestE2E_UnauthenticatedCall(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	client, cleanup := startBufconnServer(t, c, denyChecker{})
	defer cleanup()

	_, err = client.CleanJobStatus(context.Background(), &sdkwire.CleanJobStatusRequest{
		Tenant: "t",
		JobId:  "j",
	})
	if err == nil {
		t.Fatal("expected auth denial, got nil")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.PermissionDenied {
		t.Errorf("expected PermissionDenied, got %v", st.Code())
	}
}

func TestE2E_CleanJobStatus_TenantOverride(t *testing.T) {
	stat := &struct {
		gotTenant string
	}{}

	statPort := &capturingStatPort{out: &stat.gotTenant}
	c, err := gateway.NewCore("configured-tenant", false, alwaysProf{}, alwaysPrev{}, statPort, &fakeFed{})
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}
	client, cleanup := startBufconnServer(t, c, allowChecker{})
	defer cleanup()

	_, _ = client.CleanJobStatus(context.Background(), &sdkwire.CleanJobStatusRequest{
		Tenant: "attacker-tenant",
		JobId:  "job-1",
	})
	if stat.gotTenant != "configured-tenant" {
		t.Errorf("port received tenant %q, want %q (configured)", stat.gotTenant, "configured-tenant")
	}
}

type capturingStatPort struct {
	out *string
}

func (p *capturingStatPort) Status(_ context.Context, tenant, _ string) (gateway.JobStatus, error) {
	*p.out = tenant
	return gateway.JobStatus{ID: "job-1", State: "running"}, nil
}

func TestE2E_Profile_Success(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	client, cleanup := startBufconnServer(t, c, allowChecker{})
	defer cleanup()

	resp, err := client.Profile(context.Background(), &sdkwire.ProfileRequest{
		Tenant:         "tenant-a",
		Source:         "src1",
		Region:         "us-east-1",
		RulesetName:    "default",
		RulesetVersion: 1,
	})
	if err != nil {
		t.Fatalf("Profile: %v", err)
	}
	if len(resp.GetMetrics()) != 1 {
		t.Fatalf("expected 1 metric, got %d", len(resp.GetMetrics()))
	}
	m := resp.GetMetrics()[0]
	if m.GetFamily() != "completeness" {
		t.Errorf("expected family=completeness, got %q", m.GetFamily())
	}
	if !m.GetPassed() {
		t.Error("expected passed=true")
	}
}

func TestE2E_CleansePreview_Success(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	client, cleanup := startBufconnServer(t, c, allowChecker{})
	defer cleanup()

	resp, err := client.CleansePreview(context.Background(), &sdkwire.CleansePreviewRequest{
		Tenant:     "tenant-a",
		OperatorId: "op1",
		Name:       "ruleset-v1",
		Version:    1,
	})
	if err != nil {
		t.Fatalf("CleansePreview: %v", err)
	}
	if resp.GetTenantId() != "t1" {
		t.Errorf("expected tenant_id=t1, got %q", resp.GetTenantId())
	}
	if resp.GetSourceId() != "s1" {
		t.Errorf("expected source_id=s1, got %q", resp.GetSourceId())
	}
	if resp.GetSampleSize() != 50 {
		t.Errorf("expected sample_size=50, got %d", resp.GetSampleSize())
	}
}

func TestPrincipalFromContext_NotInContext(t *testing.T) {
	p := gateway.PrincipalFromContext(context.Background())
	if p.Subject != "" || p.SAN != "" {
		t.Errorf("expected zero Principal, got %+v", p)
	}
}

func TestInterceptor_NonTLSAuthInfo(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	var capturedCerts []*x509.Certificate
	capChecker := &capturingCertsChecker{capturedCerts: &capturedCerts}
	srv := gateway.NewGRPCServer(c, capChecker)
	interceptor := srv.AuthUnaryInterceptor()

	nonTLSPeer := &peer.Peer{AuthInfo: &nonTLSAuthInfo{}}
	ctx := peer.NewContext(context.Background(), nonTLSPeer)
	md := metadata.Pairs("authorization", "Bearer tok")
	ctx = metadata.NewIncomingContext(ctx, md)

	_, _ = interceptor(ctx, nil, unaryInfo, noopHandler)
	if len(capturedCerts) != 0 {
		t.Errorf("expected nil/empty certs for non-TLS AuthInfo, got %d", len(capturedCerts))
	}
}

type nonTLSAuthInfo struct{}

func (nonTLSAuthInfo) AuthType() string { return "fake" }

func TestE2E_CleansePreview_Error(t *testing.T) {
	errPrev := &errPreviewer{err: adaptercore.New(adaptercore.SOURCE_UNAVAILABLE, "previewer down")}
	c, err := gateway.NewCore("test-tenant", false, alwaysProf{}, errPrev, &fakeStatPort{}, &fakeFed{})
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}
	client, cleanup := startBufconnServer(t, c, allowChecker{})
	defer cleanup()

	_, err = client.CleansePreview(context.Background(), &sdkwire.CleansePreviewRequest{
		Tenant:     "tenant-a",
		OperatorId: "op1",
		Name:       "ruleset-v1",
		Version:    1,
	})
	if err == nil {
		t.Fatal("expected error from CleansePreview, got nil")
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got %v", err)
	}
	if st.Code() != codes.Unavailable {
		t.Errorf("expected Unavailable, got %v", st.Code())
	}
}

type errPreviewer struct{ err error }

func (e *errPreviewer) Preview(_ context.Context, _, _, _ string, _ int64) (gateway.Preview, error) {
	return gateway.Preview{}, e.err
}

type colPreviewer struct{}

func (colPreviewer) Preview(_ context.Context, _, _, _ string, _ int64) (gateway.Preview, error) {
	return gateway.Preview{
		TenantID:        "t1",
		SourceID:        "s1",
		SampleSize:      100,
		QuarantinedRows: 2,
		Columns: []gateway.ColumnChange{
			{Column: "email", Changed: 5, Quarantined: 1},
			{Column: "phone", Changed: 3, Quarantined: 0},
		},
	}, nil
}

func TestE2E_CleansePreview_WithColumns(t *testing.T) {
	c, err := gateway.NewCore("test-tenant", false, alwaysProf{}, colPreviewer{}, &fakeStatPort{}, &fakeFed{})
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}
	client, cleanup := startBufconnServer(t, c, allowChecker{})
	defer cleanup()

	resp, err := client.CleansePreview(context.Background(), &sdkwire.CleansePreviewRequest{
		Tenant:     "tenant-a",
		OperatorId: "op1",
		Name:       "ruleset-v1",
		Version:    1,
	})
	if err != nil {
		t.Fatalf("CleansePreview: %v", err)
	}
	if len(resp.GetColumns()) != 2 {
		t.Fatalf("expected 2 columns, got %d", len(resp.GetColumns()))
	}
	col := resp.GetColumns()[0]
	if col.GetColumn() != "email" {
		t.Errorf("expected column=email, got %q", col.GetColumn())
	}
	if col.GetChanged() != 5 {
		t.Errorf("expected changed=5, got %d", col.GetChanged())
	}
	if col.GetQuarantined() != 1 {
		t.Errorf("expected quarantined=1, got %d", col.GetQuarantined())
	}
}

func TestE2E_Profile_MissingTenant(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	client, cleanup := startBufconnServer(t, c, allowChecker{})
	defer cleanup()

	_, err = client.Profile(context.Background(), &sdkwire.ProfileRequest{
		Source: "src1",
	})
	if err != nil {
		t.Fatalf("expected success when tenant overridden by Core, got: %v", err)
	}
}

type bufconnListener struct {
	ch   chan net.Conn
	done chan struct{}
}

func newBufconnListener(_ int) *bufconnListener {
	return &bufconnListener{
		ch:   make(chan net.Conn, 16),
		done: make(chan struct{}),
	}
}

func (l *bufconnListener) Dial() (net.Conn, error) {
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

func (l *bufconnListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.ch:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *bufconnListener) Close() error {
	select {
	case <-l.done:
	default:
		close(l.done)
	}
	return nil
}

func (l *bufconnListener) Addr() net.Addr {
	return &net.TCPAddr{IP: net.IP{127, 0, 0, 1}, Port: 0}
}

func TestE2E_FederatedQuery_ForcesTenantAndMerges(t *testing.T) {
	fed := &fakeFed{result: gateway.FederatedResult{
		Records:    []gateway.FederatedRecord{{Fields: map[string]string{"id": "1", "email": "REDACTED"}}},
		RowCount:   1,
		Sources:    []string{"gcal", "zendesk"},
		LineageID:  "lin-1",
		ContentSHA: "sha-1",
	}}
	core, err := gateway.NewCore("test-tenant", false, alwaysProf{}, alwaysPrev{}, &fakeStatPort{}, fed)
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}
	client, cleanup := startBufconnServer(t, core, allowChecker{})
	defer cleanup()

	resp, err := client.FederatedQuery(context.Background(), &sdkwire.FederatedQueryRequest{
		Tenant: "hostile",
		Targets: []*sdkwire.FederatedTargetMsg{
			{Source: "gcal", Object: "events", Predicates: &sdkwire.FilterDoc{}, Fields: []string{"id"}},
			{Source: "zendesk", Object: "tickets"},
		},
		Links: []string{"cust_meeting"},
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("FederatedQuery: %v", err)
	}
	if resp.GetRowCount() != 1 || len(resp.GetRecords()) != 1 {
		t.Fatalf("want 1 record, got row_count=%d len=%d", resp.GetRowCount(), len(resp.GetRecords()))
	}
	if got := resp.GetRecords()[0].GetFields()["email"]; got != "REDACTED" {
		t.Errorf("record field email = %q, want REDACTED", got)
	}
	if resp.GetLineageId() != "lin-1" || resp.GetContentSha() != "sha-1" {
		t.Errorf("provenance = (%q,%q), want (lin-1,sha-1)", resp.GetLineageId(), resp.GetContentSha())
	}
	if got := resp.GetSources(); len(got) != 2 || got[0] != "gcal" {
		t.Errorf("sources = %v, want [gcal zendesk]", got)
	}
	if fed.gotTenant != "test-tenant" {
		t.Fatalf("hostile body tenant must be ignored; federator saw %q", fed.gotTenant)
	}
}

func TestE2E_Catalog_ForcesTenant(t *testing.T) {
	fed := &fakeFed{schema: gateway.UnifiedSchema{Sources: []gateway.UnifiedSource{
		{Source: "gcal", AuthState: "ok", Objects: []string{"events"}, Fresh: true},
	}}}
	core, err := gateway.NewCore("acme", false, alwaysProf{}, alwaysPrev{}, &fakeStatPort{}, fed)
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}
	client, cleanup := startBufconnServer(t, core, allowChecker{})
	defer cleanup()

	resp, err := client.Catalog(context.Background(), &sdkwire.CatalogRequest{Tenant: "hostile"})
	if err != nil {
		t.Fatalf("Catalog: %v", err)
	}
	if len(resp.GetSources()) != 1 || resp.GetSources()[0].GetSource() != "gcal" {
		t.Fatalf("catalog sources = %v", resp.GetSources())
	}
	if fed.gotTenant != "acme" {
		t.Fatalf("body tenant must be ignored; federator saw %q", fed.gotTenant)
	}
}

func TestGRPC_FlooredQueryRefusesRatherThanReturningEmpty(t *testing.T) {
	fed := &fakeFed{result: gateway.FederatedResult{ParcelWire: "sealed-wire-bytes"}}
	core, err := gateway.NewCore("test-tenant", false, alwaysProf{}, alwaysPrev{}, &fakeStatPort{}, fed)
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}
	client, cleanup := startBufconnServer(t, core, allowChecker{})
	defer cleanup()

	resp, err := client.FederatedQuery(context.Background(), &sdkwire.FederatedQueryRequest{
		Targets: []*sdkwire.FederatedTargetMsg{{Source: "crm", Object: "contacts"}},
		Limit:   10,
	})
	if err == nil {
		t.Fatalf("a floored read must refuse, got row_count=%d", resp.GetRowCount())
	}
	if resp != nil {
		t.Fatalf("a refusal must carry no response at all, got %+v", resp)
	}
	if got := status.Code(err); got != codes.PermissionDenied {
		t.Fatalf("code = %v, want PermissionDenied", got)
	}
	msg := status.Convert(err).Message()
	if !strings.Contains(msg, "transport") {
		t.Fatalf("the message must name the TRANSPORT limitation, got %q", msg)
	}
	if !strings.Contains(msg, "/v1/parcel/issue") {
		t.Fatalf("the message must name the route that DOES carry a parcel, got %q", msg)
	}
	for _, forbidden := range []string{"floor", "crm", "contacts", "sensitiv", "restricted", "confidential"} {
		if strings.Contains(strings.ToLower(msg), forbidden) {
			t.Fatalf("the refusal must not contain %q: %q", forbidden, msg)
		}
	}
}

func TestGRPC_BelowFloorQueryIsUnchanged(t *testing.T) {
	fed := &fakeFed{result: gateway.FederatedResult{
		Records:  []gateway.FederatedRecord{{Fields: map[string]string{"id": "1"}}},
		RowCount: 1,
		Sources:  []string{"crm"},
	}}
	core, err := gateway.NewCore("test-tenant", false, alwaysProf{}, alwaysPrev{}, &fakeStatPort{}, fed)
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}
	client, cleanup := startBufconnServer(t, core, allowChecker{})
	defer cleanup()

	resp, err := client.FederatedQuery(context.Background(), &sdkwire.FederatedQueryRequest{
		Targets: []*sdkwire.FederatedTargetMsg{{Source: "crm", Object: "contacts"}},
		Limit:   10,
	})
	if err != nil {
		t.Fatalf("an unfloored read must be unchanged: %v", err)
	}
	if resp.GetRowCount() != 1 || len(resp.GetRecords()) != 1 {
		t.Fatalf("want 1 record, got row_count=%d len=%d", resp.GetRowCount(), len(resp.GetRecords()))
	}
}

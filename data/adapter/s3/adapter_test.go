package s3_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	s3pkg "github.com/ericx057/supercluster-dataplane/data/adapter/s3"
)

type noopObserver struct{}

func (noopObserver) Log(_ context.Context, _ base.LogLevel, _ string, _ map[string]string) {}
func (noopObserver) RecordOp(_ context.Context, _ base.OpInfo)                             {}
func (noopObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, base.SpanCloser) {
	return ctx, base.SpanCloserFunc(func() {})
}

type noopSandbox struct{}

func (noopSandbox) Run(ctx context.Context, _ base.Budget, fn func(context.Context) error) error {
	return fn(ctx)
}

type countingDriver struct {
	mu         sync.Mutex
	openCount  int
	closeCount int
	openErr    error

	sseAlgorithm map[string]string
	sseKeyID     map[string]string
}

func newCountingDriver() *countingDriver {
	return &countingDriver{
		sseAlgorithm: make(map[string]string),
		sseKeyID:     make(map[string]string),
	}
}

func (d *countingDriver) Open(ctx context.Context, cfg s3pkg.S3Config) (s3pkg.Client, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.openErr != nil {
		return nil, d.openErr
	}
	d.openCount++
	return &countingClient{driver: d}, nil
}

func (d *countingDriver) Close(c s3pkg.Client) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.closeCount++
	return nil
}

func (d *countingDriver) OpenCalls() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.openCount
}

func (d *countingDriver) CloseCalls() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.closeCount
}

func (d *countingDriver) setSseForBucket(bucket, algo, keyID string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.sseAlgorithm[bucket] = algo
	d.sseKeyID[bucket] = keyID
}

type countingClient struct {
	driver    *countingDriver
	headCount int
	mu        sync.Mutex
}

func (c *countingClient) GetObject(_ context.Context, _ s3pkg.GetObjectInput) (*s3pkg.GetObjectOutput, error) {
	return nil, errors.New("not implemented in test")
}
func (c *countingClient) PutObject(_ context.Context, _ s3pkg.PutObjectInput) (*s3pkg.PutObjectOutput, error) {
	return nil, errors.New("not implemented in test")
}
func (c *countingClient) DeleteObject(_ context.Context, _ s3pkg.DeleteObjectInput) (*s3pkg.DeleteObjectOutput, error) {
	return nil, errors.New("not implemented in test")
}
func (c *countingClient) ListObjectsV2(_ context.Context, _ s3pkg.ListObjectsV2Input) (*s3pkg.ListObjectsV2Output, error) {
	return nil, errors.New("not implemented in test")
}
func (c *countingClient) HeadObject(_ context.Context, in s3pkg.HeadObjectInput) (*s3pkg.HeadObjectOutput, error) {
	c.mu.Lock()
	c.headCount++
	c.mu.Unlock()
	return &s3pkg.HeadObjectOutput{}, nil
}
func (c *countingClient) CopyObject(_ context.Context, _ s3pkg.CopyObjectInput) (*s3pkg.CopyObjectOutput, error) {
	return nil, errors.New("not implemented in test")
}
func (c *countingClient) GetBucketEncryption(_ context.Context, in s3pkg.GetBucketEncryptionInput) (*s3pkg.GetBucketEncryptionOutput, error) {
	c.driver.mu.Lock()
	algo := c.driver.sseAlgorithm[in.Bucket]
	keyID := c.driver.sseKeyID[in.Bucket]
	c.driver.mu.Unlock()
	return &s3pkg.GetBucketEncryptionOutput{
		SSEAlgorithm: algo,
		SSEKMSKeyID:  keyID,
	}, nil
}
func (c *countingClient) GetBucketObjectLockConfig(_ context.Context, _ s3pkg.GetBucketObjectLockConfigInput) (*s3pkg.GetBucketObjectLockConfigOutput, error) {
	return &s3pkg.GetBucketObjectLockConfigOutput{}, nil
}

func validConfig(bucket, prefix string) core.ConnectionConfig {
	return core.ConnectionConfig{
		Tenant:   "tenant-1",
		SourceID: "src-1",
		Options: map[string]string{
			"region":           "us-east-1",
			"buckets":          bucket,
			"allowed_prefixes": prefix,
		},
	}
}

func restrictedKMSConfig(bucket, prefix string) core.ConnectionConfig {
	return core.ConnectionConfig{
		Tenant:   "tenant-1",
		SourceID: "src-1",
		Options: map[string]string{
			"region":           "us-east-1",
			"buckets":          bucket,
			"allowed_prefixes": prefix,
			"restricted":       "true",
			"sse_mode":         "sse-kms",
			"kms_key_arn":      "arn:aws:kms:us-east-1:123456789012:key/test-key",
		},
	}
}

func TestNewS3Adapter_NilDriverFails(t *testing.T) {
	t.Parallel()
	obs := noopObserver{}
	sb := noopSandbox{}
	_, err := s3pkg.NewS3Adapter(nil, obs, sb)
	if err == nil {
		t.Fatal("expected error when driver is nil, got nil")
	}
}

func TestNewS3Adapter_NilObserverAllowed(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()
	sb := noopSandbox{}
	a, err := s3pkg.NewS3Adapter(d, nil, sb)
	if err != nil {
		t.Fatalf("expected nil error with nil observer, got %v", err)
	}
	if a == nil {
		t.Fatal("expected non-nil adapter")
	}
}

func TestNewS3Adapter_NilSandboxAllowed(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()
	obs := noopObserver{}
	a, err := s3pkg.NewS3Adapter(d, obs, nil)
	if err != nil {
		t.Fatalf("expected nil error with nil sandbox, got %v", err)
	}
	if a == nil {
		t.Fatal("expected non-nil adapter")
	}
}

func TestS3Adapter_ImplementsCoreAdapter(t *testing.T) {
	t.Parallel()
	var _ core.Adapter = (*s3pkg.S3Adapter)(nil)
}

func TestS3Adapter_ID_Stable(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()
	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}
	if got := a.ID(); got != core.AdapterID("s3") {
		t.Fatalf("ID() = %q, want %q", got, "s3")
	}
}

func TestS3Adapter_Version_DefaultAndOverride(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()

	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}
	if a.Version() == "" {
		t.Fatal("Version() must be non-empty by default")
	}

	const want = "v9.9.9"
	a2, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{},
		s3pkg.WithAdapterVersion(want),
	)
	if err != nil {
		t.Fatalf("NewS3Adapter with version: %v", err)
	}
	if got := a2.Version(); got != want {
		t.Fatalf("Version() = %q, want %q", got, want)
	}
}

func TestS3Adapter_Connect_Success(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()
	d.setSseForBucket("my-bucket", "", "")

	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	cfg := validConfig("my-bucket", "data/")
	conn, err := a.Connect(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if conn == nil {
		t.Fatal("Connect returned nil connection")
	}
	if conn.ID() == "" {
		t.Fatal("connection ID must be non-empty")
	}
	if d.OpenCalls() != 1 {
		t.Fatalf("Open called %d times, want 1", d.OpenCalls())
	}
}

func TestS3Adapter_Connect_InvalidConfig_NoDial(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()

	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	cfg := core.ConnectionConfig{
		Tenant:   "tenant-1",
		SourceID: "src-1",
		Options: map[string]string{
			"buckets":          "my-bucket",
			"allowed_prefixes": "data/",
		},
	}
	_, err = a.Connect(context.Background(), cfg)
	if err == nil {
		t.Fatal("Connect with missing region should fail")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("error is %T, want *core.Error", err)
	}
	if d.OpenCalls() != 0 {
		t.Fatalf("Open called %d times, want 0 — dial must not happen on parse error", d.OpenCalls())
	}
}

func TestS3Adapter_Connect_RestrictedWithoutKMS_FailsBeforeDial(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()

	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	cfg := core.ConnectionConfig{
		Tenant:   "tenant-1",
		SourceID: "src-1",
		Options: map[string]string{
			"region":           "us-east-1",
			"buckets":          "my-bucket",
			"allowed_prefixes": "data/",
			"restricted":       "true",
			"sse_mode":         "sse-s3",
		},
	}
	_, err = a.Connect(context.Background(), cfg)
	if err == nil {
		t.Fatal("Connect with restricted+sse-s3 should fail")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("error is %T, want *core.Error", err)
	}
	if d.OpenCalls() != 0 {
		t.Fatalf("Open called %d times, want 0", d.OpenCalls())
	}
}

func TestS3Adapter_Connect_BucketSSEMismatch_RestrictedSource(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()

	d.setSseForBucket("restricted-bucket", "AES256", "")

	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	cfg := restrictedKMSConfig("restricted-bucket", "data/")
	_, err = a.Connect(context.Background(), cfg)
	if err == nil {
		t.Fatal("Connect with SSE mismatch should fail")
	}

	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("error is %T, want *core.Error", err)
	}
	if ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("error code = %v, want PERMISSION_DENIED", ce.Code)
	}
	if ce.Message != "s3_connect_bucket_sse_mismatch" {
		t.Fatalf("error token = %q, want %q", ce.Message, "s3_connect_bucket_sse_mismatch")
	}
	if errStr := ce.Error(); strings.Contains(errStr, "restricted-bucket") {
		t.Fatalf("bucket name leaked in error surface: %q", errStr)
	}
}

type headErrClient struct {
	*countingClient
	headErr error
}

func (c *headErrClient) HeadObject(_ context.Context, _ s3pkg.HeadObjectInput) (*s3pkg.HeadObjectOutput, error) {
	c.mu.Lock()
	c.headCount++
	c.mu.Unlock()
	return nil, c.headErr
}

type headErrDriver struct {
	mu           sync.Mutex
	openCount    int
	closeCount   int
	headErr      error
	sseAlgorithm map[string]string
	sseKeyID     map[string]string
}

func newHeadErrDriver(headErr error) *headErrDriver {
	return &headErrDriver{
		headErr:      headErr,
		sseAlgorithm: make(map[string]string),
		sseKeyID:     make(map[string]string),
	}
}

func (d *headErrDriver) Open(_ context.Context, _ s3pkg.S3Config) (s3pkg.Client, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.openCount++
	return &headErrClient{countingClient: &countingClient{}, headErr: d.headErr}, nil
}

func (d *headErrDriver) Close(_ s3pkg.Client) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.closeCount++
	return nil
}

func (d *headErrDriver) CloseCalls() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.closeCount
}

func TestS3Adapter_Connect_Race_NoNilDeref(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()

	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	cfg := validConfig("my-bucket", "data/")
	const goroutines = 50

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			conn, connErr := a.Connect(context.Background(), cfg)
			if connErr == nil && conn != nil {
				_ = a.Close(conn)
			}
		}()
	}
	wg.Wait()
}

func TestS3Adapter_Close_Idempotent_PerConnection(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()

	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	conn, err := a.Connect(context.Background(), validConfig("my-bucket", "data/"))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}

	if err := a.Close(conn); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := a.Close(conn); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if got := d.CloseCalls(); got != 1 {
		t.Fatalf("driver.Close called %d times, want 1", got)
	}
}

func TestS3Adapter_Close_OnAdapter_NilsClient(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()

	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	conn, err := a.Connect(context.Background(), validConfig("my-bucket", "data/"))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := a.Close(conn); err != nil {
		t.Fatalf("Close: %v", err)
	}

	conn2, err := a.Connect(context.Background(), validConfig("my-bucket", "data/"))
	if err != nil {
		t.Fatalf("second Connect after Close: %v", err)
	}
	if conn2 == nil {
		t.Fatal("second Connect returned nil")
	}
	if d.OpenCalls() != 2 {
		t.Fatalf("Open called %d times after reconnect, want 2", d.OpenCalls())
	}
}

func TestS3Adapter_Ping_DelegatesToDriver(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()

	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	conn, err := a.Connect(context.Background(), validConfig("my-bucket", "data/"))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}

	if err := a.Ping(context.Background(), conn); err != nil {
		t.Fatalf("Ping: %v", err)
	}
}

func TestS3Adapter_HealthCheck_ComposesFromBase(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()

	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	conn, err := a.Connect(context.Background(), validConfig("my-bucket", "data/"))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}

	h, err := a.HealthCheck(context.Background(), conn)
	if err != nil {
		t.Fatalf("HealthCheck: %v", err)
	}
	if h.Status == core.HealthUnspecified {
		t.Fatal("HealthCheck returned HealthUnspecified after successful Ping")
	}
}

func TestS3Adapter_StubMethods_FeatureDisabledOrPlaceholder(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()

	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	conn, connErr := a.Connect(context.Background(), validConfig("my-bucket", "data/"))
	if connErr != nil {
		t.Fatalf("Connect: %v", connErr)
	}

	ctx := context.Background()

	_, qErr := a.Query(ctx, conn, core.Query{})
	if qErr == nil {
		t.Fatal("Query with empty core.Query should return an error")
	}
	var qCE *core.Error
	if !errors.As(qErr, &qCE) {
		t.Fatalf("Query error is %T (%v), want *core.Error", qErr, qErr)
	}
	if qCE.Code == core.OK {
		t.Fatalf("Query error code = %v, want a non-OK code", qCE.Code)
	}

	_, mErr := a.Mutate(ctx, conn, core.Mutation{})
	assertCoreError(t, "Mutate", mErr, core.INVALID_QUERY, "s3_mutate_unsupported_verb")

	_, stErr := a.Stream(ctx, conn, core.Query{})
	assertCoreError(t, "Stream", stErr, core.INVALID_QUERY, "s3_stream_unsupported_operation")

	_, iErr := a.Introspect(ctx, conn)
	if iErr != nil {
		t.Errorf("Introspect on valid conn: %v", iErr)
	}

	txErr := a.Transaction(ctx, conn, func(_ context.Context, _ core.Connection) error { return nil })
	assertCoreError(t, "Transaction", txErr, core.FEATURE_DISABLED, "s3_transaction_unsupported")

	_, subErr := a.Subscribe(ctx, conn, core.Subscription{})
	assertCoreError(t, "Subscribe", subErr, core.FEATURE_DISABLED, "s3_subscribe_unsupported")
}

func assertCoreError(t *testing.T, method string, err error, wantCode core.ErrorCode, wantToken string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected error, got nil", method)
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("%s: error is %T (%v), want *core.Error", method, err, err)
	}
	if ce.Code != wantCode {
		t.Fatalf("%s: error code = %v, want %v", method, ce.Code, wantCode)
	}
	if ce.Message != wantToken {
		t.Fatalf("%s: error token = %q, want %q", method, ce.Message, wantToken)
	}
}

func TestNewS3Adapter_WithOptions_ErrMapAndVersion(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()
	em := s3pkg.NewErrMap()
	obs := noopObserver{}
	sb := noopSandbox{}

	a, err := s3pkg.NewS3Adapter(d, nil, nil,
		s3pkg.WithAdapterVersion("v2.0.0"),
		s3pkg.WithObserver(obs),
		s3pkg.WithSandbox(sb),
		s3pkg.WithErrMap(em),
	)
	if err != nil {
		t.Fatalf("NewS3Adapter with all options: %v", err)
	}
	if a.Version() != "v2.0.0" {
		t.Fatalf("Version = %q, want %q", a.Version(), "v2.0.0")
	}
}

func TestS3Adapter_Capabilities_Placeholder(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()
	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}
	caps := a.Capabilities()
	if caps.SupportsTransactions {
		t.Fatal("SupportsTransactions must be false in the Task-5 placeholder")
	}
	if caps.SupportsSubscriptions {
		t.Fatal("SupportsSubscriptions must be false in the Task-5 placeholder")
	}
}

func TestS3Adapter_Connect_CancelledContext(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()
	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, connErr := a.Connect(ctx, validConfig("my-bucket", "data/"))
	if connErr == nil {
		t.Fatal("Connect with cancelled context should fail")
	}
}

func TestS3Adapter_Connect_DialFails_ReturnsError(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()
	d.openErr = errors.New("dial failed")

	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	_, connErr := a.Connect(context.Background(), validConfig("my-bucket", "data/"))
	if connErr == nil {
		t.Fatal("Connect should fail when driver.Open errors")
	}
}

func TestS3Adapter_Close_NilConn_IsNoOp(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()
	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}
	if err := a.Close(nil); err != nil {
		t.Fatalf("Close(nil) should be a no-op, got %v", err)
	}
}

type foreignConn struct{}

func (foreignConn) ID() string   { return "foreign" }
func (foreignConn) Close() error { return nil }

func TestS3Adapter_Close_ForeignConn_ReturnsInvalidQuery(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()
	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}
	cerr := a.Close(foreignConn{})
	assertCoreError(t, "Close(foreign)", cerr, core.INVALID_QUERY, "s3_close_foreign_connection")
}

func TestS3Adapter_Ping_ForeignConn_ReturnsInvalidQuery(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()
	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}
	perr := a.Ping(context.Background(), foreignConn{})
	assertCoreError(t, "Ping(foreign)", perr, core.INVALID_QUERY, "s3_ping_foreign_connection")
}

func TestS3Adapter_HealthCheck_Unhealthy_WhenPingFails(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()
	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}
	h, hErr := a.HealthCheck(context.Background(), foreignConn{})
	if hErr == nil {
		t.Fatal("HealthCheck with failing Ping should return error")
	}
	if h.Status != core.HealthUnhealthy {
		t.Fatalf("HealthCheck status = %v, want Unhealthy", h.Status)
	}
}

func TestErrMap_Wrap_NilPassThrough(t *testing.T) {
	t.Parallel()
	em := s3pkg.NewErrMap()
	if em.Wrap(nil) != nil {
		t.Fatal("ErrMap.Wrap(nil) should return nil")
	}
}

func TestErrMap_Wrap_NonNilWrapsAsInternalError(t *testing.T) {
	t.Parallel()
	em := s3pkg.NewErrMap()
	wrapped := em.Wrap(errors.New("some driver error"))
	if wrapped == nil {
		t.Fatal("ErrMap.Wrap(nonNil) should return non-nil")
	}
	if wrapped.Code != core.INTERNAL_ERROR {
		t.Fatalf("ErrMap.Wrap code = %v, want INTERNAL_ERROR", wrapped.Code)
	}
}

func TestS3Connection_Close_Directly(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()
	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	conn, connErr := a.Connect(context.Background(), validConfig("my-bucket", "data/"))
	if connErr != nil {
		t.Fatalf("Connect: %v", connErr)
	}

	if err := conn.Close(); err != nil {
		t.Fatalf("conn.Close(): %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("second conn.Close(): %v", err)
	}
}

func TestS3Adapter_Connect_BucketSSEMismatch_GoodKMSKey(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()
	d.setSseForBucket("restricted-bucket", "aws:kms", "arn:aws:kms:us-east-1:123456789012:key/real-key")

	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	cfg := restrictedKMSConfig("restricted-bucket", "data/")
	conn, connErr := a.Connect(context.Background(), cfg)
	if connErr != nil {
		t.Fatalf("Connect with correct SSE-KMS should succeed, got %v", connErr)
	}
	if conn == nil {
		t.Fatal("Connect returned nil connection")
	}
}

func TestS3Adapter_Ping_HeadNoSuchKey_ReturnsHealthy(t *testing.T) {
	t.Parallel()
	d := newHeadErrDriver(s3pkg.ErrNoSuchKey)

	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	conn, err := a.Connect(context.Background(), validConfig("my-bucket", "data/"))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}

	if err := a.Ping(context.Background(), conn); err != nil {
		t.Fatalf("Ping with ErrNoSuchKey should return nil (healthy), got %v", err)
	}
}

func TestS3Adapter_Ping_HeadAccessDenied_ReturnsError(t *testing.T) {
	t.Parallel()
	d := newHeadErrDriver(s3pkg.ErrAccessDenied)

	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	conn, err := a.Connect(context.Background(), validConfig("my-bucket", "data/"))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}

	pingErr := a.Ping(context.Background(), conn)
	if pingErr == nil {
		t.Fatal("Ping with ErrAccessDenied should return error, got nil")
	}
	var ce *core.Error
	if !errors.As(pingErr, &ce) {
		t.Fatalf("Ping error is %T (%v), want *core.Error", pingErr, pingErr)
	}
}

func TestS3Adapter_Ping_HeadSlowDown_ReturnsError(t *testing.T) {
	t.Parallel()
	d := newHeadErrDriver(s3pkg.ErrSlowDown)

	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	conn, err := a.Connect(context.Background(), validConfig("my-bucket", "data/"))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}

	pingErr := a.Ping(context.Background(), conn)
	if pingErr == nil {
		t.Fatal("Ping with ErrSlowDown should return error, got nil")
	}
	var ce *core.Error
	if !errors.As(pingErr, &ce) {
		t.Fatalf("Ping error is %T (%v), want *core.Error", pingErr, pingErr)
	}
}

func TestS3Adapter_Close_DirectConn_ClosesDriver(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()

	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	conn, err := a.Connect(context.Background(), validConfig("my-bucket", "data/"))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}

	if err := conn.Close(); err != nil {
		t.Fatalf("conn.Close(): %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("second conn.Close(): %v", err)
	}

	if got := d.CloseCalls(); got != 1 {
		t.Fatalf("driver.Close called %d times via conn.Close(), want 1 (no driver leak)", got)
	}
}

func TestS3Adapter_Connect_BucketNameNotInError(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()
	d.setSseForBucket("secret-bucket", "AES256", "")

	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	cfg := restrictedKMSConfig("secret-bucket", "data/")
	_, connErr := a.Connect(context.Background(), cfg)
	if connErr == nil {
		t.Fatal("expected error for SSE mismatch")
	}
	var ce *core.Error
	if !errors.As(connErr, &ce) {
		t.Fatalf("error is %T, want *core.Error", connErr)
	}
	if strings.Contains(ce.Error(), "secret-bucket") {
		t.Fatalf("bucket name leaked in error surface: %q", ce.Error())
	}
}

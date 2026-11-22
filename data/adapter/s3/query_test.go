package s3_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	s3pkg "github.com/ericx057/supercluster-dataplane/data/adapter/s3"
)

type queryTestDriver struct {
	fd          *FakeDriver
	getCount    atomic.Int64
	listCount   atomic.Int64
	headCount   atomic.Int64
	panicOnGet  bool
	mu          sync.Mutex
	extraClient s3pkg.Client
}

func newQueryTestDriver() *queryTestDriver {
	return &queryTestDriver{
		fd: NewFakeDriver(),
	}
}

func (d *queryTestDriver) RegisterBucket(spec s3pkg.BucketSpec) {
	d.fd.RegisterBucket(spec)
}

func (d *queryTestDriver) InjectError(bucket, key, op string, err error) {
	d.fd.InjectError(bucket, key, op, err)
}

func (d *queryTestDriver) Open(ctx context.Context, cfg s3pkg.S3Config) (s3pkg.Client, error) {
	underlying, err := d.fd.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &queryTrackingClient{
		underlying: underlying,
		driver:     d,
	}, nil
}

func (d *queryTestDriver) Close(c s3pkg.Client) error {
	return d.fd.Close(c)
}

func (d *queryTestDriver) GetCalls() int64  { return d.getCount.Load() }
func (d *queryTestDriver) ListCalls() int64 { return d.listCount.Load() }
func (d *queryTestDriver) HeadCalls() int64 { return d.headCount.Load() }

type queryTrackingClient struct {
	underlying s3pkg.Client
	driver     *queryTestDriver
}

func (c *queryTrackingClient) GetObject(ctx context.Context, in s3pkg.GetObjectInput) (*s3pkg.GetObjectOutput, error) {
	c.driver.getCount.Add(1)
	if c.driver.panicOnGet {
		panic("intentional panic from test driver")
	}
	return c.underlying.GetObject(ctx, in)
}

func (c *queryTrackingClient) PutObject(ctx context.Context, in s3pkg.PutObjectInput) (*s3pkg.PutObjectOutput, error) {
	return c.underlying.PutObject(ctx, in)
}

func (c *queryTrackingClient) DeleteObject(ctx context.Context, in s3pkg.DeleteObjectInput) (*s3pkg.DeleteObjectOutput, error) {
	return c.underlying.DeleteObject(ctx, in)
}

func (c *queryTrackingClient) ListObjectsV2(ctx context.Context, in s3pkg.ListObjectsV2Input) (*s3pkg.ListObjectsV2Output, error) {
	c.driver.listCount.Add(1)
	return c.underlying.ListObjectsV2(ctx, in)
}

func (c *queryTrackingClient) HeadObject(ctx context.Context, in s3pkg.HeadObjectInput) (*s3pkg.HeadObjectOutput, error) {
	c.driver.headCount.Add(1)
	return c.underlying.HeadObject(ctx, in)
}

func (c *queryTrackingClient) CopyObject(ctx context.Context, in s3pkg.CopyObjectInput) (*s3pkg.CopyObjectOutput, error) {
	return c.underlying.CopyObject(ctx, in)
}

func (c *queryTrackingClient) GetBucketEncryption(ctx context.Context, in s3pkg.GetBucketEncryptionInput) (*s3pkg.GetBucketEncryptionOutput, error) {
	return c.underlying.GetBucketEncryption(ctx, in)
}

func (c *queryTrackingClient) GetBucketObjectLockConfig(ctx context.Context, in s3pkg.GetBucketObjectLockConfigInput) (*s3pkg.GetBucketObjectLockConfigOutput, error) {
	return c.underlying.GetBucketObjectLockConfig(ctx, in)
}

type countingReadCloser struct {
	r         io.Reader
	closed    atomic.Bool
	closeOnce sync.Once
}

func newCountingReadCloser(data []byte) *countingReadCloser {
	return &countingReadCloser{r: bytes.NewReader(data)}
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	return c.r.Read(p)
}

func (c *countingReadCloser) Close() error {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
	})
	return nil
}

func mustConnectQuery(t *testing.T, d *queryTestDriver, bucket, prefix string, objs map[string]any) (*s3pkg.S3Adapter, core.Connection) {
	t.Helper()
	d.RegisterBucket(s3pkg.BucketSpec{
		Name:    bucket,
		Objects: objs,
	})
	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), validConfig(bucket, prefix))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return a, conn
}

func selectQuery(target string) core.Query {
	return core.Query{
		Operation: core.OperationSelect,
		Target:    target,
	}
}

func selectQueryWithProjection(target string, proj []string) core.Query {
	return core.Query{
		Operation:  core.OperationSelect,
		Target:     target,
		Projection: proj,
	}
}

func TestQuery_GetByKey_HappyPath(t *testing.T) {
	t.Parallel()
	d := newQueryTestDriver()

	body := bytes.Repeat([]byte("x"), 32)
	a, conn := mustConnectQuery(t, d, "my-bucket", "data/", map[string]any{
		"data/key.txt": FakeObject{Body: body},
	})
	defer a.Close(conn)

	res, err := a.Query(context.Background(), conn, selectQuery("my-bucket/data/key.txt"))
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.RowCount != 1 {
		t.Errorf("RowCount = %d, want 1", res.RowCount)
	}
	if res.BytesRead != 32 {
		t.Errorf("BytesRead = %d, want 32", res.BytesRead)
	}
	if res.AdapterID != "s3" {
		t.Errorf("AdapterID = %q, want %q", res.AdapterID, "s3")
	}
}

func TestQuery_GetByKey_NoSuchKey_MapsToSchemaObjectGone(t *testing.T) {
	t.Parallel()
	d := newQueryTestDriver()

	a, conn := mustConnectQuery(t, d, "my-bucket", "data/", nil)
	defer a.Close(conn)

	_, err := a.Query(context.Background(), conn, selectQuery("my-bucket/data/missing.txt"))
	if err == nil {
		t.Fatal("expected error for missing key, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("error is %T (%v), want *core.Error", err, err)
	}
	if ce.Code != core.SCHEMA_OBJECT_GONE {
		t.Errorf("error code = %v, want SCHEMA_OBJECT_GONE", ce.Code)
	}
}

func TestQuery_GetByKey_PrefixDenied_NoNetwork(t *testing.T) {
	t.Parallel()
	d := newQueryTestDriver()

	a, conn := mustConnectQuery(t, d, "my-bucket", "data/", nil)
	defer a.Close(conn)

	_, err := a.Query(context.Background(), conn, selectQuery("my-bucket/secrets/key.txt"))
	if err == nil {
		t.Fatal("expected error for denied prefix, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("error is %T (%v), want *core.Error", err, err)
	}
	if ce.Code != core.PERMISSION_DENIED {
		t.Errorf("error code = %v, want PERMISSION_DENIED", ce.Code)
	}
	if got := d.GetCalls(); got != 0 {
		t.Errorf("GetObject calls = %d, want 0 (gate must block before driver)", got)
	}
}

func TestQuery_GetByKey_BodyDrained(t *testing.T) {
	t.Parallel()

	rc := newCountingReadCloser([]byte("hello world 32 bytes of content!"))

	fd := NewFakeDriver()
	fd.RegisterBucket(s3pkg.BucketSpec{
		Name: "my-bucket",
	})

	customDriver := &bodyCaptureDriverImpl{
		base: fd,
		rc:   rc,
	}
	a, err := s3pkg.NewS3Adapter(customDriver, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), validConfig("my-bucket", "data/"))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer a.Close(conn)

	_, _ = a.Query(context.Background(), conn, selectQuery("my-bucket/data/file.txt"))

	if !rc.closed.Load() {
		t.Error("GetObject Body was not closed after Query returned")
	}
}

type bodyCaptureDriverImpl struct {
	base *FakeDriver
	rc   *countingReadCloser
}

func (d *bodyCaptureDriverImpl) Open(ctx context.Context, cfg s3pkg.S3Config) (s3pkg.Client, error) {
	c, err := d.base.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &bodyCaptureClientImpl{underlying: c, rc: d.rc}, nil
}

func (d *bodyCaptureDriverImpl) Close(c s3pkg.Client) error {
	return d.base.Close(c)
}

type bodyCaptureClientImpl struct {
	underlying s3pkg.Client
	rc         *countingReadCloser
}

func (c *bodyCaptureClientImpl) GetObject(_ context.Context, in s3pkg.GetObjectInput) (*s3pkg.GetObjectOutput, error) {
	return &s3pkg.GetObjectOutput{
		Body:          c.rc,
		ContentLength: int64(len("hello world 32 bytes of content!")),
	}, nil
}

func (c *bodyCaptureClientImpl) PutObject(ctx context.Context, in s3pkg.PutObjectInput) (*s3pkg.PutObjectOutput, error) {
	return c.underlying.PutObject(ctx, in)
}

func (c *bodyCaptureClientImpl) DeleteObject(ctx context.Context, in s3pkg.DeleteObjectInput) (*s3pkg.DeleteObjectOutput, error) {
	return c.underlying.DeleteObject(ctx, in)
}

func (c *bodyCaptureClientImpl) ListObjectsV2(ctx context.Context, in s3pkg.ListObjectsV2Input) (*s3pkg.ListObjectsV2Output, error) {
	return c.underlying.ListObjectsV2(ctx, in)
}

func (c *bodyCaptureClientImpl) HeadObject(ctx context.Context, in s3pkg.HeadObjectInput) (*s3pkg.HeadObjectOutput, error) {
	return c.underlying.HeadObject(ctx, in)
}

func (c *bodyCaptureClientImpl) CopyObject(ctx context.Context, in s3pkg.CopyObjectInput) (*s3pkg.CopyObjectOutput, error) {
	return c.underlying.CopyObject(ctx, in)
}

func (c *bodyCaptureClientImpl) GetBucketEncryption(ctx context.Context, in s3pkg.GetBucketEncryptionInput) (*s3pkg.GetBucketEncryptionOutput, error) {
	return c.underlying.GetBucketEncryption(ctx, in)
}

func (c *bodyCaptureClientImpl) GetBucketObjectLockConfig(ctx context.Context, in s3pkg.GetBucketObjectLockConfigInput) (*s3pkg.GetBucketObjectLockConfigOutput, error) {
	return c.underlying.GetBucketObjectLockConfig(ctx, in)
}

func TestQuery_ListByPrefix_HappyPath(t *testing.T) {
	t.Parallel()
	d := newQueryTestDriver()

	objs := make(map[string]any, 50)
	for i := 0; i < 50; i++ {
		key := "data/folder/" + string(rune('a'+i%26)) + "_file.txt"
		if i >= 26 {
			key = "data/folder/" + string(rune('A'+i%26)) + "_file2.txt"
		}
		objs[key] = FakeObject{Body: []byte("content")}
	}

	a, conn := mustConnectQuery(t, d, "my-bucket", "data/", objs)
	defer a.Close(conn)

	res, err := a.Query(context.Background(), conn, selectQuery("my-bucket/data/folder/"))
	if err != nil {
		t.Fatalf("Query List: %v", err)
	}
	if res.RowCount != 50 {
		t.Errorf("RowCount = %d, want 50", res.RowCount)
	}
	if res.BytesRead != 0 {
		t.Errorf("BytesRead = %d, want 0 for List shape", res.BytesRead)
	}
	if res.Cursor != "" {
		t.Errorf("Cursor = %q, want empty (no continuation)", res.Cursor)
	}
}

func TestQuery_ListByPrefix_RespectsListCap(t *testing.T) {
	t.Parallel()
	d := newQueryTestDriver()

	objs := make(map[string]any, 11000)
	for i := 0; i < 11000; i++ {
		key := "data/folder/" + formatKey(i)
		objs[key] = FakeObject{Body: []byte("x")}
	}

	d.RegisterBucket(s3pkg.BucketSpec{
		Name:    "my-bucket",
		Objects: objs,
	})
	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), validConfig("my-bucket", "data/"))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer a.Close(conn)

	res, err := a.Query(context.Background(), conn, selectQuery("my-bucket/data/folder/"))
	if err != nil {
		t.Fatalf("Query List with cap: %v", err)
	}
	if res.RowCount != 10000 {
		t.Errorf("RowCount = %d, want 10000 (capped by listCap)", res.RowCount)
	}
	if !res.Truncated {
		t.Error("Truncated = false, want true (11000 > 10000)")
	}
	if res.Cursor == "" {
		t.Error("Cursor is empty, want non-empty for truncated list")
	}
}

func formatKey(i int) string {
	return "key_" + padInt(i, 6) + ".txt"
}

func padInt(n, width int) string {
	s := ""
	for n > 0 || width > 0 {
		s = string(rune('0'+n%10)) + s
		n /= 10
		width--
	}
	return s
}

func TestQuery_ListByPrefix_CursorRoundTrip(t *testing.T) {
	t.Parallel()
	d := newQueryTestDriver()

	objs := make(map[string]any, 10001)
	for i := 0; i < 10001; i++ {
		key := "data/" + formatKey(i)
		objs[key] = FakeObject{Body: []byte("x")}
	}

	d.RegisterBucket(s3pkg.BucketSpec{
		Name:    "my-bucket",
		Objects: objs,
	})
	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), validConfig("my-bucket", "data/"))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer a.Close(conn)

	q1 := selectQuery("my-bucket/data/")
	res1, err := a.Query(context.Background(), conn, q1)
	if err != nil {
		t.Fatalf("Query page 1: %v", err)
	}
	if res1.RowCount != 10000 {
		t.Errorf("page 1 RowCount = %d, want 10000", res1.RowCount)
	}
	if res1.Cursor == "" {
		t.Fatal("page 1 Cursor is empty, want non-empty")
	}

	q2 := core.Query{
		Operation: core.OperationSelect,
		Target:    "my-bucket/data/",
		Cursor:    res1.Cursor,
	}
	res2, err := a.Query(context.Background(), conn, q2)
	if err != nil {
		t.Fatalf("Query page 2: %v", err)
	}
	if res2.RowCount != 1 {
		t.Errorf("page 2 RowCount = %d, want 1", res2.RowCount)
	}
	if res2.Cursor != "" {
		t.Errorf("page 2 Cursor = %q, want empty (no more pages)", res2.Cursor)
	}

	if res1.RowCount+res2.RowCount != 10001 {
		t.Errorf("combined RowCount = %d, want 10001", res1.RowCount+res2.RowCount)
	}
}

func TestQuery_HeadMetaOnly_ReturnsZeroBytes(t *testing.T) {
	t.Parallel()
	d := newQueryTestDriver()

	body := bytes.Repeat([]byte("z"), 512)
	a, conn := mustConnectQuery(t, d, "my-bucket", "data/", map[string]any{
		"data/key.txt": FakeObject{Body: body},
	})
	defer a.Close(conn)

	res, err := a.Query(context.Background(), conn,
		selectQueryWithProjection("my-bucket/data/key.txt", []string{"__meta__"}))
	if err != nil {
		t.Fatalf("Query Head: %v", err)
	}
	if res.RowCount != 1 {
		t.Errorf("RowCount = %d, want 1", res.RowCount)
	}
	if res.BytesRead != 0 {
		t.Errorf("BytesRead = %d, want 0 for HeadObject", res.BytesRead)
	}
}

func TestQuery_NonSelectOperation_InvalidQuery(t *testing.T) {
	t.Parallel()
	d := newQueryTestDriver()

	a, conn := mustConnectQuery(t, d, "my-bucket", "data/", nil)
	defer a.Close(conn)

	q := core.Query{
		Operation: core.OperationGet,
		Target:    "my-bucket/data/key.txt",
	}
	_, err := a.Query(context.Background(), conn, q)
	if err == nil {
		t.Fatal("expected INVALID_QUERY for non-Select operation, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("error is %T (%v), want *core.Error", err, err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("error code = %v, want INVALID_QUERY", ce.Code)
	}
	if ce.Message != "s3_query_unsupported_operation" {
		t.Errorf("error token = %q, want %q", ce.Message, "s3_query_unsupported_operation")
	}
}

func TestQuery_ForeignConnection_InvalidQuery(t *testing.T) {
	t.Parallel()
	d := newQueryTestDriver()
	d.RegisterBucket(s3pkg.BucketSpec{Name: "my-bucket"})

	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	_, queryErr := a.Query(context.Background(), foreignConn{}, selectQuery("my-bucket/data/key.txt"))
	if queryErr == nil {
		t.Fatal("expected INVALID_QUERY for foreign connection, got nil")
	}
	var ce *core.Error
	if !errors.As(queryErr, &ce) {
		t.Fatalf("error is %T (%v), want *core.Error", queryErr, queryErr)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("error code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestQuery_ContextCancel_PropagatesQueryTimeout(t *testing.T) {
	t.Parallel()
	d := newQueryTestDriver()

	a, conn := mustConnectQuery(t, d, "my-bucket", "data/", nil)
	defer a.Close(conn)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := a.Query(ctx, conn, selectQuery("my-bucket/data/key.txt"))
	if err == nil {
		t.Fatal("expected error from cancelled context, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("error is %T (%v), want *core.Error", err, err)
	}
	if ce.Code == core.OK {
		t.Errorf("error code must not be OK on cancelled context, got %v", ce.Code)
	}
}

func TestQuery_DriverPanic_RecoveredAsInternalError(t *testing.T) {
	t.Parallel()
	d := newQueryTestDriver()
	d.panicOnGet = true

	a, conn := mustConnectQuery(t, d, "my-bucket", "data/", nil)
	defer a.Close(conn)

	_, err := a.Query(context.Background(), conn, selectQuery("my-bucket/data/key.txt"))
	if err == nil {
		t.Fatal("expected INTERNAL_ERROR from driver panic, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("error is %T (%v), want *core.Error", err, err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("error code = %v, want INTERNAL_ERROR", ce.Code)
	}
}

func TestQuery_EgressBytes_RecordedOnSuccess(t *testing.T) {
	t.Parallel()
	d := newQueryTestDriver()

	body := bytes.Repeat([]byte("e"), 1024)
	a, conn := mustConnectQuery(t, d, "my-bucket", "data/", map[string]any{
		"data/big.bin": FakeObject{Body: body},
	})
	defer a.Close(conn)

	_, err := a.Query(context.Background(), conn, selectQuery("my-bucket/data/big.bin"))
	if err != nil {
		t.Fatalf("Query: %v", err)
	}

	snap := a.Egress().Snapshot()
	key := "tenant-1|src-1"
	got, ok := snap[key]
	if !ok {
		t.Fatalf("egress key %q not found in snapshot %v", key, snap)
	}
	if got < 1024 {
		t.Errorf("egress bytes = %d, want >= 1024", got)
	}
}

func TestQuery_EmptyListing_NotAnError(t *testing.T) {
	t.Parallel()
	d := newQueryTestDriver()

	a, conn := mustConnectQuery(t, d, "my-bucket", "data/", nil)
	defer a.Close(conn)

	res, err := a.Query(context.Background(), conn, selectQuery("my-bucket/data/empty-folder/"))
	if err != nil {
		t.Fatalf("Query empty list: %v", err)
	}
	if res.RowCount != 0 {
		t.Errorf("RowCount = %d, want 0", res.RowCount)
	}
	if res.Cursor != "" {
		t.Errorf("Cursor = %q, want empty for empty listing", res.Cursor)
	}
	if res.Truncated {
		t.Error("Truncated = true, want false for empty listing")
	}
}

func TestQuery_HeadMeta_NoSuchKey_MapsToSchemaObjectGone(t *testing.T) {
	t.Parallel()
	d := newQueryTestDriver()

	a, conn := mustConnectQuery(t, d, "my-bucket", "data/", nil)
	defer a.Close(conn)

	_, err := a.Query(context.Background(), conn,
		selectQueryWithProjection("my-bucket/data/missing.txt", []string{"__meta__"}))
	if err == nil {
		t.Fatal("expected error for missing key in HeadObject, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("error is %T (%v), want *core.Error", err, err)
	}
	if ce.Code != core.SCHEMA_OBJECT_GONE {
		t.Errorf("error code = %v, want SCHEMA_OBJECT_GONE", ce.Code)
	}
}

func TestQuery_ListByPrefix_InvalidCursor_ReturnsInvalidQuery(t *testing.T) {
	t.Parallel()
	d := newQueryTestDriver()

	a, conn := mustConnectQuery(t, d, "my-bucket", "data/", nil)
	defer a.Close(conn)

	q := core.Query{
		Operation: core.OperationSelect,
		Target:    "my-bucket/data/",
		Cursor:    "not-valid-base64!!!",
	}
	_, err := a.Query(context.Background(), conn, q)
	if err == nil {
		t.Fatal("expected INVALID_QUERY for bad cursor, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("error is %T (%v), want *core.Error", err, err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("error code = %v, want INVALID_QUERY", ce.Code)
	}
	if ce.Message != "s3_query_invalid_cursor" {
		t.Errorf("error token = %q, want s3_query_invalid_cursor", ce.Message)
	}
}

func TestQuery_InvalidTarget_ReturnsInvalidQuery(t *testing.T) {
	t.Parallel()
	d := newQueryTestDriver()

	a, conn := mustConnectQuery(t, d, "my-bucket", "data/", nil)
	defer a.Close(conn)

	q := core.Query{
		Operation: core.OperationSelect,
		Target:    "no-slash-here",
	}
	_, err := a.Query(context.Background(), conn, q)
	if err == nil {
		t.Fatal("expected INVALID_QUERY for target with no slash, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("error is %T (%v), want *core.Error", err, err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("error code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestQuery_GetByKey_ListDriverError_MapsCorrectly(t *testing.T) {
	t.Parallel()
	d := newQueryTestDriver()

	a, conn := mustConnectQuery(t, d, "my-bucket", "data/", nil)
	defer a.Close(conn)

	d.InjectError("my-bucket", "data/", "ListObjectsV2", s3pkg.ErrSlowDown)

	_, err := a.Query(context.Background(), conn, selectQuery("my-bucket/data/"))
	if err == nil {
		t.Fatal("expected RATE_LIMITED from ErrSlowDown in list, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("error is %T (%v), want *core.Error", err, err)
	}
	if ce.Code != core.RATE_LIMITED {
		t.Errorf("error code = %v, want RATE_LIMITED", ce.Code)
	}
}

func TestQuery_AdapterVersion_InResult(t *testing.T) {
	t.Parallel()
	d := newQueryTestDriver()
	d.RegisterBucket(s3pkg.BucketSpec{
		Name: "my-bucket",
		Objects: map[string]any{
			"data/f.txt": FakeObject{Body: []byte("hello")},
		},
	})

	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{},
		s3pkg.WithAdapterVersion("v1.2.3"),
	)
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), validConfig("my-bucket", "data/"))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer a.Close(conn)

	res, err := a.Query(context.Background(), conn, selectQuery("my-bucket/data/f.txt"))
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.AdapterVersion != "v1.2.3" {
		t.Errorf("AdapterVersion = %q, want %q", res.AdapterVersion, "v1.2.3")
	}
}

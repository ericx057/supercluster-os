package s3_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	s3pkg "github.com/ericx057/supercluster-dataplane/data/adapter/s3"
)

type mutateTestDriver struct {
	*FakeDriver

	putCount    atomic.Int64
	deleteCount atomic.Int64
	copyCount   atomic.Int64

	mu       sync.Mutex
	lastPut  *s3pkg.PutObjectInput
	lastCopy *s3pkg.CopyObjectInput
	lastDel  *s3pkg.DeleteObjectInput
}

func newMutateTestDriver() *mutateTestDriver {
	return &mutateTestDriver{FakeDriver: NewFakeDriver()}
}

func (d *mutateTestDriver) Open(ctx context.Context, cfg s3pkg.S3Config) (s3pkg.Client, error) {
	c, err := d.FakeDriver.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &mutateTrackingClient{underlying: c, driver: d}, nil
}

func (d *mutateTestDriver) Close(c s3pkg.Client) error {
	mt, ok := c.(*mutateTrackingClient)
	if !ok {
		return d.FakeDriver.Close(c)
	}
	return d.FakeDriver.Close(mt.underlying)
}

func (d *mutateTestDriver) PutCalls() int64    { return d.putCount.Load() }
func (d *mutateTestDriver) DeleteCalls() int64 { return d.deleteCount.Load() }
func (d *mutateTestDriver) CopyCalls() int64   { return d.copyCount.Load() }

func (d *mutateTestDriver) LastPut() *s3pkg.PutObjectInput {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.lastPut
}

func (d *mutateTestDriver) LastCopy() *s3pkg.CopyObjectInput {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.lastCopy
}

type mutateTrackingClient struct {
	underlying s3pkg.Client
	driver     *mutateTestDriver
}

func (c *mutateTrackingClient) GetObject(ctx context.Context, in s3pkg.GetObjectInput) (*s3pkg.GetObjectOutput, error) {
	return c.underlying.GetObject(ctx, in)
}

func (c *mutateTrackingClient) PutObject(ctx context.Context, in s3pkg.PutObjectInput) (*s3pkg.PutObjectOutput, error) {
	c.driver.putCount.Add(1)
	c.driver.mu.Lock()
	dup := in
	c.driver.lastPut = &dup
	c.driver.mu.Unlock()
	return c.underlying.PutObject(ctx, in)
}

func (c *mutateTrackingClient) DeleteObject(ctx context.Context, in s3pkg.DeleteObjectInput) (*s3pkg.DeleteObjectOutput, error) {
	c.driver.deleteCount.Add(1)
	c.driver.mu.Lock()
	dup := in
	c.driver.lastDel = &dup
	c.driver.mu.Unlock()
	return c.underlying.DeleteObject(ctx, in)
}

func (c *mutateTrackingClient) ListObjectsV2(ctx context.Context, in s3pkg.ListObjectsV2Input) (*s3pkg.ListObjectsV2Output, error) {
	return c.underlying.ListObjectsV2(ctx, in)
}

func (c *mutateTrackingClient) HeadObject(ctx context.Context, in s3pkg.HeadObjectInput) (*s3pkg.HeadObjectOutput, error) {
	return c.underlying.HeadObject(ctx, in)
}

func (c *mutateTrackingClient) CopyObject(ctx context.Context, in s3pkg.CopyObjectInput) (*s3pkg.CopyObjectOutput, error) {
	c.driver.copyCount.Add(1)
	c.driver.mu.Lock()
	dup := in
	c.driver.lastCopy = &dup
	c.driver.mu.Unlock()
	return c.underlying.CopyObject(ctx, in)
}

func (c *mutateTrackingClient) GetBucketEncryption(ctx context.Context, in s3pkg.GetBucketEncryptionInput) (*s3pkg.GetBucketEncryptionOutput, error) {
	return c.underlying.GetBucketEncryption(ctx, in)
}

func (c *mutateTrackingClient) GetBucketObjectLockConfig(ctx context.Context, in s3pkg.GetBucketObjectLockConfigInput) (*s3pkg.GetBucketObjectLockConfigOutput, error) {
	return c.underlying.GetBucketObjectLockConfig(ctx, in)
}

func mustConnectMutate(t *testing.T, d *mutateTestDriver, bucket, prefix string, restrictedKMS bool) (*s3pkg.S3Adapter, core.Connection) {
	t.Helper()
	d.RegisterBucket(s3pkg.BucketSpec{
		Name:         bucket,
		SSEAlgorithm: "aws:kms",
		SSEKMSKeyID:  "arn:aws:kms:us-east-1:123456789012:key/test-key",
	})
	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}
	var cfg core.ConnectionConfig
	if restrictedKMS {
		cfg = restrictedKMSConfig(bucket, prefix)
	} else {
		cfg = validConfig(bucket, prefix)
	}
	conn, err := a.Connect(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return a, conn
}

func putMutation(target string, body []byte, verb core.MutationVerb, idem string) core.Mutation {
	return core.Mutation{
		Verb:           verb,
		Target:         target,
		IdempotencyKey: idem,
		Record: map[string]core.FilterValue{
			"__body__": core.NewBytesFilterValue(body),
		},
	}
}

func mustErr(t *testing.T, err error, code core.ErrorCode, tokenSub string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error code=%v token~%q, got nil", code, tokenSub)
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != code {
		t.Errorf("Code = %v, want %v", ce.Code, code)
	}
	if tokenSub != "" && !strings.Contains(ce.Message, tokenSub) {
		t.Errorf("Message = %q, want substring %q", ce.Message, tokenSub)
	}
}

func TestMutate_Insert_HappyPath(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	a, conn := mustConnectMutate(t, d, "my-bucket", "data/", false)
	defer a.Close(conn)

	body := []byte("hello world")
	res, err := a.Mutate(context.Background(), conn, putMutation("my-bucket/data/k.txt", body, core.MutationVerbInsert, "idem-1"))
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	if res.RowCount != 1 {
		t.Errorf("RowCount = %d, want 1", res.RowCount)
	}
	if res.BytesRead != int64(len(body)) {
		t.Errorf("BytesRead = %d, want %d", res.BytesRead, len(body))
	}
	if d.PutCalls() != 1 {
		t.Errorf("PutCalls = %d, want 1", d.PutCalls())
	}
	last := d.LastPut()
	if last == nil {
		t.Fatal("expected captured Put input")
	}
	if last.IfNoneMatch == nil || *last.IfNoneMatch != "*" {
		got := "<nil>"
		if last.IfNoneMatch != nil {
			got = *last.IfNoneMatch
		}
		t.Errorf("IfNoneMatch = %q, want \"*\"", got)
	}
	if last.SSEAlgorithm != "AES256" {
		t.Errorf("SSEAlgorithm = %q, want AES256 (non-restricted default)", last.SSEAlgorithm)
	}
}

func TestMutate_Insert_KeyExists_PreconditionFailed(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	d.InjectError("my-bucket", "data/k.txt", "PutObject", s3pkg.ErrPreconditionFailed)
	a, conn := mustConnectMutate(t, d, "my-bucket", "data/", false)
	defer a.Close(conn)

	_, err := a.Mutate(context.Background(), conn, putMutation("my-bucket/data/k.txt", []byte("x"), core.MutationVerbInsert, "idem-2"))
	mustErr(t, err, core.INVALID_QUERY, "")
}

func TestMutate_Update_HappyPath(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	a, conn := mustConnectMutate(t, d, "my-bucket", "data/", false)
	defer a.Close(conn)

	m := core.Mutation{
		Verb:            core.MutationVerbUpdate,
		Target:          "my-bucket/data/k.txt",
		IdempotencyKey:  "idem-3",
		ExpectedVersion: 42,
		Record: map[string]core.FilterValue{
			"__body__": core.NewBytesFilterValue([]byte("updated")),
		},
	}
	_, _ = a.Mutate(context.Background(), conn, m)
	last := d.LastPut()
	if last == nil {
		t.Fatal("expected captured Put input")
	}
	if last.IfMatch != "42" {
		t.Errorf("IfMatch = %q, want \"42\"", last.IfMatch)
	}
}

func TestMutate_Update_NoExpectedVersion_InvalidQuery(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	a, conn := mustConnectMutate(t, d, "my-bucket", "data/", false)
	defer a.Close(conn)

	m := core.Mutation{
		Verb:           core.MutationVerbUpdate,
		Target:         "my-bucket/data/k.txt",
		IdempotencyKey: "idem-4",
		Record: map[string]core.FilterValue{
			"__body__": core.NewBytesFilterValue([]byte("x")),
		},
	}
	_, err := a.Mutate(context.Background(), conn, m)
	mustErr(t, err, core.INVALID_QUERY, "s3_mutate_update_requires_expected_version")
	if d.PutCalls() != 0 {
		t.Errorf("PutCalls = %d, want 0 (rejected before network)", d.PutCalls())
	}
}

func TestMutate_Upsert_HappyPath(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	a, conn := mustConnectMutate(t, d, "my-bucket", "data/", false)
	defer a.Close(conn)

	_, err := a.Mutate(context.Background(), conn, putMutation("my-bucket/data/k.txt", []byte("v"), core.MutationVerbUpsert, ""))
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	last := d.LastPut()
	if last.IfMatch != "" || last.IfNoneMatch != nil {
		t.Errorf("Upsert: IfMatch=%q IfNoneMatch=%v, want both empty/nil", last.IfMatch, last.IfNoneMatch)
	}
}

func TestMutate_Delete_HappyPath(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	a, conn := mustConnectMutate(t, d, "my-bucket", "data/", false)
	defer a.Close(conn)

	m := core.Mutation{
		Verb:   core.MutationVerbDelete,
		Target: "my-bucket/data/k.txt",
	}
	res, err := a.Mutate(context.Background(), conn, m)
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	if res.RowCount != 1 {
		t.Errorf("RowCount = %d, want 1", res.RowCount)
	}
	if d.DeleteCalls() != 1 {
		t.Errorf("DeleteCalls = %d, want 1", d.DeleteCalls())
	}
}

func TestMutate_Delete_NoSuchKey_Idempotent(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	d.InjectError("my-bucket", "data/k.txt", "DeleteObject", s3pkg.ErrNoSuchKey)
	a, conn := mustConnectMutate(t, d, "my-bucket", "data/", false)
	defer a.Close(conn)

	res, err := a.Mutate(context.Background(), conn, core.Mutation{
		Verb:   core.MutationVerbDelete,
		Target: "my-bucket/data/k.txt",
	})
	if err != nil {
		t.Fatalf("Mutate: %v (want nil for idempotent delete)", err)
	}
	if res.RowCount != 0 {
		t.Errorf("RowCount = %d, want 0", res.RowCount)
	}
}

func TestMutate_Copy_WithinBucket(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	a, conn := mustConnectMutate(t, d, "my-bucket", "data/", false)
	defer a.Close(conn)

	m := core.Mutation{
		Verb:           core.MutationVerbInsert,
		Target:         "my-bucket/data/dest.txt",
		IdempotencyKey: "idem-copy",
		Record: map[string]core.FilterValue{
			"__copy_source__": core.NewStringFilterValue("my-bucket/data/src.txt"),
		},
	}
	_, _ = a.Mutate(context.Background(), conn, m)
	if d.CopyCalls() != 1 {
		t.Errorf("CopyCalls = %d, want 1", d.CopyCalls())
	}
	if d.PutCalls() != 0 {
		t.Errorf("PutCalls = %d, want 0 (copy must not Put)", d.PutCalls())
	}
	last := d.LastCopy()
	if last == nil {
		t.Fatal("expected captured Copy input")
	}
	if last.SourceBucket != "my-bucket" || last.SourceKey != "data/src.txt" {
		t.Errorf("source = %q/%q, want my-bucket/data/src.txt", last.SourceBucket, last.SourceKey)
	}
	if last.DestBucket != "my-bucket" || last.DestKey != "data/dest.txt" {
		t.Errorf("dest = %q/%q, want my-bucket/data/dest.txt", last.DestBucket, last.DestKey)
	}
}

func TestMutate_Copy_WithDeleteVerb_InvalidQuery(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	a, conn := mustConnectMutate(t, d, "my-bucket", "data/", false)
	defer a.Close(conn)

	m := core.Mutation{
		Verb:   core.MutationVerbDelete,
		Target: "my-bucket/data/dest.txt",
		Record: map[string]core.FilterValue{
			"__copy_source__": core.NewStringFilterValue("my-bucket/data/src.txt"),
		},
	}
	_, err := a.Mutate(context.Background(), conn, m)
	mustErr(t, err, core.INVALID_QUERY, "s3_mutate_copy_invalid_verb")
}

func TestMutate_PrefixDenied_NoNetwork(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	a, conn := mustConnectMutate(t, d, "my-bucket", "data/", false)
	defer a.Close(conn)

	_, err := a.Mutate(context.Background(), conn, putMutation("my-bucket/secret/x", []byte("y"), core.MutationVerbInsert, "idem-x"))
	mustErr(t, err, core.PERMISSION_DENIED, "")
	if d.PutCalls() != 0 {
		t.Errorf("PutCalls = %d, want 0 (denied before network)", d.PutCalls())
	}
}

func TestMutate_RestrictedInjectsSSEKMS(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	a, conn := mustConnectMutate(t, d, "my-bucket", "data/", true)
	defer a.Close(conn)

	_, err := a.Mutate(context.Background(), conn, putMutation("my-bucket/data/k", []byte("v"), core.MutationVerbUpsert, ""))
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	last := d.LastPut()
	if last.SSEAlgorithm != "aws:kms" {
		t.Errorf("SSEAlgorithm = %q, want aws:kms", last.SSEAlgorithm)
	}
	if last.SSEKMSKeyID == "" {
		t.Errorf("SSEKMSKeyID empty, want non-empty arn")
	}
}

func TestMutate_NonRestrictedInjectsSSES3(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	a, conn := mustConnectMutate(t, d, "my-bucket", "data/", false)
	defer a.Close(conn)

	_, err := a.Mutate(context.Background(), conn, putMutation("my-bucket/data/k", []byte("v"), core.MutationVerbUpsert, ""))
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	last := d.LastPut()
	if last.SSEAlgorithm != "AES256" {
		t.Errorf("SSEAlgorithm = %q, want AES256", last.SSEAlgorithm)
	}
	if last.SSEKMSKeyID != "" {
		t.Errorf("SSEKMSKeyID = %q, want empty", last.SSEKMSKeyID)
	}
}

func TestMutate_IdempotencyKeyRequiredForInsert(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	a, conn := mustConnectMutate(t, d, "my-bucket", "data/", false)
	defer a.Close(conn)

	_, err := a.Mutate(context.Background(), conn, putMutation("my-bucket/data/k", []byte("v"), core.MutationVerbInsert, ""))
	mustErr(t, err, core.INVALID_QUERY, "s3_mutate_idempotency_key_required")
	if d.PutCalls() != 0 {
		t.Errorf("PutCalls = %d, want 0", d.PutCalls())
	}
}

func TestMutate_IdempotencyKeyOptionalForUpsertDelete(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	a, conn := mustConnectMutate(t, d, "my-bucket", "data/", false)
	defer a.Close(conn)

	if _, err := a.Mutate(context.Background(), conn, putMutation("my-bucket/data/u", []byte("v"), core.MutationVerbUpsert, "")); err != nil {
		t.Errorf("Upsert without idem: %v", err)
	}
	if _, err := a.Mutate(context.Background(), conn, core.Mutation{
		Verb:   core.MutationVerbDelete,
		Target: "my-bucket/data/u",
	}); err != nil {
		t.Errorf("Delete without idem: %v", err)
	}
}

func TestMutate_MissingBody_InvalidQuery(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	a, conn := mustConnectMutate(t, d, "my-bucket", "data/", false)
	defer a.Close(conn)

	m := core.Mutation{
		Verb:           core.MutationVerbInsert,
		Target:         "my-bucket/data/k",
		IdempotencyKey: "i",
		Record:         map[string]core.FilterValue{},
	}
	_, err := a.Mutate(context.Background(), conn, m)
	mustErr(t, err, core.INVALID_QUERY, "s3_mutate_missing_body")
}

func TestMutate_ContentType_DefaultsOctetStream(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	a, conn := mustConnectMutate(t, d, "my-bucket", "data/", false)
	defer a.Close(conn)

	_, err := a.Mutate(context.Background(), conn, putMutation("my-bucket/data/k", []byte("v"), core.MutationVerbUpsert, ""))
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	if got := d.LastPut().ContentType; got != "application/octet-stream" {
		t.Errorf("ContentType = %q, want application/octet-stream", got)
	}
}

func TestMutate_ContentType_FromRecord(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	a, conn := mustConnectMutate(t, d, "my-bucket", "data/", false)
	defer a.Close(conn)

	m := core.Mutation{
		Verb:           core.MutationVerbUpsert,
		Target:         "my-bucket/data/k",
		IdempotencyKey: "",
		Record: map[string]core.FilterValue{
			"__body__":         core.NewBytesFilterValue([]byte("v")),
			"__content_type__": core.NewStringFilterValue("application/json"),
		},
	}
	_, err := a.Mutate(context.Background(), conn, m)
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	if got := d.LastPut().ContentType; got != "application/json" {
		t.Errorf("ContentType = %q, want application/json", got)
	}
}

func TestMutate_Tags_FromRecord(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	a, conn := mustConnectMutate(t, d, "my-bucket", "data/", false)
	defer a.Close(conn)

	m := core.Mutation{
		Verb:           core.MutationVerbUpsert,
		Target:         "my-bucket/data/k",
		IdempotencyKey: "",
		Record: map[string]core.FilterValue{
			"__body__": core.NewBytesFilterValue([]byte("v")),
			"__tags__": core.NewStringFilterValue("env=prod,team=data"),
		},
	}
	_, err := a.Mutate(context.Background(), conn, m)
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	tags := d.LastPut().Tags
	if tags["env"] != "prod" || tags["team"] != "data" {
		t.Errorf("tags = %v, want env=prod,team=data", tags)
	}
}

func TestMutate_Tags_Malformed_InvalidQuery(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	a, conn := mustConnectMutate(t, d, "my-bucket", "data/", false)
	defer a.Close(conn)

	m := core.Mutation{
		Verb:           core.MutationVerbUpsert,
		Target:         "my-bucket/data/k",
		IdempotencyKey: "",
		Record: map[string]core.FilterValue{
			"__body__": core.NewBytesFilterValue([]byte("v")),
			"__tags__": core.NewStringFilterValue("no-equals-sign"),
		},
	}
	_, err := a.Mutate(context.Background(), conn, m)
	mustErr(t, err, core.INVALID_QUERY, "s3_mutate_tags_malformed")
}

type fakeForeignConn struct{}

func (fakeForeignConn) ID() string     { return "foreign" }
func (fakeForeignConn) IsClosed() bool { return false }
func (fakeForeignConn) Close() error   { return nil }

func TestMutate_ForeignConnection_InvalidQuery(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	a, _ := mustConnectMutate(t, d, "my-bucket", "data/", false)

	_, err := a.Mutate(context.Background(), fakeForeignConn{}, putMutation("my-bucket/data/k", []byte("v"), core.MutationVerbUpsert, ""))
	mustErr(t, err, core.INVALID_QUERY, "")
}

func TestMutate_EgressBytes_RecordedOnSuccess(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	a, conn := mustConnectMutate(t, d, "my-bucket", "data/", false)
	defer a.Close(conn)

	body := make([]byte, 1024)
	_, err := a.Mutate(context.Background(), conn, putMutation("my-bucket/data/k", body, core.MutationVerbUpsert, ""))
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	snap := a.Egress().Snapshot()
	var total int64
	for _, v := range snap {
		total += v
	}
	if total < 1024 {
		t.Errorf("egress total = %d, want >= 1024", total)
	}
}

func TestMutate_NoBodyEcho_InErrors(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	d.InjectError("my-bucket", "data/k", "PutObject", s3pkg.ErrPreconditionFailed)
	a, conn := mustConnectMutate(t, d, "my-bucket", "data/", false)
	defer a.Close(conn)

	body := []byte("SECRET-VALUE-EICAR-12345")
	_, err := a.Mutate(context.Background(), conn, putMutation("my-bucket/data/k", body, core.MutationVerbInsert, "idem-z"))
	if err == nil {
		t.Fatal("expected error")
	}
	surf := err.Error()
	if strings.Contains(surf, "SECRET-VALUE") {
		t.Errorf("error surface leaked body: %q", surf)
	}
}

func TestMutate_UnsupportedVerb_InvalidQuery(t *testing.T) {
	t.Parallel()
	d := newMutateTestDriver()
	a, conn := mustConnectMutate(t, d, "my-bucket", "data/", false)
	defer a.Close(conn)

	_, err := a.Mutate(context.Background(), conn, core.Mutation{
		Verb:   core.MutationVerbUnspecified,
		Target: "my-bucket/data/k",
	})
	mustErr(t, err, core.INVALID_QUERY, "s3_mutate_unsupported_verb")
}

package s3_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	s3pkg "github.com/ericx057/supercluster-dataplane/data/adapter/s3"
)

type lockHeadResult struct {
	out *s3pkg.HeadObjectOutput
	err error
}

type lockMockClient struct {
	headResult lockHeadResult
	headCalled bool
}

func (c *lockMockClient) HeadObject(_ context.Context, _ s3pkg.HeadObjectInput) (*s3pkg.HeadObjectOutput, error) {
	c.headCalled = true
	return c.headResult.out, c.headResult.err
}

func (c *lockMockClient) GetObject(_ context.Context, _ s3pkg.GetObjectInput) (*s3pkg.GetObjectOutput, error) {
	return nil, errors.New("lockMockClient: GetObject not implemented")
}
func (c *lockMockClient) PutObject(_ context.Context, _ s3pkg.PutObjectInput) (*s3pkg.PutObjectOutput, error) {
	return nil, errors.New("lockMockClient: PutObject not implemented")
}
func (c *lockMockClient) DeleteObject(_ context.Context, _ s3pkg.DeleteObjectInput) (*s3pkg.DeleteObjectOutput, error) {
	return nil, errors.New("lockMockClient: DeleteObject not implemented")
}
func (c *lockMockClient) ListObjectsV2(_ context.Context, _ s3pkg.ListObjectsV2Input) (*s3pkg.ListObjectsV2Output, error) {
	return nil, errors.New("lockMockClient: ListObjectsV2 not implemented")
}
func (c *lockMockClient) CopyObject(_ context.Context, _ s3pkg.CopyObjectInput) (*s3pkg.CopyObjectOutput, error) {
	return nil, errors.New("lockMockClient: CopyObject not implemented")
}
func (c *lockMockClient) GetBucketEncryption(_ context.Context, _ s3pkg.GetBucketEncryptionInput) (*s3pkg.GetBucketEncryptionOutput, error) {
	return nil, errors.New("lockMockClient: GetBucketEncryption not implemented")
}
func (c *lockMockClient) GetBucketObjectLockConfig(_ context.Context, _ s3pkg.GetBucketObjectLockConfigInput) (*s3pkg.GetBucketObjectLockConfigOutput, error) {
	return nil, errors.New("lockMockClient: GetBucketObjectLockConfig not implemented")
}

var fixedTime = time.Date(2025, 1, 15, 12, 0, 0, 0, time.UTC)

func makeFakeClock(t time.Time) func() time.Time {
	return func() time.Time { return t }
}

func futurePast(offset time.Duration) *time.Time {
	t := fixedTime.Add(offset)
	return &t
}

func buildChecker(mc *lockMockClient, clk func() time.Time) func(ctx context.Context, bucket, key string) error {
	return s3pkg.NewObjectLockChecker(func() s3pkg.Client { return mc }, clk)
}

func assertPermDenied(t *testing.T, label string, err error, wantToken string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected PERMISSION_DENIED error, got nil", label)
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("%s: error is %T (%v), want *core.Error", label, err, err)
	}
	if ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("%s: error code = %v, want PERMISSION_DENIED", label, ce.Code)
	}
	if ce.Message != wantToken {
		t.Fatalf("%s: error token = %q, want %q", label, ce.Message, wantToken)
	}
}

func assertInternalError(t *testing.T, label string, err error, wantToken string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected INTERNAL_ERROR error, got nil", label)
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("%s: error is %T (%v), want *core.Error", label, err, err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Fatalf("%s: error code = %v, want INTERNAL_ERROR", label, ce.Code)
	}
	if ce.Message != wantToken {
		t.Fatalf("%s: error token = %q, want %q", label, ce.Message, wantToken)
	}
}

func TestObjectLock_NoLock_AllowsWrite(t *testing.T) {
	t.Parallel()
	mc := &lockMockClient{headResult: lockHeadResult{out: &s3pkg.HeadObjectOutput{}, err: nil}}
	checker := buildChecker(mc, makeFakeClock(fixedTime))

	err := checker(context.Background(), "bucket", "key/file.csv")
	if err != nil {
		t.Fatalf("expected nil error for unlocked object, got %v", err)
	}
	if !mc.headCalled {
		t.Fatal("expected HeadObject to be called")
	}
}

func TestObjectLock_LegalHoldOn_Denied(t *testing.T) {
	t.Parallel()
	mc := &lockMockClient{headResult: lockHeadResult{
		out: &s3pkg.HeadObjectOutput{ObjectLockLegalHold: "ON"},
		err: nil,
	}}
	checker := buildChecker(mc, makeFakeClock(fixedTime))

	assertPermDenied(t, "LegalHoldOn", checker(context.Background(), "bucket", "key"), "s3_lock_legal_hold")
}

func TestObjectLock_GovernanceUnexpired_Denied(t *testing.T) {
	t.Parallel()
	mc := &lockMockClient{headResult: lockHeadResult{
		out: &s3pkg.HeadObjectOutput{
			ObjectLockMode:        "GOVERNANCE",
			ObjectLockRetainUntil: futurePast(time.Hour),
		},
		err: nil,
	}}
	checker := buildChecker(mc, makeFakeClock(fixedTime))

	assertPermDenied(t, "GovernanceUnexpired", checker(context.Background(), "bucket", "key"), "s3_lock_governance_retained")
}

func TestObjectLock_GovernanceExpired_Allowed(t *testing.T) {
	t.Parallel()
	mc := &lockMockClient{headResult: lockHeadResult{
		out: &s3pkg.HeadObjectOutput{
			ObjectLockMode:        "GOVERNANCE",
			ObjectLockRetainUntil: futurePast(-time.Hour),
		},
		err: nil,
	}}
	checker := buildChecker(mc, makeFakeClock(fixedTime))

	err := checker(context.Background(), "bucket", "key")
	if err != nil {
		t.Fatalf("expected nil error for expired GOVERNANCE lock, got %v", err)
	}
}

func TestObjectLock_ComplianceUnexpired_Denied(t *testing.T) {
	t.Parallel()
	mc := &lockMockClient{headResult: lockHeadResult{
		out: &s3pkg.HeadObjectOutput{
			ObjectLockMode:        "COMPLIANCE",
			ObjectLockRetainUntil: futurePast(time.Hour),
		},
		err: nil,
	}}
	checker := buildChecker(mc, makeFakeClock(fixedTime))

	assertPermDenied(t, "ComplianceUnexpired", checker(context.Background(), "bucket", "key"), "s3_lock_compliance_retained")
}

func TestObjectLock_ComplianceExpired_Allowed(t *testing.T) {
	t.Parallel()
	mc := &lockMockClient{headResult: lockHeadResult{
		out: &s3pkg.HeadObjectOutput{
			ObjectLockMode:        "COMPLIANCE",
			ObjectLockRetainUntil: futurePast(-time.Hour),
		},
		err: nil,
	}}
	checker := buildChecker(mc, makeFakeClock(fixedTime))

	err := checker(context.Background(), "bucket", "key")
	if err != nil {
		t.Fatalf("expected nil error for expired COMPLIANCE lock, got %v", err)
	}
}

func TestObjectLock_NoSuchKey_Allowed(t *testing.T) {
	t.Parallel()
	mc := &lockMockClient{headResult: lockHeadResult{out: nil, err: s3pkg.ErrNoSuchKey}}
	checker := buildChecker(mc, makeFakeClock(fixedTime))

	err := checker(context.Background(), "bucket", "key/new-file.csv")
	if err != nil {
		t.Fatalf("expected nil error for ErrNoSuchKey, got %v", err)
	}
}

func TestObjectLock_HeadObjectError_FailsClosed(t *testing.T) {
	t.Parallel()
	mc := &lockMockClient{headResult: lockHeadResult{out: nil, err: s3pkg.ErrAccessDenied}}
	checker := buildChecker(mc, makeFakeClock(fixedTime))

	assertPermDenied(t, "ErrAccessDenied", checker(context.Background(), "bucket", "key"), "s3_lock_check_failed")
}

func TestObjectLock_HeadObjectError_NetworkFailure_FailsClosed(t *testing.T) {
	t.Parallel()
	mc := &lockMockClient{headResult: lockHeadResult{out: nil, err: s3pkg.ErrSlowDown}}
	checker := buildChecker(mc, makeFakeClock(fixedTime))

	assertPermDenied(t, "ErrSlowDown", checker(context.Background(), "bucket", "key"), "s3_lock_check_failed")
}

func TestObjectLock_NilClient_InternalError(t *testing.T) {
	t.Parallel()
	checker := s3pkg.NewObjectLockChecker(func() s3pkg.Client { return nil }, makeFakeClock(fixedTime))

	assertInternalError(t, "NilClient", checker(context.Background(), "bucket", "key"), "s3_lock_no_client")
}

func TestObjectLock_ClockOverride_RespectsTestTime(t *testing.T) {
	t.Parallel()

	mcFuture := &lockMockClient{headResult: lockHeadResult{
		out: &s3pkg.HeadObjectOutput{
			ObjectLockMode:        "GOVERNANCE",
			ObjectLockRetainUntil: futurePast(time.Hour),
		},
	}}
	checkerFuture := buildChecker(mcFuture, makeFakeClock(fixedTime))
	if err := checkerFuture(context.Background(), "bucket", "key"); err == nil {
		t.Fatal("expected DENIED for future retain with pinned clock, got nil")
	}

	mcPast := &lockMockClient{headResult: lockHeadResult{
		out: &s3pkg.HeadObjectOutput{
			ObjectLockMode:        "GOVERNANCE",
			ObjectLockRetainUntil: futurePast(-time.Hour),
		},
	}}
	checkerPast := buildChecker(mcPast, makeFakeClock(fixedTime))
	if err := checkerPast(context.Background(), "bucket", "key"); err != nil {
		t.Fatalf("expected nil for past retain with pinned clock, got %v", err)
	}
}

func TestObjectLock_LegalHold_TakesPrecedenceOverMode(t *testing.T) {
	t.Parallel()
	mc := &lockMockClient{headResult: lockHeadResult{
		out: &s3pkg.HeadObjectOutput{
			ObjectLockLegalHold:   "ON",
			ObjectLockMode:        "GOVERNANCE",
			ObjectLockRetainUntil: futurePast(-time.Hour),
		},
	}}
	checker := buildChecker(mc, makeFakeClock(fixedTime))

	assertPermDenied(t, "LegalHoldOverMode", checker(context.Background(), "bucket", "key"), "s3_lock_legal_hold")
}

func TestObjectLock_ContextCancelled_PropagatesAsLockCheckFailed(t *testing.T) {
	t.Parallel()

	mc := &lockMockClient{headResult: lockHeadResult{out: nil, err: context.Canceled}}
	checker := buildChecker(mc, makeFakeClock(fixedTime))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	assertPermDenied(t, "ContextCancelled", checker(ctx, "bucket", "key"), "s3_lock_check_failed")
}

func TestS3Adapter_ConnectLockChecker_Wired(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()
	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	_, err = a.Connect(context.Background(), validConfig("my-bucket", "data/"))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}

	policy := a.ObjectStorageAdapter.ObjectLockPolicy()
	checkErr := policy.CheckWrite(context.Background(), "my-bucket", "data/file.csv")
	if checkErr != nil {
		t.Fatalf("ObjectLockPolicy.CheckWrite with unlocked object: %v", checkErr)
	}
}

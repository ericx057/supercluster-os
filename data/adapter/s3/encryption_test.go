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

func buildCoercer(restricted bool, sseMode, keyARN string) (s3pkg.EncryptionCoercer, error) {
	return s3pkg.NewEncryptionCoercer(restricted, sseMode, keyARN)
}

func TestEncryptionCoercer_RestrictedSSEKMS_InjectsAlgoAndKey(t *testing.T) {
	t.Parallel()
	const arn = "arn:aws:kms:us-east-1:123456789012:key/test-key"

	c, err := buildCoercer(true, "sse-kms", arn)
	if err != nil {
		t.Fatalf("buildCoercer: %v", err)
	}

	in := s3pkg.PutObjectInput{}
	out, coerceErr := c.CoercePut(in)
	if coerceErr != nil {
		t.Fatalf("CoercePut: %v", coerceErr)
	}
	if out.SSEAlgorithm != "aws:kms" {
		t.Errorf("SSEAlgorithm = %q, want %q", out.SSEAlgorithm, "aws:kms")
	}
	if out.SSEKMSKeyID != arn {
		t.Errorf("SSEKMSKeyID = %q, want %q", out.SSEKMSKeyID, arn)
	}
}

func TestEncryptionCoercer_RestrictedOverridesCallerInput(t *testing.T) {
	t.Parallel()
	const arn = "arn:aws:kms:us-east-1:123456789012:key/test-key"

	c, err := buildCoercer(true, "sse-kms", arn)
	if err != nil {
		t.Fatalf("buildCoercer: %v", err)
	}

	in := s3pkg.PutObjectInput{
		SSEAlgorithm: "AES256",
		SSEKMSKeyID:  "",
	}
	out, coerceErr := c.CoercePut(in)
	if coerceErr != nil {
		t.Fatalf("CoercePut: %v", coerceErr)
	}
	if out.SSEAlgorithm != "aws:kms" {
		t.Errorf("SSEAlgorithm = %q, want %q (caller must not weaken encryption)", out.SSEAlgorithm, "aws:kms")
	}
	if out.SSEKMSKeyID != arn {
		t.Errorf("SSEKMSKeyID = %q, want %q", out.SSEKMSKeyID, arn)
	}
}

func TestEncryptionCoercer_NonRestrictedSSE_S3_SetsAES256(t *testing.T) {
	t.Parallel()

	c, err := buildCoercer(false, "sse-s3", "")
	if err != nil {
		t.Fatalf("buildCoercer: %v", err)
	}

	out, coerceErr := c.CoercePut(s3pkg.PutObjectInput{})
	if coerceErr != nil {
		t.Fatalf("CoercePut: %v", coerceErr)
	}
	if out.SSEAlgorithm != "AES256" {
		t.Errorf("SSEAlgorithm = %q, want %q", out.SSEAlgorithm, "AES256")
	}
	if out.SSEKMSKeyID != "" {
		t.Errorf("SSEKMSKeyID = %q, want empty for sse-s3", out.SSEKMSKeyID)
	}
}

func TestEncryptionCoercer_SSE_C_SetsAES256(t *testing.T) {
	t.Parallel()

	c, err := buildCoercer(false, "sse-c", "")
	if err != nil {
		t.Fatalf("buildCoercer: %v", err)
	}

	out, coerceErr := c.CoercePut(s3pkg.PutObjectInput{})
	if coerceErr != nil {
		t.Fatalf("CoercePut: %v", coerceErr)
	}
	if out.SSEAlgorithm != "AES256" {
		t.Errorf("SSEAlgorithm = %q, want %q for sse-c", out.SSEAlgorithm, "AES256")
	}
}

func TestEncryptionCoercer_CoerceCopy_SameSemantics(t *testing.T) {
	t.Parallel()
	const arn = "arn:aws:kms:us-east-1:123456789012:key/test-key"

	c, err := buildCoercer(true, "sse-kms", arn)
	if err != nil {
		t.Fatalf("buildCoercer: %v", err)
	}

	in := s3pkg.CopyObjectInput{
		SSEAlgorithm: "AES256",
		SSEKMSKeyID:  "",
	}
	out, coerceErr := c.CoerceCopy(in)
	if coerceErr != nil {
		t.Fatalf("CoerceCopy: %v", coerceErr)
	}
	if out.SSEAlgorithm != "aws:kms" {
		t.Errorf("CopyObject SSEAlgorithm = %q, want %q", out.SSEAlgorithm, "aws:kms")
	}
	if out.SSEKMSKeyID != arn {
		t.Errorf("CopyObject SSEKMSKeyID = %q, want %q", out.SSEKMSKeyID, arn)
	}
}

func TestEncryptionCoercer_RestrictedInvalidPolicy_Errors(t *testing.T) {
	t.Parallel()

	c, constructErr := buildCoercer(true, "sse-s3", "")
	if constructErr != nil {
		var ce *core.Error
		if !errors.As(constructErr, &ce) {
			t.Fatalf("constructErr is %T, want *core.Error", constructErr)
		}
		if ce.Code != core.PERMISSION_DENIED {
			t.Fatalf("constructErr code = %v, want PERMISSION_DENIED", ce.Code)
		}
		return
	}

	_, coerceErr := c.CoercePut(s3pkg.PutObjectInput{})
	if coerceErr == nil {
		t.Fatal("CoercePut with restricted+sse-s3 must return error")
	}
	var ce *core.Error
	if !errors.As(coerceErr, &ce) {
		t.Fatalf("coerceErr is %T, want *core.Error", coerceErr)
	}
	if ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("coerceErr code = %v, want PERMISSION_DENIED", ce.Code)
	}
}

func TestEncryptionCoercer_KMSKeyARN_NotEchoedInErrors(t *testing.T) {
	t.Parallel()
	const arn = "arn:aws:kms:us-east-1:999999999999:key/super-secret-key"

	c, constructErr := buildCoercer(true, "sse-s3", arn)
	if constructErr != nil {
		if strings.Contains(constructErr.Error(), arn) {
			t.Fatalf("ARN leaked in construction error: %q", constructErr.Error())
		}
		return
	}

	_, coerceErr := c.CoercePut(s3pkg.PutObjectInput{})
	if coerceErr == nil {
		t.Fatal("expected error for restricted+sse-s3")
	}
	if strings.Contains(coerceErr.Error(), arn) {
		t.Fatalf("ARN leaked in CoercePut error: %q", coerceErr.Error())
	}
}

func TestConnect_RestrictedKMSKeyMissingFromBucket(t *testing.T) {
	t.Parallel()
	d := newCountingDriver()

	d.setSseForBucket("restricted-bucket", "aws:kms", "")

	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	cfg := restrictedKMSConfig("restricted-bucket", "data/")
	_, connErr := a.Connect(context.Background(), cfg)
	if connErr == nil {
		t.Fatal("Connect should fail when bucket has aws:kms but empty key ARN")
	}

	var ce *core.Error
	if !errors.As(connErr, &ce) {
		t.Fatalf("error is %T, want *core.Error", connErr)
	}
	if ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("error code = %v, want PERMISSION_DENIED", ce.Code)
	}
	if ce.Message != "s3_connect_bucket_sse_mismatch" {
		t.Fatalf("error token = %q, want %q", ce.Message, "s3_connect_bucket_sse_mismatch")
	}
	if strings.Contains(ce.Error(), "restricted-bucket") {
		t.Fatalf("bucket name leaked in error: %q", ce.Error())
	}
}

type encErrClient struct {
	*countingClient
	encErr error
}

func (c *encErrClient) GetBucketEncryption(_ context.Context, _ s3pkg.GetBucketEncryptionInput) (*s3pkg.GetBucketEncryptionOutput, error) {
	return nil, c.encErr
}

type encErrDriver struct {
	mu         sync.Mutex
	openCount  int
	closeCount int
	encErr     error
}

func newEncErrDriver(encErr error) *encErrDriver {
	return &encErrDriver{encErr: encErr}
}

func (d *encErrDriver) Open(_ context.Context, _ s3pkg.S3Config) (s3pkg.Client, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.openCount++
	return &encErrClient{countingClient: &countingClient{}, encErr: d.encErr}, nil
}

func (d *encErrDriver) Close(_ s3pkg.Client) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.closeCount++
	return nil
}

func (d *encErrDriver) CloseCalls() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.closeCount
}

func TestConnect_GetBucketEncryptionDriverError_FailsClosed(t *testing.T) {
	t.Parallel()

	driverErr := errors.New("internal network failure")
	d := newEncErrDriver(driverErr)

	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	cfg := restrictedKMSConfig("secure-bucket", "data/")
	_, connErr := a.Connect(context.Background(), cfg)
	if connErr == nil {
		t.Fatal("Connect should fail when GetBucketEncryption errors")
	}

	if d.CloseCalls() == 0 {
		t.Fatal("driver.Close must be called when GetBucketEncryption fails (no SDK leak)")
	}
}

func TestEncryptionCoercer_CoercePut_DoesNotMutateInput(t *testing.T) {
	t.Parallel()
	const arn = "arn:aws:kms:us-east-1:123456789012:key/test-key"

	c, err := buildCoercer(true, "sse-kms", arn)
	if err != nil {
		t.Fatalf("buildCoercer: %v", err)
	}

	original := s3pkg.PutObjectInput{
		Bucket:       "my-bucket",
		Key:          "data/file.csv",
		SSEAlgorithm: "AES256",
		SSEKMSKeyID:  "old-key",
	}
	originalAlgo := original.SSEAlgorithm
	originalKey := original.SSEKMSKeyID

	_, _ = c.CoercePut(original)

	if original.SSEAlgorithm != originalAlgo {
		t.Errorf("CoercePut mutated input.SSEAlgorithm: got %q, want %q", original.SSEAlgorithm, originalAlgo)
	}
	if original.SSEKMSKeyID != originalKey {
		t.Errorf("CoercePut mutated input.SSEKMSKeyID: got %q, want %q", original.SSEKMSKeyID, originalKey)
	}
}

func TestEncryptionCoercer_RestrictedInvalidPolicy_CoerceCopy_Errors(t *testing.T) {
	t.Parallel()

	c, constructErr := buildCoercer(true, "sse-s3", "")
	if constructErr != nil {
		var ce *core.Error
		if !errors.As(constructErr, &ce) {
			t.Fatalf("constructErr is %T, want *core.Error", constructErr)
		}
		if ce.Code != core.PERMISSION_DENIED {
			t.Fatalf("constructErr code = %v, want PERMISSION_DENIED", ce.Code)
		}
		return
	}

	_, coerceErr := c.CoerceCopy(s3pkg.CopyObjectInput{})
	if coerceErr == nil {
		t.Fatal("CoerceCopy with restricted+sse-s3 must return error")
	}
	var ce *core.Error
	if !errors.As(coerceErr, &ce) {
		t.Fatalf("coerceErr is %T, want *core.Error", coerceErr)
	}
	if ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("coerceErr code = %v, want PERMISSION_DENIED", ce.Code)
	}
}

func TestEncryptionCoercer_ZeroValue_CoerceCopy_NoOp(t *testing.T) {
	t.Parallel()
	var c s3pkg.EncryptionCoercer
	in := s3pkg.CopyObjectInput{
		SourceBucket: "src",
		SourceKey:    "data/file.csv",
		DestBucket:   "dst",
		DestKey:      "data/file.csv",
		SSEAlgorithm: "AES256",
	}
	out, err := c.CoerceCopy(in)
	if err != nil {
		t.Fatalf("CoerceCopy on zero coercer: %v", err)
	}
	if out.SSEAlgorithm != in.SSEAlgorithm {
		t.Errorf("SSEAlgorithm = %q, want %q (no-op)", out.SSEAlgorithm, in.SSEAlgorithm)
	}
}

func TestEncryptionCoercer_ZeroValue_CoercePut_NoOp(t *testing.T) {
	t.Parallel()
	var c s3pkg.EncryptionCoercer
	in := s3pkg.PutObjectInput{SSEAlgorithm: "AES256", SSEKMSKeyID: "some-key"}
	out, err := c.CoercePut(in)
	if err != nil {
		t.Fatalf("CoercePut on zero coercer: %v", err)
	}
	if out.SSEAlgorithm != in.SSEAlgorithm {
		t.Errorf("SSEAlgorithm changed on zero coercer: got %q, want %q", out.SSEAlgorithm, in.SSEAlgorithm)
	}
}

func TestS3Adapter_Coercer_PopulatedAfterConnect(t *testing.T) {
	t.Parallel()
	const configARN = "arn:aws:kms:us-east-1:123456789012:key/test-key"
	const bucketKeyID = "arn:aws:kms:us-east-1:123456789012:key/bucket-key"

	d := newCountingDriver()
	d.setSseForBucket("restricted-bucket", "aws:kms", bucketKeyID)

	a, err := s3pkg.NewS3Adapter(d, base.Observer(noopObserver{}), noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	cfg := restrictedKMSConfig("restricted-bucket", "data/")
	conn, connErr := a.Connect(context.Background(), cfg)
	if connErr != nil {
		t.Fatalf("Connect: %v", connErr)
	}
	if conn == nil {
		t.Fatal("Connect returned nil")
	}

	c := a.Coercer()
	out, coerceErr := c.CoercePut(s3pkg.PutObjectInput{})
	if coerceErr != nil {
		t.Fatalf("Coercer().CoercePut: %v", coerceErr)
	}
	if out.SSEAlgorithm != "aws:kms" {
		t.Errorf("SSEAlgorithm = %q, want aws:kms", out.SSEAlgorithm)
	}
	if out.SSEKMSKeyID != configARN {
		t.Errorf("SSEKMSKeyID = %q, want %q", out.SSEKMSKeyID, configARN)
	}
}

package s3

import (
	"context"
	"errors"
	"io"
	"time"
)

type Driver interface {
	Open(ctx context.Context, cfg S3Config) (Client, error)

	// Idempotent; a second call must return nil.
	Close(c Client) error
}

type Client interface {
	GetObject(ctx context.Context, in GetObjectInput) (*GetObjectOutput, error)

	PutObject(ctx context.Context, in PutObjectInput) (*PutObjectOutput, error)

	// Idempotent on missing keys.
	DeleteObject(ctx context.Context, in DeleteObjectInput) (*DeleteObjectOutput, error)

	ListObjectsV2(ctx context.Context, in ListObjectsV2Input) (*ListObjectsV2Output, error)

	HeadObject(ctx context.Context, in HeadObjectInput) (*HeadObjectOutput, error)

	CopyObject(ctx context.Context, in CopyObjectInput) (*CopyObjectOutput, error)

	GetBucketEncryption(ctx context.Context, in GetBucketEncryptionInput) (*GetBucketEncryptionOutput, error)

	GetBucketObjectLockConfig(ctx context.Context, in GetBucketObjectLockConfigInput) (*GetBucketObjectLockConfigOutput, error)
}

type ObjectMeta struct {
	Key string
	// SHA-256 hex in the fake; S3's ETag format in the real driver.
	ETag         string
	Size         int64
	LastModified time.Time
	StorageClass string
	ContentType  string
}

// Test fixture descriptor, here so test packages can use it; never built at runtime.
type BucketSpec struct {
	Name              string
	SSEAlgorithm      string
	SSEKMSKeyID       string
	ObjectLockEnabled bool
	DefaultLockMode   string
	DefaultLockDays   int
	// Driver-defined fixtures (FakeObject in the fake); any keeps them out of the binary.
	Objects map[string]any
}

type GetObjectInput struct {
	Bucket string
	Key    string
	// HTTP Range header value, e.g. "bytes=0-1023". Empty reads the whole object.
	Range   string
	IfMatch string
}

type GetObjectOutput struct {
	// Caller must close.
	Body                  io.ReadCloser
	ETag                  string
	ContentLength         int64
	ContentType           string
	SSEAlgorithm          string
	SSEKMSKeyID           string
	Metadata              map[string]string
	Tags                  map[string]string
	ObjectLockMode        string
	ObjectLockRetainUntil *time.Time
	ObjectLockLegalHold   string
}

type PutObjectInput struct {
	Bucket string
	Key    string
	// May be nil for zero-byte objects.
	Body io.Reader
	// Required for a non-nil Body.
	ContentLength int64
	ContentType   string
	Metadata      map[string]string
	Tags          map[string]string
	// Only "*" is valid: fail with ErrPreconditionFailed if the key exists.
	IfNoneMatch *string
	// Fail with ErrPreconditionFailed unless the stored ETag matches.
	IfMatch string
	// Empty defers to the bucket default.
	SSEAlgorithm   string
	SSEKMSKeyID    string
	ObjectLockMode string
	// Required when ObjectLockMode is set.
	ObjectLockRetainUntil *time.Time
	ObjectLockLegalHold   string
	// Requires s3:BypassGovernanceRetention. Must default to false.
	BypassGovernance bool
}

type PutObjectOutput struct {
	ETag         string
	VersionID    string
	SSEAlgorithm string
	SSEKMSKeyID  string
}

type DeleteObjectInput struct {
	Bucket    string
	Key       string
	VersionID string
	// Must default to false.
	BypassGovernance bool
}

type DeleteObjectOutput struct {
	VersionID    string
	DeleteMarker bool
}

type ListObjectsV2Input struct {
	Bucket            string
	Prefix            string
	ContinuationToken string
	// Zero uses the implementation default (1000 on S3).
	MaxKeys   int32
	Delimiter string
}

type ListObjectsV2Output struct {
	Objects               []ObjectMeta
	NextContinuationToken string
	IsTruncated           bool
}

type HeadObjectInput struct {
	Bucket    string
	Key       string
	VersionID string
}

type HeadObjectOutput struct {
	ETag                  string
	ContentLength         int64
	ContentType           string
	SSEAlgorithm          string
	SSEKMSKeyID           string
	Metadata              map[string]string
	Tags                  map[string]string
	ObjectLockMode        string
	ObjectLockRetainUntil *time.Time
	ObjectLockLegalHold   string
}

type CopyObjectInput struct {
	SourceBucket string
	SourceKey    string
	DestBucket   string
	DestKey      string
	// "COPY" (default) keeps the source metadata; "REPLACE" uses this request's.
	MetadataDirective string
	// "COPY" (default) keeps the source tags; "REPLACE" uses Tags.
	TaggingDirective string
	// Only applied when TaggingDirective is "REPLACE".
	Tags map[string]string
	// Empty preserves the source or bucket default.
	SSEAlgorithm string
	SSEKMSKeyID  string
}

type CopyObjectOutput struct {
	ETag         string
	VersionID    string
	SSEAlgorithm string
	SSEKMSKeyID  string
}

type GetBucketEncryptionInput struct {
	Bucket string
}

type GetBucketEncryptionOutput struct {
	SSEAlgorithm string
	SSEKMSKeyID  string
}

type GetBucketObjectLockConfigInput struct {
	Bucket string
}

type GetBucketObjectLockConfigOutput struct {
	Enabled              bool
	DefaultMode          string
	DefaultRetentionDays int
}

var (
	ErrNoSuchKey = errors.New("s3: NoSuchKey")

	ErrNoSuchBucket = errors.New("s3: NoSuchBucket")

	ErrAccessDenied = errors.New("s3: AccessDenied")

	ErrSlowDown = errors.New("s3: SlowDown")

	ErrObjectLockRetained = errors.New("s3: ObjectLockRetained")

	ErrPreconditionFailed = errors.New("s3: PreconditionFailed")

	ErrInternalError = errors.New("s3: InternalError")

	ErrSignatureMismatch = errors.New("s3: SignatureDoesNotMatch")

	ErrInvalidAccessKeyId = errors.New("s3: InvalidAccessKeyId")

	// S3's single-PUT limit is 5 GiB.
	ErrEntityTooLarge = errors.New("s3: EntityTooLarge")

	// Clock skew over 15 minutes.
	ErrRequestTimeTooSkewed = errors.New("s3: RequestTimeTooSkewed")
)

//go:build integration

package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

var (
	_ Driver = (*realDriver)(nil)
	_ Client = (*realClient)(nil)
)

// STS's minimum session duration, so a leaked credential expires soonest.
const assumeRoleSessionDuration = 15 * time.Minute

type SecretsResolver interface {
	Resolve(ctx context.Context, secretRef string) (accessKey, secretKey, sessionToken string, err error)
}

type RealDriverOption func(*realDriverOpts)

type realDriverOpts struct {
	endpoint  string
	usePath   bool
	resolver  SecretsResolver
	stsClient stsAssumeRoleClient
}

func WithEndpoint(url string) RealDriverOption {
	return func(o *realDriverOpts) { o.endpoint = url }
}

// MinIO and most non-AWS S3 endpoints require this.
func WithPathStyle() RealDriverOption {
	return func(o *realDriverOpts) { o.usePath = true }
}

func WithSecretsResolver(r SecretsResolver) RealDriverOption {
	return func(o *realDriverOpts) { o.resolver = r }
}

func NewRealDriver(opts ...RealDriverOption) Driver {
	resolved := realDriverOpts{}
	for _, opt := range opts {
		opt(&resolved)
	}
	return &realDriver{opts: resolved}
}

type realDriver struct {
	opts realDriverOpts
}

func (d *realDriver) Open(ctx context.Context, cfg S3Config) (Client, error) {
	awsCfg, err := d.buildAWSConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	s3opts := []func(*awss3.Options){}
	if d.opts.endpoint != "" {
		ep := d.opts.endpoint
		s3opts = append(s3opts, func(o *awss3.Options) {
			o.BaseEndpoint = aws.String(ep)
		})
	}
	if d.opts.usePath {
		s3opts = append(s3opts, func(o *awss3.Options) {
			o.UsePathStyle = true
		})
	}
	client := awss3.NewFromConfig(awsCfg, s3opts...)
	return &realClient{c: client}, nil
}

func (d *realDriver) Close(_ Client) error {
	// SDK clients have no Close; the http.Client owns the pool.
	return nil
}

func (d *realDriver) buildAWSConfig(ctx context.Context, cfg S3Config) (aws.Config, error) {
	loadOpts := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithRegion(cfg.Region),
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, loadOpts...)
	if err != nil {
		return aws.Config{}, fmt.Errorf("s3: load aws config: %w", err)
	}

	switch cfg.Auth {
	case AuthIAM:
	case AuthStatic:
		if d.opts.resolver == nil {
			return aws.Config{}, errors.New("s3: AuthStatic requires SecretsResolver")
		}
		ak, sk, st, err := d.opts.resolver.Resolve(ctx, cfg.SecretRef)
		if err != nil {
			return aws.Config{}, fmt.Errorf("s3: resolve secret: %w", err)
		}
		awsCfg.Credentials = credentials.NewStaticCredentialsProvider(ak, sk, st)
	case AuthAssumeRole:
		stsClient := sts.NewFromConfig(awsCfg)
		ap := stscreds.NewAssumeRoleProvider(stsClient, cfg.RoleARN, func(o *stscreds.AssumeRoleOptions) {
			if cfg.ExternalID != "" {
				o.ExternalID = aws.String(cfg.ExternalID)
			}
			if cfg.SessionName != "" {
				o.RoleSessionName = cfg.SessionName
			}
			o.Duration = assumeRoleSessionDuration
		})
		awsCfg.Credentials = aws.NewCredentialsCache(ap)
	default:
		return aws.Config{}, fmt.Errorf("s3: unsupported auth mode %q", cfg.Auth)
	}

	return awsCfg, nil
}

type stsAssumeRoleClient interface {
	AssumeRole(ctx context.Context, in *sts.AssumeRoleInput, opts ...func(*sts.Options)) (*sts.AssumeRoleOutput, error)
}

type realClient struct {
	c *awss3.Client
}

func (c *realClient) GetObject(ctx context.Context, in GetObjectInput) (*GetObjectOutput, error) {
	sdkIn := &awss3.GetObjectInput{
		Bucket: aws.String(in.Bucket),
		Key:    aws.String(in.Key),
	}
	if in.Range != "" {
		sdkIn.Range = aws.String(in.Range)
	}
	if in.IfMatch != "" {
		sdkIn.IfMatch = aws.String(in.IfMatch)
	}
	out, err := c.c.GetObject(ctx, sdkIn)
	if err != nil {
		return nil, translateSDKError(err)
	}
	return &GetObjectOutput{
		Body:                  out.Body,
		ETag:                  aws.ToString(out.ETag),
		ContentLength:         aws.ToInt64(out.ContentLength),
		ContentType:           aws.ToString(out.ContentType),
		SSEAlgorithm:          string(out.ServerSideEncryption),
		SSEKMSKeyID:           aws.ToString(out.SSEKMSKeyId),
		Metadata:              out.Metadata,
		ObjectLockMode:        string(out.ObjectLockMode),
		ObjectLockRetainUntil: out.ObjectLockRetainUntilDate,
		ObjectLockLegalHold:   string(out.ObjectLockLegalHoldStatus),
	}, nil
}

func (c *realClient) PutObject(ctx context.Context, in PutObjectInput) (*PutObjectOutput, error) {
	sdkIn := &awss3.PutObjectInput{
		Bucket:        aws.String(in.Bucket),
		Key:           aws.String(in.Key),
		ContentLength: aws.Int64(in.ContentLength),
		Metadata:      in.Metadata,
	}
	if in.Body != nil {
		// Caps the in-memory PutObject body; larger payloads belong on the streaming path.
		const maxInMemoryPutBytes int64 = 100 << 20
		limited := io.LimitReader(in.Body, maxInMemoryPutBytes+1)
		buf, err := io.ReadAll(limited)
		if err != nil {
			return nil, fmt.Errorf("s3: read body: %w", err)
		}
		if int64(len(buf)) > maxInMemoryPutBytes {
			return nil, core.New(core.INVALID_QUERY, "s3_put_object_too_large")
		}
		sdkIn.Body = bytes.NewReader(buf)
		sdkIn.ContentLength = aws.Int64(int64(len(buf)))
	}
	if in.ContentType != "" {
		sdkIn.ContentType = aws.String(in.ContentType)
	}
	if in.IfNoneMatch != nil {
		sdkIn.IfNoneMatch = aws.String(*in.IfNoneMatch)
	}
	if in.IfMatch != "" {
		sdkIn.IfMatch = aws.String(in.IfMatch)
	}
	if in.SSEAlgorithm != "" {
		sdkIn.ServerSideEncryption = s3types.ServerSideEncryption(in.SSEAlgorithm)
	}
	if in.SSEKMSKeyID != "" {
		sdkIn.SSEKMSKeyId = aws.String(in.SSEKMSKeyID)
	}
	if len(in.Tags) > 0 {
		sdkIn.Tagging = aws.String(encodeTags(in.Tags))
	}
	if in.ObjectLockMode != "" {
		sdkIn.ObjectLockMode = s3types.ObjectLockMode(in.ObjectLockMode)
	}
	if in.ObjectLockRetainUntil != nil {
		sdkIn.ObjectLockRetainUntilDate = in.ObjectLockRetainUntil
	}
	if in.ObjectLockLegalHold != "" {
		sdkIn.ObjectLockLegalHoldStatus = s3types.ObjectLockLegalHoldStatus(in.ObjectLockLegalHold)
	}
	out, err := c.c.PutObject(ctx, sdkIn)
	if err != nil {
		return nil, translateSDKError(err)
	}
	return &PutObjectOutput{
		ETag:         aws.ToString(out.ETag),
		VersionID:    aws.ToString(out.VersionId),
		SSEAlgorithm: string(out.ServerSideEncryption),
		SSEKMSKeyID:  aws.ToString(out.SSEKMSKeyId),
	}, nil
}

func (c *realClient) DeleteObject(ctx context.Context, in DeleteObjectInput) (*DeleteObjectOutput, error) {
	sdkIn := &awss3.DeleteObjectInput{
		Bucket: aws.String(in.Bucket),
		Key:    aws.String(in.Key),
	}
	if in.VersionID != "" {
		sdkIn.VersionId = aws.String(in.VersionID)
	}
	if in.BypassGovernance {
		sdkIn.BypassGovernanceRetention = aws.Bool(true)
	}
	out, err := c.c.DeleteObject(ctx, sdkIn)
	if err != nil {
		return nil, translateSDKError(err)
	}
	return &DeleteObjectOutput{
		VersionID:    aws.ToString(out.VersionId),
		DeleteMarker: aws.ToBool(out.DeleteMarker),
	}, nil
}

func (c *realClient) ListObjectsV2(ctx context.Context, in ListObjectsV2Input) (*ListObjectsV2Output, error) {
	sdkIn := &awss3.ListObjectsV2Input{Bucket: aws.String(in.Bucket)}
	if in.Prefix != "" {
		sdkIn.Prefix = aws.String(in.Prefix)
	}
	if in.ContinuationToken != "" {
		sdkIn.ContinuationToken = aws.String(in.ContinuationToken)
	}
	if in.MaxKeys > 0 {
		sdkIn.MaxKeys = aws.Int32(int32(in.MaxKeys))
	}
	if in.Delimiter != "" {
		sdkIn.Delimiter = aws.String(in.Delimiter)
	}
	out, err := c.c.ListObjectsV2(ctx, sdkIn)
	if err != nil {
		return nil, translateSDKError(err)
	}
	objs := make([]ObjectMeta, 0, len(out.Contents))
	for _, o := range out.Contents {
		var lm time.Time
		if o.LastModified != nil {
			lm = *o.LastModified
		}
		objs = append(objs, ObjectMeta{
			Key:          aws.ToString(o.Key),
			ETag:         aws.ToString(o.ETag),
			Size:         aws.ToInt64(o.Size),
			LastModified: lm,
			StorageClass: string(o.StorageClass),
		})
	}
	return &ListObjectsV2Output{
		Objects:               objs,
		NextContinuationToken: aws.ToString(out.NextContinuationToken),
		IsTruncated:           aws.ToBool(out.IsTruncated),
	}, nil
}

func (c *realClient) HeadObject(ctx context.Context, in HeadObjectInput) (*HeadObjectOutput, error) {
	sdkIn := &awss3.HeadObjectInput{
		Bucket: aws.String(in.Bucket),
		Key:    aws.String(in.Key),
	}
	if in.VersionID != "" {
		sdkIn.VersionId = aws.String(in.VersionID)
	}
	out, err := c.c.HeadObject(ctx, sdkIn)
	if err != nil {
		return nil, translateSDKError(err)
	}
	return &HeadObjectOutput{
		ETag:                  aws.ToString(out.ETag),
		ContentLength:         aws.ToInt64(out.ContentLength),
		ContentType:           aws.ToString(out.ContentType),
		SSEAlgorithm:          string(out.ServerSideEncryption),
		SSEKMSKeyID:           aws.ToString(out.SSEKMSKeyId),
		Metadata:              out.Metadata,
		ObjectLockMode:        string(out.ObjectLockMode),
		ObjectLockRetainUntil: out.ObjectLockRetainUntilDate,
		ObjectLockLegalHold:   string(out.ObjectLockLegalHoldStatus),
	}, nil
}

func (c *realClient) CopyObject(ctx context.Context, in CopyObjectInput) (*CopyObjectOutput, error) {
	parts := strings.Split(in.SourceKey, "/")
	for i, part := range parts {
		parts[i] = url.PathEscape(part)
	}
	src := url.PathEscape(in.SourceBucket) + "/" + strings.Join(parts, "/")
	sdkIn := &awss3.CopyObjectInput{
		Bucket:     aws.String(in.DestBucket),
		Key:        aws.String(in.DestKey),
		CopySource: aws.String(src),
	}
	if in.MetadataDirective != "" {
		sdkIn.MetadataDirective = s3types.MetadataDirective(in.MetadataDirective)
	}
	if in.TaggingDirective != "" {
		sdkIn.TaggingDirective = s3types.TaggingDirective(in.TaggingDirective)
	}
	if in.SSEAlgorithm != "" {
		sdkIn.ServerSideEncryption = s3types.ServerSideEncryption(in.SSEAlgorithm)
	}
	if in.SSEKMSKeyID != "" {
		sdkIn.SSEKMSKeyId = aws.String(in.SSEKMSKeyID)
	}
	if len(in.Tags) > 0 {
		sdkIn.Tagging = aws.String(encodeTags(in.Tags))
	}
	out, err := c.c.CopyObject(ctx, sdkIn)
	if err != nil {
		return nil, translateSDKError(err)
	}
	etag := ""
	versionID := ""
	if out.CopyObjectResult != nil {
		etag = aws.ToString(out.CopyObjectResult.ETag)
	}
	if out.VersionId != nil {
		versionID = aws.ToString(out.VersionId)
	}
	return &CopyObjectOutput{
		ETag:         etag,
		VersionID:    versionID,
		SSEAlgorithm: string(out.ServerSideEncryption),
		SSEKMSKeyID:  aws.ToString(out.SSEKMSKeyId),
	}, nil
}

func (c *realClient) GetBucketEncryption(ctx context.Context, in GetBucketEncryptionInput) (*GetBucketEncryptionOutput, error) {
	sdkIn := &awss3.GetBucketEncryptionInput{Bucket: aws.String(in.Bucket)}
	out, err := c.c.GetBucketEncryption(ctx, sdkIn)
	if err != nil {
		return nil, translateSDKError(err)
	}
	var algo, keyID string
	if out.ServerSideEncryptionConfiguration != nil {
		for _, r := range out.ServerSideEncryptionConfiguration.Rules {
			if r.ApplyServerSideEncryptionByDefault != nil {
				algo = string(r.ApplyServerSideEncryptionByDefault.SSEAlgorithm)
				keyID = aws.ToString(r.ApplyServerSideEncryptionByDefault.KMSMasterKeyID)
				break
			}
		}
	}
	return &GetBucketEncryptionOutput{SSEAlgorithm: algo, SSEKMSKeyID: keyID}, nil
}

func (c *realClient) GetBucketObjectLockConfig(ctx context.Context, in GetBucketObjectLockConfigInput) (*GetBucketObjectLockConfigOutput, error) {
	sdkIn := &awss3.GetObjectLockConfigurationInput{Bucket: aws.String(in.Bucket)}
	out, err := c.c.GetObjectLockConfiguration(ctx, sdkIn)
	if err != nil {
		// Buckets without object lock return ObjectLockConfigurationNotFoundError: not enabled, not a failure.
		if isObjectLockNotFound(err) {
			return &GetBucketObjectLockConfigOutput{Enabled: false}, nil
		}
		return nil, translateSDKError(err)
	}
	enabled := false
	defaultMode := ""
	defaultDays := 0
	if out.ObjectLockConfiguration != nil {
		enabled = out.ObjectLockConfiguration.ObjectLockEnabled == s3types.ObjectLockEnabledEnabled
		if r := out.ObjectLockConfiguration.Rule; r != nil && r.DefaultRetention != nil {
			defaultMode = string(r.DefaultRetention.Mode)
			defaultDays = int(aws.ToInt32(r.DefaultRetention.Days))
			if defaultDays == 0 && r.DefaultRetention.Years != nil {
				defaultDays = int(aws.ToInt32(r.DefaultRetention.Years)) * 365
			}
		}
	}
	return &GetBucketObjectLockConfigOutput{
		Enabled:              enabled,
		DefaultMode:          defaultMode,
		DefaultRetentionDays: defaultDays,
	}, nil
}

// Unknown codes pass through for errmap's substring pass.
func translateSDKError(err error) error {
	if err == nil {
		return nil
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "NoSuchKey":
			return fmt.Errorf("%w: %s", ErrNoSuchKey, apiErr.ErrorMessage())
		case "NotFound":
			// A HEAD 404 has no body, so the SDK reports "NotFound", not "NoSuchKey"; without this
			// the object-lock pre-check fails closed on every write to a new key.
			return fmt.Errorf("%w: %s", ErrNoSuchKey, apiErr.ErrorMessage())
		case "NoSuchBucket":
			return fmt.Errorf("%w: %s", ErrNoSuchBucket, apiErr.ErrorMessage())
		case "AccessDenied":
			return fmt.Errorf("%w: %s", ErrAccessDenied, apiErr.ErrorMessage())
		case "SignatureDoesNotMatch":
			return fmt.Errorf("%w: %s", ErrSignatureMismatch, apiErr.ErrorMessage())
		case "InvalidAccessKeyId":
			return fmt.Errorf("%w: %s", ErrInvalidAccessKeyId, apiErr.ErrorMessage())
		case "SlowDown":
			return fmt.Errorf("%w: %s", ErrSlowDown, apiErr.ErrorMessage())
		case "PreconditionFailed":
			return fmt.Errorf("%w: %s", ErrPreconditionFailed, apiErr.ErrorMessage())
		case "EntityTooLarge":
			return fmt.Errorf("%w: %s", ErrEntityTooLarge, apiErr.ErrorMessage())
		case "RequestTimeTooSkewed":
			return fmt.Errorf("%w: %s", ErrRequestTimeTooSkewed, apiErr.ErrorMessage())
		case "InternalError":
			return fmt.Errorf("%w: %s", ErrInternalError, apiErr.ErrorMessage())
		}
	}
	return err
}

func isObjectLockNotFound(err error) bool {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		return apiErr.ErrorCode() == "ObjectLockConfigurationNotFoundError"
	}
	return false
}

func encodeTags(tags map[string]string) string {
	vals := url.Values{}
	for k, v := range tags {
		vals.Set(k, v)
	}
	return vals.Encode()
}

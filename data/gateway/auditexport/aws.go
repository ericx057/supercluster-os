package auditexport

import (
	"bytes"
	"context"
	"fmt"
	"regexp"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sts"
)

type S3PutAPI interface {
	PutObject(ctx context.Context, in *s3.PutObjectInput, opts ...func(*s3.Options)) (*s3.PutObjectOutput, error)
}

type AWSPutter struct {
	STS   stscreds.AssumeRoleAPIClient
	NewS3 func(region string, creds aws.CredentialsProvider) S3PutAPI
}

func NewAWSPutter(ctx context.Context) (*AWSPutter, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("auditexport: load AWS config: %w", err)
	}
	return &AWSPutter{
		STS: sts.NewFromConfig(cfg),
		NewS3: func(region string, creds aws.CredentialsProvider) S3PutAPI {
			return s3.NewFromConfig(cfg, func(o *s3.Options) {
				o.Region = region
				o.Credentials = creds
			})
		},
	}, nil
}

// A fresh AssumeRole per batch makes a revoked trust policy take effect on the next batch.
func (p *AWSPutter) Put(ctx context.Context, s Sink, key string, body []byte) error {
	creds := stscreds.NewAssumeRoleProvider(p.STS, s.RoleARN, func(o *stscreds.AssumeRoleOptions) {
		o.ExternalID = aws.String(s.ExternalID)
		o.RoleSessionName = SessionName(s.Tenant)
	})
	_, err := p.NewS3(s.Region, aws.NewCredentialsCache(creds)).PutObject(ctx, &s3.PutObjectInput{
		Bucket:              aws.String(s.Bucket),
		Key:                 aws.String(key),
		Body:                bytes.NewReader(body),
		ContentType:         aws.String("application/x-ndjson"),
		ExpectedBucketOwner: aws.String(s.RoleAccount()),
	})
	if err != nil {
		return fmt.Errorf("auditexport: put s3://%s/%s: %w", s.Bucket, key, err)
	}
	return nil
}

func (p *AWSPutter) Probe(ctx context.Context, s Sink) error {
	_, err := p.STS.AssumeRole(ctx, &sts.AssumeRoleInput{
		RoleArn: aws.String(s.RoleARN), ExternalId: aws.String(s.ExternalID),
		RoleSessionName: aws.String(SessionName(s.Tenant)),
	})
	if err != nil {
		return fmt.Errorf("auditexport: assume %s: %w", s.RoleARN, err)
	}
	return nil
}

var sessionNameUnsafeChars = regexp.MustCompile(`[^A-Za-z0-9+=,.@_-]`)

// STS caps RoleSessionName at 64 characters.
const maxRoleSessionNameLen = 64

// Lets a customer's trust policy pin sts:RoleSessionName to its own tenant.
func SessionName(tenant string) string {
	name := "audit-export-" + sessionNameUnsafeChars.ReplaceAllString(tenant, "-")
	if len(name) > maxRoleSessionNameLen {
		name = name[:maxRoleSessionNameLen]
	}
	return name
}

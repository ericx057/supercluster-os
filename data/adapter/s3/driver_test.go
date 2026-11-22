package s3_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	s3pkg "github.com/ericx057/supercluster-dataplane/data/adapter/s3"
)

func mustOpen(t *testing.T, d s3pkg.Driver, cfg s3pkg.S3Config) s3pkg.Client {
	t.Helper()
	c, err := d.Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return c
}

func minCfg(bucket string) s3pkg.S3Config {
	return s3pkg.S3Config{
		Region:           "us-east-1",
		Auth:             s3pkg.AuthIAM,
		Buckets:          []string{bucket},
		AllowedPrefixes:  []string{"data/"},
		SSEMode:          s3pkg.SSES3,
		MaxList:          1000,
		StreamThreshold:  1 << 20,
		StatementTimeout: 30 * time.Second,
		MaxInFlight:      100,
	}
}

func readBody(t *testing.T, rc io.ReadCloser) []byte {
	t.Helper()
	defer rc.Close()
	b, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("readBody: %v", err)
	}
	return b
}

func TestFakeDriver_PutThenGet_RoundTrip(t *testing.T) {
	d := NewFakeDriver()
	d.RegisterBucket(BucketSpec{
		Name: "my-bucket",
	})
	c := mustOpen(t, d, minCfg("my-bucket"))

	body := []byte("hello world")
	_, err := c.PutObject(context.Background(), s3pkg.PutObjectInput{
		Bucket:        "my-bucket",
		Key:           "data/foo.txt",
		Body:          bytes.NewReader(body),
		ContentLength: int64(len(body)),
		ContentType:   "text/plain",
		Metadata:      map[string]string{"x-custom": "abc"},
	})
	if err != nil {
		t.Fatalf("PutObject: %v", err)
	}

	out, err := c.GetObject(context.Background(), s3pkg.GetObjectInput{
		Bucket: "my-bucket",
		Key:    "data/foo.txt",
	})
	if err != nil {
		t.Fatalf("GetObject: %v", err)
	}
	got := readBody(t, out.Body)
	if !bytes.Equal(got, body) {
		t.Fatalf("body mismatch: got %q want %q", got, body)
	}
	if out.ContentType != "text/plain" {
		t.Errorf("ContentType: got %q want text/plain", out.ContentType)
	}
	if out.Metadata["x-custom"] != "abc" {
		t.Errorf("Metadata[x-custom]: got %q want abc", out.Metadata["x-custom"])
	}
	if out.ContentLength != int64(len(body)) {
		t.Errorf("ContentLength: got %d want %d", out.ContentLength, len(body))
	}
	if out.ETag == "" {
		t.Error("ETag must be non-empty")
	}
}

func TestFakeDriver_HeadObject_ReturnsMeta(t *testing.T) {
	d := NewFakeDriver()
	d.RegisterBucket(BucketSpec{Name: "bkt"})
	c := mustOpen(t, d, minCfg("bkt"))

	body := []byte("some content")
	if _, err := c.PutObject(context.Background(), s3pkg.PutObjectInput{
		Bucket:        "bkt",
		Key:           "data/head.txt",
		Body:          bytes.NewReader(body),
		ContentLength: int64(len(body)),
		ContentType:   "text/plain",
	}); err != nil {
		t.Fatalf("PutObject: %v", err)
	}

	out, err := c.HeadObject(context.Background(), s3pkg.HeadObjectInput{
		Bucket: "bkt",
		Key:    "data/head.txt",
	})
	if err != nil {
		t.Fatalf("HeadObject: %v", err)
	}
	if out.ETag == "" {
		t.Error("ETag must be non-empty")
	}
	if out.ContentLength != int64(len(body)) {
		t.Errorf("ContentLength: got %d want %d", out.ContentLength, len(body))
	}
	if out.ContentType != "text/plain" {
		t.Errorf("ContentType: got %q", out.ContentType)
	}
}

func TestFakeDriver_NoSuchKey(t *testing.T) {
	d := NewFakeDriver()
	d.RegisterBucket(BucketSpec{Name: "bkt"})
	c := mustOpen(t, d, minCfg("bkt"))

	_, err := c.GetObject(context.Background(), s3pkg.GetObjectInput{
		Bucket: "bkt",
		Key:    "data/missing.txt",
	})
	if !errors.Is(err, s3pkg.ErrNoSuchKey) {
		t.Fatalf("want ErrNoSuchKey, got %v", err)
	}
}

func TestFakeDriver_NoSuchBucket(t *testing.T) {
	d := NewFakeDriver()
	c := mustOpen(t, d, minCfg("no-such-bucket"))

	_, err := c.GetObject(context.Background(), s3pkg.GetObjectInput{
		Bucket: "no-such-bucket",
		Key:    "data/x.txt",
	})
	if !errors.Is(err, s3pkg.ErrNoSuchBucket) {
		t.Fatalf("want ErrNoSuchBucket, got %v", err)
	}
}

func TestFakeDriver_ListObjectsV2_PrefixFilter(t *testing.T) {
	d := NewFakeDriver()
	d.RegisterBucket(BucketSpec{Name: "bkt"})
	c := mustOpen(t, d, minCfg("bkt"))
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		body := []byte(fmt.Sprintf("a%d", i))
		if _, err := c.PutObject(ctx, s3pkg.PutObjectInput{
			Bucket:        "bkt",
			Key:           fmt.Sprintf("data/a/file%d.txt", i),
			Body:          bytes.NewReader(body),
			ContentLength: int64(len(body)),
		}); err != nil {
			t.Fatalf("PutObject a: %v", err)
		}
	}
	for i := 0; i < 3; i++ {
		body := []byte(fmt.Sprintf("b%d", i))
		if _, err := c.PutObject(ctx, s3pkg.PutObjectInput{
			Bucket:        "bkt",
			Key:           fmt.Sprintf("data/b/file%d.txt", i),
			Body:          bytes.NewReader(body),
			ContentLength: int64(len(body)),
		}); err != nil {
			t.Fatalf("PutObject b: %v", err)
		}
	}

	var allKeys []string
	var token string
	for {
		out, err := c.ListObjectsV2(ctx, s3pkg.ListObjectsV2Input{
			Bucket:            "bkt",
			Prefix:            "data/a/",
			MaxKeys:           2,
			ContinuationToken: token,
		})
		if err != nil {
			t.Fatalf("ListObjectsV2: %v", err)
		}
		for _, o := range out.Objects {
			allKeys = append(allKeys, o.Key)
		}
		if !out.IsTruncated {
			break
		}
		token = out.NextContinuationToken
	}
	if len(allKeys) != 5 {
		t.Fatalf("expected 5 keys under data/a/, got %d: %v", len(allKeys), allKeys)
	}
	for _, k := range allKeys {
		if !strings.HasPrefix(k, "data/a/") {
			t.Errorf("unexpected key outside data/a/: %q", k)
		}
	}
}

func TestFakeDriver_DeleteObject_Tombstone(t *testing.T) {
	d := NewFakeDriver()
	d.RegisterBucket(BucketSpec{Name: "bkt"})
	c := mustOpen(t, d, minCfg("bkt"))
	ctx := context.Background()

	body := []byte("to-delete")
	if _, err := c.PutObject(ctx, s3pkg.PutObjectInput{
		Bucket:        "bkt",
		Key:           "data/del.txt",
		Body:          bytes.NewReader(body),
		ContentLength: int64(len(body)),
	}); err != nil {
		t.Fatalf("PutObject: %v", err)
	}

	if _, err := c.DeleteObject(ctx, s3pkg.DeleteObjectInput{
		Bucket: "bkt",
		Key:    "data/del.txt",
	}); err != nil {
		t.Fatalf("DeleteObject: %v", err)
	}

	_, err := c.GetObject(ctx, s3pkg.GetObjectInput{
		Bucket: "bkt",
		Key:    "data/del.txt",
	})
	if !errors.Is(err, s3pkg.ErrNoSuchKey) {
		t.Fatalf("want ErrNoSuchKey after delete, got %v", err)
	}
}

func TestFakeDriver_DeleteObject_Idempotent(t *testing.T) {
	d := NewFakeDriver()
	d.RegisterBucket(BucketSpec{Name: "bkt"})
	c := mustOpen(t, d, minCfg("bkt"))
	ctx := context.Background()

	if _, err := c.DeleteObject(ctx, s3pkg.DeleteObjectInput{
		Bucket: "bkt",
		Key:    "data/ghost.txt",
	}); err != nil {
		t.Fatalf("DeleteObject(missing key) must be idempotent, got %v", err)
	}
}

func TestFakeDriver_CopyObject_WithinBucket_PreservesMetadata(t *testing.T) {
	d := NewFakeDriver()
	d.RegisterBucket(BucketSpec{Name: "bkt"})
	c := mustOpen(t, d, minCfg("bkt"))
	ctx := context.Background()

	body := []byte("copy-me")
	if _, err := c.PutObject(ctx, s3pkg.PutObjectInput{
		Bucket:        "bkt",
		Key:           "data/src.txt",
		Body:          bytes.NewReader(body),
		ContentLength: int64(len(body)),
		ContentType:   "text/plain",
		Metadata:      map[string]string{"orig": "yes"},
	}); err != nil {
		t.Fatalf("PutObject src: %v", err)
	}

	if _, err := c.CopyObject(ctx, s3pkg.CopyObjectInput{
		SourceBucket:      "bkt",
		SourceKey:         "data/src.txt",
		DestBucket:        "bkt",
		DestKey:           "data/dst.txt",
		MetadataDirective: "COPY",
		TaggingDirective:  "COPY",
	}); err != nil {
		t.Fatalf("CopyObject: %v", err)
	}

	out, err := c.GetObject(ctx, s3pkg.GetObjectInput{
		Bucket: "bkt",
		Key:    "data/dst.txt",
	})
	if err != nil {
		t.Fatalf("GetObject dst: %v", err)
	}
	got := readBody(t, out.Body)
	if !bytes.Equal(got, body) {
		t.Fatalf("dst body mismatch: %q", got)
	}
	if out.ContentType != "text/plain" {
		t.Errorf("ContentType: got %q", out.ContentType)
	}
	if out.Metadata["orig"] != "yes" {
		t.Errorf("Metadata[orig]: got %q", out.Metadata["orig"])
	}
}

func TestFakeDriver_GetBucketEncryption_ReturnsConfigured(t *testing.T) {
	d := NewFakeDriver()
	d.RegisterBucket(BucketSpec{
		Name:         "enc-bkt",
		SSEAlgorithm: "aws:kms",
		SSEKMSKeyID:  "arn:aws:kms:us-east-1:123456789012:key/abc",
	})
	c := mustOpen(t, d, minCfg("enc-bkt"))

	out, err := c.GetBucketEncryption(context.Background(), s3pkg.GetBucketEncryptionInput{
		Bucket: "enc-bkt",
	})
	if err != nil {
		t.Fatalf("GetBucketEncryption: %v", err)
	}
	if out.SSEAlgorithm != "aws:kms" {
		t.Errorf("SSEAlgorithm: got %q want aws:kms", out.SSEAlgorithm)
	}
	if out.SSEKMSKeyID != "arn:aws:kms:us-east-1:123456789012:key/abc" {
		t.Errorf("SSEKMSKeyID: got %q", out.SSEKMSKeyID)
	}
}

func TestFakeDriver_AccessDenied_Simulation(t *testing.T) {
	d := NewFakeDriver()
	d.RegisterBucket(BucketSpec{Name: "bkt"})
	c := mustOpen(t, d, minCfg("bkt"))
	ctx := context.Background()

	d.InjectError("bkt", "data/secret.txt", "GetObject", s3pkg.ErrAccessDenied)

	_, err := c.GetObject(ctx, s3pkg.GetObjectInput{
		Bucket: "bkt",
		Key:    "data/secret.txt",
	})
	if !errors.Is(err, s3pkg.ErrAccessDenied) {
		t.Fatalf("want ErrAccessDenied, got %v", err)
	}

	body := []byte("ok")
	if _, err := c.PutObject(ctx, s3pkg.PutObjectInput{
		Bucket:        "bkt",
		Key:           "data/secret.txt",
		Body:          bytes.NewReader(body),
		ContentLength: int64(len(body)),
	}); err != nil {
		t.Fatalf("PutObject after inject drain: %v", err)
	}
}

func TestFakeDriver_SlowDown_Simulation(t *testing.T) {
	d := NewFakeDriver()
	d.RegisterBucket(BucketSpec{Name: "bkt"})
	c := mustOpen(t, d, minCfg("bkt"))
	ctx := context.Background()

	d.InjectError("bkt", "data/throttled.txt", "PutObject", s3pkg.ErrSlowDown)

	body := []byte("x")
	_, err := c.PutObject(ctx, s3pkg.PutObjectInput{
		Bucket:        "bkt",
		Key:           "data/throttled.txt",
		Body:          bytes.NewReader(body),
		ContentLength: 1,
	})
	if !errors.Is(err, s3pkg.ErrSlowDown) {
		t.Fatalf("want ErrSlowDown, got %v", err)
	}
}

func TestFakeDriver_PerOpenIsolation(t *testing.T) {
	d := NewFakeDriver()
	d.RegisterBucket(BucketSpec{Name: "bkt"})

	cfg := minCfg("bkt")
	c1 := mustOpen(t, d, cfg)
	c2 := mustOpen(t, d, cfg)
	ctx := context.Background()

	body := []byte("shared")
	if _, err := c1.PutObject(ctx, s3pkg.PutObjectInput{
		Bucket:        "bkt",
		Key:           "data/shared.txt",
		Body:          bytes.NewReader(body),
		ContentLength: int64(len(body)),
	}); err != nil {
		t.Fatalf("c1 PutObject: %v", err)
	}

	out, err := c2.GetObject(ctx, s3pkg.GetObjectInput{
		Bucket: "bkt",
		Key:    "data/shared.txt",
	})
	if err != nil {
		t.Fatalf("c2 GetObject: %v", err)
	}
	got := readBody(t, out.Body)
	if !bytes.Equal(got, body) {
		t.Errorf("c2 saw different body: %q", got)
	}

	d.InjectError("bkt", "data/shared.txt", "GetObject", s3pkg.ErrAccessDenied)

	_, err = c1.GetObject(ctx, s3pkg.GetObjectInput{
		Bucket: "bkt",
		Key:    "data/shared.txt",
	})
	if !errors.Is(err, s3pkg.ErrAccessDenied) {
		t.Fatalf("want ErrAccessDenied on c1 (driver injection), got %v", err)
	}

	out2, err := c2.GetObject(ctx, s3pkg.GetObjectInput{
		Bucket: "bkt",
		Key:    "data/shared.txt",
	})
	if err != nil {
		t.Fatalf("c2 GetObject after drain: %v", err)
	}
	out2.Body.Close()
}

func TestFakeDriver_ConcurrentPutGet_RaceClean(t *testing.T) {
	d := NewFakeDriver()
	d.RegisterBucket(BucketSpec{Name: "bkt"})
	c := mustOpen(t, d, minCfg("bkt"))
	ctx := context.Background()

	var wg sync.WaitGroup
	const n = 100
	wg.Add(n)
	for i := 0; i < n; i++ {
		i := i
		go func() {
			defer wg.Done()
			key := fmt.Sprintf("data/file%d.txt", i)
			body := []byte(fmt.Sprintf("goroutine-%d", i))
			if _, err := c.PutObject(ctx, s3pkg.PutObjectInput{
				Bucket:        "bkt",
				Key:           key,
				Body:          bytes.NewReader(body),
				ContentLength: int64(len(body)),
			}); err != nil {
				t.Errorf("goroutine %d PutObject: %v", i, err)
				return
			}
			out, err := c.GetObject(ctx, s3pkg.GetObjectInput{
				Bucket: "bkt",
				Key:    key,
			})
			if err != nil {
				t.Errorf("goroutine %d GetObject: %v", i, err)
				return
			}
			out.Body.Close()
		}()
	}
	wg.Wait()
}

func TestFakeDriver_IfNoneMatch_RejectsExistingKey(t *testing.T) {
	d := NewFakeDriver()
	d.RegisterBucket(BucketSpec{Name: "bkt"})
	c := mustOpen(t, d, minCfg("bkt"))
	ctx := context.Background()

	body := []byte("original")
	if _, err := c.PutObject(ctx, s3pkg.PutObjectInput{
		Bucket:        "bkt",
		Key:           "data/insert.txt",
		Body:          bytes.NewReader(body),
		ContentLength: int64(len(body)),
	}); err != nil {
		t.Fatalf("initial PutObject: %v", err)
	}

	ifNoneMatch := "*"
	_, err := c.PutObject(ctx, s3pkg.PutObjectInput{
		Bucket:        "bkt",
		Key:           "data/insert.txt",
		Body:          bytes.NewReader(body),
		ContentLength: int64(len(body)),
		IfNoneMatch:   &ifNoneMatch,
	})
	if !errors.Is(err, s3pkg.ErrPreconditionFailed) {
		t.Fatalf("want ErrPreconditionFailed for IfNoneMatch=*, got %v", err)
	}
}

func TestFakeDriver_IfMatch_RejectsStaleEtag(t *testing.T) {
	d := NewFakeDriver()
	d.RegisterBucket(BucketSpec{Name: "bkt"})
	c := mustOpen(t, d, minCfg("bkt"))
	ctx := context.Background()

	body := []byte("v1")
	if _, err := c.PutObject(ctx, s3pkg.PutObjectInput{
		Bucket:        "bkt",
		Key:           "data/update.txt",
		Body:          bytes.NewReader(body),
		ContentLength: int64(len(body)),
	}); err != nil {
		t.Fatalf("initial PutObject: %v", err)
	}

	staleEtag := "stale-etag-that-does-not-match"
	_, err := c.PutObject(ctx, s3pkg.PutObjectInput{
		Bucket:        "bkt",
		Key:           "data/update.txt",
		Body:          bytes.NewReader([]byte("v2")),
		ContentLength: 2,
		IfMatch:       staleEtag,
	})
	if !errors.Is(err, s3pkg.ErrPreconditionFailed) {
		t.Fatalf("want ErrPreconditionFailed for stale IfMatch, got %v", err)
	}
}

func TestFakeDriver_ObjectLock_BlocksPut_GovernanceMode(t *testing.T) {
	d := NewFakeDriver()
	d.RegisterBucket(BucketSpec{
		Name:              "lock-bkt",
		ObjectLockEnabled: true,
	})
	c := mustOpen(t, d, minCfg("lock-bkt"))
	ctx := context.Background()

	retainUntil := time.Now().Add(24 * time.Hour)
	body := []byte("locked")
	if _, err := c.PutObject(ctx, s3pkg.PutObjectInput{
		Bucket:                "lock-bkt",
		Key:                   "data/locked.txt",
		Body:                  bytes.NewReader(body),
		ContentLength:         int64(len(body)),
		ObjectLockMode:        "GOVERNANCE",
		ObjectLockRetainUntil: &retainUntil,
	}); err != nil {
		t.Fatalf("initial locked PutObject: %v", err)
	}

	_, err := c.PutObject(ctx, s3pkg.PutObjectInput{
		Bucket:           "lock-bkt",
		Key:              "data/locked.txt",
		Body:             bytes.NewReader([]byte("overwrite")),
		ContentLength:    9,
		BypassGovernance: false,
	})
	if !errors.Is(err, s3pkg.ErrObjectLockRetained) {
		t.Fatalf("want ErrObjectLockRetained, got %v", err)
	}

	if _, err := c.PutObject(ctx, s3pkg.PutObjectInput{
		Bucket:           "lock-bkt",
		Key:              "data/locked.txt",
		Body:             bytes.NewReader([]byte("overwrite")),
		ContentLength:    9,
		BypassGovernance: true,
	}); err != nil {
		t.Fatalf("BypassGovernance PutObject: %v", err)
	}
}

func TestFakeDriver_SentinelInjection_AllErrorsRoundTrip(t *testing.T) {
	type tc struct {
		name     string
		sentinel error
		run      func(t *testing.T, d *FakeDriver, c s3pkg.Client)
	}

	cases := []tc{
		{
			name:     "ErrInternalError",
			sentinel: s3pkg.ErrInternalError,
			run: func(t *testing.T, d *FakeDriver, c s3pkg.Client) {
				d.InjectError("bkt", "data/internal.txt", "GetObject", s3pkg.ErrInternalError)
				_, err := c.GetObject(context.Background(), s3pkg.GetObjectInput{
					Bucket: "bkt",
					Key:    "data/internal.txt",
				})
				if !errors.Is(err, s3pkg.ErrInternalError) {
					t.Fatalf("want ErrInternalError, got %v", err)
				}
			},
		},
		{
			name:     "ErrSignatureMismatch",
			sentinel: s3pkg.ErrSignatureMismatch,
			run: func(t *testing.T, d *FakeDriver, c s3pkg.Client) {
				d.InjectError("bkt", "data/sig.txt", "PutObject", s3pkg.ErrSignatureMismatch)
				body := []byte("x")
				_, err := c.PutObject(context.Background(), s3pkg.PutObjectInput{
					Bucket:        "bkt",
					Key:           "data/sig.txt",
					Body:          bytes.NewReader(body),
					ContentLength: int64(len(body)),
				})
				if !errors.Is(err, s3pkg.ErrSignatureMismatch) {
					t.Fatalf("want ErrSignatureMismatch, got %v", err)
				}
			},
		},
		{
			name:     "ErrInvalidAccessKeyId",
			sentinel: s3pkg.ErrInvalidAccessKeyId,
			run: func(t *testing.T, d *FakeDriver, c s3pkg.Client) {
				d.InjectError("bkt", "data/badkey.txt", "HeadObject", s3pkg.ErrInvalidAccessKeyId)
				_, err := c.HeadObject(context.Background(), s3pkg.HeadObjectInput{
					Bucket: "bkt",
					Key:    "data/badkey.txt",
				})
				if !errors.Is(err, s3pkg.ErrInvalidAccessKeyId) {
					t.Fatalf("want ErrInvalidAccessKeyId, got %v", err)
				}
			},
		},
		{
			name:     "ErrEntityTooLarge",
			sentinel: s3pkg.ErrEntityTooLarge,
			run: func(t *testing.T, d *FakeDriver, c s3pkg.Client) {
				d.InjectError("bkt", "data/toobig.txt", "PutObject", s3pkg.ErrEntityTooLarge)
				_, err := c.PutObject(context.Background(), s3pkg.PutObjectInput{
					Bucket:        "bkt",
					Key:           "data/toobig.txt",
					Body:          bytes.NewReader([]byte{}),
					ContentLength: 0,
				})
				if !errors.Is(err, s3pkg.ErrEntityTooLarge) {
					t.Fatalf("want ErrEntityTooLarge, got %v", err)
				}
			},
		},
		{
			name:     "ErrRequestTimeTooSkewed",
			sentinel: s3pkg.ErrRequestTimeTooSkewed,
			run: func(t *testing.T, d *FakeDriver, c s3pkg.Client) {
				d.InjectError("bkt", "data/skewed/", "ListObjectsV2", s3pkg.ErrRequestTimeTooSkewed)
				_, err := c.ListObjectsV2(context.Background(), s3pkg.ListObjectsV2Input{
					Bucket: "bkt",
					Prefix: "data/skewed/",
				})
				if !errors.Is(err, s3pkg.ErrRequestTimeTooSkewed) {
					t.Fatalf("want ErrRequestTimeTooSkewed, got %v", err)
				}
			},
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			d := NewFakeDriver()
			d.RegisterBucket(BucketSpec{Name: "bkt"})
			c := mustOpen(t, d, minCfg("bkt"))
			tc.run(t, d, c)
		})
	}
}

func TestFakeDriver_ObjectLock_LegalHold_BlocksPut(t *testing.T) {
	d := NewFakeDriver()
	d.RegisterBucket(BucketSpec{
		Name:              "hold-bkt",
		ObjectLockEnabled: true,
	})
	c := mustOpen(t, d, minCfg("hold-bkt"))
	ctx := context.Background()

	body := []byte("held")
	legalHold := "ON"
	if _, err := c.PutObject(ctx, s3pkg.PutObjectInput{
		Bucket:              "hold-bkt",
		Key:                 "data/held.txt",
		Body:                bytes.NewReader(body),
		ContentLength:       int64(len(body)),
		ObjectLockLegalHold: legalHold,
	}); err != nil {
		t.Fatalf("initial PutObject with legal hold: %v", err)
	}

	_, err := c.PutObject(ctx, s3pkg.PutObjectInput{
		Bucket:        "hold-bkt",
		Key:           "data/held.txt",
		Body:          bytes.NewReader([]byte("overwrite")),
		ContentLength: 9,
	})
	if !errors.Is(err, s3pkg.ErrObjectLockRetained) {
		t.Fatalf("want ErrObjectLockRetained (legal hold), got %v", err)
	}
}

func TestFakeDriver_PutObject_DoesNotAliasObjectLockRetain(t *testing.T) {
	d := NewFakeDriver()
	d.RegisterBucket(BucketSpec{
		Name:              "lock-alias-bkt",
		ObjectLockEnabled: true,
	})
	c := mustOpen(t, d, minCfg("lock-alias-bkt"))
	ctx := context.Background()

	original := time.Now().Add(24 * time.Hour).Truncate(time.Second)
	retainPtr := original

	body := []byte("retain-alias-test")
	if _, err := c.PutObject(ctx, s3pkg.PutObjectInput{
		Bucket:                "lock-alias-bkt",
		Key:                   "data/alias.txt",
		Body:                  bytes.NewReader(body),
		ContentLength:         int64(len(body)),
		ObjectLockMode:        "GOVERNANCE",
		ObjectLockRetainUntil: &retainPtr,
	}); err != nil {
		t.Fatalf("PutObject: %v", err)
	}

	retainPtr = time.Now().Add(9999 * 24 * time.Hour)

	out, err := c.HeadObject(ctx, s3pkg.HeadObjectInput{
		Bucket: "lock-alias-bkt",
		Key:    "data/alias.txt",
	})
	if err != nil {
		t.Fatalf("HeadObject: %v", err)
	}
	if out.ObjectLockRetainUntil == nil {
		t.Fatal("stored ObjectLockRetainUntil is nil")
	}
	if !out.ObjectLockRetainUntil.Equal(original) {
		t.Errorf("stored retention %v; want original %v (caller mutation leaked into stored state)",
			out.ObjectLockRetainUntil, original)
	}
}

func TestFakeDriver_CopyObject_TaggingDirective_Replace(t *testing.T) {
	d := NewFakeDriver()
	d.RegisterBucket(BucketSpec{Name: "tag-bkt"})
	c := mustOpen(t, d, minCfg("tag-bkt"))
	ctx := context.Background()

	body := []byte("tag-replace-test")
	if _, err := c.PutObject(ctx, s3pkg.PutObjectInput{
		Bucket:        "tag-bkt",
		Key:           "data/src-tags.txt",
		Body:          bytes.NewReader(body),
		ContentLength: int64(len(body)),
		Tags:          map[string]string{"a": "1"},
	}); err != nil {
		t.Fatalf("PutObject src: %v", err)
	}

	if _, err := c.CopyObject(ctx, s3pkg.CopyObjectInput{
		SourceBucket:     "tag-bkt",
		SourceKey:        "data/src-tags.txt",
		DestBucket:       "tag-bkt",
		DestKey:          "data/dst-tags.txt",
		TaggingDirective: "REPLACE",
		Tags:             map[string]string{"b": "2"},
	}); err != nil {
		t.Fatalf("CopyObject: %v", err)
	}

	out, err := c.HeadObject(ctx, s3pkg.HeadObjectInput{
		Bucket: "tag-bkt",
		Key:    "data/dst-tags.txt",
	})
	if err != nil {
		t.Fatalf("HeadObject dst: %v", err)
	}
	if out.Tags["b"] != "2" {
		t.Errorf("want tag b=2, got %q", out.Tags["b"])
	}
	if _, hasA := out.Tags["a"]; hasA {
		t.Errorf("source tag a must not appear in destination after TaggingDirective=REPLACE; tags=%v", out.Tags)
	}
	if len(out.Tags) != 1 {
		t.Errorf("destination must have exactly 1 tag; got %d: %v", len(out.Tags), out.Tags)
	}
}

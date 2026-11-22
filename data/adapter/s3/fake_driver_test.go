package s3_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	s3pkg "github.com/ericx057/supercluster-dataplane/data/adapter/s3"
)

var _ s3pkg.Driver = (*FakeDriver)(nil)
var _ s3pkg.Client = (*fakeClient)(nil)

type FakeObject struct {
	Body                  []byte
	ETag                  string
	ContentType           string
	Metadata              map[string]string
	Tags                  map[string]string
	SSEAlgorithm          string
	SSEKMSKeyID           string
	ObjectLockMode        string
	ObjectLockRetainUntil *time.Time
	ObjectLockLegalHold   string
}

type BucketSpec = s3pkg.BucketSpec

type storedObject struct {
	body                  []byte
	etag                  string
	contentType           string
	metadata              map[string]string
	tags                  map[string]string
	sseAlgorithm          string
	sseKMSKeyID           string
	objectLockMode        string
	objectLockRetainUntil *time.Time
	objectLockLegalHold   string
	lastModified          time.Time
	storageClass          string
}

func etagOf(b []byte) string {
	h := sha256.Sum256(b)
	return fmt.Sprintf("%x", h[:])
}

func cloneMap(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func cloneObject(o *storedObject) *storedObject {
	if o == nil {
		return nil
	}
	cp := *o
	cp.body = make([]byte, len(o.body))
	copy(cp.body, o.body)
	cp.metadata = cloneMap(o.metadata)
	cp.tags = cloneMap(o.tags)
	if o.objectLockRetainUntil != nil {
		t := *o.objectLockRetainUntil
		cp.objectLockRetainUntil = &t
	}
	return &cp
}

type bucketState struct {
	spec    s3pkg.BucketSpec
	objects map[string]*storedObject
}

type injectionKey struct {
	bucket string
	key    string
	op     string
}

type bucketRegistry struct {
	mu      sync.Mutex
	buckets map[string]*bucketState

	injections map[injectionKey][]error
}

func newBucketRegistry() *bucketRegistry {
	return &bucketRegistry{
		buckets:    make(map[string]*bucketState),
		injections: make(map[injectionKey][]error),
	}
}

func (r *bucketRegistry) injectError(bucket, key, op string, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ik := injectionKey{bucket, key, op}
	r.injections[ik] = append(r.injections[ik], err)
}

func (r *bucketRegistry) drainError(bucket, key, op string) error {
	ik := injectionKey{bucket, key, op}
	if q := r.injections[ik]; len(q) > 0 {
		err := q[0]
		if len(q) == 1 {
			delete(r.injections, ik)
		} else {
			r.injections[ik] = q[1:]
		}
		return err
	}
	return nil
}

func (r *bucketRegistry) bucket(name string) *bucketState {
	return r.buckets[name]
}

type FakeDriver struct {
	mu       sync.Mutex
	registry *bucketRegistry
}

func NewFakeDriver() *FakeDriver {
	return &FakeDriver{
		registry: newBucketRegistry(),
	}
}

func (d *FakeDriver) RegisterBucket(spec s3pkg.BucketSpec) {
	d.registry.mu.Lock()
	defer d.registry.mu.Unlock()

	objects := make(map[string]*storedObject, len(spec.Objects))
	for key, rawVal := range spec.Objects {
		fo, ok := rawVal.(FakeObject)
		if !ok {
			panic(fmt.Sprintf("s3 fake: RegisterBucket: Objects[%q] is %T, want FakeObject", key, rawVal))
		}
		etag := fo.ETag
		if etag == "" {
			etag = etagOf(fo.Body)
		}
		body := make([]byte, len(fo.Body))
		copy(body, fo.Body)
		var retainUntil *time.Time
		if fo.ObjectLockRetainUntil != nil {
			t := *fo.ObjectLockRetainUntil
			retainUntil = &t
		}
		now := time.Now()
		objects[key] = &storedObject{
			body:                  body,
			etag:                  etag,
			contentType:           fo.ContentType,
			metadata:              cloneMap(fo.Metadata),
			tags:                  cloneMap(fo.Tags),
			sseAlgorithm:          fo.SSEAlgorithm,
			sseKMSKeyID:           fo.SSEKMSKeyID,
			objectLockMode:        fo.ObjectLockMode,
			objectLockRetainUntil: retainUntil,
			objectLockLegalHold:   fo.ObjectLockLegalHold,
			lastModified:          now,
			storageClass:          "STANDARD",
		}
	}

	d.registry.buckets[spec.Name] = &bucketState{
		spec:    spec,
		objects: objects,
	}
}

func (d *FakeDriver) InjectError(bucket, key, op string, err error) {
	d.registry.injectError(bucket, key, op, err)
}

func (d *FakeDriver) Open(_ context.Context, _ s3pkg.S3Config) (s3pkg.Client, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	c := &fakeClient{registry: d.registry}
	return c, nil
}

func (d *FakeDriver) Close(_ s3pkg.Client) error { return nil }

type fakeClient struct {
	registry *bucketRegistry
}

func (c *fakeClient) GetObject(_ context.Context, in s3pkg.GetObjectInput) (*s3pkg.GetObjectOutput, error) {
	reg := c.registry
	reg.mu.Lock()
	defer reg.mu.Unlock()

	if err := reg.drainError(in.Bucket, in.Key, "GetObject"); err != nil {
		return nil, err
	}

	bkt := reg.bucket(in.Bucket)
	if bkt == nil {
		return nil, s3pkg.ErrNoSuchBucket
	}

	obj, ok := bkt.objects[in.Key]
	if !ok {
		return nil, s3pkg.ErrNoSuchKey
	}

	obj = cloneObject(obj)

	body := obj.body
	contentLength := int64(len(body))
	if in.Range != "" {
		if start, end, ok := parseByteRange(in.Range, int64(len(body))); ok {
			body = body[start : end+1]
			contentLength = int64(len(body))
		}
	}

	return &s3pkg.GetObjectOutput{
		Body:                  io.NopCloser(bytes.NewReader(body)),
		ETag:                  obj.etag,
		ContentLength:         contentLength,
		ContentType:           obj.contentType,
		SSEAlgorithm:          obj.sseAlgorithm,
		SSEKMSKeyID:           obj.sseKMSKeyID,
		Metadata:              cloneMap(obj.metadata),
		Tags:                  cloneMap(obj.tags),
		ObjectLockMode:        obj.objectLockMode,
		ObjectLockRetainUntil: obj.objectLockRetainUntil,
		ObjectLockLegalHold:   obj.objectLockLegalHold,
	}, nil
}

func parseByteRange(h string, n int64) (int64, int64, bool) {
	const prefix = "bytes="
	if len(h) < len(prefix)+1 || h[:len(prefix)] != prefix {
		return 0, 0, false
	}
	body := h[len(prefix):]
	dash := -1
	for i, c := range body {
		if c == '-' {
			dash = i
			break
		}
	}
	if dash < 0 {
		return 0, 0, false
	}
	startStr, endStr := body[:dash], body[dash+1:]
	var start, end int64 = 0, n - 1
	if startStr != "" {
		s, err := strconv.ParseInt(startStr, 10, 64)
		if err != nil {
			return 0, 0, false
		}
		start = s
	}
	if endStr != "" {
		e, err := strconv.ParseInt(endStr, 10, 64)
		if err != nil {
			return 0, 0, false
		}
		end = e
	}
	if start < 0 || end < start || start >= n {
		return 0, 0, false
	}
	if end >= n {
		end = n - 1
	}
	return start, end, true
}

func (c *fakeClient) PutObject(_ context.Context, in s3pkg.PutObjectInput) (*s3pkg.PutObjectOutput, error) {
	reg := c.registry
	reg.mu.Lock()
	defer reg.mu.Unlock()

	if err := reg.drainError(in.Bucket, in.Key, "PutObject"); err != nil {
		return nil, err
	}

	bkt := reg.bucket(in.Bucket)
	if bkt == nil {
		return nil, s3pkg.ErrNoSuchBucket
	}

	var body []byte
	if in.Body != nil {
		var err error
		body, err = io.ReadAll(in.Body)
		if err != nil {
			return nil, fmt.Errorf("s3 fake: read body: %w", err)
		}
	}

	if in.IfNoneMatch != nil && *in.IfNoneMatch == "*" {
		if _, exists := bkt.objects[in.Key]; exists {
			return nil, s3pkg.ErrPreconditionFailed
		}
	}

	if in.IfMatch != "" {
		existing, exists := bkt.objects[in.Key]
		if !exists || existing.etag != in.IfMatch {
			return nil, s3pkg.ErrPreconditionFailed
		}
	}

	if existing, exists := bkt.objects[in.Key]; exists {
		if strings.EqualFold(existing.objectLockLegalHold, "ON") {
			return nil, s3pkg.ErrObjectLockRetained
		}
		if strings.EqualFold(existing.objectLockMode, "GOVERNANCE") {
			if existing.objectLockRetainUntil != nil && time.Now().Before(*existing.objectLockRetainUntil) {
				if !in.BypassGovernance {
					return nil, s3pkg.ErrObjectLockRetained
				}
			}
		}
		if strings.EqualFold(existing.objectLockMode, "COMPLIANCE") {
			if existing.objectLockRetainUntil != nil && time.Now().Before(*existing.objectLockRetainUntil) {
				return nil, s3pkg.ErrObjectLockRetained
			}
		}
	}

	etag := etagOf(body)

	sseAlg := in.SSEAlgorithm
	sseKey := in.SSEKMSKeyID
	if sseAlg == "" && bkt.spec.SSEAlgorithm != "" {
		sseAlg = bkt.spec.SSEAlgorithm
		sseKey = bkt.spec.SSEKMSKeyID
	}

	lockMode := in.ObjectLockMode
	var lockRetain *time.Time
	if in.ObjectLockRetainUntil != nil {
		t := *in.ObjectLockRetainUntil
		lockRetain = &t
	}
	legalHold := in.ObjectLockLegalHold

	bkt.objects[in.Key] = &storedObject{
		body:                  body,
		etag:                  etag,
		contentType:           in.ContentType,
		metadata:              cloneMap(in.Metadata),
		tags:                  cloneMap(in.Tags),
		sseAlgorithm:          sseAlg,
		sseKMSKeyID:           sseKey,
		objectLockMode:        lockMode,
		objectLockRetainUntil: lockRetain,
		objectLockLegalHold:   legalHold,
		lastModified:          time.Now(),
		storageClass:          "STANDARD",
	}

	return &s3pkg.PutObjectOutput{
		ETag:         etag,
		SSEAlgorithm: sseAlg,
		SSEKMSKeyID:  sseKey,
	}, nil
}

func (c *fakeClient) DeleteObject(_ context.Context, in s3pkg.DeleteObjectInput) (*s3pkg.DeleteObjectOutput, error) {
	reg := c.registry
	reg.mu.Lock()
	defer reg.mu.Unlock()

	if err := reg.drainError(in.Bucket, in.Key, "DeleteObject"); err != nil {
		return nil, err
	}

	bkt := reg.bucket(in.Bucket)
	if bkt == nil {
		return nil, s3pkg.ErrNoSuchBucket
	}

	delete(bkt.objects, in.Key)
	return &s3pkg.DeleteObjectOutput{}, nil
}

func (c *fakeClient) ListObjectsV2(_ context.Context, in s3pkg.ListObjectsV2Input) (*s3pkg.ListObjectsV2Output, error) {
	reg := c.registry
	reg.mu.Lock()
	defer reg.mu.Unlock()

	if err := reg.drainError(in.Bucket, in.Prefix, "ListObjectsV2"); err != nil {
		return nil, err
	}

	bkt := reg.bucket(in.Bucket)
	if bkt == nil {
		return nil, s3pkg.ErrNoSuchBucket
	}

	var allKeys []string
	for key := range bkt.objects {
		if strings.HasPrefix(key, in.Prefix) {
			allKeys = append(allKeys, key)
		}
	}
	sort.Strings(allKeys)

	startIdx := 0
	if in.ContinuationToken != "" {
		for i, k := range allKeys {
			if k > in.ContinuationToken {
				startIdx = i
				break
			}
			startIdx = len(allKeys)
		}
	}

	page := allKeys[startIdx:]

	maxKeys := in.MaxKeys
	if maxKeys <= 0 {
		maxKeys = 1000
	}

	var objects []s3pkg.ObjectMeta
	var nextToken string
	truncated := false

	for i, key := range page {
		if i >= int(maxKeys) {
			truncated = true
			break
		}
		obj := bkt.objects[key]
		objects = append(objects, s3pkg.ObjectMeta{
			Key:          key,
			ETag:         obj.etag,
			Size:         int64(len(obj.body)),
			LastModified: obj.lastModified,
			StorageClass: obj.storageClass,
			ContentType:  obj.contentType,
		})
	}

	if truncated {
		if len(objects) > 0 {
			nextToken = objects[len(objects)-1].Key
		}
	} else {
		nextToken = ""
	}

	return &s3pkg.ListObjectsV2Output{
		Objects:               objects,
		NextContinuationToken: nextToken,
		IsTruncated:           truncated,
	}, nil
}

func (c *fakeClient) HeadObject(_ context.Context, in s3pkg.HeadObjectInput) (*s3pkg.HeadObjectOutput, error) {
	reg := c.registry
	reg.mu.Lock()
	defer reg.mu.Unlock()

	if err := reg.drainError(in.Bucket, in.Key, "HeadObject"); err != nil {
		return nil, err
	}

	bkt := reg.bucket(in.Bucket)
	if bkt == nil {
		return nil, s3pkg.ErrNoSuchBucket
	}

	obj, ok := bkt.objects[in.Key]
	if !ok {
		return nil, s3pkg.ErrNoSuchKey
	}

	obj = cloneObject(obj)

	return &s3pkg.HeadObjectOutput{
		ETag:                  obj.etag,
		ContentLength:         int64(len(obj.body)),
		ContentType:           obj.contentType,
		SSEAlgorithm:          obj.sseAlgorithm,
		SSEKMSKeyID:           obj.sseKMSKeyID,
		Metadata:              cloneMap(obj.metadata),
		Tags:                  cloneMap(obj.tags),
		ObjectLockMode:        obj.objectLockMode,
		ObjectLockRetainUntil: obj.objectLockRetainUntil,
		ObjectLockLegalHold:   obj.objectLockLegalHold,
	}, nil
}

func (c *fakeClient) CopyObject(_ context.Context, in s3pkg.CopyObjectInput) (*s3pkg.CopyObjectOutput, error) {
	reg := c.registry
	reg.mu.Lock()
	defer reg.mu.Unlock()

	if err := reg.drainError(in.SourceBucket, in.SourceKey, "CopyObject"); err != nil {
		return nil, err
	}

	srcBkt := reg.bucket(in.SourceBucket)
	if srcBkt == nil {
		return nil, s3pkg.ErrNoSuchBucket
	}

	src, ok := srcBkt.objects[in.SourceKey]
	if !ok {
		return nil, s3pkg.ErrNoSuchKey
	}

	dstBkt := reg.bucket(in.DestBucket)
	if dstBkt == nil {
		return nil, s3pkg.ErrNoSuchBucket
	}

	cp := cloneObject(src)
	cp.lastModified = time.Now()

	if strings.EqualFold(in.MetadataDirective, "REPLACE") {
		cp.metadata = nil
		cp.contentType = ""
	}

	if strings.EqualFold(in.TaggingDirective, "REPLACE") {
		cp.tags = nil
		if len(in.Tags) > 0 {
			cp.tags = make(map[string]string, len(in.Tags))
			for k, v := range in.Tags {
				cp.tags[k] = v
			}
		}
	}

	if in.SSEAlgorithm != "" {
		cp.sseAlgorithm = in.SSEAlgorithm
		cp.sseKMSKeyID = in.SSEKMSKeyID
	}

	dstBkt.objects[in.DestKey] = cp

	return &s3pkg.CopyObjectOutput{
		ETag:         cp.etag,
		SSEAlgorithm: cp.sseAlgorithm,
		SSEKMSKeyID:  cp.sseKMSKeyID,
	}, nil
}

func (c *fakeClient) GetBucketEncryption(_ context.Context, in s3pkg.GetBucketEncryptionInput) (*s3pkg.GetBucketEncryptionOutput, error) {
	reg := c.registry
	reg.mu.Lock()
	defer reg.mu.Unlock()

	if err := reg.drainError(in.Bucket, "", "GetBucketEncryption"); err != nil {
		return nil, err
	}

	bkt := reg.bucket(in.Bucket)
	if bkt == nil {
		return nil, s3pkg.ErrNoSuchBucket
	}

	return &s3pkg.GetBucketEncryptionOutput{
		SSEAlgorithm: bkt.spec.SSEAlgorithm,
		SSEKMSKeyID:  bkt.spec.SSEKMSKeyID,
	}, nil
}

func (c *fakeClient) GetBucketObjectLockConfig(_ context.Context, in s3pkg.GetBucketObjectLockConfigInput) (*s3pkg.GetBucketObjectLockConfigOutput, error) {
	reg := c.registry
	reg.mu.Lock()
	defer reg.mu.Unlock()

	if err := reg.drainError(in.Bucket, "", "GetBucketObjectLockConfig"); err != nil {
		return nil, err
	}

	bkt := reg.bucket(in.Bucket)
	if bkt == nil {
		return nil, s3pkg.ErrNoSuchBucket
	}

	return &s3pkg.GetBucketObjectLockConfigOutput{
		Enabled:              bkt.spec.ObjectLockEnabled,
		DefaultMode:          bkt.spec.DefaultLockMode,
		DefaultRetentionDays: bkt.spec.DefaultLockDays,
	}, nil
}

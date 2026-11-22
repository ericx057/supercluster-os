package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const defaultStreamChunkBytes int64 = 256 * 1024

// Objects below StreamThreshold return FEATURE_DISABLED so small reads go through
// Query; NDJSON and CSV stream one row per record at any size.
func (s *S3Adapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	sc, ok := conn.(*s3Connection)
	if !ok {
		return nil, core.New(core.INVALID_QUERY, "s3_stream_foreign_connection")
	}
	if sc.IsClosed() {
		return nil, core.New(core.SOURCE_UNAVAILABLE, "s3_stream_connection_closed")
	}

	if q.Operation != core.OperationSelect {
		return nil, core.New(core.INVALID_QUERY, "s3_stream_unsupported_operation")
	}
	d, gerr := s.readDirectives(ctx, policy.VerbRead, q.Target)
	if gerr != nil {
		return nil, gerr
	}

	bucket, key, err := s.gateOp(ctx, q.Target, "get")
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	client := s.client
	s.mu.Unlock()
	if client == nil {
		return nil, core.New(core.SOURCE_UNAVAILABLE, "s3_stream_no_client")
	}

	head, err := client.HeadObject(ctx, HeadObjectInput{Bucket: bucket, Key: key})
	if err != nil {
		return nil, s.errs.Wrap(err)
	}

	if format := recordFormat(key, head.ContentType); format != "" {
		rs, err := s.streamRecords(ctx, client, bucket, key, format, q)
		if err != nil {
			return nil, err
		}
		return base.GovernRows(rs, d.RowFilter, d.RedactColumns, policy.PlaneStrips(ctx, s.policyCaller, policy.Operation{Verb: policy.VerbRead, Source: s.policySource, Table: q.Target})...)
	}
	// A raw byte chunk can hide a dropped field and carries no filter column: refuse before any body I/O.
	if d.mandated() {
		return nil, core.New(core.FEATURE_DISABLED, "s3_stream_blob_under_directive")
	}
	thresh := s.StreamThreshold()
	if head.ContentLength < thresh {
		return nil, core.New(core.FEATURE_DISABLED, "s3_stream_below_threshold")
	}

	return &s3Stream{
		client:  client,
		adapter: s,
		bucket:  bucket,
		key:     key,
		size:    head.ContentLength,
		chunk:   defaultStreamChunkBytes,
	}, nil
}

// Concurrent Next is unsupported; Close during Next is safe.
type s3Stream struct {
	client  Client
	adapter *S3Adapter
	bucket  string
	key     string
	size    int64
	chunk   int64

	closed      atomic.Bool
	mu          sync.Mutex
	nextOffset  int64
	chunkOffset int64
	body        []byte
	err         error
	done        bool

	closeOnce sync.Once
}

func (s *s3Stream) Next(ctx context.Context) bool {
	if s.closed.Load() {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.done || s.err != nil {
		return false
	}

	if ctx.Err() != nil {
		s.err = core.Wrap(core.QUERY_TIMEOUT, ctx.Err())
		return false
	}

	if s.nextOffset >= s.size {
		s.done = true
		return false
	}

	end := s.nextOffset + s.chunk - 1
	if end >= s.size {
		end = s.size - 1
	}
	rng := fmt.Sprintf("bytes=%d-%d", s.nextOffset, end)
	out, err := s.client.GetObject(ctx, GetObjectInput{
		Bucket: s.bucket,
		Key:    s.key,
		Range:  rng,
	})
	if err != nil {
		s.err = s.adapter.errs.Wrap(err)
		return false
	}

	// Read at most chunk+1 bytes so an endpoint returning extra cannot OOM the host.
	body, drainErr := readAndClose(out.Body, s.chunk)
	if drainErr != nil {
		s.err = s.adapter.errs.Wrap(drainErr)
		return false
	}

	s.body = body
	s.chunkOffset = s.nextOffset
	n := int64(len(body))
	s.nextOffset += n
	s.adapter.RecordEgress(EgressOpStream, n)

	if n == 0 {
		s.done = true
		return false
	}
	return true
}

func (s *s3Stream) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

func (s *s3Stream) Close() error {
	s.closed.Store(true)
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.body = nil
		s.mu.Unlock()
	})
	return nil
}

// s3StreamColumns: one row per Range chunk, its byte offset and raw bytes.
var s3StreamColumns = []string{"offset", "data"}

func (s *s3Stream) Columns() []string { return s3StreamColumns }

func (s *s3Stream) Row() []any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return []any{s.chunkOffset, s.body}
}

var _ core.RowReader = (*s3Stream)(nil)

// Always closes. More than maxBytes is RESULT_TOO_LARGE rather than a silent truncation.
func readAndClose(rc io.ReadCloser, maxBytes int64) ([]byte, error) {
	if rc == nil {
		return nil, nil
	}
	limited := io.LimitReader(rc, maxBytes+1)
	buf, readErr := io.ReadAll(limited)
	closeErr := rc.Close()
	if readErr != nil {
		return buf, readErr
	}
	if int64(len(buf)) > maxBytes {
		return nil, core.New(core.RESULT_TOO_LARGE, "s3_stream_chunk_oversize")
	}
	if closeErr != nil && !errors.Is(closeErr, io.EOF) {
		return buf, closeErr
	}
	return buf, nil
}

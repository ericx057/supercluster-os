package s3

import (
	"bufio"
	"context"
	"encoding/csv"
	"errors"
	"io"
	"mime"
	"path"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const (
	formatNDJSON = "ndjson"
	formatCSV    = "csv"
)

// recordFormat names an object's record encoding by key suffix, then content type; "" is an opaque blob.
func recordFormat(key, contentType string) string {
	switch strings.ToLower(path.Ext(key)) {
	case ".ndjson", ".jsonl":
		return formatNDJSON
	case ".csv":
		return formatCSV
	}
	mt, _, _ := mime.ParseMediaType(contentType)
	switch mt {
	case "application/x-ndjson":
		return formatNDJSON
	case "text/csv":
		return formatCSV
	}
	return ""
}

var errRecordOversize = errors.New("s3: record exceeds the per-record byte ceiling")

// recordBound caps the bytes read since the last record and records egress. The count
// includes the decoder's read-ahead, so the cap is one record plus one buffer.
type recordBound struct {
	r       io.Reader
	adapter *S3Adapter
	n, max  int64
}

func (b *recordBound) Read(p []byte) (int, error) {
	if b.n >= b.max {
		return 0, errRecordOversize
	}
	if rest := b.max - b.n; int64(len(p)) > rest {
		p = p[:rest]
	}
	n, err := b.r.Read(p)
	b.n += int64(n)
	b.adapter.RecordEgress(EgressOpStream, int64(n))
	return n, err
}

// streamRecords serves an NDJSON or CSV object as one row per record. Rows stop at q.Limit;
// without one, more records than ListCap is RESULT_TOO_LARGE rather than a silent cut.
func (s *S3Adapter) streamRecords(ctx context.Context, client Client, bucket, key, format string, q core.Query) (core.ResultStream, error) {
	out, err := client.GetObject(ctx, GetObjectInput{Bucket: bucket, Key: key})
	if err != nil {
		return nil, s.errs.Wrap(err)
	}
	bound := &recordBound{r: out.Body, adapter: s, max: defaultStreamChunkBytes}
	rs := &s3RecordStream{adapter: s, body: out.Body, bound: bound, limit: s.ListCap(), capped: true}
	rs.Projection = q.Projection
	if q.Limit > 0 && q.Limit <= rs.limit {
		rs.limit, rs.capped = q.Limit, false
	}
	if format == formatNDJSON {
		br := bufio.NewReader(bound)
		rs.read = func() (map[string]any, error) {
			for {
				line, err := br.ReadBytes('\n')
				if err != nil && !errors.Is(err, io.EOF) {
					return nil, err
				}
				if len(strings.TrimSpace(string(line))) > 0 {
					return core.JSONRecord(line), nil
				}
				if err != nil {
					return nil, err
				}
			}
		}
		return rs, nil
	}
	cr := csv.NewReader(bound)
	cr.FieldsPerRecord = -1
	var header []string
	rs.read = func() (map[string]any, error) {
		if header == nil {
			h, err := cr.Read()
			if err != nil {
				return nil, err
			}
			header = h
			if len(rs.Projection) == 0 {
				rs.Projection = header
			}
		}
		fields, err := cr.Read()
		if err != nil {
			return nil, err
		}
		rec := make(map[string]any, len(fields))
		for i, f := range fields {
			if i < len(header) {
				rec[header[i]] = f
			}
		}
		return rec, nil
	}
	return rs, nil
}

type s3RecordStream struct {
	core.MapRow
	adapter   *S3Adapter
	body      io.ReadCloser
	bound     *recordBound
	read      func() (map[string]any, error)
	limit     int
	capped    bool
	n         int
	err       error
	done      bool
	closed    atomic.Bool
	closeOnce sync.Once
}

func (s *s3RecordStream) Next(ctx context.Context) bool {
	if s.closed.Load() || s.done || s.err != nil {
		return false
	}
	if ctx.Err() != nil {
		s.err = core.Wrap(core.QUERY_TIMEOUT, ctx.Err())
		return false
	}
	if s.n == s.limit && !s.capped {
		s.done = true
		return false
	}
	rec, err := s.read()
	switch {
	case errors.Is(err, io.EOF):
		s.done = true
		return false
	case errors.Is(err, errRecordOversize):
		s.err = core.New(core.RESULT_TOO_LARGE, "s3_stream_record_oversize")
		return false
	case err != nil:
		s.err = s.adapter.errs.Wrap(err)
		return false
	case s.n == s.limit:
		s.err = core.New(core.RESULT_TOO_LARGE, "s3_stream_record_cap")
		return false
	}
	s.n++
	s.bound.n = 0
	s.Set(rec)
	return true
}

func (s *s3RecordStream) Err() error { return s.err }

func (s *s3RecordStream) Close() error {
	s.closed.Store(true)
	s.closeOnce.Do(func() { _ = s.body.Close() })
	return nil
}

var _ core.RowReader = (*s3RecordStream)(nil)

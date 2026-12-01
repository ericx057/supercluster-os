package rest

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"sync"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

// Stream yields one element per Next for a JSON-array body, else one newline-delimited record.
func (a *RestAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	c, ok := conn.(*restConnection)
	if !ok || c.closed.Load() {
		return nil, core.New(core.INVALID_QUERY, "rest_conn_invalid")
	}
	if err := validateTarget(q.Target); err != nil {
		return nil, err
	}
	directives, gateErr := a.readDirectives(ctx, policy.VerbRead, q.Target)
	if gateErr != nil {
		return nil, gateErr
	}
	endpoint, err := buildEndpoint(c.cfg.BaseURL, q.Target, q)
	if err != nil {
		return nil, err
	}
	if cerr := a.HttpAdapter.Gate(ctx, base.HttpOp{Op: "get", URL: endpoint}); cerr != nil {
		return nil, cerr
	}
	req, rerr := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if rerr != nil {
		return nil, core.Wrap(core.INTERNAL_ERROR, rerr)
	}
	if err := c.auth.Apply(ctx, req); err != nil {
		return nil, core.Wrap(core.INVALID_QUERY, err)
	}
	req.Header.Set("Accept", c.codec.ContentType())

	resp, err := a.runWithRetry(ctx, req)
	if err != nil {
		return nil, a.errs.FromTransport(err)
	}
	if resp.StatusCode >= 400 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, errorBodyReadLimit))
		_ = resp.Body.Close()
		return nil, a.errs.FromStatusWithBody(resp.StatusCode, errBody)
	}
	body, capErr := a.ResponseCap().Apply(resp)
	if capErr != nil {
		return nil, core.Wrap(core.RESULT_TOO_LARGE, capErr)
	}
	s := &restStream{MapRow: core.MapRow{Projection: q.Projection}}
	if !body.Streamed {
		s.reader = bufio.NewReader(&byteReader{b: body.Bytes})
	} else {
		s.reader, s.closer = bufio.NewReader(body.Stream), body.Stream
	}
	s.array = arrayDecoder(s.reader)
	planeStrips := policy.PlaneStrips(ctx, a.policyCaller, policy.Operation{Verb: policy.VerbRead, Source: a.policySource, Table: q.Target})
	return base.GovernRows(s, directives.RowFilter, directives.RedactColumns, planeStrips...)
}

// arrayDecoder returns a decoder positioned inside the body's top-level JSON array, or nil when
// the first non-space byte is not '['. Peeking consumes nothing, so a non-array body reads as NDJSON.
func arrayDecoder(r *bufio.Reader) *json.Decoder {
	for i := 1; ; i++ {
		b, err := r.Peek(i)
		if err != nil {
			return nil
		}
		switch b[i-1] {
		case ' ', '\t', '\r', '\n':
			continue
		case '[':
			dec := json.NewDecoder(r)
			dec.UseNumber()
			if _, err := dec.Token(); err != nil {
				return nil
			}
			return dec
		}
		return nil
	}
}

type restStream struct {
	reader *bufio.Reader
	array  *json.Decoder // set when the body is one JSON array: one row per element
	done   bool
	closer io.Closer
	mu     sync.Mutex
	err    error
	closed bool

	core.MapRow
}

var _ core.RowReader = (*restStream)(nil)

func (s *restStream) Next(ctx context.Context) bool {
	if err := ctx.Err(); err != nil {
		s.mu.Lock()
		s.err = err
		s.mu.Unlock()
		return false
	}
	if s.array != nil {
		return s.nextElement()
	}
	s.mu.Lock()
	if s.closed || s.done || s.err != nil {
		s.mu.Unlock()
		return false
	}
	s.mu.Unlock()
	line, err := s.reader.ReadBytes('\n')
	if len(line) == 0 && err == io.EOF {
		s.mu.Lock()
		s.done = true
		s.mu.Unlock()
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil && err != io.EOF {
		s.err = err
		s.done = true
		return false
	}
	if err == io.EOF {
		s.done = true
	}
	s.Set(core.JSONRecord(line))
	return true
}

// A body that does not close the array is an error.
func (s *restStream) nextElement() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done || s.err != nil {
		return false
	}
	if !s.array.More() {
		s.done = true
		if tok, err := s.array.Token(); err != nil || tok != json.Delim(']') || s.array.More() {
			s.err = core.New(core.INTERNAL_ERROR, "rest_stream_json_array_malformed")
		}
		return false
	}
	var raw json.RawMessage
	if err := s.array.Decode(&raw); err != nil {
		s.err = core.Wrap(core.INTERNAL_ERROR, err)
		return false
	}
	s.Set(core.JSONRecord(raw))
	return true
}

func (s *restStream) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

func (s *restStream) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.closer != nil {
		return s.closer.Close()
	}
	return nil
}

type byteReader struct {
	b   []byte
	pos int
}

func (r *byteReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.b) {
		return 0, io.EOF
	}
	n := copy(p, r.b[r.pos:])
	r.pos += n
	return n, nil
}

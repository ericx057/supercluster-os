package graphql

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"sync"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func (a *GraphqlAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	c, ok := conn.(*graphqlConnection)
	if !ok {
		return nil, core.New(core.INVALID_QUERY, "graphql_conn_invalid_type")
	}
	if c.closed.Load() {
		return nil, core.New(core.INVALID_QUERY, "graphql_conn_closed")
	}
	op, opErr := c.registry.Resolve(q.Target)
	if opErr != nil {
		return nil, opErr
	}
	if op.Kind != OperationQuery {
		return nil, core.New(core.INVALID_QUERY, "graphql_operation_kind_mismatch")
	}
	directives, gateErr := a.readDirectives(ctx, policy.VerbRead, q.Target)
	if gateErr != nil {
		return nil, gateErr
	}
	vars := extractVariables(q.Filter)
	body, bErr := BuildBody(op, vars)
	if bErr != nil {
		return nil, bErr
	}
	stream, err := a.streamDispatch(ctx, c, body)
	if err != nil {
		return nil, err
	}
	return base.GovernRows(stream, directives.RowFilter, directives.RedactColumns, policy.PlaneStrips(ctx, a.policyCaller, policy.Operation{Verb: policy.VerbRead, Source: a.policySource, Table: q.Target})...)
}

func (a *GraphqlAdapter) streamDispatch(ctx context.Context, c *graphqlConnection, body []byte) (core.ResultStream, error) {
	if cerr := a.HttpAdapter.Gate(ctx, base.HttpOp{Op: "post", URL: c.cfg.Endpoint}); cerr != nil {
		return nil, cerr
	}
	req, rerr := http.NewRequestWithContext(ctx, gqlMethodPost, c.cfg.Endpoint, bytes.NewReader(body))
	if rerr != nil {
		return nil, core.Wrap(core.INTERNAL_ERROR, rerr)
	}
	req.Header.Set("Content-Type", gqlMediaType)
	req.Header.Set("Accept", gqlMediaType)
	req.ContentLength = int64(len(body))
	if err := c.auth.Apply(ctx, req); err != nil {
		return nil, core.Wrap(core.INVALID_QUERY, err)
	}
	resp, err := a.runWithRetry(ctx, req)
	if err != nil {
		return nil, a.errs.FromTransport(err)
	}
	if resp.StatusCode >= 400 {
		peek, _ := io.ReadAll(io.LimitReader(resp.Body, bodyPeekCap))
		_ = resp.Body.Close()
		return nil, a.errs.FromStatusWithBody(resp.StatusCode, peek)
	}
	cappedBody, capErr := a.HttpAdapter.ResponseCap().Apply(resp)
	if capErr != nil {
		return nil, core.Wrap(core.RESULT_TOO_LARGE, capErr)
	}
	raw, readErr := readAllResponseBody(cappedBody)
	if readErr != nil {
		return nil, core.Wrap(core.RESULT_TOO_LARGE, readErr)
	}
	if gqlErr := a.errs.FromStatusWithBody(resp.StatusCode, raw); gqlErr != nil {
		return nil, gqlErr
	}
	rows, perr := parseStreamRows(raw)
	if perr != nil {
		return nil, perr
	}
	return newGraphqlStream(rows), nil
}

func parseStreamRows(raw []byte) ([][]byte, *core.Error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var env struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, core.New(core.INVALID_QUERY, "graphql_stream_parse")
	}
	if len(env.Data) == 0 || bytes.Equal(env.Data, []byte("null")) {
		return nil, nil
	}
	if rows, ok := singleListFieldRows(env.Data); ok {
		return rows, nil
	}
	return [][]byte{append([]byte(nil), env.Data...)}, nil
}

// singleListFieldRows splits data shaped {"field": [...]} into one row per list element.
func singleListFieldRows(data json.RawMessage) ([][]byte, bool) {
	if data[0] != '{' {
		return nil, false
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil || len(fields) != 1 {
		return nil, false
	}
	for _, value := range fields {
		if len(value) == 0 || value[0] != '[' {
			return nil, false
		}
		var elems []json.RawMessage
		if err := json.Unmarshal(value, &elems); err != nil {
			return nil, false
		}
		rows := make([][]byte, 0, len(elems))
		for _, e := range elems {
			rows = append(rows, append([]byte(nil), e...))
		}
		return rows, true
	}
	return nil, false
}

// Rows are held in memory; ResponseCap has already bounded the body size.
type graphqlStream struct {
	mu     sync.Mutex
	rows   [][]byte
	idx    int
	err    error
	closed bool

	core.MapRow
}

var _ core.RowReader = (*graphqlStream)(nil)

func newGraphqlStream(rows [][]byte) *graphqlStream {
	return &graphqlStream{rows: rows}
}

func (s *graphqlStream) Next(ctx context.Context) bool {
	if err := ctx.Err(); err != nil {
		s.mu.Lock()
		s.err = err
		s.mu.Unlock()
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.idx >= len(s.rows) {
		return false
	}
	s.Set(core.JSONRecord(s.rows[s.idx]))
	s.idx++
	return true
}

func (s *graphqlStream) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

func (s *graphqlStream) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	s.rows = nil
	return nil
}

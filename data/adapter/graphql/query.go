package graphql

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const (
	bodyPeekCap   = 4096
	gqlMediaType  = "application/json"
	gqlMethodPost = "POST"
)

func (a *GraphqlAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	c, ok := conn.(*graphqlConnection)
	if !ok {
		return core.Result{}, core.New(core.INVALID_QUERY, "graphql_conn_invalid_type")
	}
	if c.closed.Load() {
		return core.Result{}, core.New(core.INVALID_QUERY, "graphql_conn_closed")
	}
	op, opErr := c.registry.Resolve(q.Target)
	if opErr != nil {
		return core.Result{}, opErr
	}
	if op.Kind != OperationQuery {
		return core.Result{}, core.New(core.INVALID_QUERY, "graphql_operation_kind_mismatch")
	}
	if gateErr := a.runGate(ctx, policy.VerbRead, q.Target); gateErr != nil {
		return core.Result{}, gateErr
	}
	vars := extractVariables(q.Filter)
	body, bErr := BuildBody(op, vars)
	if bErr != nil {
		return core.Result{}, bErr
	}
	return a.dispatch(ctx, c, body)
}

func (a *GraphqlAdapter) dispatch(ctx context.Context, c *graphqlConnection, body []byte) (core.Result, error) {
	return a.dispatchWithHeaders(ctx, c, body, "")
}

func (a *GraphqlAdapter) dispatchWithHeaders(ctx context.Context, c *graphqlConnection, body []byte, idempotencyKey string) (core.Result, error) {
	if cerr := a.HttpAdapter.Gate(ctx, base.HttpOp{Op: "post", URL: c.cfg.Endpoint}); cerr != nil {
		return core.Result{}, cerr
	}
	req, rerr := http.NewRequestWithContext(ctx, gqlMethodPost, c.cfg.Endpoint, bytes.NewReader(body))
	if rerr != nil {
		return core.Result{}, core.Wrap(core.INTERNAL_ERROR, rerr)
	}
	req.Header.Set("Content-Type", gqlMediaType)
	req.Header.Set("Accept", gqlMediaType)
	req.ContentLength = int64(len(body))
	if idempotencyKey != "" {
		req.Header.Set("Idempotency-Key", idempotencyKey)
	}
	if err := c.auth.Apply(ctx, req); err != nil {
		return core.Result{}, core.Wrap(core.INVALID_QUERY, err)
	}
	resp, err := a.runWithRetry(ctx, req)
	if err != nil {
		return core.Result{}, a.errs.FromTransport(err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode >= 400 {
		peek, _ := io.ReadAll(io.LimitReader(resp.Body, bodyPeekCap))
		return core.Result{}, a.errs.FromStatusWithBody(resp.StatusCode, peek)
	}
	cappedBody, capErr := a.HttpAdapter.ResponseCap().Apply(resp)
	if capErr != nil {
		return core.Result{}, core.Wrap(core.RESULT_TOO_LARGE, capErr)
	}
	raw, readErr := readAllResponseBody(cappedBody)
	if readErr != nil {
		return core.Result{}, core.Wrap(core.RESULT_TOO_LARGE, readErr)
	}
	if gqlErr := a.errs.FromStatusWithBody(resp.StatusCode, raw); gqlErr != nil {
		return core.Result{}, gqlErr
	}
	return core.Result{
		AdapterID:      adapterID,
		AdapterVersion: a.version,
		BytesRead:      int64(len(raw)),
		Consistency:    core.ConsistencyEventual,
	}, nil
}

func (a *GraphqlAdapter) runWithRetry(ctx context.Context, req *http.Request) (*http.Response, error) {
	drv, ok := a.HttpAdapter.Driver().(HttpDriver)
	if !ok {
		return nil, fmt.Errorf("graphql: driver type mismatch")
	}
	if rerr := a.HttpAdapter.RateLimit().WaitNonBlocking(ctx); rerr != nil {
		return nil, rerr
	}
	return a.HttpAdapter.RetryPolicy().Do(ctx, req, func(r *http.Request) (*http.Response, error) {
		return drv.Do(ctx, r)
	})
}

func extractVariables(f core.FilterDoc) map[string]core.FilterValue {
	out := make(map[string]core.FilterValue)
	collectEqLeaves(f.Root, out)
	return out
}

func collectEqLeaves(n core.FilterNode, out map[string]core.FilterValue) {
	if n.Op == core.FilterOpEq && n.Field != "" && len(n.Values) > 0 {
		out[n.Field] = n.Values[0]
	}
	for _, child := range n.Children {
		collectEqLeaves(child, out)
	}
}

func drainAndClose(b io.ReadCloser) {
	if b == nil {
		return
	}
	_, _ = io.Copy(io.Discard, b)
	_ = b.Close()
}

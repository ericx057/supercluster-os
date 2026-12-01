package rest

import (
	"bytes"
	"context"
	"io"
	"net/http"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func (a *RestAdapter) Mutate(ctx context.Context, conn core.Connection, m core.Mutation) (core.Result, error) {
	verb := policy.VerbWrite
	if m.Verb == core.MutationVerbDelete {
		verb = policy.VerbDelete
	}
	if gateErr := a.runGate(ctx, verb, m.Target); gateErr != nil {
		return core.Result{}, gateErr
	}
	c, ok := conn.(*restConnection)
	if !ok || c.closed.Load() {
		return core.Result{}, core.New(core.INVALID_QUERY, "rest_conn_invalid")
	}
	method, opName := methodForVerb(m.Verb)
	if method == "" {
		return core.Result{}, core.New(core.INVALID_QUERY, "rest_mutate_verb_unsupported")
	}
	if err := validateTarget(m.Target); err != nil {
		return core.Result{}, err
	}
	endpoint, err := buildEndpoint(c.cfg.BaseURL, m.Target, core.Query{})
	if err != nil {
		return core.Result{}, err
	}
	if cerr := a.HttpAdapter.Gate(ctx, base.HttpOp{Op: opName, URL: endpoint}); cerr != nil {
		return core.Result{}, cerr
	}

	body, encErr := encodeRecord(c.codec, m.Record)
	if encErr != nil {
		return core.Result{}, core.Wrap(core.INVALID_QUERY, encErr)
	}
	req, rerr := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(body))
	if rerr != nil {
		return core.Result{}, core.Wrap(core.INTERNAL_ERROR, rerr)
	}
	if len(body) > 0 {
		req.Header.Set("Content-Type", c.codec.ContentType())
		req.ContentLength = int64(len(body))
	}
	if m.IdempotencyKey != "" {
		req.Header.Set("Idempotency-Key", m.IdempotencyKey)
	}
	req.Header.Set("Accept", c.codec.ContentType())
	if err := c.auth.Apply(ctx, req); err != nil {
		return core.Result{}, core.Wrap(core.INVALID_QUERY, err)
	}

	resp, err := a.runWithRetry(ctx, req)
	if err != nil {
		return core.Result{}, a.errs.FromTransport(err)
	}
	defer drainAndClose(resp.Body)
	if resp.StatusCode >= 400 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, errorBodyReadLimit))
		return core.Result{}, a.errs.FromStatusWithBody(resp.StatusCode, errBody)
	}
	capped, capErr := a.ResponseCap().Apply(resp)
	if capErr != nil {
		return core.Result{}, core.Wrap(core.RESULT_TOO_LARGE, capErr)
	}
	var bytesRead int64
	if !capped.Streamed {
		bytesRead = int64(len(capped.Bytes))
	} else {
		_ = capped.Stream.Close()
	}
	return core.Result{
		AdapterID:      adapterID,
		AdapterVersion: a.version,
		RowCount:       1,
		BytesRead:      bytesRead,
		Consistency:    core.ConsistencyEventual,
	}, nil
}

func methodForVerb(v core.MutationVerb) (string, string) {
	switch v {
	case core.MutationVerbInsert, core.MutationVerbUpsert:
		return http.MethodPost, "post"
	case core.MutationVerbUpdate:
		return http.MethodPut, "put"
	case core.MutationVerbDelete:
		return http.MethodDelete, "delete"
	default:
		return "", ""
	}
}

// encodeRecord drops non-scalar and null values.
func encodeRecord(c Codec, rec map[string]core.FilterValue) ([]byte, error) {
	if len(rec) == 0 {
		return nil, nil
	}
	plain := make(map[string]any, len(rec))
	for k, v := range rec {
		if val, ok := core.UnwrapPlaintext(v); ok {
			plain[k] = val
		}
	}
	return c.Encode(plain)
}

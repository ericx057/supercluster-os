package salesforce

import (
	"io"
	"net/http"
	"net/url"

	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

// The Result carries metadata only; rows flow through Stream.
func (a *SalesforceAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	c, ok := conn.(*sfConnection)
	if !ok || c.closed.Load() {
		return core.Result{}, core.New(core.INVALID_QUERY, "salesforce_conn_invalid")
	}
	if err := ctx.Err(); err != nil {
		return core.Result{}, core.Wrap(core.QUERY_TIMEOUT, err)
	}
	target := targetObject(c, q)
	if gateErr := a.runGate(ctx, policy.VerbRead, target); gateErr != nil {
		return core.Result{}, gateErr
	}
	endpoint, err := a.queryURL(c, q)
	if err != nil {
		return core.Result{}, err
	}
	if cerr := a.HttpAdapter.Gate(ctx, base.HttpOp{Op: "get", URL: endpoint}); cerr != nil {
		return core.Result{}, cerr
	}
	req, rerr := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if rerr != nil {
		return core.Result{}, core.Wrap(core.INTERNAL_ERROR, rerr)
	}
	req.Header.Set("Accept", "application/json")
	if aerr := c.auth.Apply(ctx, req); aerr != nil {
		return core.Result{}, core.Wrap(core.PERMISSION_DENIED, aerr)
	}
	resp, err := a.runWithRetry(ctx, req)
	if err != nil {
		return core.Result{}, a.errs.FromTransport(err)
	}
	defer drainAndClose(resp.Body)
	if resp.StatusCode >= 400 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, errorBodyReadLimit))
		return core.Result{}, a.errs.FromStatusWithBody(resp.StatusCode, body)
	}
	body, capErr := a.ResponseCap().Apply(resp)
	if capErr != nil {
		return core.Result{}, core.Wrap(core.RESULT_TOO_LARGE, capErr)
	}
	var bytesRead int64
	if !body.Streamed {
		bytesRead = int64(len(body.Bytes))
	} else {
		_ = body.Stream.Close()
	}
	return core.Result{
		AdapterID:      adapterID,
		AdapterVersion: a.version,
		BytesRead:      bytesRead,
		Consistency:    core.ConsistencyEventual,
	}, nil
}

func (a *SalesforceAdapter) queryURL(c *sfConnection, q core.Query) (string, error) {
	soql, err := buildSOQL(targetObject(c, q), q)
	if err != nil {
		return "", err
	}
	return c.cfg.InstanceURL + "/services/data/" + c.cfg.APIVersion +
		"/query?q=" + url.QueryEscape(soql), nil
}

func targetObject(c *sfConnection, q core.Query) string {
	if q.Target != "" {
		return q.Target
	}
	return c.cfg.SObject
}

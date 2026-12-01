package rest

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

// Bounds how much of an error body is read before ErrMap discards it.
const errorBodyReadLimit = 4096

// Query sends scalar filter leaves as query-string entries and drops complex nodes.
// The Result carries metadata only.
func (a *RestAdapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	c, ok := conn.(*restConnection)
	if !ok || c.closed.Load() {
		return core.Result{}, core.New(core.INVALID_QUERY, "rest_conn_invalid")
	}
	if err := validateTarget(q.Target); err != nil {
		return core.Result{}, err
	}
	if gateErr := a.runGate(ctx, policy.VerbRead, q.Target); gateErr != nil {
		return core.Result{}, gateErr
	}
	endpoint, err := buildEndpoint(c.cfg.BaseURL, q.Target, q)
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
	if err := c.auth.Apply(ctx, req); err != nil {
		return core.Result{}, core.Wrap(core.INVALID_QUERY, err)
	}
	req.Header.Set("Accept", c.codec.ContentType())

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

func (a *RestAdapter) runWithRetry(ctx context.Context, req *http.Request) (*http.Response, error) {
	drv, ok := a.HttpAdapter.Driver().(HttpDriver)
	if !ok {
		return nil, fmt.Errorf("rest: driver type mismatch")
	}
	if rerr := a.HttpAdapter.RateLimit().WaitNonBlocking(ctx); rerr != nil {
		return nil, rerr
	}
	return a.HttpAdapter.RetryPolicy().Do(ctx, req, func(r *http.Request) (*http.Response, error) {
		return drv.Do(ctx, r)
	})
}

func buildEndpoint(baseURL, target string, q core.Query) (string, error) {
	u, err := url.Parse(baseURL)
	if err != nil {
		return "", core.New(core.INVALID_QUERY, "rest_query_base_url_parse")
	}
	if target != "" {
		if target[0] != '/' {
			target = "/" + target
		}
		u.Path = u.Path + target
	}
	qs := u.Query()
	applyFilterToQuery(q.Filter, qs)
	if q.Limit > 0 {
		qs.Set("limit", strconv.Itoa(q.Limit))
	}
	if q.Offset > 0 {
		qs.Set("offset", strconv.Itoa(q.Offset))
	}
	if q.Cursor != "" {
		qs.Set("cursor", q.Cursor)
	}
	u.RawQuery = qs.Encode()
	return u.String(), nil
}

func applyFilterToQuery(f core.FilterDoc, qs url.Values) {
	walkFilter(f.Root, qs)
}

func walkFilter(n core.FilterNode, qs url.Values) {
	if n.Field != "" && len(n.Values) > 0 {
		v := scalarString(n.Values[0])
		if v != "" {
			qs.Set(n.Field, v)
		}
	}
	for _, c := range n.Children {
		walkFilter(c, qs)
	}
}

func scalarString(v core.FilterValue) string {
	plain, ok := core.UnwrapPlaintext(v)
	if !ok {
		return ""
	}
	switch t := plain.(type) {
	case string:
		return t
	case int64:
		return strconv.FormatInt(t, 10)
	case float64:
		return strconv.FormatFloat(t, 'g', -1, 64)
	case bool:
		if t {
			return "true"
		}
		return "false"
	}
	return ""
}

func drainAndClose(b io.ReadCloser) {
	if b == nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(b, 64<<10))
	_ = b.Close()
}

func validateTarget(target string) *core.Error {
	if target == "" {
		return nil
	}
	if strings.HasPrefix(target, "://") {
		return core.New(core.INVALID_QUERY, "rest_target_malformed")
	}
	if strings.Contains(target, "://") {
		return core.New(core.INVALID_QUERY, "rest_target_contains_scheme")
	}
	if strings.ContainsRune(target, '\x00') || strings.Contains(strings.ToLower(target), "%25") {
		return core.New(core.INVALID_QUERY, "rest_target_traversal")
	}
	for _, seg := range strings.FieldsFunc(target, func(r rune) bool { return r == '/' || r == '\\' }) {
		if seg == ".." {
			return core.New(core.INVALID_QUERY, "rest_target_traversal")
		}
	}
	if unescaped, err := url.PathUnescape(target); err != nil {
		return core.New(core.INVALID_QUERY, "rest_target_malformed")
	} else {
		for _, seg := range strings.FieldsFunc(unescaped, func(r rune) bool { return r == '/' || r == '\\' }) {
			if seg == ".." {
				return core.New(core.INVALID_QUERY, "rest_target_traversal")
			}
		}
	}
	return nil
}

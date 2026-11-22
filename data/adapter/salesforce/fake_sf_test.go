package salesforce

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type noopObserver struct{}

func (noopObserver) RecordOp(context.Context, base.OpInfo) {}
func (noopObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, base.SpanCloser) {
	return ctx, base.SpanCloserFunc(func() {})
}
func (noopObserver) Log(context.Context, base.LogLevel, string, map[string]string) {}

type noopSandbox struct{}

func (noopSandbox) Run(ctx context.Context, _ base.Budget, fn func(context.Context) error) error {
	return fn(ctx)
}

type staticTS string

func (s staticTS) AccessToken(context.Context) (string, error) { return string(s), nil }

type errTS struct{ err error }

func (e errTS) AccessToken(context.Context) (string, error) { return "", e.err }

type driverFunc func(context.Context, *http.Request) (*http.Response, error)

func (f driverFunc) Do(ctx context.Context, r *http.Request) (*http.Response, error) {
	return f(ctx, r)
}

func jsonResp(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}
}

func streamedResp(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{}, ContentLength: -1, Body: io.NopCloser(strings.NewReader(body))}
}

type fakeSF struct{}

func (fakeSF) Do(context.Context, *http.Request) (*http.Response, error) {
	return jsonResp(200, `{"records":[],"done":true}`), nil
}

func okDriver200() HttpDriver {
	return driverFunc(func(context.Context, *http.Request) (*http.Response, error) {
		return jsonResp(200, `{"totalSize":0,"done":true,"records":[]}`), nil
	})
}

type conformanceSF struct{}

func (conformanceSF) Do(ctx context.Context, r *http.Request) (*http.Response, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p := r.URL.Path
	switch {
	case strings.HasSuffix(p, "/describe"):
		return jsonResp(200, acctDescribe), nil
	case strings.Contains(p, "/query/"):
		return jsonResp(200, `{"done":true,"records":[{"Id":"2"}]}`), nil
	case strings.HasSuffix(p, "/query"):
		if strings.Contains(r.URL.Query().Get("q"), "FROM missing") {
			return jsonResp(404, `{"error":"NOT_FOUND"}`), nil
		}
		return jsonResp(200, `{"totalSize":1,"done":true,"records":[{"Id":"1"}]}`), nil
	default:
		return jsonResp(404, `{}`), nil
	}
}

func mustNew(t *testing.T) *SalesforceAdapter {
	t.Helper()
	return mustNewWith(t, fakeSF{}, staticTS("t"))
}

func mustNewWith(t *testing.T, d HttpDriver, ts TokenSource) *SalesforceAdapter {
	t.Helper()
	a, err := New(WithDriver(d), WithObserver(noopObserver{}), WithSandbox(noopSandbox{}), WithTokenSource(ts))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return a
}

func validConnConfig() core.ConnectionConfig {
	return core.ConnectionConfig{
		Tenant:    "t",
		SourceID:  "s",
		AdapterID: "salesforce",
		Options: map[string]string{
			"instance_url":  "https://acme.my.salesforce.com",
			"allowed_hosts": "acme.my.salesforce.com",
			"api_version":   "v59.0",
			"sobject":       "Account",
		},
	}
}

func mustConnect(t *testing.T, a *SalesforceAdapter) core.Connection {
	t.Helper()
	conn, err := a.Connect(context.Background(), validConnConfig())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return conn
}

func errCode(err error) core.ErrorCode {
	var e *core.Error
	if err != nil && asErr(err, &e) {
		return e.Code
	}
	return core.ErrorCode(-1)
}

func asErr(err error, target **core.Error) bool {
	e, ok := err.(*core.Error)
	if ok {
		*target = e
	}
	return ok
}

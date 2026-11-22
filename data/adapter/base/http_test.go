package base

import (
	"context"
	"net/http"
	"strings"
	"testing"
)

type stubDriver struct{}

func (stubDriver) Do(ctx context.Context, r *http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: 200, Header: http.Header{}, Body: http.NoBody}, nil
}

func bareBaseAdapter(t *testing.T) *BaseAdapter {
	t.Helper()
	b, err := NewBaseAdapter("http-test",
		WithObserver(noopObserver{}),
		WithSandbox(noopSandbox{}),
	)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

type noopObserver struct{}

func (noopObserver) RecordOp(ctx context.Context, op OpInfo) {}
func (noopObserver) StartSpan(ctx context.Context, name string, attrs map[string]string) (context.Context, SpanCloser) {
	return ctx, SpanCloserFunc(func() {})
}
func (noopObserver) Log(ctx context.Context, level LogLevel, msg string, attrs map[string]string) {}

type noopSandbox struct{}

func (noopSandbox) Run(ctx context.Context, budget Budget, fn func(context.Context) error) error {
	return fn(ctx)
}

func TestNewHttpAdapter_NilBase_ReturnsNil(t *testing.T) {
	if got := NewHttpAdapter(nil, stubDriver{}); got != nil {
		t.Fatal("expected nil")
	}
}

func TestNewHttpAdapter_NilDriver_ReturnsNil(t *testing.T) {
	b := bareBaseAdapter(t)
	if got := NewHttpAdapter(b, nil); got != nil {
		t.Fatal("expected nil")
	}
}

func TestNewHttpAdapter_Defaults(t *testing.T) {
	b := bareBaseAdapter(t)
	h := NewHttpAdapter(b, stubDriver{})
	if h == nil {
		t.Fatal("nil HttpAdapter")
	}
	if h.Driver() == nil {
		t.Fatal("Driver lost")
	}
	if h.AllowList() == nil {
		t.Fatal("default AllowList nil")
	}
	if h.RedirectPolicy() == nil {
		t.Fatal("default RedirectPolicy nil")
	}
	if h.Auth() == nil {
		t.Fatal("default Auth nil")
	}
	if h.RetryPolicy() == nil {
		t.Fatal("default Retry nil")
	}
}

func TestHttpAdapter_OptionsCarried(t *testing.T) {
	b := bareBaseAdapter(t)
	allow, _ := NewAllowList([]string{"a.test"})
	redir := NewRedirectPolicy(false, nil, 0, allow)
	auth := NewAuthRegistry()
	tls, _ := NewTLSPolicy(TLSPolicyOptions{})
	rc := NewResponseCap(1<<20, 1<<19, nil)
	rl := NewRateLimit(10, 10, nil)
	rp := NewRetryPolicy(RetryOptions{})
	h := NewHttpAdapter(b, stubDriver{},
		WithHttpAllowList(allow),
		WithHttpRedirect(redir),
		WithHttpAuth(auth),
		WithHttpTLS(tls),
		WithHttpResponseCap(rc),
		WithHttpRateLimit(rl),
		WithHttpRetry(rp),
	)
	if h.AllowList() != allow {
		t.Fatal("AllowList lost")
	}
	if h.RedirectPolicy() != redir {
		t.Fatal("RedirectPolicy lost")
	}
	if h.Auth() != auth {
		t.Fatal("Auth lost")
	}
	if h.TLSPolicy() != tls {
		t.Fatal("TLS lost")
	}
	if h.ResponseCap() != rc {
		t.Fatal("ResponseCap lost")
	}
	if h.RateLimit() != rl {
		t.Fatal("RateLimit lost")
	}
	if h.RetryPolicy() != rp {
		t.Fatal("Retry lost")
	}
}

func gateAllow(t *testing.T) *HttpAdapter {
	t.Helper()
	b := bareBaseAdapter(t)
	allow, _ := NewAllowList([]string{"a.test"})
	return NewHttpAdapter(b, stubDriver{}, WithHttpAllowList(allow))
}

func TestGate_RejectsEmptyURL(t *testing.T) {
	h := gateAllow(t)
	err := h.Gate(context.Background(), HttpOp{Op: "get", URL: ""})
	if err == nil || !strings.Contains(err.Error(), "http_gate_url_empty") {
		t.Fatalf("err=%v", err)
	}
}

func TestGate_RejectsUnknownOp(t *testing.T) {
	h := gateAllow(t)
	err := h.Gate(context.Background(), HttpOp{Op: "telepath", URL: "https://a.test/x"})
	if err == nil || !strings.Contains(err.Error(), "http_gate_op_unknown") {
		t.Fatalf("err=%v", err)
	}
}

func TestGate_RejectsBadScheme(t *testing.T) {
	h := gateAllow(t)
	err := h.Gate(context.Background(), HttpOp{Op: "get", URL: "ftp://a.test/"})
	if err == nil || !strings.Contains(err.Error(), "http_gate_url_scheme_unsupported") {
		t.Fatalf("err=%v", err)
	}
}

func TestGate_RejectsHostNotInAllowlist(t *testing.T) {
	h := gateAllow(t)
	err := h.Gate(context.Background(), HttpOp{Op: "get", URL: "https://evil.test/"})
	if err == nil || !strings.Contains(err.Error(), "http_gate_host_not_allowed") {
		t.Fatalf("err=%v", err)
	}
}

func TestGate_AcceptsAllowedHost(t *testing.T) {
	h := gateAllow(t)
	if err := h.Gate(context.Background(), HttpOp{Op: "get", URL: "https://a.test/v1/x"}); err != nil {
		t.Fatalf("err=%v", err)
	}
}

func TestGate_RejectsLoopbackEvenIfListed(t *testing.T) {
	b := bareBaseAdapter(t)
	allow, _ := NewAllowList([]string{"127.0.0.1"})
	h := NewHttpAdapter(b, stubDriver{}, WithHttpAllowList(allow))
	err := h.Gate(context.Background(), HttpOp{Op: "get", URL: "https://127.0.0.1/"})
	if err == nil {
		t.Fatal("loopback must reject even if literally listed")
	}
}

func TestHttpAdapter_Reconfigure_RaceFree(t *testing.T) {
	t.Parallel()
	b := bareBaseAdapter(t)
	allowA, _ := NewAllowList([]string{"a.test"})
	allowB, _ := NewAllowList([]string{"b.test"})
	h := NewHttpAdapter(b, stubDriver{}, WithHttpAllowList(allowA))

	const (
		readers      = 16
		readsPerIter = 200
		swaps        = 50
	)
	done := make(chan struct{})

	for i := 0; i < readers; i++ {
		i := i
		go func() {
			for j := 0; j < readsPerIter; j++ {
				url := "https://a.test/x"
				if (i+j)%2 == 0 {
					url = "https://b.test/x"
				}
				_ = h.Gate(context.Background(), HttpOp{Op: "get", URL: url})
				_ = h.AllowList()
			}
			done <- struct{}{}
		}()
	}

	go func() {
		for k := 0; k < swaps; k++ {
			if k%2 == 0 {
				h.Reconfigure(WithHttpAllowList(allowB))
			} else {
				h.Reconfigure(WithHttpAllowList(allowA))
			}
		}
		done <- struct{}{}
	}()

	for i := 0; i < readers+1; i++ {
		<-done
	}
}

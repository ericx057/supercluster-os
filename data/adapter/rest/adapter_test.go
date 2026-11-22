package rest

import (
	"context"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type noopObserver struct{}

func (noopObserver) RecordOp(ctx context.Context, op base.OpInfo) {}
func (noopObserver) StartSpan(ctx context.Context, name string, attrs map[string]string) (context.Context, base.SpanCloser) {
	return ctx, base.SpanCloserFunc(func() {})
}
func (noopObserver) Log(ctx context.Context, level base.LogLevel, msg string, attrs map[string]string) {
}

type noopSandbox struct{}

func (noopSandbox) Run(ctx context.Context, budget base.Budget, fn func(context.Context) error) error {
	return fn(ctx)
}

func newRestAdapter(t *testing.T, driver HttpDriver) *RestAdapter {
	t.Helper()
	a, err := New(
		WithDriver(driver),
		WithObserver(noopObserver{}),
		WithSandbox(noopSandbox{}),
		WithAdapterVersion("rest-test"),
	)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func newConnConfig(extra map[string]string) core.ConnectionConfig {
	opts := map[string]string{
		"base_url":      "https://api.example.test/v1",
		"allowed_hosts": "api.example.test",
		"auth":          "bearer",
		"auth_token":    "tk",
	}
	for k, v := range extra {
		opts[k] = v
	}
	return core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "src-1",
		AdapterID: "rest",
		Options:   opts,
	}
}

func TestRestAdapter_ID(t *testing.T) {
	a := newRestAdapter(t, newFakeDriver())
	if a.ID() != "rest" {
		t.Fatalf("id=%q", a.ID())
	}
}

func TestRestAdapter_Version(t *testing.T) {
	a := newRestAdapter(t, newFakeDriver())
	if a.Version() != "rest-test" {
		t.Fatalf("version=%q", a.Version())
	}
}

func TestRestAdapter_Capabilities(t *testing.T) {
	a := newRestAdapter(t, newFakeDriver())
	c := a.Capabilities()
	if !c.SupportsStreaming {
		t.Fatal("expected SupportsStreaming=true")
	}
	if c.SupportsTransactions {
		t.Fatal("REST has no transactions")
	}
	if c.SupportsSubscriptions {
		t.Fatal("REST has no subscriptions")
	}
}

func TestRestAdapter_Connect_OK(t *testing.T) {
	a := newRestAdapter(t, newFakeDriver())
	conn, err := a.Connect(context.Background(), newConnConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	if conn == nil {
		t.Fatal("nil connection")
	}
	if err := a.Close(conn); err != nil {
		t.Fatal(err)
	}
}

func TestRestAdapter_Connect_RejectsBadConfig(t *testing.T) {
	a := newRestAdapter(t, newFakeDriver())
	_, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "s",
		AdapterID: "rest",
		Options:   map[string]string{"base_url": ""},
	})
	if err == nil {
		t.Fatal("expected reject")
	}
}

func TestRestAdapter_Close_Idempotent(t *testing.T) {
	a := newRestAdapter(t, newFakeDriver())
	conn, err := a.Connect(context.Background(), newConnConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(conn); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(conn); err != nil {
		t.Fatal("Close not idempotent")
	}
}

func TestRestAdapter_Ping(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("HEAD", "https://api.example.test/v1", fakeResponse{Status: 200})
	a := newRestAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	if err := a.Ping(context.Background(), conn); err != nil {
		t.Fatalf("ping err: %v", err)
	}
}

func TestRestAdapter_HealthCheck(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("HEAD", "https://api.example.test/v1", fakeResponse{Status: 200})
	a := newRestAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	h, err := a.HealthCheck(context.Background(), conn)
	if err != nil {
		t.Fatal(err)
	}
	if h.Status != core.HealthHealthy {
		t.Fatalf("status=%v", h.Status)
	}
}

func TestRestAdapter_TransactionSubscribe_FeatureDisabled(t *testing.T) {
	a := newRestAdapter(t, newFakeDriver())
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	if err := a.Transaction(context.Background(), conn, nil); err == nil {
		t.Fatal("Transaction must be disabled")
	}
	if _, err := a.Subscribe(context.Background(), conn, core.Subscription{}); err == nil {
		t.Fatal("Subscribe must be disabled")
	}
}

func TestErrMap_HTTPStatuses(t *testing.T) {
	em := NewErrMap()
	cases := []struct {
		status int
		want   core.ErrorCode
	}{
		{401, core.PERMISSION_DENIED},
		{403, core.PERMISSION_DENIED},
		{404, core.INVALID_QUERY},
		{408, core.QUERY_TIMEOUT},
		{409, core.INVALID_QUERY},
		{422, core.INVALID_QUERY},
		{429, core.RATE_LIMITED},
		{500, core.SOURCE_UNAVAILABLE},
		{503, core.SOURCE_UNAVAILABLE},
	}
	for _, tc := range cases {
		if got := em.FromStatus(tc.status); got != tc.want {
			t.Errorf("status %d → %s want %s", tc.status, got, tc.want)
		}
	}
}

func TestErrMap_TransportErrors(t *testing.T) {
	em := NewErrMap()
	if em.FromTransport(context.Canceled).Code != core.QUERY_TIMEOUT {
		t.Fatal("context.Canceled should map QUERY_TIMEOUT")
	}
	if em.FromTransport(context.DeadlineExceeded).Code != core.QUERY_TIMEOUT {
		t.Fatal("DeadlineExceeded should map QUERY_TIMEOUT")
	}
}

func TestErrMap_NoRowValuesInMessage(t *testing.T) {
	em := NewErrMap()
	const secret = "row-value-must-not-appear"
	err := em.FromStatusWithBody(500, []byte(secret))
	if err == nil {
		t.Fatal("expected error for 5xx")
	}
	if got := err.Error(); contains(got, secret) {
		t.Fatalf("error must not echo body: %q", got)
	}
}

func contains(s, sub string) bool {
	return len(sub) > 0 && len(s) >= len(sub) && (s == sub || indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

func TestContent_JSON_RoundTrip(t *testing.T) {
	c := NewJSONCodec()
	in := map[string]any{"a": 1, "b": "two"}
	b, err := c.Encode(in)
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := c.Decode(b, &out); err != nil {
		t.Fatal(err)
	}
	if out["b"] != "two" {
		t.Fatalf("decoded=%v", out)
	}
}

func TestContent_Form_RoundTrip(t *testing.T) {
	c := NewFormCodec()
	in := map[string]any{"a": "1", "b": "two"}
	b, err := c.Encode(in)
	if err != nil {
		t.Fatal(err)
	}
	got := string(b)
	if !contains(got, "a=1") || !contains(got, "b=two") {
		t.Fatalf("form=%q", got)
	}
}

func TestContent_ContentTypes(t *testing.T) {
	if NewJSONCodec().ContentType() != "application/json" {
		t.Fatal("json content type")
	}
	if NewFormCodec().ContentType() != "application/x-www-form-urlencoded" {
		t.Fatal("form content type")
	}
}

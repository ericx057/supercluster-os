package zendesk

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

type staticTS string

func (s staticTS) AccessToken(context.Context) (string, error) { return string(s), nil }

type httpDriverFunc func(ctx context.Context, req *http.Request) (*http.Response, error)

func (f httpDriverFunc) Do(ctx context.Context, req *http.Request) (*http.Response, error) {
	return f(ctx, req)
}

func fakeZendesk() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"tickets": []map[string]any{
				{"id": float64(101), "subject": "printer down", "status": "open",
					"priority": "high", "updated_at": "2026-06-30T09:00:00Z"},
			},
			"end_time":      float64(1751270400),
			"end_of_stream": true,
			"count":         float64(1),
		})
	}))
}

func hostOf(t *testing.T, rawURL string) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatalf("parse URL: %v", err)
	}
	return u.Hostname()
}

func newTestSource(t *testing.T, serverURL string) *zendeskSource {
	t.Helper()
	u, err := url.Parse(serverURL)
	if err != nil {
		t.Fatalf("parse server URL: %v", err)
	}
	drv := httpDriverFunc(func(ctx context.Context, req *http.Request) (*http.Response, error) {
		return http.DefaultClient.Do(req)
	})
	s, err := NewSource(
		WithSourceDriver(drv),
		WithSourceObserver(&noopObserver{}),
		WithSourceSandbox(&noopSandbox{}),
		WithSourceTokenSource(staticTS("tok")),
		WithSourceBaseURL(serverURL),
		WithAllowedHosts([]string{u.Hostname()}),
		WithAllowPlaintext(true),
	)
	if err != nil {
		t.Fatalf("NewSource: %v", err)
	}
	return s
}

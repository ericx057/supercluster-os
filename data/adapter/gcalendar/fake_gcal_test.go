package gcalendar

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

func fakeGoogle() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("syncToken") == "expired" {
			w.WriteHeader(http.StatusGone)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"items": []map[string]any{
				{"id": "e1", "summary": "standup", "status": "confirmed",
					"start": map[string]any{"dateTime": "2026-06-29T09:00:00Z"}},
			},
			"nextSyncToken": "tok-2",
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

func newTestSource(t *testing.T, serverURL string) *gcalSource {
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
		WithCalendarID("primary"),
		WithSourceBaseURL(serverURL),
		WithAllowedHosts([]string{u.Hostname()}),
		WithAllowPlaintext(true),
	)
	if err != nil {
		t.Fatalf("NewSource: %v", err)
	}
	return s
}

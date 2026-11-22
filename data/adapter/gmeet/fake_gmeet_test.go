package gmeet

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
)

type staticTS string

func (s staticTS) AccessToken(context.Context) (string, error) { return string(s), nil }

type httpDriverFunc func(ctx context.Context, req *http.Request) (*http.Response, error)

func (f httpDriverFunc) Do(ctx context.Context, req *http.Request) (*http.Response, error) {
	return f(ctx, req)
}

type fakeMeet struct {
	srv             *httptest.Server
	transcriptReady int32
}

func newFakeMeet() *fakeMeet {
	fm := &fakeMeet{}
	fm.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		switch {
		case p == "/v2/conferenceRecords":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"conferenceRecords": []map[string]any{
					{"name": "conferenceRecords/c1", "startTime": "2026-06-30T08:00:00Z", "endTime": "2026-06-30T09:00:00Z"},
				},
			})
		case strings.HasSuffix(p, "/transcripts"):
			if atomic.LoadInt32(&fm.transcriptReady) == 0 {
				_ = json.NewEncoder(w).Encode(map[string]any{"transcripts": []map[string]any{}})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"transcripts": []map[string]any{
					{"name": "conferenceRecords/c1/transcripts/t1", "state": "ENDED",
						"startTime": "2026-06-30T08:00:05Z", "endTime": "2026-06-30T09:00:05Z"},
				},
			})
		case strings.HasSuffix(p, "/entries"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"transcriptEntries": []map[string]any{
					{"name": "conferenceRecords/c1/transcripts/t1/entries/e1",
						"participant": "conferenceRecords/c1/participants/p1",
						"text":        "hello team", "languageCode": "en-US",
						"startTime": "2026-06-30T08:00:10Z", "endTime": "2026-06-30T08:00:12Z"},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	return fm
}

func (fm *fakeMeet) Close() { fm.srv.Close() }

func meetServerFailingAt(failLevel string, failStatus int) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		switch {
		case p == "/v2/conferenceRecords":
			if failLevel == "records" {
				w.WriteHeader(failStatus)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"conferenceRecords": []map[string]any{{"name": "conferenceRecords/c1", "endTime": "2026-06-30T09:00:00Z"}},
			})
		case strings.HasSuffix(p, "/transcripts"):
			if failLevel == "transcripts" {
				w.WriteHeader(failStatus)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"transcripts": []map[string]any{{"name": "conferenceRecords/c1/transcripts/t1"}},
			})
		case strings.HasSuffix(p, "/entries"):
			if failLevel == "entries" {
				w.WriteHeader(failStatus)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"transcriptEntries": []map[string]any{{"name": "conferenceRecords/c1/transcripts/t1/entries/e1", "text": "hi"}},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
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

func newTestSource(t *testing.T, serverURL string) *gmeetSource {
	t.Helper()
	u, err := url.Parse(serverURL)
	if err != nil {
		t.Fatalf("parse server URL: %v", err)
	}
	drv := httpDriverFunc(func(_ context.Context, req *http.Request) (*http.Response, error) {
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

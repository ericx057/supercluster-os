package gcalendar

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type failTS struct{}

func (failTS) AccessToken(context.Context) (string, error) { return "", errors.New("no token") }

func bodyServer(code int, body string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(code)
		_, _ = w.Write([]byte(body))
	}))
}

func loopbackDriver() HttpDriver {
	return httpDriverFunc(func(_ context.Context, req *http.Request) (*http.Response, error) {
		return http.DefaultClient.Do(req)
	})
}

func TestGCalSource_PullReturnsEventsAndNextToken(t *testing.T) {
	srv := fakeGoogle()
	defer srv.Close()
	s := newTestSource(t, srv.URL)

	recs, next, err := s.Pull(context.Background(), "")
	if err != nil {
		t.Fatalf("Pull: %v", err)
	}
	if len(recs) != 1 || recs[0]["id"] != "e1" {
		t.Fatalf("recs = %+v, want one event e1", recs)
	}
	if recs[0]["start_time"] != "2026-06-29T09:00:00Z" {
		t.Fatalf("start_time flatten = %v", recs[0]["start_time"])
	}
	if next != "tok-2" {
		t.Fatalf("next = %q, want tok-2", next)
	}
	if got := s.PrimaryKey(); len(got) != 1 || got[0] != "id" {
		t.Fatalf("PrimaryKey = %v, want [id]", got)
	}
}

func TestGCalSource_ExpiredSyncTokenResyncs(t *testing.T) {
	srv := fakeGoogle()
	defer srv.Close()
	s := newTestSource(t, srv.URL)

	recs, next, err := s.Pull(context.Background(), "expired")
	if err != nil {
		t.Fatalf("Pull after 410 should resync, got err: %v", err)
	}
	if len(recs) == 0 || next != "tok-2" {
		t.Fatalf("resync recs=%d next=%q, want >0 / tok-2", len(recs), next)
	}
}

func TestNewSource_RequiresCoreOptions(t *testing.T) {
	full := []SourceOption{
		WithSourceDriver(loopbackDriver()),
		WithSourceObserver(&noopObserver{}),
		WithSourceSandbox(&noopSandbox{}),
		WithSourceTokenSource(staticTS("t")),
		WithCalendarID("primary"),
	}
	for drop := 0; drop < len(full); drop++ {
		var opts []SourceOption
		opts = append(opts, full[:drop]...)
		opts = append(opts, full[drop+1:]...)
		if _, err := NewSource(opts...); err == nil {
			t.Fatalf("NewSource without option %d should fail", drop)
		}
	}
	if _, err := NewSource(append(full, WithSourceRateLimit(5))...); err != nil {
		t.Fatalf("NewSource with all options: %v", err)
	}
}

func TestEventToRecord_FlattensAllFields(t *testing.T) {
	r := eventToRecord(map[string]any{
		"id": "e9", "summary": "sync", "status": "confirmed",
		"start":   map[string]any{"dateTime": "2026-06-29T10:00:00Z"},
		"end":     map[string]any{"dateTime": "2026-06-29T11:00:00Z"},
		"updated": "2026-06-29T09:30:00Z",
	})
	if r["id"] != "e9" || r["start_time"] != "2026-06-29T10:00:00Z" ||
		r["end_time"] != "2026-06-29T11:00:00Z" || r["updated"] != "2026-06-29T09:30:00Z" {
		t.Fatalf("flatten = %+v", r)
	}
}

func TestGCalSource_NonOKStatusIsSourceUnavailable(t *testing.T) {
	srv := bodyServer(http.StatusInternalServerError, "boom")
	defer srv.Close()
	s := newTestSource(t, srv.URL)
	_, _, err := s.Pull(context.Background(), "")
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SOURCE_UNAVAILABLE {
		t.Fatalf("want SOURCE_UNAVAILABLE, got %v", err)
	}
}

func TestGCalSource_MalformedJSONErrors(t *testing.T) {
	srv := bodyServer(http.StatusOK, "{not json")
	defer srv.Close()
	s := newTestSource(t, srv.URL)
	if _, _, err := s.Pull(context.Background(), ""); err == nil {
		t.Fatal("want decode error on malformed JSON")
	}
}

func TestGCalSource_DisallowedHostFailsClosed(t *testing.T) {
	srv := fakeGoogle()
	defer srv.Close()
	s, err := NewSource(
		WithSourceDriver(loopbackDriver()),
		WithSourceObserver(&noopObserver{}),
		WithSourceSandbox(&noopSandbox{}),
		WithSourceTokenSource(staticTS("t")),
		WithCalendarID("primary"),
		WithSourceBaseURL(srv.URL),
		WithAllowedHosts([]string{"not-the-fixture.example.com"}),
		WithAllowPlaintext(true),
	)
	if err != nil {
		t.Fatalf("NewSource: %v", err)
	}
	if _, _, err := s.Pull(context.Background(), ""); err == nil {
		t.Fatal("want SSRF gate denial for a disallowed host")
	}
}

func TestGCalSource_ResyncThenNonOKFailsClosed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("syncToken") == "expired" {
			w.WriteHeader(http.StatusGone)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	s := newTestSource(t, srv.URL)
	_, _, err := s.Pull(context.Background(), "expired")
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SOURCE_UNAVAILABLE {
		t.Fatalf("want SOURCE_UNAVAILABLE after failed resync, got %v", err)
	}
}

func TestDrainAndClose_NilBodyIsNoOp(t *testing.T) {
	drainAndClose(nil)
}

func TestGCalSource_TokenErrorFailsClosed(t *testing.T) {
	srv := fakeGoogle()
	defer srv.Close()
	s, err := NewSource(
		WithSourceDriver(loopbackDriver()),
		WithSourceObserver(&noopObserver{}),
		WithSourceSandbox(&noopSandbox{}),
		WithSourceTokenSource(failTS{}),
		WithCalendarID("primary"),
		WithSourceBaseURL(srv.URL),
		WithAllowedHosts([]string{hostOf(t, srv.URL)}),
		WithAllowPlaintext(true),
	)
	if err != nil {
		t.Fatalf("NewSource: %v", err)
	}
	if _, _, err := s.Pull(context.Background(), ""); err == nil {
		t.Fatal("want fail-closed error when token source fails")
	}
}

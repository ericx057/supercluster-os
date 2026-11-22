package zendesk

import (
	"context"
	"encoding/json"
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

func TestZendeskSource_PullReturnsTicketsAndEndTimeCursor(t *testing.T) {
	srv := fakeZendesk()
	defer srv.Close()
	s := newTestSource(t, srv.URL)

	recs, next, err := s.Pull(context.Background(), "")
	if err != nil {
		t.Fatalf("Pull: %v", err)
	}
	if len(recs) != 1 || recs[0]["id"] != float64(101) || recs[0]["status"] != "open" {
		t.Fatalf("recs = %+v", recs)
	}
	if recs[0]["subject"] != "printer down" || recs[0]["priority"] != "high" ||
		recs[0]["updated_at"] != "2026-06-30T09:00:00Z" {
		t.Fatalf("ticket flatten = %+v", recs[0])
	}
	if next != "1751270400" {
		t.Fatalf("next cursor = %q, want end_time unix", next)
	}
	if got := s.PrimaryKey(); len(got) != 1 || got[0] != "id" {
		t.Fatalf("pk = %v", got)
	}
}

func TestZendeskSource_PassesCursorAsStartTime(t *testing.T) {
	gotCh := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotCh <- r.URL.Query().Get("start_time")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"tickets": []map[string]any{}, "end_time": float64(123), "end_of_stream": true,
		})
	}))
	defer srv.Close()
	s := newTestSource(t, srv.URL)

	if _, _, err := s.Pull(context.Background(), "1700000000"); err != nil {
		t.Fatalf("Pull: %v", err)
	}
	if got := <-gotCh; got != "1700000000" {
		t.Fatalf("start_time sent = %q, want 1700000000", got)
	}
}

func TestNewSource_RequiresCoreOptions(t *testing.T) {
	full := []SourceOption{
		WithSourceDriver(loopbackDriver()),
		WithSourceObserver(&noopObserver{}),
		WithSourceSandbox(&noopSandbox{}),
		WithSourceTokenSource(staticTS("t")),
		WithSourceBaseURL("https://acme.zendesk.com"),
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

func TestNewSource_DerivesAllowedHostFromBaseURL(t *testing.T) {
	srv := fakeZendesk()
	defer srv.Close()
	s, err := NewSource(
		WithSourceDriver(loopbackDriver()),
		WithSourceObserver(&noopObserver{}),
		WithSourceSandbox(&noopSandbox{}),
		WithSourceTokenSource(staticTS("t")),
		WithSourceBaseURL(srv.URL),
		WithAllowPlaintext(true),
	)
	if err != nil {
		t.Fatalf("NewSource derive host: %v", err)
	}
	if _, _, err := s.Pull(context.Background(), ""); err != nil {
		t.Fatalf("Pull via derived host: %v", err)
	}
}

func TestNewSource_BadBaseURLHasNoHost(t *testing.T) {
	_, err := NewSource(
		WithSourceDriver(loopbackDriver()),
		WithSourceObserver(&noopObserver{}),
		WithSourceSandbox(&noopSandbox{}),
		WithSourceTokenSource(staticTS("t")),
		WithSourceBaseURL("not-a-url"),
	)
	if err == nil {
		t.Fatal("want error when base URL has no host and no explicit allowed hosts")
	}
}

func TestTicketToRecord_FlattensFields(t *testing.T) {
	r := ticketToRecord(map[string]any{
		"id": float64(9), "subject": "sync", "status": "pending",
		"priority": "low", "updated_at": "2026-06-30T10:00:00Z", "extra": "dropped",
	})
	if r["id"] != float64(9) || r["subject"] != "sync" || r["status"] != "pending" ||
		r["priority"] != "low" || r["updated_at"] != "2026-06-30T10:00:00Z" {
		t.Fatalf("flatten = %+v", r)
	}
	if _, ok := r["extra"]; ok {
		t.Fatalf("unexpected passthrough field: %+v", r)
	}
}

func TestZendeskSource_NonOKStatusIsSourceUnavailable(t *testing.T) {
	srv := bodyServer(http.StatusInternalServerError, "boom")
	defer srv.Close()
	s := newTestSource(t, srv.URL)
	_, _, err := s.Pull(context.Background(), "")
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SOURCE_UNAVAILABLE {
		t.Fatalf("want SOURCE_UNAVAILABLE, got %v", err)
	}
}

func TestZendeskSource_MalformedJSONErrors(t *testing.T) {
	srv := bodyServer(http.StatusOK, "{not json")
	defer srv.Close()
	s := newTestSource(t, srv.URL)
	if _, _, err := s.Pull(context.Background(), ""); err == nil {
		t.Fatal("want decode error on malformed JSON")
	}
}

func TestZendeskSource_DisallowedHostFailsClosed(t *testing.T) {
	srv := fakeZendesk()
	defer srv.Close()
	s, err := NewSource(
		WithSourceDriver(loopbackDriver()),
		WithSourceObserver(&noopObserver{}),
		WithSourceSandbox(&noopSandbox{}),
		WithSourceTokenSource(staticTS("t")),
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

func TestDrainAndClose_NilBodyIsNoOp(t *testing.T) {
	drainAndClose(nil)
}

func TestZendeskSource_TokenErrorFailsClosed(t *testing.T) {
	srv := fakeZendesk()
	defer srv.Close()
	s, err := NewSource(
		WithSourceDriver(loopbackDriver()),
		WithSourceObserver(&noopObserver{}),
		WithSourceSandbox(&noopSandbox{}),
		WithSourceTokenSource(failTS{}),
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

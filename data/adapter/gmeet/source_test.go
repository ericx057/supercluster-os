package gmeet

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type failTS struct{}

func (failTS) AccessToken(context.Context) (string, error) { return "", errors.New("no token") }

func loopbackDriver() HttpDriver {
	return httpDriverFunc(func(_ context.Context, req *http.Request) (*http.Response, error) {
		return http.DefaultClient.Do(req)
	})
}

func assertSourceUnavailable(t *testing.T, err error) {
	t.Helper()
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SOURCE_UNAVAILABLE {
		t.Fatalf("want SOURCE_UNAVAILABLE, got %v", err)
	}
}

func TestGMeetSource_PullWalksHierarchyAndFlattensEntries(t *testing.T) {
	fm := newFakeMeet()
	defer fm.Close()
	atomic.StoreInt32(&fm.transcriptReady, 1)
	s := newTestSource(t, fm.srv.URL)

	recs, next, err := s.Pull(context.Background(), "")
	if err != nil {
		t.Fatalf("Pull: %v", err)
	}
	if len(recs) != 1 {
		t.Fatalf("recs = %+v, want 1 entry", recs)
	}
	r := recs[0]
	if r["id"] != "conferenceRecords/c1/transcripts/t1/entries/e1" ||
		r["text"] != "hello team" || r["participant"] != "conferenceRecords/c1/participants/p1" ||
		r["conference_record"] != "conferenceRecords/c1" || r["transcript"] != "conferenceRecords/c1/transcripts/t1" ||
		r["language_code"] != "en-US" || r["meeting_end_time"] != "2026-06-30T09:00:00Z" {
		t.Fatalf("flatten = %+v", r)
	}
	if next != "2026-06-30T09:00:00Z" {
		t.Fatalf("next = %q, want max conferenceRecord endTime", next)
	}
	if pk := s.PrimaryKey(); len(pk) != 1 || pk[0] != "id" {
		t.Fatalf("pk = %v", pk)
	}
}

func TestGMeetSource_PendingTranscriptAdvancesCursorWithNoEntries(t *testing.T) {
	fm := newFakeMeet()
	defer fm.Close()
	s := newTestSource(t, fm.srv.URL)

	recs, next, err := s.Pull(context.Background(), "")
	if err != nil {
		t.Fatalf("Pull: %v", err)
	}
	if len(recs) != 0 {
		t.Fatalf("want 0 entries while transcript pending, got %d", len(recs))
	}
	if next != "2026-06-30T09:00:00Z" {
		t.Fatalf("next = %q, want meeting endTime even with no transcript yet", next)
	}
}

func TestGMeetSource_WindowedCursorRescansTrailingWindow(t *testing.T) {
	gotFilter := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v2/conferenceRecords" {
			gotFilter <- r.URL.Query().Get("filter")
			_ = json.NewEncoder(w).Encode(map[string]any{"conferenceRecords": []map[string]any{}})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()
	s := newTestSource(t, srv.URL)

	if _, _, err := s.Pull(context.Background(), "2026-06-30T12:00:00Z"); err != nil {
		t.Fatalf("Pull: %v", err)
	}
	if f := <-gotFilter; !strings.Contains(f, "2026-06-30T10:00:00Z") {
		t.Fatalf("records filter = %q, want trailing-window start 10:00 (cursor 12:00 − 2h)", f)
	}
}

func TestNewSource_RequiresCoreOptionsAndDefaultsHost(t *testing.T) {
	full := []SourceOption{
		WithSourceDriver(loopbackDriver()),
		WithSourceObserver(&noopObserver{}),
		WithSourceSandbox(&noopSandbox{}),
		WithSourceTokenSource(staticTS("t")),
	}
	for drop := 0; drop < len(full); drop++ {
		var opts []SourceOption
		opts = append(opts, full[:drop]...)
		opts = append(opts, full[drop+1:]...)
		if _, err := NewSource(opts...); err == nil {
			t.Fatalf("NewSource without option %d should fail", drop)
		}
	}
	if _, err := NewSource(append(full, WithReconcileWindow(time.Hour), WithSourceRateLimit(5))...); err != nil {
		t.Fatalf("NewSource with defaults: %v", err)
	}
}

func TestEntryToRecord_FlattensAllFields(t *testing.T) {
	r := entryToRecord(
		conferenceRecord{Name: "conferenceRecords/c1", EndTime: "2026-06-30T09:00:00Z"},
		transcript{Name: "conferenceRecords/c1/transcripts/t1"},
		transcriptEntry{Name: "conferenceRecords/c1/transcripts/t1/entries/e1",
			Participant: "conferenceRecords/c1/participants/p1", Text: "hi",
			LanguageCode: "en-US", StartTime: "s", EndTime: "e"},
	)
	if r["id"] != "conferenceRecords/c1/transcripts/t1/entries/e1" ||
		r["conference_record"] != "conferenceRecords/c1" ||
		r["transcript"] != "conferenceRecords/c1/transcripts/t1" ||
		r["participant"] != "conferenceRecords/c1/participants/p1" || r["text"] != "hi" ||
		r["language_code"] != "en-US" || r["start_time"] != "s" || r["end_time"] != "e" ||
		r["meeting_end_time"] != "2026-06-30T09:00:00Z" {
		t.Fatalf("flatten = %+v", r)
	}
}

func TestGMeetSource_RecordsNonOKIsSourceUnavailable(t *testing.T) {
	srv := meetServerFailingAt("records", http.StatusInternalServerError)
	defer srv.Close()
	_, _, err := newTestSource(t, srv.URL).Pull(context.Background(), "")
	assertSourceUnavailable(t, err)
}

func TestGMeetSource_TranscriptsNonOKIsSourceUnavailable(t *testing.T) {
	srv := meetServerFailingAt("transcripts", http.StatusInternalServerError)
	defer srv.Close()
	_, _, err := newTestSource(t, srv.URL).Pull(context.Background(), "")
	assertSourceUnavailable(t, err)
}

func TestGMeetSource_EntriesNonOKIsSourceUnavailable(t *testing.T) {
	srv := meetServerFailingAt("entries", http.StatusInternalServerError)
	defer srv.Close()
	_, _, err := newTestSource(t, srv.URL).Pull(context.Background(), "")
	assertSourceUnavailable(t, err)
}

func TestGMeetSource_MalformedJSONErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("{not json"))
	}))
	defer srv.Close()
	if _, _, err := newTestSource(t, srv.URL).Pull(context.Background(), ""); err == nil {
		t.Fatal("want decode error on malformed JSON")
	}
}

func TestGMeetSource_DisallowedHostFailsClosed(t *testing.T) {
	fm := newFakeMeet()
	defer fm.Close()
	atomic.StoreInt32(&fm.transcriptReady, 1)
	s, err := NewSource(
		WithSourceDriver(loopbackDriver()),
		WithSourceObserver(&noopObserver{}),
		WithSourceSandbox(&noopSandbox{}),
		WithSourceTokenSource(staticTS("t")),
		WithSourceBaseURL(fm.srv.URL),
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

func TestGMeetSource_TokenErrorFailsClosed(t *testing.T) {
	fm := newFakeMeet()
	defer fm.Close()
	s, err := NewSource(
		WithSourceDriver(loopbackDriver()),
		WithSourceObserver(&noopObserver{}),
		WithSourceSandbox(&noopSandbox{}),
		WithSourceTokenSource(failTS{}),
		WithSourceBaseURL(fm.srv.URL),
		WithAllowedHosts([]string{hostOf(t, fm.srv.URL)}),
		WithAllowPlaintext(true),
	)
	if err != nil {
		t.Fatalf("NewSource: %v", err)
	}
	if _, _, err := s.Pull(context.Background(), ""); err == nil {
		t.Fatal("want fail-closed error when token source fails")
	}
}

func TestGMeetSource_BadCursorErrors(t *testing.T) {
	fm := newFakeMeet()
	defer fm.Close()
	s := newTestSource(t, fm.srv.URL)
	if _, _, err := s.Pull(context.Background(), "not-a-timestamp"); err == nil {
		t.Fatal("want error on unparseable cursor")
	}
}

func TestDrainAndClose_NilBodyIsNoOp(t *testing.T) {
	drainAndClose(nil)
}

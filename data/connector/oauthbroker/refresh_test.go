package oauthbroker

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestRefresh_Success(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if r.FormValue("grant_type") != "refresh_token" || r.FormValue("refresh_token") != "rt" {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"new-access","expires_in":3600,"scope":"a b"}`)
	}))
	defer srv.Close()

	cfg := ProviderConfig{TokenURL: srv.URL, ClientID: "cid", ClientSecret: "csec"}
	tok, err := refresh(context.Background(), srv.Client(), cfg, "rt", time.Unix(0, 0).UTC())
	if err != nil {
		t.Fatal(err)
	}
	if tok.Access != "new-access" {
		t.Fatalf("access=%q", tok.Access)
	}
	if !tok.Expiry.Equal(time.Unix(3600, 0).UTC()) {
		t.Fatalf("expiry=%v want 3600s after now", tok.Expiry)
	}
	if tok.Refresh != "rt" {
		t.Fatalf("refresh carry-forward: %q", tok.Refresh)
	}
	if strings.Join(tok.Scopes, " ") != "a b" {
		t.Fatalf("scopes=%v", tok.Scopes)
	}
}

func TestRefresh_InvalidGrantFailsClosedNoLeak(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"error":"invalid_grant"}`)
	}))
	defer srv.Close()

	cfg := ProviderConfig{TokenURL: srv.URL, ClientID: "cid", ClientSecret: "csec"}
	_, err := refresh(context.Background(), srv.Client(), cfg, "secret-refresh-tok", time.Now())
	if err == nil {
		t.Fatal("want error on invalid_grant (fail-closed)")
	}
	if strings.Contains(err.Error(), "secret-refresh-tok") {
		t.Fatalf("error leaks refresh token: %v", err)
	}
}

func TestRefresh_MissingAccessTokenFailsClosed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"expires_in":3600}`)
	}))
	defer srv.Close()
	cfg := ProviderConfig{TokenURL: srv.URL, ClientID: "cid", ClientSecret: "csec"}
	if _, err := refresh(context.Background(), srv.Client(), cfg, "rt", time.Now()); err == nil {
		t.Fatal("want error when access_token absent")
	}
}

func TestRefresh_BodyTooLargeFailsClosed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, strings.Repeat("a", (64<<10)+1))
	}))
	defer srv.Close()
	cfg := ProviderConfig{TokenURL: srv.URL, ClientID: "cid", ClientSecret: "csec"}
	if _, err := refresh(context.Background(), srv.Client(), cfg, "rt", time.Now()); err == nil {
		t.Fatal("want error when token body exceeds cap")
	}
}

func TestRefresh_TransportErrorFailsClosed(t *testing.T) {
	cfg := ProviderConfig{TokenURL: "http://127.0.0.1:0", ClientID: "cid", ClientSecret: "csec"}
	if _, err := refresh(context.Background(), http.DefaultClient, cfg, "rt", time.Now()); err == nil {
		t.Fatal("want error on transport failure")
	}
}

func TestRefresh_DefaultsExpiryWhenAbsent(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"access_token":"x"}`)
	}))
	defer srv.Close()
	cfg := ProviderConfig{TokenURL: srv.URL, ClientID: "cid", ClientSecret: "csec"}
	tok, err := refresh(context.Background(), srv.Client(), cfg, "rt", time.Unix(0, 0).UTC())
	if err != nil {
		t.Fatal(err)
	}
	if !tok.Expiry.Equal(time.Unix(3600, 0).UTC()) {
		t.Fatalf("default expiry = %v, want now+3600s", tok.Expiry)
	}
}

func TestRefresh_MalformedJSONFailsClosed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{not json`)
	}))
	defer srv.Close()
	cfg := ProviderConfig{TokenURL: srv.URL, ClientID: "cid", ClientSecret: "csec"}
	if _, err := refresh(context.Background(), srv.Client(), cfg, "rt", time.Now()); err == nil {
		t.Fatal("want error on malformed token JSON")
	}
}

func TestRefresh_BadTokenURLFailsClosed(t *testing.T) {
	cfg := ProviderConfig{TokenURL: "http://example.com/\x7f", ClientID: "cid", ClientSecret: "csec"}
	if _, err := refresh(context.Background(), http.DefaultClient, cfg, "rt", time.Now()); err == nil {
		t.Fatal("want error on unbuildable request from bad TokenURL")
	}
}

type errReadCloser struct{}

func (errReadCloser) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
func (errReadCloser) Close() error             { return nil }

type errBodyDoer struct{}

func (errBodyDoer) Do(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: 200, Body: errReadCloser{}}, nil
}

func TestRefresh_BodyReadErrorFailsClosed(t *testing.T) {
	cfg := ProviderConfig{TokenURL: "http://example.com", ClientID: "cid", ClientSecret: "csec"}
	if _, err := refresh(context.Background(), errBodyDoer{}, cfg, "rt", time.Now()); err == nil {
		t.Fatal("want error when response body read fails")
	}
}

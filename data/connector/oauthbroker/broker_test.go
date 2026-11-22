package oauthbroker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type doerFunc func(*http.Request) (*http.Response, error)

func (f doerFunc) Do(r *http.Request) (*http.Response, error) { return f(r) }

func jsonResp(code int, body string) *http.Response {
	return &http.Response{
		StatusCode: code,
		Body:       io.NopCloser(strings.NewReader(body)),
		Header:     make(http.Header),
	}
}

func fixedNow(ts int64) func() time.Time {
	return func() time.Time { return time.Unix(ts, 0).UTC() }
}

func googleProviders() map[string]ProviderConfig {
	return map[string]ProviderConfig{"google": {TokenURL: "http://token.local", ClientID: "cid", ClientSecret: "csec"}}
}

func TestBroker_ValidTokenNoRefresh(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	k := Key{Tenant: "t", Provider: "google", Principal: "u"}
	_ = store.Put(ctx, k, Token{Access: "valid", Refresh: "r", Expiry: time.Unix(10000, 0).UTC()})
	var calls int64
	doer := doerFunc(func(*http.Request) (*http.Response, error) {
		atomic.AddInt64(&calls, 1)
		return jsonResp(200, `{"access_token":"new","expires_in":3600}`), nil
	})
	b := NewBroker(store, googleProviders(), WithNow(fixedNow(100)), WithHTTPDoer(doer))
	got, err := b.AccessToken(ctx, k)
	if err != nil || got != "valid" {
		t.Fatalf("got %q err %v", got, err)
	}
	if n := atomic.LoadInt64(&calls); n != 0 {
		t.Fatalf("unexpected refresh calls=%d", n)
	}
}

func TestBroker_ExpiredTokenRefreshesOnce(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	k := Key{Tenant: "t", Provider: "google", Principal: "u"}
	_ = store.Put(ctx, k, Token{Access: "stale", Refresh: "r", Expiry: time.Unix(50, 0).UTC()})
	var calls int64
	doer := doerFunc(func(*http.Request) (*http.Response, error) {
		atomic.AddInt64(&calls, 1)
		return jsonResp(200, `{"access_token":"fresh","expires_in":3600}`), nil
	})
	b := NewBroker(store, googleProviders(), WithNow(fixedNow(100)), WithHTTPDoer(doer))
	got, err := b.AccessToken(ctx, k)
	if err != nil || got != "fresh" {
		t.Fatalf("got %q err %v", got, err)
	}
	if n := atomic.LoadInt64(&calls); n != 1 {
		t.Fatalf("refresh calls=%d want 1", n)
	}
	saved, _, _ := store.Get(ctx, k)
	if saved.Access != "fresh" {
		t.Fatalf("store not updated: %q", saved.Access)
	}
}

func TestBroker_SingleFlightRefresh(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	k := Key{Tenant: "t", Provider: "google", Principal: "u"}
	_ = store.Put(ctx, k, Token{Access: "stale", Refresh: "r", Expiry: time.Unix(50, 0).UTC()})
	var calls int64
	doer := doerFunc(func(*http.Request) (*http.Response, error) {
		atomic.AddInt64(&calls, 1)
		return jsonResp(200, `{"access_token":"fresh","expires_in":3600}`), nil
	})
	b := NewBroker(store, googleProviders(), WithNow(fixedNow(100)), WithHTTPDoer(doer))
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _, _ = b.AccessToken(ctx, k) }()
	}
	wg.Wait()
	if n := atomic.LoadInt64(&calls); n != 1 {
		t.Fatalf("refresh calls=%d want 1", n)
	}
}

func TestBroker_RefreshFailsClosedNoStale(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	k := Key{Tenant: "t", Provider: "google", Principal: "u"}
	_ = store.Put(ctx, k, Token{Access: "stale", Refresh: "r", Expiry: time.Unix(50, 0).UTC()})
	doer := doerFunc(func(*http.Request) (*http.Response, error) {
		return jsonResp(400, `{"error":"invalid_grant"}`), nil
	})
	b := NewBroker(store, googleProviders(), WithNow(fixedNow(100)), WithHTTPDoer(doer))
	got, err := b.AccessToken(ctx, k)
	if err == nil {
		t.Fatal("want error on refresh failure")
	}
	if got == "stale" {
		t.Fatal("must not return the stale token on refresh failure")
	}
}

func TestBroker_MissingKeyFailsClosed(t *testing.T) {
	b := NewBroker(NewMemoryStore(), googleProviders(), WithNow(fixedNow(100)))
	got, err := b.AccessToken(context.Background(), Key{Tenant: "t", Provider: "google", Principal: "absent"})
	if err == nil || got != "" {
		t.Fatalf("want empty,error for missing key; got %q err %v", got, err)
	}
}

type fakeStore struct {
	mu       sync.Mutex
	tok      Token
	ok       bool
	getErrAt int
	putErr   error
	gets     int
}

func (s *fakeStore) Get(context.Context, Key) (Token, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gets++
	if s.getErrAt != 0 && s.gets == s.getErrAt {
		return Token{}, false, errors.New("store get failed")
	}
	return s.tok, s.ok, nil
}

func (s *fakeStore) Put(_ context.Context, _ Key, t Token) error {
	if s.putErr != nil {
		return s.putErr
	}
	s.mu.Lock()
	s.tok, s.ok = t, true
	s.mu.Unlock()
	return nil
}

func (s *fakeStore) Delete(context.Context, Key) error { return nil }

func okDoer() HTTPDoer {
	return doerFunc(func(*http.Request) (*http.Response, error) {
		return jsonResp(200, `{"access_token":"fresh","expires_in":3600}`), nil
	})
}

func TestBroker_StoreGetErrorFailsClosed(t *testing.T) {
	st := &fakeStore{getErrAt: 1}
	b := NewBroker(st, googleProviders(), WithNow(fixedNow(100)), WithHTTPDoer(okDoer()))
	if _, err := b.AccessToken(context.Background(), Key{Provider: "google"}); err == nil {
		t.Fatal("want error when store Get fails on the fast path")
	}
}

func TestBroker_StoreReGetErrorFailsClosed(t *testing.T) {
	expired := Token{Access: "stale", Refresh: "r", Expiry: time.Unix(50, 0).UTC()}
	st := &fakeStore{tok: expired, ok: true, getErrAt: 2}
	b := NewBroker(st, googleProviders(), WithNow(fixedNow(100)), WithHTTPDoer(okDoer()))
	if _, err := b.AccessToken(context.Background(), Key{Provider: "google"}); err == nil {
		t.Fatal("want error when store Get fails under the refresh lock")
	}
}

func TestBroker_StorePutErrorFailsClosed(t *testing.T) {
	expired := Token{Access: "stale", Refresh: "r", Expiry: time.Unix(50, 0).UTC()}
	st := &fakeStore{tok: expired, ok: true, putErr: errors.New("store put failed")}
	b := NewBroker(st, googleProviders(), WithNow(fixedNow(100)), WithHTTPDoer(okDoer()))
	if _, err := b.AccessToken(context.Background(), Key{Provider: "google"}); err == nil {
		t.Fatal("want error when persisting the refreshed token fails")
	}
}

func TestBroker_DefaultsServeValidToken(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	k := Key{Tenant: "t", Provider: "google", Principal: "u"}
	_ = store.Put(ctx, k, Token{Access: "valid", Expiry: time.Now().Add(time.Hour)})
	b := NewBroker(store, googleProviders())
	got, err := b.AccessToken(ctx, k)
	if err != nil || got != "valid" {
		t.Fatalf("got %q err %v", got, err)
	}
}

func TestBroker_UnknownProviderFailsClosed(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	k := Key{Tenant: "t", Provider: "dropbox", Principal: "u"}
	_ = store.Put(ctx, k, Token{Access: "stale", Refresh: "r", Expiry: time.Unix(50, 0).UTC()})
	b := NewBroker(store, googleProviders(), WithNow(fixedNow(100)))
	if _, err := b.AccessToken(ctx, k); err == nil {
		t.Fatal("want error for provider with no config")
	}
}

func TestKeyLock_BoundedAndStable(t *testing.T) {
	b := NewBroker(nil, nil)
	k := Key{Provider: "p", Tenant: "t", Principal: "u"}
	if b.keyLock(k) != b.keyLock(k) {
		t.Fatal("same key must map to the same lock")
	}
	seen := map[*sync.Mutex]struct{}{}
	for i := 0; i < 100000; i++ {
		seen[b.keyLock(Key{Principal: fmt.Sprintf("u%d", i)})] = struct{}{}
	}
	if len(seen) > lockStripes {
		t.Fatalf("distinct locks %d exceeds stripe bound %d", len(seen), lockStripes)
	}
}

func TestNewBroker_DefaultDoerHasTimeout(t *testing.T) {
	b := NewBroker(nil, nil)
	hc, ok := b.doer.(*http.Client)
	if !ok {
		t.Fatalf("default doer should be *http.Client, got %T", b.doer)
	}
	if hc.Timeout <= 0 {
		t.Fatal("default doer must have a bounded timeout (>0)")
	}
}

package oauthbroker

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestBroker_RefreshNeverLogsTokens(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var buf bytes.Buffer
	logf := func(format string, args ...any) {
		mu.Lock()
		defer mu.Unlock()
		fmt.Fprintf(&buf, format+"\n", args...)
	}
	k := Key{Tenant: "t", Provider: "google", Principal: "u"}

	okStore := NewMemoryStore()
	_ = okStore.Put(ctx, k, Token{Access: "STALE-ACCESS", Refresh: "SEEDED-REFRESH", Expiry: time.Unix(50, 0).UTC()})
	okDoer := doerFunc(func(*http.Request) (*http.Response, error) {
		return jsonResp(200, `{"access_token":"GRANTED-ACCESS","refresh_token":"ROTATED-REFRESH","expires_in":3600}`), nil
	})
	b := NewBroker(okStore, googleProviders(), WithNow(fixedNow(100)), WithHTTPDoer(okDoer), WithLogger(logf))
	if _, err := b.AccessToken(ctx, k); err != nil {
		t.Fatal(err)
	}

	failStore := NewMemoryStore()
	_ = failStore.Put(ctx, k, Token{Access: "STALE2", Refresh: "SEEDED-REFRESH-2", Expiry: time.Unix(50, 0).UTC()})
	failDoer := doerFunc(func(*http.Request) (*http.Response, error) {
		return jsonResp(400, `{"error":"invalid_grant"}`), nil
	})
	b2 := NewBroker(failStore, googleProviders(), WithNow(fixedNow(100)), WithHTTPDoer(failDoer), WithLogger(logf))
	_, _ = b2.AccessToken(ctx, k)

	out := buf.String()
	if out == "" {
		t.Fatal("expected refresh log output to inspect")
	}
	for _, secret := range []string{
		"GRANTED-ACCESS", "ROTATED-REFRESH", "SEEDED-REFRESH", "STALE-ACCESS", "STALE2", "SEEDED-REFRESH-2",
	} {
		if strings.Contains(out, secret) {
			t.Fatalf("log leaked token material %q in: %s", secret, out)
		}
	}
}

func TestBroker_ForDelegatesToAccessToken(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	k := Key{Tenant: "t", Provider: "google", Principal: "u"}
	_ = store.Put(ctx, k, Token{Access: "valid", Expiry: time.Unix(10000, 0).UTC()})
	b := NewBroker(store, googleProviders(), WithNow(fixedNow(100)))

	ts := b.For(k)
	got, err := ts.AccessToken(ctx)
	if err != nil || got != "valid" {
		t.Fatalf("For(k).AccessToken() = %q, %v; want valid, nil", got, err)
	}
}

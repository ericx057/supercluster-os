package base

import (
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type recordingRedirObserver struct {
	mu     sync.Mutex
	events []string
}

func (r *recordingRedirObserver) Record(ev string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, ev)
}

func mustURL(t *testing.T, s string) *url.URL {
	t.Helper()
	u, err := url.Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func mkAllow(t *testing.T, hosts []string) AllowList {
	t.Helper()
	a, err := NewAllowList(hosts)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestRedirectPolicy_DefaultDisabled_NoFollow(t *testing.T) {
	p := NewRedirectPolicy(false, nil, 0, mkAllow(t, []string{"a.test"}))
	if p.MaxHops() != 0 {
		t.Fatalf("disabled MaxHops=%d want 0", p.MaxHops())
	}
}

func TestRedirectPolicy_DisabledMode_RejectsRedirect(t *testing.T) {
	p := NewRedirectPolicy(false, nil, 3, mkAllow(t, []string{"a.test"}))
	err := p.OnRedirect(mustURL(t, "https://a.test/x"), mustURL(t, "https://b.test/y"), 1, nil)
	if err == nil {
		t.Fatal("expected rejection")
	}
	if err.Code != core.INVALID_QUERY {
		t.Fatalf("code=%s", err.Code)
	}
	if !strings.Contains(err.Error(), "http_redirect_disabled") {
		t.Fatalf("token missing: %v", err)
	}
}

func TestRedirectPolicy_EnabledMode_FollowsAllowedHost(t *testing.T) {
	p := NewRedirectPolicy(true, []string{"r.test"}, 3, mkAllow(t, []string{"a.test", "r.test"}))
	if err := p.OnRedirect(mustURL(t, "https://a.test/x"), mustURL(t, "https://r.test/y"), 1, nil); err != nil {
		t.Fatalf("expected accept, got %v", err)
	}
}

func TestRedirectPolicy_EnabledMode_RejectsDisallowedHost(t *testing.T) {
	p := NewRedirectPolicy(true, []string{"r.test"}, 3, mkAllow(t, []string{"a.test", "r.test"}))
	err := p.OnRedirect(mustURL(t, "https://a.test/"), mustURL(t, "https://evil.test/"), 1, nil)
	if err == nil || !strings.Contains(err.Error(), "http_redirect_host_not_allowed") {
		t.Fatalf("want host_not_allowed, got %v", err)
	}
}

func TestRedirectPolicy_EnabledMode_RejectsLoopback(t *testing.T) {
	p := NewRedirectPolicy(true, []string{"127.0.0.1"}, 3, mkAllow(t, []string{"a.test", "127.0.0.1"}))
	err := p.OnRedirect(mustURL(t, "https://a.test/"), mustURL(t, "http://127.0.0.1/x"), 1, nil)
	if err == nil {
		t.Fatal("loopback redirect must reject")
	}
}

func TestRedirectPolicy_EnabledMode_RejectsRedirectChainOverDepth(t *testing.T) {
	p := NewRedirectPolicy(true, []string{"r.test"}, 3, mkAllow(t, []string{"a.test", "r.test"}))
	err := p.OnRedirect(mustURL(t, "https://a.test/"), mustURL(t, "https://r.test/"), 4, nil)
	if err == nil || !strings.Contains(err.Error(), "http_redirect_max_hops") {
		t.Fatalf("want max_hops, got %v", err)
	}
}

func TestRedirectPolicy_DowngradeHTTPSToHTTPRejected(t *testing.T) {
	p := NewRedirectPolicy(true, []string{"a.test"}, 3, mkAllow(t, []string{"a.test"}))
	err := p.OnRedirect(mustURL(t, "https://a.test/"), mustURL(t, "http://a.test/"), 1, nil)
	if err == nil || !strings.Contains(err.Error(), "http_redirect_downgrade") {
		t.Fatalf("want downgrade, got %v", err)
	}
}

func TestRedirectPolicy_RecordsObservability(t *testing.T) {
	obs := &recordingRedirObserver{}
	p := NewRedirectPolicy(true, []string{"r.test"}, 3, mkAllow(t, []string{"a.test", "r.test"}))
	_ = p.OnRedirect(mustURL(t, "https://a.test/"), mustURL(t, "https://r.test/"), 1, obs.Record)
	if len(obs.events) == 0 {
		t.Fatal("observer not invoked")
	}
}

func TestRedirectPolicy_StripsAuthHeaderOnCrossOriginRedirect(t *testing.T) {
	p := NewRedirectPolicy(true, []string{"r.test"}, 3, mkAllow(t, []string{"a.test", "r.test"}))
	h := map[string]string{"Authorization": "Bearer abc", "X-Other": "ok"}
	out := p.RewriteHeaders(mustURL(t, "https://a.test/"), mustURL(t, "https://r.test/"), h)
	if _, present := out["Authorization"]; present {
		t.Fatal("Authorization must be stripped cross-origin")
	}
	if out["X-Other"] != "ok" {
		t.Fatal("X-Other lost")
	}
}

func TestRedirectPolicy_PreservesAuthHeaderSameOrigin(t *testing.T) {
	p := NewRedirectPolicy(true, []string{"a.test"}, 3, mkAllow(t, []string{"a.test"}))
	h := map[string]string{"Authorization": "Bearer abc"}
	out := p.RewriteHeaders(mustURL(t, "https://a.test/x"), mustURL(t, "https://a.test/y"), h)
	if out["Authorization"] != "Bearer abc" {
		t.Fatal("Authorization stripped on same-origin")
	}
}

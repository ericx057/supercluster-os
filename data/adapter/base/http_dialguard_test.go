package base

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestAllowsIP_DeniesInternalResolvedTargets(t *testing.T) {
	al, _ := NewAllowListWith(nil, false)
	cases := []struct {
		ip   string
		want bool
	}{
		{"8.8.8.8", true},
		{"127.0.0.1", false},
		{"::1", false},
		{"10.0.0.5", false},
		{"169.254.169.254", false},
		{"100.100.100.200", false},
		{"0.0.0.0", false},
	}
	for _, c := range cases {
		if got := al.AllowsIP(net.ParseIP(c.ip)); got != c.want {
			t.Errorf("AllowsIP(%s)=%v want %v", c.ip, got, c.want)
		}
	}
}

func TestGuardedHTTPClient_RefusesHostnameResolvingToLoopback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(200)
	}))
	defer srv.Close()
	al, _ := NewAllowListWith(nil, false)
	client := NewGuardedHTTPClient(al, 5*time.Second)
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, nil)
	if _, err := client.Do(req); err == nil {
		t.Fatal("expected guarded client to refuse a loopback dial, got nil error")
	}
}

func TestGuardedDialer_PermitLoopbackHonorsDevOptIn(t *testing.T) {
	al, _ := NewAllowListWith(nil, true)
	if !al.AllowsIP(net.ParseIP("127.0.0.1")) {
		t.Fatal("permitLoopback=true must allow loopback for dev/test")
	}
}
